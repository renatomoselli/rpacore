"""Durable queue retry timing, races, migrations and operator truth."""

import base64
import json
import shutil
import sqlite3
import tempfile
import threading
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from functools import lru_cache, partial
from pathlib import Path
from unittest.mock import patch

import pytest

import rpacore.queue as queue_module
from rpacore import (
    Engine, EnvCredentialProvider, QueueAttemptOutcome, QueueItem,
    QueueLeaseLostError, QueueStatus, SqliteQueue, Step, SystemException,
    Transaction, get_queue_item, load_transaction, query_queue_items, run_queue_loop,
)
from rpacore._queue_retry import retry_available_at
from rpacore.cli import main


STAMP = datetime(2026, 10, 28, 12, tzinfo=timezone.utc)


class Clock:
    def __init__(self):
        self.now = STAMP

    def now_utc(self):
        return self.now

    def sleep(self, seconds):
        pytest.fail("delivery eligibility must not sleep")


def queue_at(tmp_path, **config):
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), **config})
    queue._clock = Clock()
    return queue


def fail(queue, item):
    return queue.fail(item.id, claimed_by=item.claimed_by, claim_token=item.claim_token)


@pytest.mark.parametrize("key,value,error", [
    ("retry_delay", True, TypeError), ("retry_backoff", False, TypeError),
    ("retry_delay", "1", TypeError), ("retry_backoff", None, TypeError),
    ("retry_delay", -1, ValueError), ("retry_delay", 86401, ValueError),
    ("retry_backoff", .9, ValueError),
    *[(key, value, ValueError) for key in ("retry_delay", "retry_backoff")
      for value in (float("nan"), float("inf"), -float("inf"), 10**1000)],
])
def test_invalid_policy_does_not_open_database(tmp_path, key, value, error):
    with pytest.raises(error, match=f"queue.{key}"):
        queue_at(tmp_path, **{key: value})
    assert not (tmp_path / "queue.db").exists()


@pytest.mark.parametrize("delay,backoff,count,seconds", [
    (1, 2, 1, 1), (3, 2, 3, 12), (.125, 2, 2, .25),
    (0, 1e308, 2**63-1, 0), (1, 1e308, 100, 86400),
    (86400, 2, 1, 86400),
    (1e-9, 1, 1, .000001), (1, 1, 2**63-1, 1),
    (1.1e-6, 1, 1, .000002),
])
def test_delay_formula_cap_and_precision(delay, backoff, count, seconds):
    due = retry_available_at(STAMP, count, delay, backoff)
    assert due == (None if seconds == 0 else (STAMP + timedelta(seconds=seconds)).isoformat(timespec="microseconds"))


def test_tiny_base_and_large_backoff_do_not_saturate_prematurely():
    due = retry_available_at(STAMP, 3, 1e-320, 1e160)
    # The subnormal base's float representation differs slightly from 10**-320.
    assert (datetime.fromisoformat(due) - STAMP).total_seconds() == pytest.approx(1, abs=.0001)


def test_default_delay_survives_reopen_and_other_workers_config(tmp_path):
    first = queue_at(tmp_path)
    assert (first.retry_delay, first.retry_backoff) == (1, 2)
    first.add(QueueItem(id="old", reference="old", payload={}, created_at=STAMP))
    claimed = first.next_item("one")
    assert fail(first, claimed) is QueueAttemptOutcome.RETRY_SCHEDULED
    due = get_queue_item("old", first.db_path).available_at
    assert due == STAMP + timedelta(seconds=1)
    # Reopening with zero delay cannot bypass an already durable deadline.
    other = queue_at(tmp_path, retry_delay=0)
    assert other.next_item("two") is None
    first.add(QueueItem(id="new", reference="new", payload={}, created_at=STAMP + timedelta(seconds=1)))
    assert other.next_item("two").id == "new"
    other._clock.now = due - timedelta(microseconds=1)
    assert other.next_item("two") is None
    other._clock.now = due
    reclaimed = other.next_item("two")
    assert reclaimed.id == "old" and reclaimed.available_at is None
    assert reclaimed.claim_token != claimed.claim_token
    with pytest.raises(QueueLeaseLostError):
        fail(first, claimed)


def test_repeated_failures_backoff_and_terminal_budget(tmp_path):
    queue = queue_at(tmp_path, retry_delay=3, retry_backoff=2, max_retries=2)
    queue.add(QueueItem(reference="retry", payload={}))
    for delay in (3, 6):
        item = queue.next_item("worker")
        assert fail(queue, item) is QueueAttemptOutcome.RETRY_SCHEDULED
        due = queue.get_item(item.id).available_at
        assert due == queue._clock.now + timedelta(seconds=delay)
        before = queue.get_item(item.id)
        with pytest.raises(QueueLeaseLostError):
            fail(queue, item)
        assert queue.get_item(item.id) == before
        assert queue.next_item("worker") is None
        queue._clock.now = due
    item = queue.next_item("worker")
    assert fail(queue, item) is QueueAttemptOutcome.FAILED
    assert queue.get_item(item.id).available_at is None
    assert queue.get_item(item.id).status is QueueStatus.FAILED
    assert [a.outcome for a in queue.list_attempts()] == [
        QueueAttemptOutcome.RETRY_SCHEDULED, QueueAttemptOutcome.RETRY_SCHEDULED,
        QueueAttemptOutcome.FAILED,
    ]


def test_zero_delay_explicitly_retains_immediate_redelivery(tmp_path):
    queue = queue_at(tmp_path, retry_delay=0)
    queue.add(QueueItem(reference="zero", payload={}))
    fail(queue, queue.next_item("worker"))
    assert queue.next_item("worker").retry_count == 1


@pytest.mark.parametrize("method", ["add", "add_once"])
def test_inserted_future_deadline_is_respected_and_cleared_on_claim(tmp_path, method):
    queue = queue_at(tmp_path)
    due = STAMP + timedelta(seconds=1)
    item = QueueItem(id="future", reference="future", payload={}, available_at=due.astimezone(timezone(timedelta(hours=-3))))
    getattr(queue, method)(item)
    queue._clock.now = due - timedelta(microseconds=1)
    assert queue.next_item("worker") is None
    assert queue.get_item(item.id).available_at == due
    queue._clock.now = due
    claimed = queue.next_item("worker")
    assert claimed.id == item.id and claimed.available_at is None
    assert queue.get_item(item.id).available_at is None


def test_claim_rechecks_deadline_after_stale_selection(tmp_path, monkeypatch):
    queue = queue_at(tmp_path)
    competitor = queue_at(tmp_path)
    queue.add(QueueItem(reference="race", payload={}))
    original = queue_module.load_payload
    raced = False

    def decode(raw):
        nonlocal raced
        if not raced:
            raced = True
            item = competitor.next_item("competitor")
            fail(competitor, item)
        return original(raw)

    monkeypatch.setattr(queue_module, "load_payload", decode)
    assert queue.next_item("stale-reader") is None
    assert len(queue.list_attempts()) == 1
    assert queue.list_items()[0].available_at == STAMP + timedelta(seconds=1)


def test_quarantine_rechecks_deadline_after_stale_selection(tmp_path, monkeypatch):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="poison", reference="race", payload={}))
    original = queue_module.load_payload
    raced = False

    def decode(raw):
        nonlocal raced
        if not raced:
            raced = True
            # Simulate a peer scheduling this row after the reader selected it.
            with sqlite3.connect(queue.db_path) as conn:
                conn.execute("UPDATE queue_items SET available_at=?", ((STAMP + timedelta(seconds=1)).isoformat(timespec="microseconds"),))
            raise json.JSONDecodeError("stale malformed payload", raw, 0)
        return original(raw)

    monkeypatch.setattr(queue_module, "load_payload", decode)
    assert queue.next_item("stale-reader") is None
    assert queue.get_item("poison").status is QueueStatus.PENDING
    assert queue.list_poison_events() == []


def test_retry_scheduling_rolls_back_with_attempt_close(tmp_path, monkeypatch):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(reference="atomic", payload={}))
    item = queue.next_item("worker")

    def broken(*args, **kwargs):
        raise RuntimeError("close failed")

    monkeypatch.setattr(queue_module, "_close_attempt", broken)
    with pytest.raises(RuntimeError, match="close failed"):
        fail(queue, item)
    assert queue.get_item(item.id) == item
    assert queue.list_attempts()[0].outcome is None


def test_fail_loses_claim_between_read_and_update_without_changing_winner(tmp_path, monkeypatch):
    queue = queue_at(tmp_path)
    competitor = queue_at(tmp_path, retry_delay=0)
    queue.add(QueueItem(id="race", reference="race", payload={}))
    original = queue.next_item("original")
    winner = []

    def lose_claim():
        competitor.force_fail(original.id, reason="take over", retry=True)
        winner.append(competitor.next_item("winner"))
        return STAMP

    monkeypatch.setattr(queue._clock, "now_utc", lose_claim)
    with pytest.raises(QueueLeaseLostError):
        fail(queue, original)
    assert queue.get_item(original.id) == winner[0]
    assert queue.get_item(original.id).available_at is None
    assert [a.outcome for a in queue.list_attempts()] == [QueueAttemptOutcome.ADMIN_OVERRIDE, None]


@pytest.mark.parametrize("kind", ["lease", "admin"])
def test_all_requeue_paths_delay_and_terminal_paths_clear_due(tmp_path, kind):
    queue = queue_at(tmp_path, lease_timeout=1)
    queue.add(QueueItem(reference=kind, payload={}))
    claimed = queue.next_item("worker")
    if kind == "lease":
        queue._clock.now += timedelta(seconds=2)
        assert queue.next_item("other") is None
        outcome = QueueAttemptOutcome.LEASE_EXPIRED
    else:
        queue.force_fail(claimed.id, reason="retry", retry=True)
        outcome = QueueAttemptOutcome.ADMIN_OVERRIDE
    pending = queue.get_item(claimed.id)
    assert pending.status is QueueStatus.PENDING
    assert pending.available_at == queue._clock.now + timedelta(seconds=1)
    assert queue.list_attempts()[0].outcome is outcome
    assert queue.next_item("worker") is None
    queue.force_complete(claimed.id, reason="resolved")
    assert queue.get_item(claimed.id).available_at is None


@pytest.mark.parametrize(
    "retry", [False, True], ids=["terminal-failure", "past-budget-raises"]
)
def test_admin_terminal_failure_outcome(tmp_path, retry):
    queue = queue_at(tmp_path, max_retries=1)
    queue.add(QueueItem(id="terminal", reference="terminal", payload={}))
    fail(queue, queue.next_item("worker"))
    assert queue.get_item("terminal").available_at is not None
    if retry:
        # Past the budget (retry_count 1 + 1 > max_retries 1): raise, write nothing.
        before = queue.get_item("terminal")
        with pytest.raises(ValueError, match="requeue"):
            queue.force_fail("terminal", reason="stop retrying", retry=True)
        assert queue.get_item("terminal") == before
        assert queue.get_item("terminal").retry_count == 1
        assert queue.list_admin_events() == []
        return
    queue.force_fail("terminal", reason="stop retrying", retry=retry)
    item = queue.get_item("terminal")
    assert item.status is QueueStatus.FAILED and item.retry_count == 2
    assert item.available_at is None
    event, = queue.list_admin_events()
    assert event.previous_status is QueueStatus.PENDING
    assert event.new_status is QueueStatus.FAILED


def test_expired_lease_exhaustion_is_terminal_without_deadline(tmp_path):
    queue = queue_at(tmp_path, max_retries=0, lease_timeout=1)
    queue.add(QueueItem(id="expired", reference="expired", payload={}))
    queue.next_item("worker")
    queue._clock.now += timedelta(seconds=2)
    assert queue.next_item("replacement") is None
    item = queue.get_item("expired")
    assert item.status is QueueStatus.FAILED and item.retry_count == 1
    assert item.available_at is None
    assert queue.list_attempts()[0].outcome is QueueAttemptOutcome.LEASE_EXPIRED


def test_inspection_exposes_due_without_mutation(tmp_path, capsys):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="delayed", reference="private-safe", payload={"secret": "omit-me"}))
    fail(queue, queue.next_item("worker"))
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    assert query_queue_items(queue.db_path).records[0].available_at == STAMP + timedelta(seconds=1)
    for command in (["list"], ["show", "delayed"]):
        for flags in ([], ["--json"]):
            assert main(["queue", *command, "--db", queue.db_path, *flags]) == 0
            output = capsys.readouterr()
            assert not output.err and "omit-me" not in output.out
            assert "2026-10-28T12:00:01" in output.out
            if flags:
                record = json.loads(output.out)
                assert record["schema_version"] == 3
                item = record["item"] if command[0] == "show" else record["records"][0]
                assert item["available_at"] == "2026-10-28T12:00:01.000000+00:00"
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before


def test_page_v2_keeps_cursor_v1_positions(tmp_path):
    queue = queue_at(tmp_path)
    for name in ("a", "b"):
        queue.add(QueueItem(id=name, reference=name, payload={}, created_at=STAMP))
    page = query_queue_items(queue.db_path, limit=1)
    token = json.loads(base64.urlsafe_b64decode(page.next_cursor + "=" * (-len(page.next_cursor) % 4)))
    assert token["version"] == 1 and page.format_version == 2
    assert [item.id for item in query_queue_items(queue.db_path, cursor=page.next_cursor).records] == ["b"]


@pytest.mark.parametrize("value,error", [(STAMP.replace(tzinfo=None), ValueError), ("tomorrow", TypeError)])
@pytest.mark.parametrize("method", ["add", "add_once"])
def test_due_requires_aware_datetime(tmp_path, value, error, method):
    queue = queue_at(tmp_path)
    with pytest.raises(error, match="queue.available_at"):
        getattr(queue, method)(QueueItem(reference="bad", payload={}, available_at=value))
    assert queue.list_items() == []
    getattr(queue, method)(QueueItem(reference="valid", payload={}, available_at=STAMP))
    assert len(queue.list_items()) == 1


@pytest.mark.parametrize("stored", ["2026-10-28T12:00:01", "2026-10-28T12:00:01+00:00", "2026-10-28T09:00:01.000000-03:00"])
def test_inspection_rejects_noncanonical_deadline_without_writes(tmp_path, stored):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="bad", reference="bad-time", payload={}))
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute("UPDATE queue_items SET available_at=?", (stored,))
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    for query in (lambda: get_queue_item("bad", queue.db_path), lambda: query_queue_items(queue.db_path)):
        with pytest.raises(ValueError, match="queue.available_at"):
            query()
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before


def test_inspection_rejects_garbage_available_at_without_writes(tmp_path):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="bad", reference="bad-time", payload={}))
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute("UPDATE queue_items SET available_at=?", ("not-a-time",))
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    for query in (lambda: get_queue_item("bad", queue.db_path), lambda: query_queue_items(queue.db_path)):
        with pytest.raises(ValueError, match=r"queue\.available_at must use canonical UTC microseconds"):
            query()
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before


def test_claim_rejects_garbage_available_at_before_claim_or_quarantine(tmp_path):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="bad", reference="bad-time", payload={}))
    # Lexicographically eligible garbage: the claim SELECT picks the row, then parsing refuses it.
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute("UPDATE queue_items SET available_at=?", ("2020-not-a-time",))
    with pytest.raises(ValueError, match=r"queue\.available_at must use canonical UTC microseconds"):
        queue.next_item("worker")
    with sqlite3.connect(queue.db_path) as conn:
        assert conn.execute("SELECT status,available_at FROM queue_items").fetchone() == ("pending", "2020-not-a-time")
    assert queue.list_attempts() == []
    assert queue.list_poison_events() == []


@pytest.mark.parametrize("payload", ["{}", "not-json"])
def test_claim_rejects_noncanonical_deadline_before_claim_or_quarantine(tmp_path, payload):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="bad", reference="bad-time", payload={}))
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute("UPDATE queue_items SET available_at=?,payload=?", ("2026-10-28T09:00:01.000000-03:00", payload))
    queue._clock.now = STAMP + timedelta(seconds=.5)
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    with pytest.raises(ValueError, match="queue.available_at"):
        queue.next_item("worker")
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before
    assert queue.list_attempts() == []
    assert queue.list_poison_events() == []


@pytest.mark.parametrize("poison", [False, True])
def test_stale_selection_cannot_clear_a_changed_noncanonical_deadline(tmp_path, monkeypatch, poison):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="changed", reference="changed", payload={}))
    bad_due = "2026-10-28T09:00:01.000000-03:00"
    original_decode = queue_module.load_payload

    def change_deadline(raw):
        with sqlite3.connect(queue.db_path) as conn:
            conn.execute("UPDATE queue_items SET available_at=? WHERE id='changed'", (bad_due,))
        if poison:
            raise json.JSONDecodeError("stale payload", raw, 0)
        return original_decode(raw)

    monkeypatch.setattr(queue_module, "load_payload", change_deadline)
    with pytest.raises(ValueError, match="queue.available_at"):
        queue.next_item("worker")
    with sqlite3.connect(queue.db_path) as conn:
        assert conn.execute("SELECT status,available_at FROM queue_items").fetchone() == ("pending", bad_due)
    assert queue.list_attempts() == queue.list_poison_events() == []


def test_insert_normalizes_utc_and_poison_clears_due(tmp_path):
    queue = queue_at(tmp_path)
    local = STAMP.astimezone(timezone(timedelta(hours=-3)))
    queue.add(QueueItem(id="poison", reference="bad", payload={}, available_at=local))
    assert queue.get_item("poison").available_at == STAMP
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute("UPDATE queue_items SET payload='not-json'")
    assert queue.next_item("worker") is None
    with sqlite3.connect(queue.db_path) as conn:
        assert conn.execute("SELECT status,available_at FROM queue_items").fetchone() == ("failed", None)
    assert len(queue.list_poison_events()) == 1


def test_drain_once_then_resume_same_bound_transaction(tmp_path):
    class Effect(Step):
        def execute(self, ctx):
            if not ctx.state.get("retried"):
                ctx.state["retried"] = True
                raise SystemException("temporary")
            ctx.state["done"] = True

    def build(item):
        return Transaction(item.reference, definition_identity="retry/v1", steps=[Effect("effect", 1)])

    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="job", reference="job", payload={}))
    db = str(tmp_path / "transactions.db")
    args = dict(engine=Engine(), build_transaction=build, config={}, credentials=EnvCredentialProvider(), transaction_db_path=db)
    summary = run_queue_loop(queue=queue, **args)
    assert summary.processed == summary.retry_scheduled == 1
    bound = queue.get_item("job").transaction_id
    reopened = queue_at(tmp_path)
    assert run_queue_loop(queue=reopened, **args).processed == 0
    reopened._clock.now += timedelta(seconds=1)
    assert run_queue_loop(queue=reopened, **args).completed == 1
    assert reopened.get_item("job").transaction_id == bound
    assert load_transaction(bound, db).state["done"] is True


def _create_attempt_table(conn):
    conn.execute("""
        CREATE TABLE queue_attempts (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id TEXT NOT NULL,
            claim_token TEXT NOT NULL,
            claimed_by TEXT NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            outcome TEXT NOT NULL DEFAULT '',
            UNIQUE (item_id, claim_token),
            FOREIGN KEY (item_id) REFERENCES queue_items(id)
        )
    """)
    conn.execute("CREATE INDEX idx_queue_attempts_item_sequence ON queue_attempts (item_id, sequence)")


def legacy_database(path, version):
    """Build historical schemas and the expected current schema without running the migrator."""
    stamp = STAMP.isoformat()
    leased_id = f"{1:032x}"
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("""
            CREATE TABLE queue_items (
                id TEXT PRIMARY KEY,
                reference TEXT NOT NULL,
                payload TEXT NOT NULL DEFAULT '{}',
                status TEXT NOT NULL DEFAULT 'pending',
                retry_count INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                claimed_by TEXT NOT NULL DEFAULT '',
                claimed_at TEXT
            )
        """)
        if version:
            conn.execute("""
                CREATE TABLE rpacore_schema_versions (
                    component TEXT PRIMARY KEY,
                    version INTEGER NOT NULL
                )
            """)
            conn.execute("INSERT INTO rpacore_schema_versions VALUES ('queue', ?)", (version,))
        if version >= 2:
            conn.execute("ALTER TABLE queue_items ADD COLUMN transaction_id TEXT NOT NULL DEFAULT ''")
            conn.execute("CREATE INDEX idx_queue_items_created_at_id ON queue_items (created_at ASC, id ASC)")
            conn.execute("CREATE INDEX idx_queue_items_status_created_at_id ON queue_items (status, created_at ASC, id ASC)")
            conn.execute("CREATE INDEX idx_queue_items_reference_status ON queue_items (reference, status)")
        if version >= 3:
            conn.execute("ALTER TABLE queue_items ADD COLUMN claim_token TEXT NOT NULL DEFAULT ''")
            conn.execute("""
                CREATE TABLE queue_admin_events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    item_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    previous_status TEXT NOT NULL,
                    new_status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (item_id) REFERENCES queue_items(id)
                )
            """)
            conn.execute("CREATE INDEX idx_queue_admin_events_item_sequence ON queue_admin_events (item_id, sequence)")
        if version >= 4:
            _create_attempt_table(conn)
            conn.execute("""
                CREATE TABLE queue_poison_events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    item_id TEXT NOT NULL,
                    error_type TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (item_id) REFERENCES queue_items(id)
                )
            """)
            conn.execute("CREATE INDEX idx_queue_poison_events_item_sequence ON queue_poison_events (item_id, sequence)")
        if version >= 5:
            conn.execute("ALTER TABLE queue_items ADD COLUMN available_at TEXT")
        if version >= 6:
            conn.execute(
                "ALTER TABLE queue_items ADD COLUMN fresh_attempt INTEGER NOT NULL DEFAULT 0"
            )
        if version >= 7:
            conn.execute("ALTER TABLE queue_items ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
            conn.execute("ALTER TABLE queue_items ADD COLUMN deadline TEXT")
            conn.execute(
                "CREATE INDEX idx_queue_items_claim_order ON queue_items "
                "(status, priority DESC, deadline IS NULL, deadline, created_at, id)"
            )
        if version >= 8:
            conn.execute("ALTER TABLE queue_items ADD COLUMN finished_at TEXT")
            conn.execute("""
                CREATE TABLE queue_purges (
                    sequence        INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at      TEXT NOT NULL,
                    finished_at     TEXT,
                    finished_before TEXT NOT NULL,
                    statuses        TEXT NOT NULL,
                    operator        TEXT NOT NULL,
                    reason          TEXT NOT NULL,
                    deleted         TEXT NOT NULL
                )
            """)
            conn.execute(
                "CREATE INDEX idx_queue_items_status_finished_at "
                "ON queue_items (status, finished_at, id)"
            )
            conn.execute(
                "CREATE INDEX idx_queue_items_transaction_id ON queue_items (transaction_id)"
            )

        conn.executemany(
            "INSERT INTO queue_items (id, reference, status, created_at) VALUES (?, ?, ?, ?)",
            [(f"{index:032x}", status.value, status.value, stamp) for index, status in enumerate(QueueStatus)],
        )
        conn.execute(
            "UPDATE queue_items SET claimed_by = 'legacy-worker', claimed_at = ? WHERE id = ?",
            (stamp, leased_id),
        )
        if version >= 2:
            conn.execute("UPDATE queue_items SET transaction_id = 'binding'")
        if version >= 3:
            conn.execute("UPDATE queue_items SET claim_token = 'existing-token' WHERE id = ?", (leased_id,))
            conn.execute(
                "INSERT INTO queue_admin_events "
                "(item_id, action, reason, previous_status, new_status, created_at) "
                "VALUES (?, 'requeue', 'operator retry', 'failed', 'pending', ?)",
                (f"{0:032x}", stamp),
            )
        if version >= 4:
            conn.execute(
                "INSERT INTO queue_attempts (item_id, claim_token, claimed_by, started_at) VALUES (?, ?, ?, ?)",
                (leased_id, "existing-token", "legacy-worker", stamp),
            )
            conn.execute(
                "INSERT INTO queue_poison_events (item_id, error_type, created_at) VALUES (?, ?, ?)",
                (f"{3:032x}", "JSONDecodeError", stamp),
            )


@pytest.mark.parametrize("version", range(5))
def test_every_legacy_schema_preserves_identity_binding_history(tmp_path, version):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    queue = queue_at(tmp_path)
    items = queue.list_items()
    assert [item.id for item in items] == [f"{i:032x}" for i in range(4)]
    assert all(item.available_at is None for item in items)
    assert all(item.transaction_id == ("binding" if version >= 2 else "") for item in items)
    assert items[1].status is (QueueStatus.PENDING if version < 3 else QueueStatus.IN_PROGRESS)
    assert len(queue.list_attempts()) == int(version == 4)
    assert len(queue.list_poison_events()) == int(version == 4)
    assert queue.next_item("worker").id == f"{0:032x}"
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT version FROM rpacore_schema_versions WHERE component='queue'").fetchone()[0] == 8


def test_migration_failure_after_ddl_rolls_back_column_and_marker(tmp_path, monkeypatch):
    path = tmp_path / "queue.db"
    legacy_database(path, 4)
    original = queue_module._record_queue_schema_version

    def record(conn, version):
        if version == 5:
            assert "available_at" in {r[1] for r in conn.execute("PRAGMA table_info(queue_items)")}
            raise RuntimeError("marker failed")
        original(conn, version)

    monkeypatch.setattr(queue_module, "_record_queue_schema_version", record)
    with pytest.raises(RuntimeError, match="marker failed"):
        queue_at(tmp_path)
    with sqlite3.connect(path) as conn:
        assert "available_at" not in {r[1] for r in conn.execute("PRAGMA table_info(queue_items)")}
        assert conn.execute("SELECT version FROM rpacore_schema_versions").fetchone()[0] == 4
    monkeypatch.setattr(queue_module, "_record_queue_schema_version", original)
    assert len(queue_at(tmp_path).list_items()) == 4


def test_mismarked_v4_database_is_refused_without_adopting_existing_v5_column(tmp_path):
    path = tmp_path / "queue.db"
    legacy_database(path, 4)
    with sqlite3.connect(path) as conn:
        conn.execute("ALTER TABLE queue_items ADD COLUMN available_at TEXT")
        conn.execute("UPDATE queue_items SET available_at='externally-added'")
    before = path.read_bytes()
    with pytest.raises(sqlite3.OperationalError, match="duplicate column"):
        queue_at(tmp_path)
    assert path.read_bytes() == before
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT version FROM rpacore_schema_versions").fetchone()[0] == 4
        assert conn.execute("SELECT DISTINCT available_at FROM queue_items").fetchall() == [("externally-added",)]


def test_concurrent_migrations_reread_version_under_lock(tmp_path, monkeypatch):
    path = tmp_path / "queue.db"
    legacy_database(path, 2)
    original = queue_module.ensure_supported_schema
    barrier = threading.Barrier(2)
    seen = set()
    errors = []

    def synchronized(conn, **kwargs):
        version = original(conn, **kwargs)
        if not conn.in_transaction and threading.get_ident() not in seen:
            seen.add(threading.get_ident())
            barrier.wait(timeout=5)
        return version

    monkeypatch.setattr(queue_module, "ensure_supported_schema", synchronized)

    def migrate():
        conn = queue_module._connect(str(path))
        try:
            queue_module._ensure_schema(conn)
        except Exception as exc:
            errors.append(exc)
        finally:
            conn.close()

    threads = [threading.Thread(target=migrate) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
        assert not thread.is_alive()
    assert errors == []
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT version FROM rpacore_schema_versions").fetchone()[0] == 8


_MUTATING_ACTIONS = {
    getattr(sqlite3, f"SQLITE_{name}"): name
    for name in (
        "CREATE_TABLE", "CREATE_INDEX", "CREATE_VIEW", "CREATE_TRIGGER", "CREATE_VTABLE",
        "CREATE_TEMP_TABLE", "CREATE_TEMP_INDEX", "CREATE_TEMP_VIEW", "CREATE_TEMP_TRIGGER",
        "DROP_TABLE", "DROP_INDEX", "DROP_VIEW", "DROP_TRIGGER", "DROP_VTABLE",
        "DROP_TEMP_TABLE", "DROP_TEMP_INDEX", "DROP_TEMP_VIEW", "DROP_TEMP_TRIGGER",
        "ALTER_TABLE", "INSERT", "UPDATE", "DELETE", "REINDEX", "ANALYZE",
    )
}
_NON_MUTATING_ACTIONS = {
    sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION,
    sqlite3.SQLITE_RECURSIVE, sqlite3.SQLITE_TRANSACTION,
}
_SCHEMA_CATALOGS = {"sqlite_master", "sqlite_temp_master", "sqlite_schema", "sqlite_temp_schema"}
_MARKER_TABLE = "rpacore_schema_versions"


def _injection_object(action, arg1, arg2):
    if action == sqlite3.SQLITE_ALTER_TABLE:
        return arg2
    if action == sqlite3.SQLITE_UPDATE:
        return f"{arg1}.{arg2}"
    return arg1


@contextmanager
def _record_migration_actions(deny_ordinal=None):
    """Record mutating authorizer actions only inside the schema migration."""
    seen = []
    unclassified = []
    original = queue_module._ensure_schema

    def authorize(action, arg1, arg2, database, source):
        if action in _NON_MUTATING_ACTIONS or (action == sqlite3.SQLITE_PRAGMA and arg1 == "table_info"):
            return sqlite3.SQLITE_OK
        mutation = _MUTATING_ACTIONS.get(action)
        if mutation is None:
            unclassified.append((action, arg1, arg2, database, source))
            return sqlite3.SQLITE_DENY
        # SQLite emits these operations for DDL already covered by its own action.
        if mutation in {"INSERT", "UPDATE", "DELETE"} and arg1 in _SCHEMA_CATALOGS:
            return sqlite3.SQLITE_OK
        if mutation == "CREATE_INDEX" and (arg1 or "").startswith("sqlite_autoindex_"):
            return sqlite3.SQLITE_OK
        if mutation == "CREATE_TABLE" and arg1 == "sqlite_sequence":
            return sqlite3.SQLITE_OK
        seen.append((len(seen) + 1, mutation, _injection_object(action, arg1, arg2)))
        return sqlite3.SQLITE_DENY if len(seen) == deny_ordinal else sqlite3.SQLITE_OK

    def migrate(conn, **kwargs):
        conn.set_authorizer(authorize)
        try:
            original(conn, **kwargs)
        finally:
            conn.set_authorizer(None)
            assert not unclassified, f"Unclassified migration authorizer actions: {unclassified}"

    # SQLite calls the authorizer at prepare time. Repeated SQL must be re-prepared.
    connect = partial(sqlite3.connect, cached_statements=0)
    with patch.object(sqlite3, "connect", connect), patch.object(queue_module, "_ensure_schema", migrate):
        yield seen


def _open_queue(path):
    return SqliteQueue({"db_path": str(path)})


def _logical_state(path):
    """Schema entries, every table's rows and the queue marker; no page bytes."""
    with closing(sqlite3.connect(path)) as conn:
        schema = conn.execute("SELECT type, name, sql FROM sqlite_master ORDER BY type, name").fetchall()
        tables = [name for kind, name, _ in schema if kind == "table"]
        rows = {name: conn.execute(f'SELECT * FROM "{name}" ORDER BY 1').fetchall() for name in tables}
        marker = (
            conn.execute(f"SELECT version FROM {_MARKER_TABLE} WHERE component = 'queue'").fetchone()
            if _MARKER_TABLE in tables else None
        )
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    return {"schema": schema, "rows": rows, "marker": marker and marker[0]}


def _queue_item_columns(path):
    with closing(sqlite3.connect(path)) as conn:
        return {row[1] for row in conn.execute("PRAGMA table_info(queue_items)")}


def _schema_shape(state):
    return [
        (kind, name, " ".join(sql.split()) if sql is not None else None)
        for kind, name, sql in state["schema"]
    ]


@pytest.fixture(scope="module")
def canonical_queue_schema(tmp_path_factory):
    path = tmp_path_factory.mktemp("queue-current") / "queue.db"
    legacy_database(path, 8)
    return _schema_shape(_logical_state(path))


@lru_cache(maxsize=None)
def _injection_points(version):
    """Mutating statements of one successful upgrade, recorded in execution order."""
    with tempfile.TemporaryDirectory(prefix="rpacore-injection-") as directory:
        path = Path(directory) / "queue.db"
        legacy_database(path, version)
        with _record_migration_actions() as seen:
            _open_queue(path)
        return tuple(seen)


def _point_id(version, point):
    ordinal, action, target = point
    return f"v{version}-{ordinal:02d}-{action}-{target}"


INJECTION_POINTS = [
    pytest.param(version, point, id=_point_id(version, point))
    for version in range(7) for point in _injection_points(version)
]


def _deny(path, point):
    with _record_migration_actions(deny_ordinal=point[0]) as seen:
        with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
            _open_queue(path)
    assert seen[-1] == point


def test_migration_recorder_rejects_unclassified_pragma(tmp_path, monkeypatch):
    path = tmp_path / "queue.db"
    legacy_database(path, 4)
    original = queue_module._migrate_queue_to_v5

    def migrate(conn):
        conn.execute("PRAGMA user_version = 1")
        original(conn)

    monkeypatch.setattr(queue_module, "_migrate_queue_to_v5", migrate)
    with _record_migration_actions(), pytest.raises(AssertionError, match="Unclassified.*user_version"):
        _open_queue(path)
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 0


@pytest.mark.parametrize("version", range(7))
def test_recorded_injection_points_cover_every_object_the_schema_lacks(tmp_path, version, canonical_queue_schema):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    before = _logical_state(path)
    before_columns = _queue_item_columns(path)
    _open_queue(path)
    after = _logical_state(path)
    assert _schema_shape(after) == canonical_queue_schema
    points = _injection_points(version)
    assert points
    created = {(action, target) for _, action, target in points}
    existing_objects = {(kind, name) for kind, name, _ in before["schema"]}
    assert {
        (f"CREATE_{kind.upper()}", name)
        for kind, name, sql in after["schema"]
        if kind in {"table", "index"} and sql is not None
        and (kind, name) not in existing_objects and name != "sqlite_sequence"
    } <= created
    missing_columns = _queue_item_columns(path) - before_columns
    assert sum(p[1:] == ("ALTER_TABLE", "queue_items") for p in points) >= len(missing_columns)
    assert sum(p[1:] == ("INSERT", _MARKER_TABLE) for p in points) >= 8 - version
    if version < 3:
        assert ("UPDATE", "queue_items.status") in {p[1:] for p in points}
    assert (before["marker"], after["marker"]) == (version or None, 8)


@pytest.mark.parametrize("version,point", INJECTION_POINTS)
def test_denied_statement_rolls_back_whole_upgrade(tmp_path, version, point):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    before = _logical_state(path)
    _deny(path, point)
    assert not Path(f"{path}-journal").exists()
    assert _logical_state(path) == before


@pytest.mark.parametrize("version,point", INJECTION_POINTS)
def test_retry_after_denied_statement_matches_never_failed_upgrade(tmp_path, version, point, canonical_queue_schema):
    failed, clean = tmp_path / "failed.db", tmp_path / "clean.db"
    legacy_database(failed, version)
    shutil.copyfile(failed, clean)
    _deny(failed, point)
    _open_queue(clean)
    _open_queue(failed)
    retried = _logical_state(failed)
    assert retried == _logical_state(clean)
    assert retried["marker"] == 8
    assert _schema_shape(retried) == canonical_queue_schema


_STEP_BOUNDARIES = [(version, target) for version in range(7) for target in range(version + 1, 9)]


@pytest.mark.parametrize(
    "version,target", _STEP_BOUNDARIES, ids=[f"v{v}-before-marker-{t}" for v, t in _STEP_BOUNDARIES],
)
def test_exception_at_any_step_boundary_rolls_back_whole_upgrade(tmp_path, monkeypatch, version, target):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    before = _logical_state(path)
    original = queue_module._record_queue_schema_version

    def fail_before(conn, recorded):
        if recorded == target:
            raise RuntimeError("injected step failure")
        original(conn, recorded)

    monkeypatch.setattr(queue_module, "_record_queue_schema_version", fail_before)
    with pytest.raises(RuntimeError, match="injected step failure"):
        _open_queue(path)
    assert not Path(f"{path}-journal").exists()
    assert _logical_state(path) == before


def _point(version, action, target):
    return next(p for p in _injection_points(version) if p[1:] == (action, target))


def test_v3_poison_table_denial_leaves_no_attempt_table_or_index(tmp_path):
    path = tmp_path / "queue.db"
    legacy_database(path, 3)
    _deny(path, _point(3, "CREATE_TABLE", "queue_poison_events"))
    state = _logical_state(path)
    assert state["marker"] == 3
    names = {name for _, name, _ in state["schema"]}
    assert not {"queue_attempts", "idx_queue_attempts_item_sequence",
                "queue_poison_events", "idx_queue_poison_events_item_sequence"} & names


def test_v4_marker_denial_leaves_no_available_at_column(tmp_path):
    path = tmp_path / "queue.db"
    legacy_database(path, 4)
    _deny(path, _point(4, "INSERT", _MARKER_TABLE))
    assert _logical_state(path)["marker"] == 4
    assert "available_at" not in _queue_item_columns(path)


def test_v0_first_marker_write_denial_leaves_no_marker_table(tmp_path):
    path = tmp_path / "queue.db"
    legacy_database(path, 0)
    _deny(path, _point(0, "INSERT", _MARKER_TABLE))
    state = _logical_state(path)
    assert state["marker"] is None
    assert _MARKER_TABLE not in state["rows"]


@pytest.mark.parametrize("column", ["status", "claimed_by", "claimed_at"])
@pytest.mark.parametrize("version", [0, 1, 2])
def test_denied_lease_invalidation_keeps_statuses_claimants_and_timestamps(tmp_path, version, column):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    _deny(path, _point(version, "UPDATE", f"queue_items.{column}"))
    with closing(sqlite3.connect(path)) as conn:
        lease = conn.execute(
            "SELECT status, claimed_by, claimed_at FROM queue_items WHERE id = ?", (f"{1:032x}",),
        ).fetchone()
    assert lease == ("in_progress", "legacy-worker", STAMP.isoformat())


def test_v3_with_attempt_table_from_interrupted_v030_upgrade_finishes(tmp_path, canonical_queue_schema):
    path = tmp_path / "queue.db"
    legacy_database(path, 3)
    with closing(sqlite3.connect(path)) as conn, conn:
        _create_attempt_table(conn)
    before = _logical_state(path)

    _open_queue(path)

    after = _logical_state(path)
    assert after["marker"] == 8
    assert _schema_shape(after) == canonical_queue_schema
    assert [entry for entry in after["schema"] if entry[1] == "queue_attempts"] == [
        entry for entry in before["schema"] if entry[1] == "queue_attempts"
    ]
    assert after["rows"]["queue_attempts"] == after["rows"]["queue_poison_events"] == []
