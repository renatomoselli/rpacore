"""Purge finished queue items and their history (PRG-01, PRG-05)."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

import rpacore._purge as purge_module
import rpacore._purge_cli as purge_cli
from rpacore import QueueItem, QueueStatus, SqliteQueue, purge_queue_items
from rpacore._purge_rules import QUEUE_TABLES
from rpacore.cli import main
from rpacore.status import Status

NOW = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
NAIVE = datetime(2026, 12, 19, 12)


class _Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def now_utc(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        pass


def _queue(tmp_path, now: datetime) -> SqliteQueue:
    queue = SqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0, "max_retries": 1}
    )
    queue._clock = _Clock(now)
    return queue


def _populate(tmp_path) -> tuple[str, str, str, str]:
    """One old finished item with history, one recent finished, one pending."""
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    path = queue.db_path

    old = QueueItem(reference="old", payload={})
    queue.add(old)
    first = queue.next_item("worker")
    queue.fail(old.id, retry=True, claimed_by=first.claimed_by, claim_token=first.claim_token)
    second = queue.next_item("worker")
    queue.fail(old.id, retry=False, claimed_by=second.claimed_by, claim_token=second.claim_token)
    stamp = (NOW - timedelta(days=40)).isoformat()
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO queue_admin_events "
            "(item_id, action, reason, previous_status, new_status, created_at) "
            "VALUES (?, 'override', 'probe', 'failed', 'failed', ?)",
            (old.id, stamp),
        )
        conn.execute(
            "INSERT INTO queue_poison_events (item_id, error_type, created_at) "
            "VALUES (?, 'JSONDecodeError', ?)",
            (old.id, stamp),
        )

    queue._clock.now = NOW - timedelta(days=10)
    recent = QueueItem(reference="recent", payload={})
    queue.add(recent)
    claimed = queue.next_item("worker")
    queue.complete(recent.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token)

    queue._clock.now = NOW
    pending = QueueItem(reference="pending", payload={})
    queue.add(pending)
    return path, old.id, recent.id, pending.id


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-01"])
def test_prg_01_purges_old_finished_item_and_its_rows(tmp_path, _prg_id):
    path, old_id, recent_id, pending_id = _populate(tmp_path)

    result = purge_queue_items(
        path, finished_before=NOW - timedelta(days=30), reason="retention"
    )

    assert result.dry_run is False
    assert result.format_version == 1
    assert result.finished_before == NOW - timedelta(days=30)
    assert result.statuses == ("failed", "successful")
    expected = {
        "queue_items": 1,
        "queue_attempts": 2,
        "queue_admin_events": 1,
        "queue_poison_events": 1,
    }
    section = result.databases[0]
    assert section.component == "queue"
    assert dict(section.deleted) == expected
    assert section.purge_id == 1

    with sqlite3.connect(path) as conn:
        assert {row[0] for row in conn.execute("SELECT id FROM queue_items")} == {
            recent_id,
            pending_id,
        }
        for table in ("queue_attempts", "queue_admin_events", "queue_poison_events"):
            assert conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE item_id = ?", (old_id,)
            ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM queue_attempts WHERE item_id = ?", (recent_id,)
        ).fetchone()[0] == 1
        record = conn.execute(
            "SELECT finished_before, statuses, reason, deleted, finished_at "
            "FROM queue_purges WHERE sequence = ?",
            (section.purge_id,),
        ).fetchone()
    assert record[0] == (NOW - timedelta(days=30)).isoformat(timespec="microseconds")
    assert json.loads(record[1]) == ["failed", "successful"]
    assert record[2] == "retention"
    assert json.loads(record[3]) == expected
    assert record[4] is not None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-05"])
def test_prg_05_commit_leaves_no_orphan_or_foreign_key_violation(tmp_path, _prg_id):
    path, old_id, recent_id, pending_id = _populate(tmp_path)

    purge_queue_items(path, finished_before=NOW - timedelta(days=30), reason="retention")

    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT 1 FROM queue_items WHERE id = ?", (old_id,)
        ).fetchone() is None
        for table in ("queue_attempts", "queue_admin_events", "queue_poison_events"):
            assert conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE item_id = ?", (old_id,)
            ).fetchone()[0] == 0
        assert {row[0] for row in conn.execute("SELECT id FROM queue_items")} == {
            recent_id,
            pending_id,
        }
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        for table in ("queue_attempts", "queue_admin_events", "queue_poison_events"):
            assert conn.execute(
                f"SELECT COUNT(*) FROM {table} "
                "WHERE item_id NOT IN (SELECT id FROM queue_items)"
            ).fetchone()[0] == 0


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-01"])
def test_prg_01_cli_purges_and_writes_json(tmp_path, capsys, monkeypatch, _prg_id):
    path, _, recent_id, pending_id = _populate(tmp_path)
    monkeypatch.setattr(purge_cli, "_clock", _Clock(NOW))

    code = main(
        [
            "queue", "purge", "--older-than", "30d", "--confirm",
            "--reason", "retention", "--db", path, "--json",
        ]
    )

    assert code == 0
    output = json.loads(capsys.readouterr().out)
    assert output["schema_version"] == 3
    assert output["command"] == "queue:purge"
    assert output["dry_run"] is False
    assert output["statuses"] == ["failed", "successful"]
    assert output["databases"][0]["deleted"]["queue_items"] == 1
    assert output["databases"][0]["purge_id"] == 1
    with sqlite3.connect(path) as conn:
        assert {row[0] for row in conn.execute("SELECT id FROM queue_items")} == {
            recent_id,
            pending_id,
        }


def _stored_finished_at(path: str, item_id: str) -> str | None:
    with sqlite3.connect(path) as conn:
        return conn.execute(
            "SELECT finished_at FROM queue_items WHERE id = ?", (item_id,)
        ).fetchone()[0]


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-01"])
def test_prg_01_purge_with_nothing_eligible_reports_zero_counts(tmp_path, _prg_id):
    queue = _queue(tmp_path, NOW)
    recent = QueueItem(reference="recent", payload={})
    queue.add(recent)
    claimed = queue.next_item("worker")
    queue.complete(recent.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token)
    queue.add(QueueItem(reference="pending", payload={}))

    result = purge_queue_items(
        queue.db_path, finished_before=NOW - timedelta(days=30), reason="retention"
    )

    expected = {table: 0 for table in QUEUE_TABLES}
    section = result.databases[0]
    assert dict(section.deleted) == expected
    with sqlite3.connect(queue.db_path) as conn:
        record = conn.execute(
            "SELECT deleted, finished_at FROM queue_purges WHERE sequence = ?",
            (section.purge_id,),
        ).fetchone()
        assert json.loads(record[0]) == expected
        assert record[1] is not None
        assert conn.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM queue_attempts").fetchone()[0] == 1


FINISH_NOW = datetime(2026, 12, 19, 12, 0, 0, 123456, tzinfo=timezone.utc)
FINISH_TEXT = "2026-12-19T12:00:00.123456+00:00"


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-06"])
def test_prg_06_complete_and_terminal_fail_store_finished_at(tmp_path, _prg_id):
    queue = _queue(tmp_path, FINISH_NOW)

    completed = QueueItem(reference="completed", payload={})
    queue.add(completed)
    claimed = queue.next_item("worker")
    queue.complete(completed.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token)
    assert _stored_finished_at(queue.db_path, completed.id) == FINISH_TEXT

    failed = QueueItem(reference="failed", payload={})
    queue.add(failed)
    claimed = queue.next_item("worker")
    queue.fail(
        failed.id, retry=False, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )
    assert _stored_finished_at(queue.db_path, failed.id) == FINISH_TEXT


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-07"])
def test_prg_07_retrying_fail_clears_finished_at(tmp_path, _prg_id):
    queue = _queue(tmp_path, FINISH_NOW)
    item = QueueItem(reference="retry", payload={})
    queue.add(item)

    claimed = queue.next_item("worker")
    queue.fail(
        item.id, retry=True, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )

    assert queue.get_item(item.id).status.value == "pending"
    assert _stored_finished_at(queue.db_path, item.id) is None


def test_queue_purge_prints_human_summary(tmp_path, capsys, monkeypatch):
    path, _, _, _ = _populate(tmp_path)
    monkeypatch.setattr(purge_cli, "_clock", _Clock(NOW))

    code = main(
        [
            "queue", "purge", "--older-than", "30d", "--confirm",
            "--reason", "retention", "--db", path,
        ]
    )

    assert code == 0
    output = capsys.readouterr().out
    assert (NOW - timedelta(days=30)).isoformat(timespec="microseconds") in output
    assert "successful" in output and "failed" in output
    assert "referenced=0 unverified=0 unfinished=0" in output
    for table, count in {
        "queue_items": 1,
        "queue_attempts": 2,
        "queue_admin_events": 1,
        "queue_poison_events": 1,
    }.items():
        assert f"{table}={count}" in output


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1h", timedelta(hours=1)),
        ("24h", timedelta(hours=24)),
        ("36500d", timedelta(days=36500)),
        ("876000h", timedelta(hours=876000)),
    ],
    ids=["1h", "24h", "days-max", "hours-max"],
)
def test_parse_older_than_accepts_valid_durations(text, expected):
    assert purge_cli._parse_older_than(text) == expected


@pytest.mark.parametrize(
    "text",
    ["", "0d", "30", "1w", "d", "-1d", "1D", "36501d", "876001h"],
)
def test_parse_older_than_rejects_invalid_durations(text):
    with pytest.raises(ValueError):
        purge_cli._parse_older_than(text)


@pytest.mark.parametrize(
    "argv",
    [
        ["--older-than", "30", "--confirm", "--reason", "retention"],
        ["--older-than", "0d", "--confirm", "--reason", "retention"],
        ["--older-than", "36501d", "--confirm", "--reason", "retention"],
        ["--older-than", "876001h", "--confirm", "--reason", "retention"],
        ["--older-than", "30d", "--reason", "retention"],
        ["--older-than", "30d", "--confirm", "--reason", "   "],
    ],
    ids=[
        "PRG-33-invalid-text",
        "PRG-33-zero-days",
        "PRG-33-days-bound",
        "PRG-33-hours-bound",
        "PRG-33-missing-confirm",
        "PRG-33-blank-reason",
    ],
)
def test_prg_33_queue_purge_argument_refusals(tmp_path, capsys, monkeypatch, argv):
    def selection_must_not_run(*args, **kwargs):
        pytest.fail("storage selection ran before argument validation")

    monkeypatch.setattr(purge_cli, "_select_queue_storage", selection_must_not_run)

    code = main(["queue", "purge", *argv])

    assert code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.strip()


def test_queue_purge_storage_selection_failure_exits_1(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(purge_cli, "_select_queue_storage", lambda *args, **kwargs: None)

    code = main(["queue", "purge", "--older-than", "1d", "--confirm", "--reason", "retention"])

    assert code == 1
    assert capsys.readouterr().out == ""


def test_queue_purge_failure_is_bounded_and_hides_exception_text(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(
        purge_cli, "_select_queue_storage", lambda *args, **kwargs: str(tmp_path / "queue.db")
    )

    def failing_purge(*args, **kwargs):
        raise RuntimeError("secret marker payload")

    monkeypatch.setattr(purge_cli, "purge_queue_items", failing_purge)

    code = main(
        [
            "queue", "purge", "--older-than", "1d", "--confirm",
            "--reason", "top-secret-reason",
        ]
    )

    assert code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "RuntimeError" in captured.err
    assert "secret marker payload" not in captured.err
    assert "top-secret-reason" not in captured.err
    assert len(captured.err) < 400


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-34"])
def test_prg_34_missing_database_raises_and_creates_nothing(tmp_path, _prg_id):
    path = tmp_path / "absent.db"

    with pytest.raises(FileNotFoundError):
        purge_queue_items(str(path), finished_before=NOW, reason="retention")

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-34"])
def test_prg_34_cli_missing_database_exits_1(tmp_path, capsys, _prg_id):
    path = tmp_path / "absent.db"

    code = main(
        [
            "queue", "purge", "--older-than", "1d", "--confirm",
            "--reason", "retention", "--db", str(path),
        ]
    )

    assert code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert not path.exists()
    assert "database file does not exist" in captured.err


def _fail_if_connected(*args, **kwargs):
    pytest.fail("storage was opened before argument validation")


def _child_counts(conn: sqlite3.Connection, item_id: str) -> dict[str, int]:
    tables = ("queue_attempts", "queue_admin_events", "queue_poison_events")
    return {
        table: conn.execute(
            f"SELECT COUNT(*) FROM {table} WHERE item_id = ?", (item_id,)
        ).fetchone()[0]
        for table in tables
    }


def _seed_created_early_finished_late(queue: SqliteQueue, cutoff: datetime) -> str:
    """Add a finished item created before the cutoff but finished after it."""
    queue._clock.now = cutoff - timedelta(days=10)
    late = QueueItem(reference="late-finish", payload={})
    queue.add(late)
    queue._clock.now = cutoff + timedelta(days=1)
    queue.force_complete(late.id, reason="late finish")
    queue._clock.now = cutoff
    return late.id


@pytest.mark.parametrize("case", ["finish-at-cutoff", "pending", "in-progress"])
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-02"])
def test_prg_02_keeps_unfinished_items_and_items_finished_at_cutoff(
    tmp_path, case, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, cutoff)
    item = QueueItem(reference=case, payload={})
    older_id = None

    if case == "finish-at-cutoff":
        # One microsecond earlier is eligible; exactly at the cutoff is not.
        queue._clock.now = cutoff - timedelta(microseconds=1)
        older = QueueItem(reference="older", payload={})
        queue.add(older)
        claimed = queue.next_item("worker")
        queue.complete(older.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token)
        older_id = older.id
        queue._clock.now = cutoff
        queue.add(item)
        claimed = queue.next_item("worker")
        queue.complete(item.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token)
    elif case == "pending":
        queue._clock.now = cutoff - timedelta(days=1)
        queue.add(item)
        queue._clock.now = cutoff
    else:
        queue._clock.now = cutoff - timedelta(days=1)
        queue.add(item)
        assert queue.next_item("worker") is not None
        queue._clock.now = cutoff

    late_id = _seed_created_early_finished_late(queue, cutoff)

    with sqlite3.connect(queue.db_path) as conn:
        attempts_before = conn.execute(
            "SELECT COUNT(*) FROM queue_attempts WHERE item_id = ?", (item.id,)
        ).fetchone()[0]
        late_children_before = _child_counts(conn, late_id)

    purge_queue_items(queue.db_path, finished_before=cutoff, reason="retention")

    with sqlite3.connect(queue.db_path) as conn:
        ids = {row[0] for row in conn.execute("SELECT id FROM queue_items")}
        attempts_after = conn.execute(
            "SELECT COUNT(*) FROM queue_attempts WHERE item_id = ?", (item.id,)
        ).fetchone()[0]
        late_children_after = _child_counts(conn, late_id)
    assert item.id in ids
    assert attempts_after == attempts_before
    assert late_id in ids
    assert late_children_after == late_children_before
    if older_id is not None:
        assert older_id not in ids


def _seed_finished_pair(queue: SqliteQueue) -> tuple[str, str]:
    """Add one successful and one failed item, both finished at the queue clock."""
    successful = QueueItem(reference="successful", payload={})
    queue.add(successful)
    claimed = queue.next_item("worker")
    queue.complete(
        successful.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )

    failed = QueueItem(reference="failed", payload={})
    queue.add(failed)
    claimed = queue.next_item("worker")
    queue.fail(
        failed.id, retry=False, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )
    return successful.id, failed.id


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-03"])
def test_prg_03_statuses_narrow_the_purge(tmp_path, _prg_id):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    successful_id, _ = _seed_finished_pair(queue)

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        statuses=[QueueStatus.FAILED],
        reason="retention",
    )

    assert result.statuses == ("failed",)
    with sqlite3.connect(queue.db_path) as conn:
        ids = {row[0] for row in conn.execute("SELECT id FROM queue_items")}
        record_statuses = json.loads(
            conn.execute("SELECT statuses FROM queue_purges").fetchone()[0]
        )
    assert ids == {successful_id}
    assert record_statuses == ["failed"]


@pytest.mark.parametrize(
    "statuses",
    [["failed"], [Status.FAILED]],
    ids=["plain-string", "transaction-status"],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-03"])
def test_prg_03_status_selection_accepts_string_and_transaction_enum(
    tmp_path, statuses, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    successful_id, failed_id = _seed_finished_pair(queue)

    result = purge_queue_items(
        queue.db_path, finished_before=cutoff, statuses=statuses, reason="retention"
    )

    assert result.statuses == ("failed",)
    with sqlite3.connect(queue.db_path) as conn:
        ids = {row[0] for row in conn.execute("SELECT id FROM queue_items")}
    assert ids == {successful_id}
    assert failed_id not in ids


@pytest.mark.parametrize(
    "statuses",
    [(), ("pending",), (QueueStatus.IN_PROGRESS,), ("skipped",), (None,), (3,)],
    ids=["empty", "pending", "in-progress", "skipped", "none", "int"],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-03"])
def test_prg_03_status_refusals_open_no_storage(
    tmp_path, monkeypatch, statuses, _prg_id
):
    monkeypatch.setattr(purge_module, "connect_sqlite", _fail_if_connected)

    with pytest.raises(ValueError):
        purge_queue_items(
            str(tmp_path / "queue.db"),
            finished_before=NOW,
            statuses=statuses,
            reason="retention",
        )
    assert not (tmp_path / "queue.db").exists()


@pytest.mark.parametrize(
    ("overrides", "error"),
    [
        ({"finished_before": "2026-12-19"}, TypeError),
        ({"finished_before": NAIVE}, ValueError),
        ({"reason": None}, ValueError),
        ({"reason": "   "}, ValueError),
        ({"operator": "  "}, ValueError),
    ],
    ids=[
        "cutoff-not-datetime",
        "cutoff-naive",
        "reason-missing",
        "reason-blank",
        "operator-blank",
    ],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-04"])
def test_prg_04_argument_refusals_open_no_storage(
    tmp_path, monkeypatch, overrides, error, _prg_id
):
    monkeypatch.setattr(purge_module, "connect_sqlite", _fail_if_connected)
    arguments = {"finished_before": NOW, "reason": "retention", **overrides}

    with pytest.raises(error):
        purge_queue_items(str(tmp_path / "queue.db"), **arguments)
    assert not (tmp_path / "queue.db").exists()
