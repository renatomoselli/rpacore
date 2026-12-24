"""Purge finished queue items and their history (PRG-01, PRG-05)."""

from __future__ import annotations

import json
import sqlite3
import statistics
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import rpacore._purge as purge_module
import rpacore._purge_cli as purge_cli
from rpacore import QueueItem, QueueStatus, SqliteQueue, purge_queue_items
from rpacore._purge_rules import QUEUE_TABLES, TRANSACTION_TABLES
from rpacore._queue_retry import finished_at_text, utc_text
from rpacore._sqlite import connect_sqlite
from rpacore._sqlite_retry import is_transient_sqlite_lock
from rpacore.cli import main
from rpacore.exceptions import BusinessException
from rpacore.persistence import save_transaction
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import Artifact, HistoryEvent, Transaction
from tests.purge_helpers import (
    HOLD_PAUSE_CASES,
    OPERATOR_CASES,
    OPERATOR_IDS,
    RecordingClock,
    RecordTarget,
    assert_interrupted_then_rerun,
    file_free_bytes,
    freeze_lock_timer,
    operator_arguments,
    read_purge_records,
    record_writes_and_pauses,
)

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


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-04"])
def test_prg_04_dry_run_validates_operator_before_storage(
    tmp_path, monkeypatch, _prg_id
):
    monkeypatch.setattr(purge_module, "connect_sqlite", _fail_if_connected)

    with pytest.raises(ValueError):
        purge_queue_items(
            str(tmp_path / "queue.db"),
            finished_before=NOW,
            dry_run=True,
            operator="  ",
        )
    assert not (tmp_path / "queue.db").exists()


def _finished_item(queue: SqliteQueue, reference: str) -> str:
    item = QueueItem(reference=reference, payload={})
    queue.add(item)
    claimed = queue.next_item("worker")
    queue.complete(
        item.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )
    return item.id


def _bind_item(queue: SqliteQueue, item_id: str, transaction_id: str) -> None:
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute(
            "UPDATE queue_items SET transaction_id = ? WHERE id = ?",
            (transaction_id, item_id),
        )


def _rich_transaction(transaction_id: str, status: Status) -> Transaction:
    stamp = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    first = Step("validate", 1)
    first.status = Status.SUCCESSFUL
    second = Step("charge", 2)
    second.status = status
    if status is Status.FAILED:
        second.exceptions = [
            BusinessException(
                "card declined",
                action="charge",
                retry_number=1,
                occurred_at=stamp,
                screenshot_path="screenshot.png",
            )
        ]
    transaction = Transaction(
        id=transaction_id,
        reference=f"ref-{transaction_id}",
        status=status,
        created_at=stamp,
        started_at=stamp,
        finished_at=stamp,
        state={"phase": "done"},
        metadata={"run_id": transaction_id, "count": 2},
        artifacts=[
            Artifact(
                id=f"art-{transaction_id}",
                name="receipt",
                path="artifact.bin",
                kind="document",
                created_at=stamp,
                metadata={"pages": 1},
            )
        ],
        steps=[first, second],
        definition_identity="tests.purge/v1",
    )
    transaction.append_history(
        HistoryEvent.TRANSACTION_STARTED, status=Status.IN_PROGRESS, timestamp=stamp
    )
    transaction.append_history(
        HistoryEvent.STEP_SUCCEEDED, status=Status.SUCCESSFUL, step=first, timestamp=stamp
    )
    if status is Status.FAILED:
        transaction.append_history(
            HistoryEvent.STEP_FAILED, status=Status.FAILED, step=second, timestamp=stamp
        )
    else:
        transaction.append_history(
            HistoryEvent.STEP_SUCCEEDED,
            status=Status.SUCCESSFUL,
            step=second,
            timestamp=stamp,
        )
    transaction.append_history(
        HistoryEvent.TRANSACTION_COMPLETED, status=status, timestamp=stamp
    )
    return transaction


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-11"])
def test_prg_11_bound_finished_transactions_go_with_their_items(tmp_path, _prg_id):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    successful_item = _finished_item(queue, "successful")
    failed_item = _finished_item(queue, "failed")
    save_transaction(_rich_transaction("tx-ok", Status.SUCCESSFUL), transaction_path)
    save_transaction(_rich_transaction("tx-failed", Status.FAILED), transaction_path)
    _bind_item(queue, successful_item, "tx-ok")
    _bind_item(queue, failed_item, "tx-failed")

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=transaction_path,
        reason="retention",
    )

    sections = {section.component: section for section in result.databases}
    assert sections["queue"].deleted["queue_items"] == 2
    expected = {
        "transactions": 2,
        "steps": 4,
        "exceptions": 1,
        "transaction_history": 8,
        "transaction_metadata": 4,
        "transaction_artifacts": 2,
    }
    assert dict(sections["transactions"].deleted) == expected
    assert result.kept_unfinished == 0
    assert result.kept_referenced == 0
    with sqlite3.connect(transaction_path) as conn:
        for table in TRANSACTION_TABLES:
            assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        record = conn.execute(
            "SELECT deleted, finished_at FROM transaction_purges WHERE sequence = ?",
            (sections["transactions"].purge_id,),
        ).fetchone()
    assert json.loads(record[0]) == expected
    assert record[1] is not None


@pytest.mark.parametrize(
    "status",
    [
        pytest.param(Status.PENDING, id="pending"),
        pytest.param(Status.IN_PROGRESS, id="in-progress"),
        pytest.param(Status.SKIPPED, id="skipped"),
    ],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-12"])
def test_prg_12_unfinished_bound_transaction_is_kept(tmp_path, status, _prg_id):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    item_id = _finished_item(queue, "running")
    stamp = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    save_transaction(
        Transaction(
            id="tx-running",
            reference="running",
            status=status,
            created_at=stamp,
            started_at=stamp,
        ),
        transaction_path,
    )
    _bind_item(queue, item_id, "tx-running")

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=transaction_path,
        reason="retention",
    )

    assert result.kept_unfinished == 1
    assert result.kept_referenced == 0
    assert result.kept_unverified == 0
    section = {s.component: s for s in result.databases}["transactions"]
    zero_map = {table: 0 for table in TRANSACTION_TABLES}
    assert dict(section.deleted) == zero_map
    with sqlite3.connect(queue.db_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM queue_items WHERE id = ?", (item_id,)
        ).fetchone() is None
    with sqlite3.connect(transaction_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM transactions WHERE id = 'tx-running'"
        ).fetchone() is not None
        record = conn.execute(
            "SELECT deleted FROM transaction_purges WHERE sequence = ?",
            (section.purge_id,),
        ).fetchone()
    assert json.loads(record[0]) == zero_map


@pytest.mark.parametrize("column", ["queue_item_id", "transaction_id"])
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-11"])
def test_prg_11_transaction_referenced_by_another_item_is_kept(
    tmp_path, column, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    item_id = _finished_item(queue, "bound")
    keeper = QueueItem(reference="keeper", payload={})
    queue.add(keeper)
    save_transaction(_rich_transaction("tx-shared", Status.SUCCESSFUL), transaction_path)
    _bind_item(queue, item_id, "tx-shared")
    if column == "queue_item_id":
        with sqlite3.connect(transaction_path) as conn:
            conn.execute(
                "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx-shared'",
                (keeper.id,),
            )
    else:
        with sqlite3.connect(queue.db_path) as conn:
            conn.execute(
                "UPDATE queue_items SET transaction_id = 'tx-shared' WHERE id = ?",
                (keeper.id,),
            )

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=transaction_path,
        reason="retention",
    )

    assert result.kept_referenced == 1
    assert result.kept_unfinished == 0
    with sqlite3.connect(transaction_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM transactions WHERE id = 'tx-shared'"
        ).fetchone() is not None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-11"])
def test_prg_11_bound_transaction_row_absent_counts_nothing(tmp_path, _prg_id):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    item_id = _finished_item(queue, "bound")
    save_transaction(_rich_transaction("tx-other", Status.SUCCESSFUL), transaction_path)
    _bind_item(queue, item_id, "tx-missing")

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=transaction_path,
        reason="retention",
    )

    assert result.kept_unfinished == 0
    assert result.kept_referenced == 0
    section = {s.component: s for s in result.databases}["transactions"]
    assert dict(section.deleted) == {table: 0 for table in TRANSACTION_TABLES}
    with sqlite3.connect(queue.db_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM queue_items WHERE id = ?", (item_id,)
        ).fetchone() is None
    with sqlite3.connect(transaction_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM transactions WHERE id = 'tx-other'"
        ).fetchone() is not None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-13"])
def test_prg_13_bound_item_without_transaction_file_counts_unverified(
    tmp_path, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = tmp_path / "transactions.db"
    item_id = _finished_item(queue, "bound")
    save_transaction(_rich_transaction("tx-kept", Status.SUCCESSFUL), str(transaction_path))
    _bind_item(queue, item_id, "tx-kept")
    before = transaction_path.read_bytes()

    result = purge_queue_items(
        queue.db_path, finished_before=cutoff, reason="retention"
    )

    assert result.kept_unverified == 1
    assert [section.component for section in result.databases] == ["queue"]
    assert transaction_path.read_bytes() == before
    with sqlite3.connect(queue.db_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM queue_items WHERE id = ?", (item_id,)
        ).fetchone() is None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-11"])
def test_prg_11_same_file_purges_item_and_transaction(tmp_path, _prg_id):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    item_id = _finished_item(queue, "bound")
    save_transaction(_rich_transaction("tx-same", Status.SUCCESSFUL), queue.db_path)
    _bind_item(queue, item_id, "tx-same")

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=queue.db_path,
        reason="retention",
    )

    sections = {section.component: section for section in result.databases}
    assert sections["queue"].purge_id == 1
    assert sections["transactions"].purge_id == 1
    with sqlite3.connect(queue.db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM queue_purges").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM transaction_purges").fetchone()[0] == 1
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-39"])
def test_prg_39_purge_touches_no_file_outside_the_databases(tmp_path, _prg_id):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    item_id = _finished_item(queue, "bound")
    save_transaction(_rich_transaction("tx-files", Status.FAILED), transaction_path)
    _bind_item(queue, item_id, "tx-files")
    artifact = tmp_path / "artifact.bin"
    screenshot = tmp_path / "screenshot.png"
    artifact.write_bytes(b"artifact bytes")
    screenshot.write_bytes(b"screenshot bytes")
    before = sorted(path.name for path in Path(tmp_path).iterdir())

    purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=transaction_path,
        reason="retention",
    )

    after = sorted(path.name for path in Path(tmp_path).iterdir())
    assert after == before
    assert artifact.read_bytes() == b"artifact bytes"
    assert screenshot.read_bytes() == b"screenshot bytes"


def _seed_finished_items(
    queue: SqliteQueue, count: int, *, first_finished: datetime
) -> list[str]:
    """Insert ``count`` failed items, oldest first, each finished one second apart."""
    items = [QueueItem(reference=f"bulk-{index}", payload={}) for index in range(count)]
    queue.add_many(items)
    with sqlite3.connect(queue.db_path) as conn:
        conn.executemany(
            "UPDATE queue_items SET status = 'failed', finished_at = ? WHERE id = ?",
            [
                (finished_at_text(first_finished + timedelta(seconds=index)), item.id)
                for index, item in enumerate(items)
            ],
        )
    return [item.id for item in items]


@pytest.mark.parametrize(
    ("held", "pause"),
    HOLD_PAUSE_CASES,
    ids=[
        "LOCK-01-queue-held-10ms",
        "LOCK-01-queue-held-400ms",
        "LOCK-01-queue-held-5s",
    ],
)
def test_lock_01_queue_pause_follows_every_write_but_the_last(
    tmp_path, monkeypatch, held, pause
):
    queue = _queue(tmp_path, NOW)
    _seed_finished_items(
        queue,
        purge_module._BATCH_SIZE + 1,
        first_finished=NOW - timedelta(days=100),
    )
    events = record_writes_and_pauses(monkeypatch, now=NOW, held=held)

    purge_queue_items(
        queue.db_path, finished_before=NOW - timedelta(days=30), reason="retention"
    )

    # The start record, two batches and the finish record.
    assert events == ["write", pause, "write", pause, "write", pause, "write"]


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-28"])
def test_prg_28_full_batches_pause_between_them(tmp_path, monkeypatch, _prg_id):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW)
    batch_size = purge_module._BATCH_SIZE
    _seed_finished_items(
        queue, 2 * batch_size + 1, first_finished=NOW - timedelta(days=100)
    )
    clock = RecordingClock(NOW)
    monkeypatch.setattr(purge_module, "_clock", clock)
    freeze_lock_timer(monkeypatch)
    batch_sizes: list[int] = []
    original_delete = purge_module.delete_queue_rows

    def recording_delete(conn, qs, item_ids, *, count_only):
        ids = tuple(item_ids)
        batch_sizes.append(len(ids))
        return original_delete(conn, qs, ids, count_only=count_only)

    monkeypatch.setattr(purge_module, "delete_queue_rows", recording_delete)

    result = purge_queue_items(queue.db_path, finished_before=cutoff, reason="retention")

    assert result.databases[0].deleted["queue_items"] == 2 * batch_size + 1
    assert batch_sizes == [batch_size, batch_size, 1]
    # One pause after the start record and one after each batch.
    assert clock.sleeps == [purge_module._PAUSE_MIN_SECONDS] * 4


def _seed_bound_transactions(
    queue: SqliteQueue, transaction_path: str, item_ids: list[str]
) -> None:
    """Give every item a bound, finished transaction with no child rows."""
    stamp = NOW - timedelta(days=100)
    text = utc_text(stamp)
    save_transaction(
        Transaction(
            id="tx-seed",
            reference="seed",
            status=Status.SUCCESSFUL,
            created_at=stamp,
            finished_at=stamp,
        ),
        transaction_path,
    )
    with sqlite3.connect(transaction_path) as conn:
        conn.executemany(
            "INSERT INTO transactions "
            "(id, reference, status, retry_count, created_at, created_at_utc, finished_at) "
            "VALUES (?, 'bulk', 'successful', 0, ?, ?, ?)",
            [(f"tx-{index}", text, text, text) for index in range(len(item_ids))],
        )
    with sqlite3.connect(queue.db_path) as conn:
        conn.executemany(
            "UPDATE queue_items SET transaction_id = ? WHERE id = ?",
            [(f"tx-{index}", item_id) for index, item_id in enumerate(item_ids)],
        )


# The busy timeout connect_sqlite sets: how long one write waits for the lock.
_BUSY_TIMEOUT_SECONDS = 1.0
# When something started and ended, read from time.perf_counter.
_Span = tuple[float, float]


def _missed_pauses(lockouts: list[_Span], holds: list[_Span]) -> list[_Span]:
    """Return the lockouts that no single write transaction explains.

    A disk can stall one commit for longer than a writer waits, and no pause
    helps then: that one hold covers a full busy timeout of the wait. Every
    other lockout means the writer missed the pauses.
    """
    return [
        (start, end)
        for start, end in lockouts
        if not any(
            min(end, released) - max(start, held) >= _BUSY_TIMEOUT_SECONDS
            for held, released in holds
        )
    ]


@pytest.mark.parametrize(
    ("holds", "missed"),
    [
        ([(0.0, 0.7), (0.8, 1.5)], True),
        ([(0.0, 2.0)], False),
        ([(0.0, 0.7), (0.8, 1.2), (1.25, 3.0)], True),
        ([(5.0, 8.0)], True),
        ([], True),
    ],
    ids=[
        "LOCK-02-several-short-holds",
        "LOCK-02-one-stalled-write",
        "LOCK-02-stall-only-touches-the-wait",
        "LOCK-02-stall-at-another-time",
        "LOCK-02-no-hold",
    ],
)
def test_lock_02_only_a_stall_covering_the_timeout_excuses_a_lockout(holds, missed):
    lockout = (0.2, 1.3)

    assert _missed_pauses([lockout], holds) == ([lockout] if missed else [])


def _start_concurrent_writer(queue_path: str, transaction_path: str):
    """Write to both databases every 10 ms until stopped; record every outcome.

    A write that times out on the lock is recorded as the span it waited, and
    the writer goes on with the next one.
    """
    for path in (queue_path, transaction_path):
        with sqlite3.connect(path) as conn:
            conn.execute(
                "CREATE TABLE writer_probe ("
                "sequence INTEGER PRIMARY KEY AUTOINCREMENT, written_at TEXT NOT NULL)"
            )
    stop = threading.Event()
    started = threading.Event()
    errors: list[str] = []
    lockouts: list[_Span] = []
    writes = {"queue": 0, "transactions": 0}

    def write(name: str, connection: sqlite3.Connection) -> None:
        waiting_since = time.perf_counter()
        try:
            with connection:
                connection.execute(
                    "INSERT INTO writer_probe (written_at) VALUES (?)",
                    (utc_text(datetime.now(timezone.utc)),),
                )
        except sqlite3.OperationalError as error:
            if not is_transient_sqlite_lock(error):
                raise
            lockouts.append((waiting_since, time.perf_counter()))
        else:
            writes[name] += 1

    def run() -> None:
        connections = {
            "queue": connect_sqlite(queue_path, field="queue.db_path"),
            "transactions": connect_sqlite(
                transaction_path, field="transaction_db_path"
            ),
        }
        try:
            for connection in connections.values():
                timeout_ms = connection.execute("PRAGMA busy_timeout").fetchone()[0]
                assert timeout_ms == _BUSY_TIMEOUT_SECONDS * 1000
            while not stop.is_set():
                for name, connection in connections.items():
                    write(name, connection)
                started.set()
                time.sleep(0.01)
        except BaseException as error:
            errors.append(f"{type(error).__name__}: {error}")
        finally:
            for connection in connections.values():
                connection.close()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert started.wait(10)
    return stop, thread, errors, lockouts, writes


def _record_write_holds(monkeypatch) -> list[_Span]:
    """Record when each write transaction held the lock."""
    holds: list[_Span] = []
    original = purge_module._write_transaction

    @contextmanager
    def recording(conn):
        started: float | None = None
        try:
            with original(conn):
                # After BEGIN IMMEDIATE, as the purge measures: waiting for the
                # lock is not time this transaction held it.
                started = time.perf_counter()
                yield
        finally:
            if started is not None:
                holds.append((started, time.perf_counter()))

    monkeypatch.setattr(purge_module, "_write_transaction", recording)
    return holds


@pytest.mark.serial
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-29"])
def test_prg_29_concurrent_writer_never_misses_the_pauses(
    tmp_path, monkeypatch, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW)
    transaction_path = str(tmp_path / "transactions.db")
    item_ids = _seed_finished_items(
        queue, 5000, first_finished=NOW - timedelta(days=100)
    )
    _seed_bound_transactions(queue, transaction_path, item_ids)
    holds = _record_write_holds(monkeypatch)

    stop, thread, errors, lockouts, writes = _start_concurrent_writer(
        queue.db_path, transaction_path
    )
    writes_before_purge = dict(writes)
    try:
        result = purge_queue_items(
            queue.db_path,
            finished_before=cutoff,
            transaction_db_path=transaction_path,
            reason="retention",
        )
    finally:
        stop.set()
        thread.join(timeout=30)

    assert not thread.is_alive()
    assert errors == []
    held = [end - start for start, end in holds]
    assert _missed_pauses(lockouts, holds) == [], (
        f"longest write lock hold was {max(held):.3f}s"
    )
    # A stall is rare. If the usual batch held the lock this long, the purge
    # itself would be too slow, and stalls must not hide that.
    assert statistics.median(held) < _BUSY_TIMEOUT_SECONDS / 2
    # A crashed writer would stop writing while the purge still ran.
    assert writes["queue"] > writes_before_purge["queue"]
    assert writes["transactions"] > writes_before_purge["transactions"]
    sections = {section.component: section for section in result.databases}
    assert sections["queue"].deleted["queue_items"] == 5000
    assert sections["transactions"].deleted["transactions"] == 5000


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-30"])
def test_prg_30_changes_between_batches_are_respected(
    tmp_path, monkeypatch, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW)
    transaction_path = str(tmp_path / "transactions.db")
    item_ids = _seed_finished_items(
        queue, 1100, first_finished=NOW - timedelta(days=100)
    )
    save_transaction(_rich_transaction("tx-ref", Status.SUCCESSFUL), transaction_path)
    save_transaction(
        _rich_transaction("tx-unfinished", Status.SUCCESSFUL), transaction_path
    )
    _bind_item(queue, item_ids[502], "tx-ref")
    _bind_item(queue, item_ids[503], "tx-unfinished")
    requeued_id = item_ids[500]
    forced_id = item_ids[501]
    keeper = QueueItem(reference="keeper", payload={}, transaction_id="tx-ref")

    def between_batches(clock: RecordingClock) -> None:
        # The first pause follows the start record, the second the first batch.
        if len(clock.sleeps) != 2:
            return
        queue.requeue(requeued_id, reason="between batches")
        queue.force_fail(forced_id, reason="between batches", retry=True)
        queue.add(keeper)
        with sqlite3.connect(transaction_path) as conn:
            conn.execute(
                "UPDATE transactions SET status = 'in_progress' "
                "WHERE id = 'tx-unfinished'"
            )

    clock = RecordingClock(NOW, on_sleep=between_batches)
    monkeypatch.setattr(purge_module, "_clock", clock)
    freeze_lock_timer(monkeypatch)

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=transaction_path,
        reason="retention",
    )

    assert clock.sleeps
    assert set(clock.sleeps) == {purge_module._PAUSE_MIN_SECONDS}
    assert result.kept_referenced == 1
    assert result.kept_unfinished == 1
    with sqlite3.connect(queue.db_path) as conn:
        remaining = {row[0] for row in conn.execute("SELECT id FROM queue_items")}
    assert requeued_id in remaining
    assert forced_id in remaining
    assert keeper.id in remaining
    assert item_ids[502] not in remaining
    assert item_ids[503] not in remaining
    with sqlite3.connect(transaction_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM transactions WHERE id = 'tx-ref'"
        ).fetchone() is not None
        assert conn.execute(
            "SELECT 1 FROM transactions WHERE id = 'tx-unfinished'"
        ).fetchone() is not None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-24"])
def test_prg_24_real_run_records_and_finishes_each_database(
    tmp_path, monkeypatch, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    item_id = _finished_item(queue, "bound")
    save_transaction(_rich_transaction("tx-record", Status.SUCCESSFUL), transaction_path)
    _bind_item(queue, item_id, "tx-record")
    monkeypatch.setattr(purge_module, "_clock", _Clock(NOW))

    with sqlite3.connect(queue.db_path) as conn:
        queue_rows_before = {
            table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in QUEUE_TABLES
        }
    with sqlite3.connect(transaction_path) as conn:
        transaction_rows_before = {
            table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in TRANSACTION_TABLES
        }
    rows_before = {
        "queue": queue_rows_before,
        "transactions": transaction_rows_before,
    }

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=transaction_path,
        reason="retention",
        operator="alice",
    )

    sections = {section.component: section for section in result.databases}
    for component, db_path, table in (
        ("queue", queue.db_path, "queue_purges"),
        ("transactions", transaction_path, "transaction_purges"),
    ):
        record = read_purge_records(db_path, table)[0]
        assert record["sequence"] == sections[component].purge_id
        assert record["started_at"] == utc_text(NOW)
        assert record["finished_at"] == utc_text(NOW)
        assert record["finished_before"] == finished_at_text(cutoff)
        assert record["statuses"] == ["failed", "successful"]
        assert record["operator"] == "alice"
        assert record["reason"] == "retention"
        assert record["deleted"] == dict(sections[component].deleted)
        assert record["deleted"] == rows_before[component]
    for db_path, tables in (
        (queue.db_path, QUEUE_TABLES),
        (transaction_path, TRANSACTION_TABLES),
    ):
        with sqlite3.connect(db_path) as conn:
            assert {
                table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in tables
            } == {table: 0 for table in tables}


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-24"])
def test_prg_24_record_is_committed_before_the_first_batch(
    tmp_path, monkeypatch, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW)
    _seed_finished_items(queue, 1, first_finished=NOW - timedelta(days=100))

    def stop_in_first_batch() -> None:
        raise RuntimeError("stop")

    monkeypatch.setattr(purge_module, "_after_batch_deletes", stop_in_first_batch)

    with pytest.raises(RuntimeError):
        purge_queue_items(queue.db_path, finished_before=cutoff, reason="retention")

    with sqlite3.connect(queue.db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0] == 1
    record = read_purge_records(queue.db_path, "queue_purges")[0]
    assert record["finished_at"] is None
    assert record["deleted"] == {table: 0 for table in QUEUE_TABLES}


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-24"])
def test_prg_24_count_update_failure_rolls_back_that_batch(
    tmp_path, monkeypatch, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW)
    batch = purge_module._BATCH_SIZE
    _seed_finished_items(queue, 3 * batch, first_finished=NOW - timedelta(days=100))
    original_update = purge_module._update_purge_record
    updates: list[int] = []

    def fail_on_second_update(conn, table, purge_id, deleted):
        updates.append(len(updates) + 1)
        if len(updates) == 2:
            raise RuntimeError("count update failed")
        original_update(conn, table, purge_id, deleted)

    monkeypatch.setattr(purge_module, "_update_purge_record", fail_on_second_update)

    with pytest.raises(RuntimeError):
        purge_queue_items(queue.db_path, finished_before=cutoff, reason="retention")

    with sqlite3.connect(queue.db_path) as conn:
        remaining = conn.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0]
    record = read_purge_records(queue.db_path, "queue_purges")[0]
    assert remaining == 2 * batch
    assert record["deleted"]["queue_items"] == batch
    assert record["finished_at"] is None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-25"])
def test_prg_25_interrupted_run_keeps_committed_counts_and_rerun_finishes(
    tmp_path, monkeypatch, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW)
    batch = purge_module._BATCH_SIZE
    _seed_finished_items(queue, 3 * batch, first_finished=NOW - timedelta(days=100))

    def remaining() -> int:
        with sqlite3.connect(queue.db_path) as conn:
            return conn.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0]

    result = assert_interrupted_then_rerun(
        purge_queue_items,
        monkeypatch=monkeypatch,
        arguments={
            "db_path": queue.db_path,
            "finished_before": cutoff,
            "reason": "retention",
        },
        batch=batch,
        targets=[
            RecordTarget(
                "queue", queue.db_path, "queue_purges", "queue_items", remaining
            )
        ],
    )

    assert result.databases[0].deleted["queue_items"] == batch


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-25"])
def test_prg_25_two_file_interruption_keeps_both_records_truthful(
    tmp_path, monkeypatch, _prg_id
):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW)
    transaction_path = str(tmp_path / "transactions.db")
    batch = 2
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", batch)
    item_ids = _seed_finished_items(
        queue, 3 * batch, first_finished=NOW - timedelta(days=100)
    )
    _seed_bound_transactions(queue, transaction_path, item_ids)
    monkeypatch.setattr(purge_module, "_clock", RecordingClock(NOW))

    def remaining_queue() -> int:
        with sqlite3.connect(queue.db_path) as conn:
            return conn.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0]

    def remaining_transactions() -> int:
        with sqlite3.connect(transaction_path) as conn:
            return conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]

    result = assert_interrupted_then_rerun(
        purge_queue_items,
        monkeypatch=monkeypatch,
        arguments={
            "db_path": queue.db_path,
            "finished_before": cutoff,
            "transaction_db_path": transaction_path,
            "reason": "retention",
        },
        batch=batch,
        targets=[
            RecordTarget(
                "queue", queue.db_path, "queue_purges", "queue_items", remaining_queue
            ),
            RecordTarget(
                "transactions",
                transaction_path,
                "transaction_purges",
                "transactions",
                remaining_transactions,
                extra_remaining=1,  # the unrelated seeded transaction
            ),
        ],
    )

    sections = {section.component: section for section in result.databases}
    assert sections["queue"].deleted["queue_items"] == batch
    assert sections["transactions"].deleted["transactions"] == batch
    with sqlite3.connect(transaction_path) as conn:
        remaining = {row[0] for row in conn.execute("SELECT id FROM transactions")}
    assert remaining == {"tx-seed"}


@pytest.mark.parametrize("case", OPERATOR_CASES, ids=OPERATOR_IDS)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-26"])
def test_prg_26_record_operator_defaults(tmp_path, monkeypatch, case, _prg_id):
    queue = _queue(tmp_path, NOW)
    arguments, expected = operator_arguments(case, monkeypatch)

    result = purge_queue_items(
        queue.db_path,
        finished_before=NOW - timedelta(days=1),
        reason="retention",
        **arguments,
    )

    record = read_purge_records(queue.db_path, "queue_purges")[0]
    assert record["sequence"] == result.databases[0].purge_id
    assert record["operator"] == expected


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-31"])
def test_prg_31_free_bytes_is_freelist_count_times_page_size(tmp_path, _prg_id):
    queue = _queue(tmp_path, NOW)
    _seed_finished_items(queue, 500, first_finished=NOW - timedelta(days=100))

    result = purge_queue_items(
        queue.db_path, finished_before=NOW - timedelta(days=30), reason="retention"
    )

    with sqlite3.connect(queue.db_path) as conn:
        expected = conn.execute("PRAGMA freelist_count").fetchone()[0] * conn.execute(
            "PRAGMA page_size"
        ).fetchone()[0]
    assert expected > 0
    assert result.databases[0].free_bytes == expected


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-32"])
def test_prg_32_vacuum_shrinks_the_file_and_reports_no_free_bytes(
    tmp_path, _prg_id
):
    queue = _queue(tmp_path, NOW)
    _seed_finished_items(queue, 500, first_finished=NOW - timedelta(days=100))
    size_before = Path(queue.db_path).stat().st_size

    result = purge_queue_items(
        queue.db_path,
        finished_before=NOW - timedelta(days=30),
        reason="retention",
        vacuum=True,
    )

    section = result.databases[0]
    assert section.vacuumed is True
    assert section.vacuum_error is None
    assert section.free_bytes == 0
    assert Path(queue.db_path).stat().st_size < size_before


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-32"])
def test_prg_32_failed_vacuum_keeps_the_purge_and_reports_the_error(
    tmp_path, monkeypatch, _prg_id
):
    path, old_id, _, _ = _populate(tmp_path)
    original_free_bytes = purge_module._free_bytes
    blocker: list[sqlite3.Connection] = []

    def free_bytes_then_lock(conn, schema="main"):
        value = original_free_bytes(conn, schema)
        if not blocker:
            # Taken after the purge's last commit, so only VACUUM meets it.
            held = sqlite3.connect(path, timeout=0)
            held.execute("BEGIN IMMEDIATE")
            blocker.append(held)
        return value

    monkeypatch.setattr(purge_module, "_free_bytes", free_bytes_then_lock)
    try:
        result = purge_queue_items(
            path,
            finished_before=NOW - timedelta(days=30),
            reason="retention",
            vacuum=True,
        )
    finally:
        if blocker:
            blocker[0].execute("ROLLBACK")
            blocker[0].close()

    section = result.databases[0]
    assert section.vacuumed is False
    assert section.vacuum_error == "OperationalError"
    # A failed VACUUM reports the free bytes read before it, unchanged.
    assert section.free_bytes == file_free_bytes(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT 1 FROM queue_items WHERE id = ?", (old_id,)
        ).fetchone() is None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-32"])
def test_prg_32_two_file_queue_purge_vacuums_both_files(tmp_path, _prg_id):
    cutoff = NOW - timedelta(days=30)
    queue = _queue(tmp_path, NOW)
    transaction_path = str(tmp_path / "transactions.db")
    item_ids = _seed_finished_items(
        queue, 200, first_finished=NOW - timedelta(days=100)
    )
    _seed_bound_transactions(queue, transaction_path, item_ids)

    result = purge_queue_items(
        queue.db_path,
        finished_before=cutoff,
        transaction_db_path=transaction_path,
        reason="retention",
        vacuum=True,
    )

    sections = {section.component: section for section in result.databases}
    assert sections["queue"].vacuumed is True
    assert sections["transactions"].vacuumed is True
    assert sections["queue"].vacuum_error is None
    assert sections["transactions"].vacuum_error is None
    assert sections["queue"].free_bytes == file_free_bytes(queue.db_path)
    assert sections["transactions"].free_bytes == file_free_bytes(transaction_path)


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-32"])
def test_prg_32_vacuum_with_dry_run_is_refused_before_storage(
    tmp_path, monkeypatch, _prg_id
):
    monkeypatch.setattr(purge_module, "connect_sqlite", _fail_if_connected)

    with pytest.raises(ValueError, match="vacuum expected False when dry_run is True"):
        purge_queue_items(
            str(tmp_path / "queue.db"),
            finished_before=NOW,
            dry_run=True,
            vacuum=True,
            reason="retention",
        )

    assert not (tmp_path / "queue.db").exists()
