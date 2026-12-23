"""Purge finished transactions, keeping those a queue item still needs (PRG-16..19)."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import rpacore._purge as purge_module
from rpacore import (
    QueueItem,
    QueueStatus,
    SqliteQueue,
    Status,
    load_transaction,
    purge_queue_items,
    purge_transactions,
)
from rpacore._purge_rules import TRANSACTION_TABLES
from rpacore._queue_retry import finished_at_text, utc_text
from rpacore._sqlite import connect_sqlite, database_header_journal_mode
from rpacore._transaction_schema import _ensure_schema
from rpacore.exceptions import BusinessException
from rpacore.persistence import save_transaction
from rpacore.step import Step
from rpacore.transaction import Artifact, HistoryEvent, Transaction
from tests.purge_helpers import (
    OPERATOR_CASES,
    OPERATOR_IDS,
    RecordTarget,
    assert_interrupted_then_rerun,
    file_free_bytes,
    operator_arguments,
    read_purge_records,
)
from tests.test_runner_requeue import _again, _scenario
from tests.worker_helpers import FakeClock

NOW = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
CUTOFF = NOW - timedelta(days=30)
STAMP = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
# Close to the cutoff, so reading a zone-less value as local time (not UTC)
# would put it on the other side of the cutoff.
NAIVE_NEAR_CUTOFF = (CUTOFF - timedelta(minutes=5)).replace(tzinfo=None).isoformat()


def _transaction_db(tmp_path) -> str:
    path = str(tmp_path / "transactions.db")
    conn = connect_sqlite(path, field="transaction_db_path")
    try:
        _ensure_schema(conn)
    finally:
        conn.close()
    return path


def _queue(tmp_path) -> SqliteQueue:
    return SqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0, "max_retries": 1}
    )


def _seed(
    path: str,
    transaction_id: str,
    *,
    status: Status = Status.SUCCESSFUL,
    created_at: datetime | None = STAMP,
    finished_at: datetime | None = STAMP,
) -> None:
    """Save one transaction with a step, history, metadata and an artifact."""
    step = Step("run", 1)
    step.status = status
    if status is Status.FAILED:
        step.exceptions = [
            BusinessException(
                "boom", action="run", retry_number=1, occurred_at=STAMP
            )
        ]
    transaction = Transaction(
        id=transaction_id,
        reference=transaction_id,
        status=status,
        created_at=created_at,
        started_at=created_at,
        finished_at=finished_at,
        metadata={"run_id": transaction_id},
        artifacts=[
            Artifact(
                id=f"art-{transaction_id}",
                name="receipt",
                path="artifact.bin",
                created_at=STAMP,
            )
        ],
        steps=[step],
    )
    transaction.append_history(
        HistoryEvent.TRANSACTION_STARTED, status=Status.IN_PROGRESS, timestamp=STAMP
    )
    transaction.append_history(
        HistoryEvent.TRANSACTION_COMPLETED, status=status, timestamp=STAMP
    )
    save_transaction(transaction, path)


def _remaining(path: str) -> set[str]:
    with sqlite3.connect(path) as conn:
        return {row[0] for row in conn.execute("SELECT id FROM transactions")}


def _component_version(path: str, component: str) -> int:
    with sqlite3.connect(path) as conn:
        row = conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = ?",
            (component,),
        ).fetchone()
    return int(row[0])


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-16"])
def test_prg_16_purges_old_finished_transaction_with_children(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    _seed(path, "tx-old", status=Status.FAILED)
    _seed(
        path,
        "tx-recent",
        created_at=NOW - timedelta(days=10),
        finished_at=NOW - timedelta(days=10),
    )

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    assert result.dry_run is False
    assert result.format_version == 1
    assert result.finished_before == CUTOFF
    assert result.statuses == ("failed", "successful")
    section = result.databases[0]
    assert section.component == "transactions"
    assert dict(section.deleted) == {
        "transactions": 1,
        "steps": 1,
        "exceptions": 1,
        "transaction_history": 2,
        "transaction_metadata": 1,
        "transaction_artifacts": 1,
    }
    assert section.purge_id == 1
    assert _remaining(path) == {"tx-recent"}
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        for table in (
            "steps",
            "transaction_history",
            "transaction_metadata",
            "transaction_artifacts",
        ):
            assert conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE transaction_id = 'tx-old'"
            ).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM exceptions").fetchone()[0] == 0


@pytest.mark.parametrize(
    "status",
    [
        pytest.param(Status.PENDING, id="pending"),
        pytest.param(Status.IN_PROGRESS, id="in-progress"),
        pytest.param(Status.SKIPPED, id="skipped"),
    ],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-17"])
def test_prg_17_unfinished_status_is_never_deleted(tmp_path, status, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    _seed(path, "tx-unfinished", status=status)

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    assert _remaining(path) == {"tx-unfinished"}
    assert result.databases[0].deleted["transactions"] == 0
    assert result.kept_unfinished == 0
    assert result.kept_referenced == 0


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-17"])
def test_prg_17_finish_time_at_cutoff_is_kept(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    _seed(path, "tx-at-cutoff", finished_at=CUTOFF)
    _seed(path, "tx-earlier", finished_at=CUTOFF - timedelta(microseconds=1))

    purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    assert _remaining(path) == {"tx-at-cutoff"}


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-17"])
def test_prg_17_finished_without_any_time_is_kept_unfinished(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    _seed(path, "tx-no-time", created_at=None, finished_at=None)

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    assert _remaining(path) == {"tx-no-time"}
    assert result.kept_unfinished == 1
    assert result.databases[0].deleted["transactions"] == 0


@pytest.mark.parametrize(
    "case",
    ["finished-at", "creation-time", "naive-finished-at", "naive-creation-time"],
    ids=["finished_at", "created_at", "naive-finished_at", "naive_created_at"],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-16"])
def test_prg_16_finish_time_uses_finished_at_then_creation_time(tmp_path, case, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    if case == "finished-at":
        # A recent creation time must not save it: finished_at wins.
        _seed(path, "tx", created_at=NOW, finished_at=STAMP)
    elif case == "creation-time":
        _seed(path, "tx", created_at=STAMP, finished_at=None)
    else:
        _seed(path, "tx", created_at=STAMP, finished_at=STAMP)
        with sqlite3.connect(path) as conn:
            if case == "naive-finished-at":
                conn.execute(
                    "UPDATE transactions SET finished_at = ?, created_at = ?, "
                    "created_at_utc = ? WHERE id = 'tx'",
                    (NAIVE_NEAR_CUTOFF, NOW.isoformat(), NOW.isoformat()),
                )
            else:
                conn.execute(
                    "UPDATE transactions SET finished_at = NULL, created_at = ?, "
                    "created_at_utc = '' WHERE id = 'tx'",
                    (NAIVE_NEAR_CUTOFF,),
                )

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    assert _remaining(path) == set()
    assert result.databases[0].deleted["transactions"] == 1


@pytest.mark.parametrize(
    "binding",
    ["queue_item_id", "item_transaction_id", "orphan"],
    ids=["queue-item-id", "item-transaction-id", "orphan"],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-18"])
def test_prg_18_references_keep_transactions_and_orphans_go(
    tmp_path, binding, _prg_id
):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    item = QueueItem(reference="item", payload={})
    queue.add(item)
    _seed(path, "tx")
    with sqlite3.connect(path) as conn:
        if binding == "queue_item_id":
            conn.execute(
                "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx'",
                (item.id,),
            )
        elif binding == "orphan":
            conn.execute(
                "UPDATE transactions SET queue_item_id = 'missing-item' WHERE id = 'tx'"
            )
    if binding == "item_transaction_id":
        # A pre-v6 binding: the transaction has an empty queue_item_id while
        # its item still names it.
        with sqlite3.connect(queue.db_path) as conn:
            conn.execute(
                "UPDATE queue_items SET transaction_id = 'tx' WHERE id = ?", (item.id,)
            )

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    if binding == "orphan":
        assert _remaining(path) == set()
        assert result.kept_referenced == 0
        assert result.databases[0].deleted["transactions"] == 1
    else:
        assert _remaining(path) == {"tx"}
        assert result.kept_referenced == 1
        assert result.databases[0].deleted["transactions"] == 0


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-18"])
def test_prg_18_two_transactions_naming_one_item_are_both_kept(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    item = QueueItem(reference="item", payload={})
    queue.add(item)
    _seed(path, "tx-first")
    _seed(path, "tx-second")
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE transactions SET queue_item_id = ?", (item.id,))

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    assert result.kept_referenced == 2
    assert _remaining(path) == {"tx-first", "tx-second"}


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-18"])
def test_prg_18_real_run_leaves_the_queue_file_unchanged(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    item = QueueItem(reference="item", payload={})
    queue.add(item)
    _seed(path, "tx")
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx'", (item.id,)
        )
    queue_path = Path(queue.db_path)
    bytes_before = queue_path.read_bytes()
    version_before = _component_version(queue.db_path, "queue")
    journal_before = database_header_journal_mode(
        queue.db_path, field="queue.db_path"
    )

    purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    assert queue_path.read_bytes() == bytes_before
    assert _component_version(queue.db_path, "queue") == version_before
    assert (
        database_header_journal_mode(queue.db_path, field="queue.db_path")
        == journal_before
    )


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-19"])
def test_prg_19_no_queue_declaration_keeps_bound_transactions(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    _seed(path, "tx-bound")
    _seed(path, "tx-unbound")
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE transactions SET queue_item_id = 'custom-item' WHERE id = 'tx-bound'"
        )

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=None, reason="retention"
    )

    assert result.kept_unverified == 1
    assert result.kept_referenced == 0
    assert _remaining(path) == {"tx-bound"}


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-19"])
def test_prg_19_queue_db_path_is_a_required_keyword(tmp_path, _prg_id):
    with pytest.raises(TypeError):
        purge_transactions(
            str(tmp_path / "transactions.db"),
            finished_before=NOW,
            reason="retention",
        )


@pytest.mark.parametrize(
    "statuses",
    [[Status.SKIPPED], [Status.PENDING]],
    ids=["skipped", "pending"],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-03"])
def test_prg_03_transaction_status_refusals_open_no_storage(
    tmp_path, statuses, _prg_id
):
    path = tmp_path / "transactions.db"

    with pytest.raises(ValueError):
        purge_transactions(
            str(path),
            finished_before=NOW,
            queue_db_path=None,
            statuses=statuses,
            reason="retention",
        )

    assert not path.exists()


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-34"])
def test_prg_34_missing_transaction_database_raises_and_creates_nothing(
    tmp_path, _prg_id
):
    with pytest.raises(FileNotFoundError):
        purge_transactions(
            str(tmp_path / "absent.db"),
            finished_before=NOW,
            queue_db_path=None,
            reason="retention",
        )

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-34"])
def test_prg_34_missing_queue_database_raises_and_creates_nothing(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    queue_path = tmp_path / "absent-queue.db"
    bytes_before = Path(path).read_bytes()

    with pytest.raises(FileNotFoundError):
        purge_transactions(
            path,
            finished_before=NOW,
            queue_db_path=str(queue_path),
            reason="retention",
        )

    assert not queue_path.exists()
    assert Path(path).read_bytes() == bytes_before


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-17"])
def test_prg_17_unparsable_finish_time_is_kept_unfinished(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    _seed(path, "tx-corrupt", created_at=STAMP, finished_at=STAMP)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE transactions SET finished_at = 'not-a-timestamp' WHERE id = 'tx-corrupt'"
        )

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    # The old creation time must not be used as a silent fallback.
    assert _remaining(path) == {"tx-corrupt"}
    assert result.kept_unfinished == 1
    assert result.databases[0].deleted["transactions"] == 0


class _RecordingClock:
    def __init__(self, now: datetime) -> None:
        self.now = now
        self.sleeps: list[float] = []

    def now_utc(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-28"])
def test_prg_28_transaction_purge_runs_full_batches(
    tmp_path, monkeypatch, _prg_id
):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    item = QueueItem(reference="item", payload={})
    queue.add(item)
    batch_size = purge_module._BATCH_SIZE
    for index in range(2 * batch_size + 1):
        _seed(path, f"tx-{index:03d}")
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx-000'", (item.id,)
        )

    clock = _RecordingClock(NOW)
    monkeypatch.setattr(purge_module, "_clock", clock)
    monkeypatch.setattr(purge_module, "_monotonic", lambda: 0.0)
    batch_sizes = _record_transaction_deletes(monkeypatch)

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    # The referenced tx-000 is judged in the first batch and never deleted.
    assert batch_sizes == [batch_size, batch_size]
    assert clock.sleeps == [purge_module._BATCH_PAUSE_SECONDS]
    assert result.kept_referenced == 1
    assert _remaining(path) == {"tx-000"}


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-28"])
def test_prg_28_transaction_purge_pauses_per_scan_window_not_per_batch_size(
    tmp_path, monkeypatch, _prg_id
):
    """Recent finished rows are read in wide windows, so they cost few pauses."""
    path = _transaction_db(tmp_path)
    recent = CUTOFF + timedelta(days=1)
    for index in range(25):
        _seed(path, f"tx-recent-{index:02d}", finished_at=recent)
    _seed(path, "tx-old")
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", 2)
    monkeypatch.setattr(purge_module, "_TRANSACTION_SCAN_LIMIT", 10)
    clock = _RecordingClock(NOW)
    monkeypatch.setattr(purge_module, "_clock", clock)
    monkeypatch.setattr(purge_module, "_monotonic", lambda: 0.0)
    batch_sizes = _record_transaction_deletes(monkeypatch)

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=None, reason="retention"
    )

    # 26 rows read 10 at a time: three windows, two pauses, one delete.
    assert batch_sizes == [1]
    assert clock.sleeps == [purge_module._BATCH_PAUSE_SECONDS] * 2
    assert result.databases[0].deleted["transactions"] == 1
    assert _remaining(path) == {f"tx-recent-{index:02d}" for index in range(25)}


def _record_transaction_deletes(monkeypatch) -> list[int]:
    """Record how many transactions each real delete batch removes."""
    batch_sizes: list[int] = []
    original_delete = purge_module.delete_transaction_rows

    def recording_delete(conn, ts, transaction_ids, *, count_only):
        ids = tuple(transaction_ids)
        if not count_only:
            batch_sizes.append(len(ids))
        return original_delete(conn, ts, ids, count_only=count_only)

    monkeypatch.setattr(purge_module, "delete_transaction_rows", recording_delete)
    return batch_sizes


class _FixedStep:
    """A monotonic clock that advances by a fixed amount on every read."""

    def __init__(self, step: float) -> None:
        self._step = step
        self._now = 0.0

    def __call__(self) -> float:
        value = self._now
        self._now += self._step
        return value


@pytest.mark.parametrize(
    ("held", "pause"),
    [(0.01, 0.1), (0.4, 0.4), (5.0, 1.0)],
    ids=[
        "LOCK-01-transaction-held-10ms",
        "LOCK-01-transaction-held-400ms",
        "LOCK-01-transaction-held-5s",
    ],
)
def test_lock_01_transaction_pause_follows_batch_hold(
    tmp_path, monkeypatch, held, pause
):
    path = _transaction_db(tmp_path)
    for index in range(purge_module._BATCH_SIZE + 1):
        _seed(path, f"tx-{index:03d}")
    clock = _RecordingClock(NOW)
    monkeypatch.setattr(purge_module, "_clock", clock)
    monkeypatch.setattr(purge_module, "_monotonic", _FixedStep(held))

    purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=None, reason="retention"
    )

    # The last batch has nothing left, so only the full one is followed by a pause.
    assert clock.sleeps == [pause]


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-18"])
def test_prg_18_same_file_reads_references_on_main(tmp_path, _prg_id):
    queue = _queue(tmp_path)
    item = QueueItem(reference="item", payload={})
    queue.add(item)
    _seed(queue.db_path, "tx-bound")
    _seed(queue.db_path, "tx-unbound")
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute(
            "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx-bound'",
            (item.id,),
        )

    result = purge_transactions(
        queue.db_path,
        finished_before=CUTOFF,
        queue_db_path=queue.db_path,
        reason="retention",
    )

    assert result.kept_referenced == 1
    assert _remaining(queue.db_path) == {"tx-bound"}


@contextmanager
def _at(queue: SqliteQueue, when: datetime):
    """Run queue operations on ``queue`` with its clock fixed at ``when``."""
    original_clock = queue._clock
    queue._clock = FakeClock(when)
    try:
        yield
    finally:
        queue._clock = original_clock


def _old_finished_pair(ctx, finished_at: datetime) -> str:
    """Add one item finished at ``finished_at``, bound to one finished transaction."""
    queue = ctx["queue"]
    with _at(queue, finished_at):
        item = QueueItem(reference="old", payload={})
        queue.add(item)
        claimed = queue.next_item("worker")
        assert claimed is not None and claimed.id == item.id
        queue.complete(
            item.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
        )
    save_transaction(
        Transaction(
            id="tx-old",
            reference="old",
            status=Status.SUCCESSFUL,
            created_at=finished_at,
            started_at=finished_at,
            finished_at=finished_at,
        ),
        ctx["tx_db"],
    )
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute(
            "UPDATE queue_items SET transaction_id = 'tx-old' WHERE id = ?", (item.id,)
        )
    return item.id


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-20"])
def test_prg_20_requeue_resumes_bound_transaction_after_both_purges(
    tmp_path, _prg_id
):
    ctx = _scenario(tmp_path)
    # Real clock; the transaction cutoff below is in the future, so it is eligible.
    now = datetime.now(timezone.utc)
    old_item_id = _old_finished_pair(ctx, now - timedelta(days=40))

    queue_result = purge_queue_items(
        ctx["queue"].db_path,
        finished_before=now - timedelta(days=30),
        transaction_db_path=ctx["tx_db"],
        reason="retention",
    )

    # The old pair went; the failed item and its transaction were left.
    assert queue_result.databases[0].deleted["queue_items"] == 1
    assert ctx["queue"].get_item(old_item_id) is None
    assert _remaining(ctx["tx_db"]) == {ctx["bound_id"]}
    assert ctx["queue"].get_item(ctx["item"].id) is not None

    transaction_result = purge_transactions(
        ctx["tx_db"],
        finished_before=now + timedelta(days=1),
        queue_db_path=ctx["queue"].db_path,
        reason="retention",
    )

    # Eligible by age, kept only because the remaining item still names it.
    assert transaction_result.kept_referenced == 1
    assert _remaining(ctx["tx_db"]) == {ctx["bound_id"]}

    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")
    _again(ctx)

    # Resumed from the persisted transaction: step1 was not rerun, the failed
    # step2 ran again, and step3 ran.
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == ctx["bound_id"]
    assert load_transaction(ctx["bound_id"], ctx["tx_db"]).status is Status.SUCCESSFUL


def _failed_item(queue: SqliteQueue, reference: str, finished_at: datetime) -> QueueItem:
    with _at(queue, finished_at):
        item = QueueItem(reference=reference, payload={})
        queue.add(item)
        claimed = queue.next_item("worker")
        assert claimed is not None and claimed.id == item.id
        queue.fail(
            item.id,
            retry=False,
            claimed_by=claimed.claimed_by,
            claim_token=claimed.claim_token,
        )
    return item


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-21"])
def test_prg_21_queue_purge_orphans_are_collected_by_transaction_purge(
    tmp_path, _prg_id
):
    queue = _queue(tmp_path)
    path = _transaction_db(tmp_path)
    orphan_item = _failed_item(queue, "orphan", STAMP)
    kept_item = QueueItem(reference="kept", payload={})
    queue.add(kept_item)
    _seed(path, "tx-orphan", status=Status.FAILED)
    _seed(path, "tx-kept")
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute(
            "UPDATE queue_items SET transaction_id = 'tx-orphan' WHERE id = ?",
            (orphan_item.id,),
        )
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx-orphan'",
            (orphan_item.id,),
        )
        conn.execute(
            "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx-kept'",
            (kept_item.id,),
        )

    queue_result = purge_queue_items(
        queue.db_path, finished_before=CUTOFF, reason="retention"
    )

    # No transaction file: the item went and its transaction was left behind.
    assert queue_result.kept_unverified == 1
    assert queue.get_item(orphan_item.id) is None
    assert _remaining(path) == {"tx-orphan", "tx-kept"}

    result = purge_transactions(
        path, finished_before=CUTOFF, queue_db_path=queue.db_path, reason="retention"
    )

    assert result.kept_referenced == 1
    assert result.databases[0].deleted["transactions"] == 1
    assert _remaining(path) == {"tx-kept"}
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        for table in (
            "steps",
            "transaction_history",
            "transaction_metadata",
            "transaction_artifacts",
        ):
            assert conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE transaction_id = 'tx-orphan'"
            ).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM exceptions").fetchone()[0] == 0


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-24"])
def test_prg_24_transaction_purge_records_and_finishes_its_row(
    tmp_path, monkeypatch, _prg_id
):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    _seed(path, "tx-old")
    with sqlite3.connect(path) as conn:
        rows_before = {
            table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in TRANSACTION_TABLES
        }
    monkeypatch.setattr(purge_module, "_clock", _RecordingClock(NOW))

    result = purge_transactions(
        path,
        finished_before=CUTOFF,
        queue_db_path=queue.db_path,
        reason="retention",
        operator="alice",
    )

    section = result.databases[0]
    record = read_purge_records(path, "transaction_purges")[0]
    assert record["sequence"] == section.purge_id
    assert record["started_at"] == utc_text(NOW)
    assert record["finished_at"] == utc_text(NOW)
    assert record["finished_before"] == finished_at_text(CUTOFF)
    assert record["statuses"] == ["failed", "successful"]
    assert record["operator"] == "alice"
    assert record["reason"] == "retention"
    assert record["deleted"] == dict(section.deleted)
    assert record["deleted"] == rows_before
    assert _remaining(path) == set()
    with sqlite3.connect(path) as conn:
        assert {
            table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in TRANSACTION_TABLES
        } == {table: 0 for table in TRANSACTION_TABLES}


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-25"])
def test_prg_25_interrupted_transaction_run_keeps_counts_and_rerun_finishes(
    tmp_path, monkeypatch, _prg_id
):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    batch = purge_module._BATCH_SIZE
    for index in range(3 * batch):
        _seed(path, f"tx-{index:04d}")

    def remaining() -> int:
        with sqlite3.connect(path) as conn:
            return conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]

    result = assert_interrupted_then_rerun(
        purge_transactions,
        monkeypatch=monkeypatch,
        arguments={
            "db_path": path,
            "finished_before": CUTOFF,
            "queue_db_path": queue.db_path,
            "reason": "retention",
        },
        batch=batch,
        targets=[
            RecordTarget(
                "transactions", path, "transaction_purges", "transactions", remaining
            )
        ],
    )

    assert result.databases[0].deleted["transactions"] == batch


@pytest.mark.parametrize("case", OPERATOR_CASES, ids=OPERATOR_IDS)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-26"])
def test_prg_26_transaction_record_operator_defaults(
    tmp_path, monkeypatch, case, _prg_id
):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    arguments, expected = operator_arguments(case, monkeypatch)

    result = purge_transactions(
        path,
        finished_before=CUTOFF,
        queue_db_path=queue.db_path,
        reason="retention",
        **arguments,
    )

    record = read_purge_records(path, "transaction_purges")[0]
    assert record["sequence"] == result.databases[0].purge_id
    assert record["operator"] == expected


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-32"])
def test_prg_32_transaction_purge_vacuums_and_shrinks_the_file(tmp_path, _prg_id):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    for index in range(300):
        _seed(path, f"tx-{index:04d}")
    size_before = Path(path).stat().st_size

    result = purge_transactions(
        path,
        finished_before=CUTOFF,
        queue_db_path=queue.db_path,
        reason="retention",
        vacuum=True,
    )

    section = result.databases[0]
    assert section.vacuumed is True
    assert section.vacuum_error is None
    assert section.free_bytes == 0
    assert Path(path).stat().st_size < size_before
    assert _remaining(path) == set()


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-32"])
def test_prg_32_failed_transaction_vacuum_keeps_the_purge(
    tmp_path, monkeypatch, _prg_id
):
    path = _transaction_db(tmp_path)
    queue = _queue(tmp_path)
    _seed(path, "tx-old")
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
        result = purge_transactions(
            path,
            finished_before=CUTOFF,
            queue_db_path=queue.db_path,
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
    assert section.free_bytes == file_free_bytes(path)
    assert _remaining(path) == set()
