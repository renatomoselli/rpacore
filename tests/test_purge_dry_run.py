"""Dry run matches a real run and changes no database or sidecar (PRG-22, PRG-23)."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import rpacore._purge as purge_module
from rpacore import (
    QueueItem,
    SqliteQueue,
    purge_queue_items,
    purge_transactions,
)
from rpacore.persistence import save_transaction
from rpacore.status import Status
from rpacore.transaction import Transaction
from tests.test_persistence import create_versioned_db
from tests.test_purge_queue import (
    _bind_item,
    _finished_item,
    _queue,
    _rich_transaction,
)
from tests.test_purge_transactions import _seed, _transaction_db
from tests.test_queue_retry import legacy_database

NOW = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
CUTOFF = NOW - timedelta(days=30)
STAMP = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
_SIDECARS = ("", "-wal", "-shm", "-journal")


def _counts(result):
    return (
        [(section.component, dict(section.deleted)) for section in result.databases],
        result.kept_referenced,
        result.kept_unverified,
        result.kept_unfinished,
    )


def _assert_dry_matches_real(dry, real) -> None:
    assert dry.dry_run is True
    assert real.dry_run is False
    assert _counts(dry) == _counts(real)
    for section in dry.databases:
        assert section.purge_id is None
        assert section.vacuumed is False
        assert section.vacuum_error is None
    assert any(section.purge_id is not None for section in real.databases)


def _mixed_queue(tmp_path, *, with_transactions: bool):
    """A queue covering every kept case, with shared transactions across batches."""
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db") if with_transactions else None
    if with_transactions:
        save_transaction(_rich_transaction("tx-ok", Status.SUCCESSFUL), transaction_path)
        save_transaction(_rich_transaction("tx-ref", Status.SUCCESSFUL), transaction_path)
        save_transaction(
            _rich_transaction("tx-shared", Status.SUCCESSFUL), transaction_path
        )
        save_transaction(
            Transaction(
                id="tx-running",
                reference="running",
                status=Status.IN_PROGRESS,
                created_at=STAMP,
                started_at=STAMP,
            ),
            transaction_path,
        )
    item_ids = {
        name: _finished_item(queue, name)
        for name in ("ok", "running", "ref", "shared-a", "shared-b", "missing")
    }
    keeper = QueueItem(reference="keeper", payload={})
    queue.add(keeper)
    if with_transactions:
        _bind_item(queue, item_ids["ok"], "tx-ok")
        _bind_item(queue, item_ids["running"], "tx-running")
        _bind_item(queue, item_ids["ref"], "tx-ref")
        _bind_item(queue, keeper.id, "tx-ref")
        _bind_item(queue, item_ids["shared-a"], "tx-shared")
        _bind_item(queue, item_ids["shared-b"], "tx-shared")
        _bind_item(queue, item_ids["missing"], "tx-absent")
    else:
        _bind_item(queue, item_ids["ok"], "tx-x")
        _bind_item(queue, item_ids["ref"], "tx-x")
        _bind_item(queue, item_ids["shared-a"], "tx-y")
        _bind_item(queue, item_ids["shared-b"], "tx-y")
        _bind_item(queue, item_ids["running"], "tx-y")
        _bind_item(queue, item_ids["missing"], "tx-z")
    return queue.db_path, transaction_path


@pytest.mark.parametrize("with_transactions", [True, False], ids=["bound", "unverified"])
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-22"])
def test_prg_22_queue_dry_run_reports_the_real_run_counts(
    tmp_path, monkeypatch, with_transactions, _prg_id
):
    queue_path, transaction_path = _mixed_queue(
        tmp_path, with_transactions=with_transactions
    )
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", 2)
    arguments = {
        "finished_before": CUTOFF,
        "transaction_db_path": transaction_path,
    }

    dry = purge_queue_items(queue_path, dry_run=True, **arguments)

    # Nothing was deleted by the dry run.
    with sqlite3.connect(queue_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0] == 7
        assert conn.execute("SELECT COUNT(*) FROM queue_purges").fetchone()[0] == 0

    real = purge_queue_items(queue_path, reason="retention", **arguments)

    _assert_dry_matches_real(dry, real)
    assert real.databases[0].deleted["queue_items"] == 6
    if with_transactions:
        assert real.kept_referenced == 1
        assert real.kept_unfinished == 1
        assert real.kept_unverified == 0
        sections = {section.component: section for section in real.databases}
        assert sections["transactions"].deleted["transactions"] == 2
    else:
        assert real.kept_unverified == 3


def _mixed_transactions(tmp_path, *, queue_declared: bool):
    """A transaction file covering every kept case and more than two batches."""
    transaction_path = _transaction_db(tmp_path)
    queue_path: str | None = None
    item_id = "unchecked-item"
    if queue_declared:
        queue = _queue(tmp_path, NOW)
        item = QueueItem(reference="item", payload={})
        queue.add(item)
        queue_path = queue.db_path
        item_id = item.id
    for index in range(5):
        _seed(transaction_path, f"tx-old-{index}")
    _seed(transaction_path, "tx-by-item")
    _seed(transaction_path, "tx-by-queue-item")
    _seed(transaction_path, "tx-orphan")
    _seed(transaction_path, "tx-running", status=Status.IN_PROGRESS)
    _seed(transaction_path, "tx-no-time", created_at=None, finished_at=None)
    _seed(transaction_path, "tx-recent", created_at=NOW, finished_at=NOW)
    _seed(transaction_path, "tx-custom")
    if queue_path is not None:
        with sqlite3.connect(queue_path) as conn:
            conn.execute(
                "UPDATE queue_items SET transaction_id = 'tx-by-item' WHERE id = ?",
                (item_id,),
            )
    with sqlite3.connect(transaction_path) as conn:
        conn.execute(
            "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx-by-queue-item'",
            (item_id,),
        )
        conn.execute(
            "UPDATE transactions SET queue_item_id = 'missing-item' "
            "WHERE id = 'tx-orphan'"
        )
        conn.execute(
            "UPDATE transactions SET queue_item_id = 'custom-item' "
            "WHERE id = 'tx-custom'"
        )
    return transaction_path, queue_path


@pytest.mark.parametrize(
    "scan_limit", [500, 3], ids=["wide-window", "narrow-window"]
)
@pytest.mark.parametrize(
    "queue_declared", [True, False], ids=["with-queue", "no-queue"]
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-22"])
def test_prg_22_transaction_dry_run_reports_the_real_run_counts(
    tmp_path, monkeypatch, queue_declared, scan_limit, _prg_id
):
    transaction_path, queue_path = _mixed_transactions(
        tmp_path, queue_declared=queue_declared
    )
    # A narrow window makes kept and recent rows straddle window boundaries
    # and a batch stop at its delete cap with rows left in its window.
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", 2)
    monkeypatch.setattr(purge_module, "_TRANSACTION_SCAN_LIMIT", scan_limit)
    arguments = {"finished_before": CUTOFF, "queue_db_path": queue_path}

    dry = purge_transactions(transaction_path, dry_run=True, **arguments)

    with sqlite3.connect(transaction_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transaction_purges").fetchone()[0] == 0

    real = purge_transactions(transaction_path, reason="retention", **arguments)

    _assert_dry_matches_real(dry, real)
    assert real.databases[0].deleted["transactions"] >= 5
    assert real.kept_unfinished == 1
    if queue_declared:
        assert real.kept_referenced == 2
        assert real.kept_unverified == 0
    else:
        # tx-by-queue-item, tx-orphan and tx-custom all name an unchecked item.
        assert real.kept_unverified == 3


def _make_queue(path: str) -> None:
    queue = SqliteQueue({"db_path": path})
    assert queue.db_path == path


def _set_version(path: str, component: str, version: int) -> None:
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = ? WHERE component = ?",
            (version, component),
        )


def _to_wal(path: str) -> None:
    conn = sqlite3.connect(path)
    try:
        assert conn.execute("PRAGMA journal_mode = WAL").fetchone()[0] == "wal"
    finally:
        conn.close()


def _build_dry_run_case(tmp_path, case: str) -> tuple[str, str]:
    queue_path = str(tmp_path / "queue.db")
    transaction_path = str(tmp_path / "transactions.db")
    if case == "missing":
        return (
            str(tmp_path / "absent-queue.db"),
            str(tmp_path / "absent-transactions.db"),
        )
    if case == "v7-queue":
        legacy_database(queue_path, 7)
        _transaction_db(tmp_path)
    elif case == "v11-transactions":
        _make_queue(queue_path)
        create_versioned_db(transaction_path, 11)
    elif case == "future-queue":
        _make_queue(queue_path)
        _transaction_db(tmp_path)
        _set_version(queue_path, "queue", 9)
    elif case == "future-transactions":
        _make_queue(queue_path)
        _transaction_db(tmp_path)
        _set_version(transaction_path, "transactions", 13)
    elif case == "wal-queue":
        _make_queue(queue_path)
        _transaction_db(tmp_path)
        _to_wal(queue_path)
    elif case == "wal-transactions":
        _make_queue(queue_path)
        _transaction_db(tmp_path)
        _to_wal(transaction_path)
    else:  # pragma: no cover - the parametrization is fixed
        raise AssertionError(case)
    return queue_path, transaction_path


def _snapshot(*paths: str) -> dict[str, bytes | None]:
    snapshot: dict[str, bytes | None] = {}
    for path in paths:
        for suffix in _SIDECARS:
            candidate = Path(f"{path}{suffix}")
            snapshot[candidate.name] = (
                candidate.read_bytes() if candidate.exists() else None
            )
    return snapshot


@pytest.mark.parametrize(
    "case",
    [
        "missing",
        "v7-queue",
        "v11-transactions",
        "future-queue",
        "future-transactions",
        "wal-queue",
        "wal-transactions",
    ],
    ids=[
        "missing",
        "v7-queue",
        "v11-transactions",
        "future-queue",
        "future-transactions",
        "wal-queue",
        "wal-transactions",
    ],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-23"])
def test_prg_23_dry_run_refuses_and_leaves_every_byte_unchanged(
    tmp_path, case, _prg_id
):
    queue_path, transaction_path = _build_dry_run_case(tmp_path, case)
    expected = FileNotFoundError if case == "missing" else RuntimeError
    before = _snapshot(queue_path, transaction_path)

    with pytest.raises(expected):
        purge_queue_items(
            queue_path,
            finished_before=CUTOFF,
            transaction_db_path=transaction_path,
            dry_run=True,
        )
    with pytest.raises(expected):
        purge_transactions(
            transaction_path,
            finished_before=CUTOFF,
            queue_db_path=queue_path,
            dry_run=True,
        )

    assert _snapshot(queue_path, transaction_path) == before
    if case == "missing":
        assert not Path(queue_path).exists()
        assert not Path(transaction_path).exists()


def _file_set(directory: Path) -> list[str]:
    return sorted(entry.name for entry in directory.iterdir())


def _successful_dry_run(tmp_path, case: str):
    """Build one fixture and return the paths it uses plus its dry-run call."""
    if case == "queue-bound":
        queue_path, transaction_path = _mixed_queue(tmp_path, with_transactions=True)
        return (
            (queue_path, transaction_path),
            lambda: purge_queue_items(
                queue_path,
                finished_before=CUTOFF,
                transaction_db_path=transaction_path,
                dry_run=True,
            ),
        )
    if case == "queue-only":
        queue_path, _ = _mixed_queue(tmp_path, with_transactions=False)
        return (
            (queue_path,),
            lambda: purge_queue_items(
                queue_path, finished_before=CUTOFF, dry_run=True
            ),
        )
    if case == "transactions-with-queue":
        transaction_path, queue_path = _mixed_transactions(
            tmp_path, queue_declared=True
        )
        return (
            (transaction_path, queue_path),
            lambda: purge_transactions(
                transaction_path,
                finished_before=CUTOFF,
                queue_db_path=queue_path,
                dry_run=True,
            ),
        )
    transaction_path, _ = _mixed_transactions(tmp_path, queue_declared=False)
    return (
        (transaction_path,),
        lambda: purge_transactions(
            transaction_path,
            finished_before=CUTOFF,
            queue_db_path=None,
            dry_run=True,
        ),
    )


@pytest.mark.parametrize(
    "case",
    ["queue-bound", "queue-only", "transactions-with-queue", "transactions-no-queue"],
    ids=[
        "queue-bound",
        "queue-only",
        "transactions-with-queue",
        "transactions-no-queue",
    ],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-23"])
def test_prg_23_successful_dry_run_leaves_every_byte_unchanged(
    tmp_path, case, _prg_id
):
    paths, run = _successful_dry_run(tmp_path, case)
    before = _snapshot(*paths)
    files_before = _file_set(tmp_path)

    result = run()

    assert result.dry_run is True
    assert _snapshot(*paths) == before
    assert _file_set(tmp_path) == files_before


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-22"])
def test_prg_22_same_file_queue_dry_run_matches_real(tmp_path, _prg_id):
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    item_id = _finished_item(queue, "bound")
    save_transaction(_rich_transaction("tx-same", Status.SUCCESSFUL), queue.db_path)
    _bind_item(queue, item_id, "tx-same")
    arguments = {"finished_before": CUTOFF, "transaction_db_path": queue.db_path}

    dry = purge_queue_items(queue.db_path, dry_run=True, **arguments)
    real = purge_queue_items(queue.db_path, reason="retention", **arguments)

    _assert_dry_matches_real(dry, real)
    sections = {section.component: section for section in dry.databases}
    assert sections["queue"].deleted["queue_items"] == 1
    assert sections["transactions"].deleted["transactions"] == 1


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-22"])
def test_prg_22_same_file_transactions_dry_run_matches_real(tmp_path, _prg_id):
    queue = _queue(tmp_path, NOW)
    item = QueueItem(reference="item", payload={})
    queue.add(item)
    _seed(queue.db_path, "tx-bound")
    _seed(queue.db_path, "tx-unbound")
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute(
            "UPDATE transactions SET queue_item_id = ? WHERE id = 'tx-bound'",
            (item.id,),
        )
    arguments = {"finished_before": CUTOFF, "queue_db_path": queue.db_path}

    dry = purge_transactions(queue.db_path, dry_run=True, **arguments)
    real = purge_transactions(queue.db_path, reason="retention", **arguments)

    _assert_dry_matches_real(dry, real)
    assert dry.kept_referenced == 1
    assert dry.databases[0].deleted["transactions"] == 1


@pytest.mark.parametrize("case", ["queue", "transactions"], ids=["queue", "transactions"])
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-23"])
def test_prg_23_non_sqlite_file_refused_without_changes(tmp_path, case, _prg_id):
    queue_path = str(tmp_path / "queue.db")
    transaction_path = str(tmp_path / "transactions.db")
    _make_queue(queue_path)
    _transaction_db(tmp_path)
    Path(queue_path if case == "queue" else transaction_path).write_bytes(
        b"this is not an SQLite database"
    )
    before = _snapshot(queue_path, transaction_path)

    with pytest.raises(RuntimeError):
        purge_queue_items(
            queue_path,
            finished_before=CUTOFF,
            transaction_db_path=transaction_path,
            dry_run=True,
        )
    with pytest.raises(RuntimeError):
        purge_transactions(
            transaction_path,
            finished_before=CUTOFF,
            queue_db_path=queue_path,
            dry_run=True,
        )

    assert _snapshot(queue_path, transaction_path) == before


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-23"])
def test_prg_23_queue_dry_run_missing_transaction_file_leaves_queue_unchanged(
    tmp_path, _prg_id
):
    queue_path, _ = _mixed_queue(tmp_path, with_transactions=False)
    missing = str(tmp_path / "absent-transactions.db")
    before = _snapshot(queue_path)

    with pytest.raises(FileNotFoundError):
        purge_queue_items(
            queue_path,
            finished_before=CUTOFF,
            transaction_db_path=missing,
            dry_run=True,
        )

    assert _snapshot(queue_path) == before
    assert not Path(missing).exists()


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-23"])
def test_prg_23_transaction_dry_run_missing_queue_file_leaves_transactions_unchanged(
    tmp_path, _prg_id
):
    transaction_path, _ = _mixed_transactions(tmp_path, queue_declared=False)
    missing = str(tmp_path / "absent-queue.db")
    before = _snapshot(transaction_path)

    with pytest.raises(FileNotFoundError):
        purge_transactions(
            transaction_path,
            finished_before=CUTOFF,
            queue_db_path=missing,
            dry_run=True,
        )

    assert _snapshot(transaction_path) == before
    assert not Path(missing).exists()


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-22"])
def test_prg_22_shared_transaction_across_batches_matches_real(
    tmp_path, monkeypatch, _prg_id
):
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    save_transaction(_rich_transaction("tx-shared", Status.SUCCESSFUL), transaction_path)
    item_ids = [_finished_item(queue, f"item-{index}") for index in range(3)]
    for item_id in item_ids:
        _bind_item(queue, item_id, "tx-shared")
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", 2)

    # The first batch is bound to tx-shared but still sees the later item, so it
    # keeps the transaction; the second batch counts it once.
    plans: list[tuple[list[str], tuple[str, ...]]] = []
    original_plan = purge_module.bound_transaction_plan

    def recording_plan(conn, ts, qs, *, transaction_ids, batch_item_ids):
        result = original_plan(
            conn,
            ts,
            qs,
            transaction_ids=transaction_ids,
            batch_item_ids=batch_item_ids,
        )
        plans.append((sorted(set(transaction_ids)), result[0]))
        return result

    monkeypatch.setattr(purge_module, "bound_transaction_plan", recording_plan)
    arguments = {"finished_before": CUTOFF, "transaction_db_path": transaction_path}

    dry = purge_queue_items(queue.db_path, dry_run=True, **arguments)
    real = purge_queue_items(queue.db_path, reason="retention", **arguments)

    _assert_dry_matches_real(dry, real)
    assert plans[:2] == [
        (["tx-shared"], ()),
        (["tx-shared"], ("tx-shared",)),
    ]
    assert dry.databases[1].deleted["transactions"] == 1
