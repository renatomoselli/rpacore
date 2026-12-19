"""Cross-file atomicity and journal rules for a queue purge (PRG-14, PRG-15)."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

import rpacore._purge as purge_module
import rpacore.persistence as persistence
from rpacore import QueueItem, purge_queue_items
from rpacore.persistence import save_transaction
from rpacore.status import Status
from tests.test_purge_queue import NOW, _bind_item, _finished_item, _queue, _rich_transaction
from tests.test_queue_retry import legacy_database


def _seed_pairs(tmp_path) -> tuple[str, str, list[str], datetime]:
    """Four old finished items, each bound to its own finished transaction."""
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    item_ids: list[str] = []
    for offset in range(4):
        queue._clock.now = NOW - timedelta(days=40 - offset)
        item_id = _finished_item(queue, f"item-{offset}")
        save_transaction(
            _rich_transaction(f"tx-{offset}", Status.SUCCESSFUL), transaction_path
        )
        _bind_item(queue, item_id, f"tx-{offset}")
        item_ids.append(item_id)
    return queue.db_path, transaction_path, item_ids, NOW - timedelta(days=30)


def _queue_ids(path: str) -> set[str]:
    with sqlite3.connect(path) as conn:
        return {row[0] for row in conn.execute("SELECT id FROM queue_items")}


def _transaction_ids(path: str) -> set[str]:
    with sqlite3.connect(path) as conn:
        return {row[0] for row in conn.execute("SELECT id FROM transactions")}


def _assert_batch_one_only(queue_path: str, transaction_path: str, item_ids: list[str]) -> None:
    """Batch 1 (the two oldest) is committed in both files; batch 2 is not."""
    assert _queue_ids(queue_path) == set(item_ids[2:])
    assert _transaction_ids(transaction_path) == {"tx-2", "tx-3"}


def _recover(transaction_path: str, queue_path: str) -> None:
    """Reopen in production order so SQLite replays the super-journal."""
    conn = sqlite3.connect(transaction_path)
    try:
        conn.execute("ATTACH DATABASE ? AS queue", (queue_path,))
        conn.execute("SELECT COUNT(*) FROM main.sqlite_master").fetchone()
        conn.execute("SELECT COUNT(*) FROM queue.sqlite_master").fetchone()
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-14"])
def test_prg_14_error_in_batch_two_keeps_batch_one_deleted(
    tmp_path, monkeypatch, _prg_id
):
    queue_path, transaction_path, item_ids, cutoff = _seed_pairs(tmp_path)
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", 2)
    calls = 0

    def seam() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("batch two boom")

    monkeypatch.setattr(purge_module, "_after_batch_deletes", seam)

    with pytest.raises(RuntimeError, match="batch two boom"):
        purge_queue_items(
            queue_path,
            finished_before=cutoff,
            transaction_db_path=transaction_path,
            reason="retention",
        )

    assert calls == 2
    _assert_batch_one_only(queue_path, transaction_path, item_ids)


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-14"])
def test_prg_14_process_exit_in_batch_two_keeps_batch_one_deleted(
    tmp_path, _prg_id
):
    queue_path, transaction_path, item_ids, cutoff = _seed_pairs(tmp_path)
    script = f"""
import os
from datetime import datetime

import rpacore._purge as purge_module
from rpacore import purge_queue_items

calls = 0


def seam():
    global calls
    calls += 1
    if calls == 2:
        os._exit(1)


purge_module._BATCH_SIZE = 2
purge_module._after_batch_deletes = seam
purge_queue_items(
    {queue_path!r},
    finished_before=datetime.fromisoformat({cutoff.isoformat()!r}),
    transaction_db_path={transaction_path!r},
    reason="retention",
)
"""

    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(Path(__file__).resolve().parents[1]),
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert completed.returncode == 1, completed.stderr
    assert completed.stderr == ""
    _recover(transaction_path, queue_path)
    _assert_batch_one_only(queue_path, transaction_path, item_ids)


def _table_rows(path: str) -> dict[str, tuple[list[str], list[tuple]]]:
    with sqlite3.connect(path) as conn:
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]
        return {
            table: (
                [row[1] for row in conn.execute(f"PRAGMA table_info({table})")],
                conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall(),
            )
            for table in tables
        }


def _all_rows(path: str) -> dict[str, list[tuple]]:
    return {table: rows for table, (_, rows) in _table_rows(path).items()}


def _assert_rows_preserved(
    before: dict[str, tuple[list[str], list[tuple]]],
    after: dict[str, tuple[list[str], list[tuple]]],
) -> None:
    """Every pre-existing table, column and row value is still there."""
    for table, (columns, rows) in before.items():
        if table == "rpacore_schema_versions":
            # A migration is expected to record its new version here.
            continue
        assert table in after, f"table {table} disappeared"
        after_columns, after_rows = after[table]
        assert len(after_rows) == len(rows), f"row count changed in {table}"
        for index, column in enumerate(columns):
            assert column in after_columns, f"column {table}.{column} disappeared"
            after_index = after_columns.index(column)
            assert [row[index] for row in rows] == [
                row[after_index] for row in after_rows
            ], f"{table}.{column} changed"


def _journal_mode(path: str) -> str:
    conn = sqlite3.connect(path)
    try:
        return str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    finally:
        conn.close()


@pytest.mark.parametrize("journal_mode", ["WAL", "TRUNCATE"])
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-15"])
def test_prg_15_non_delete_journal_is_refused_with_rows_unchanged(
    tmp_path, monkeypatch, journal_mode, _prg_id
):
    queue_path, transaction_path, _, cutoff = _seed_pairs(tmp_path)
    conn = sqlite3.connect(transaction_path)
    try:
        conn.execute(f"PRAGMA journal_mode = {journal_mode}")
    finally:
        conn.close()
    journal_before = _journal_mode(transaction_path)
    real_connect = persistence._connect

    def connect_with_mode(db_path, *, readonly=False):
        conn = real_connect(db_path, readonly=readonly)
        conn.execute(f"PRAGMA journal_mode = {journal_mode}")
        return conn

    # Rollback journal modes are per connection, so the purge's own
    # connections must carry the requested mode; WAL would persist anyway.
    monkeypatch.setattr(persistence, "_connect", connect_with_mode)
    queue_before = _all_rows(queue_path)
    transaction_before = _all_rows(transaction_path)

    with pytest.raises(RuntimeError, match="rollback journal"):
        purge_queue_items(
            queue_path,
            finished_before=cutoff,
            transaction_db_path=transaction_path,
            reason="retention",
        )

    assert _all_rows(queue_path) == queue_before
    assert _all_rows(transaction_path) == transaction_before
    # The refusal must not convert the transaction file's journal mode.
    assert _journal_mode(transaction_path) == journal_before


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-15"])
def test_prg_15_v7_queue_with_wal_transaction_file_keeps_every_row(
    tmp_path, _prg_id
):
    queue_path = str(tmp_path / "queue.db")
    legacy_database(queue_path, 7)
    transaction_path = str(tmp_path / "transactions.db")
    save_transaction(_rich_transaction("tx-wal", Status.SUCCESSFUL), transaction_path)
    conn = sqlite3.connect(transaction_path)
    try:
        assert conn.execute("PRAGMA journal_mode = WAL").fetchone()[0] == "wal"
        conn.commit()
    finally:
        conn.close()
    queue_before = _table_rows(queue_path)
    transaction_before = _table_rows(transaction_path)

    with pytest.raises(RuntimeError, match="rollback journal"):
        purge_queue_items(
            queue_path,
            finished_before=NOW - timedelta(days=30),
            transaction_db_path=transaction_path,
            reason="retention",
        )

    # The queue is prepared and migrated before the journal check, so its v8
    # column may be added and backfilled; no pre-existing row or value may change.
    _assert_rows_preserved(queue_before, _table_rows(queue_path))
    _assert_rows_preserved(transaction_before, _table_rows(transaction_path))


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-13"])
def test_prg_13_shared_unverified_transaction_counts_once(
    tmp_path, monkeypatch, _prg_id
):
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    first = _finished_item(queue, "first")
    second = _finished_item(queue, "second")
    _bind_item(queue, first, "tx-shared")
    _bind_item(queue, second, "tx-shared")
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", 1)

    result = purge_queue_items(
        queue.db_path, finished_before=NOW - timedelta(days=30), reason="retention"
    )

    assert result.kept_unverified == 1


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-11"])
def test_prg_11_shared_referenced_transaction_counts_once(
    tmp_path, monkeypatch, _prg_id
):
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = str(tmp_path / "transactions.db")
    first = _finished_item(queue, "first")
    second = _finished_item(queue, "second")
    keeper = QueueItem(reference="keeper", payload={})
    queue.add(keeper)
    save_transaction(_rich_transaction("tx-shared", Status.SUCCESSFUL), transaction_path)
    _bind_item(queue, first, "tx-shared")
    _bind_item(queue, second, "tx-shared")
    _bind_item(queue, keeper.id, "tx-shared")
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", 1)

    result = purge_queue_items(
        queue.db_path,
        finished_before=NOW - timedelta(days=30),
        transaction_db_path=transaction_path,
        reason="retention",
    )

    assert result.kept_referenced == 1
    with sqlite3.connect(transaction_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM transactions WHERE id = 'tx-shared'"
        ).fetchone() is not None
