"""Transaction schema v12 migration from every supported source (PRG-27)."""

from __future__ import annotations

import hashlib
import sqlite3
from pathlib import Path

import pytest

import rpacore._transaction_schema as transaction_schema_module
from rpacore.persistence import load_transaction, query_transactions, save_transaction
from tests.test_persistence import _schema_version, create_versioned_db
from tests.test_transaction_schema_v11 import _rich_transactions

_DATA_TABLES = (
    "transactions",
    "steps",
    "exceptions",
    "transaction_history",
    "transaction_metadata",
    "transaction_artifacts",
)


def _table_names(db_path: str) -> set[str]:
    with sqlite3.connect(db_path) as conn:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%'"
            )
        }


def _index_names(db_path: str) -> set[str]:
    with sqlite3.connect(db_path) as conn:
        return {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")
        }


def _transaction_core(db_path: str) -> list[tuple]:
    with sqlite3.connect(db_path) as conn:
        return conn.execute(
            "SELECT id, reference, status, retry_count, created_at "
            "FROM transactions ORDER BY id"
        ).fetchall()


def _data_table_counts(db_path: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    with sqlite3.connect(db_path) as conn:
        for name in _table_names(db_path):
            if name in {"rpacore_schema_versions", "transaction_purges"}:
                continue
            key = "steps" if name == "skills" else name
            count = conn.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
            counts[key] = counts.get(key, 0) + count
    return counts


_TABLE_RENAMES = {"skills": "steps"}
_COLUMN_RENAMES = {
    "exceptions": {
        "skill_id": "step_id",
        "datetime_occurred": "occurred_at",
        "stops_execution": "halts_remaining_steps",
    },
    "transaction_history": {
        "skill_name": "step_name",
        "skill_execution_order": "step_execution_order",
    },
}


def _normalized_dump(db_path: str) -> dict[str, tuple[list[str], list[tuple]]]:
    """Every table's columns and rows, before the v10 vocabulary is applied."""
    with sqlite3.connect(db_path) as conn:
        names = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]
        return {
            name: (
                [row[1] for row in conn.execute(f"PRAGMA table_info({name})")],
                conn.execute(f"SELECT * FROM {name} ORDER BY rowid").fetchall(),
            )
            for name in names
            if name not in {"rpacore_schema_versions", "transaction_purges"}
        }


def _assert_dump_preserved(
    before: dict[str, tuple[list[str], list[tuple]]],
    after: dict[str, tuple[list[str], list[tuple]]],
) -> None:
    """Every source table, column and row value survives under its v10 name."""
    for table, (columns, rows) in before.items():
        migrated_table = _TABLE_RENAMES.get(table, table)
        assert migrated_table in after, f"table {migrated_table} disappeared"
        after_columns, after_rows = after[migrated_table]
        assert len(after_rows) == len(rows), f"row count changed in {migrated_table}"
        renames = _COLUMN_RENAMES.get(table, {})
        for index, column in enumerate(columns):
            migrated_column = renames.get(column, column)
            assert migrated_column in after_columns, (
                f"column {migrated_table}.{migrated_column} disappeared"
            )
            after_index = after_columns.index(migrated_column)
            assert [row[index] for row in rows] == [
                row[after_index] for row in after_rows
            ], f"{migrated_table}.{migrated_column} changed"


def _dump_data_tables(db_path: str) -> dict[str, list[tuple]]:
    with sqlite3.connect(db_path) as conn:
        return {
            table: conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
            for table in _DATA_TABLES
        }


def _downgrade_to_v11(db_path: str) -> None:
    with sqlite3.connect(db_path) as conn:
        conn.execute("DROP TABLE transaction_purges")
        conn.execute("DROP INDEX IF EXISTS idx_exceptions_step_id")
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = 11 "
            "WHERE component = 'transactions'"
        )


@pytest.mark.parametrize("version", list(range(1, 12)), ids=lambda value: f"v{value}")
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-27"])
def test_prg_27_every_source_reaches_v12_with_rows_intact(
    tmp_path, version, _prg_id
):
    db_path = str(tmp_path / "tx.db")
    create_versioned_db(db_path, version)
    assert _schema_version(db_path) == version
    transactions_before = _transaction_core(db_path)
    dump_before = _normalized_dump(db_path)
    exact_dump_before = _dump_data_tables(db_path) if version >= 10 else None

    query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 12
    assert "transaction_purges" in _table_names(db_path)
    assert "idx_exceptions_step_id" in _index_names(db_path)
    assert _transaction_core(db_path) == transactions_before
    _assert_dump_preserved(dump_before, _normalized_dump(db_path))
    if exact_dump_before is not None:
        assert _dump_data_tables(db_path) == exact_dump_before


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-27"])
def test_prg_27_failed_v12_migration_rolls_back(tmp_path, monkeypatch, _prg_id):
    db_path = str(tmp_path / "tx.db")
    for transaction in _rich_transactions():
        save_transaction(transaction, db_path)
    _downgrade_to_v11(db_path)
    assert _schema_version(db_path) == 11
    tables_before = _table_names(db_path)
    dump_before = _dump_data_tables(db_path)
    real_migration = transaction_schema_module._migrate_transactions_to_v12

    def failing_migration(conn) -> None:
        real_migration(conn)
        raise RuntimeError("v12 migration boom")

    monkeypatch.setattr(
        transaction_schema_module, "_migrate_transactions_to_v12", failing_migration
    )

    with pytest.raises(RuntimeError, match="v12 migration boom"):
        query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 11
    assert _table_names(db_path) == tables_before
    assert "transaction_purges" not in _table_names(db_path)
    assert "idx_exceptions_step_id" not in _index_names(db_path)
    assert _dump_data_tables(db_path) == dump_before

    monkeypatch.undo()
    query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 12
    assert "transaction_purges" in _table_names(db_path)
    assert "idx_exceptions_step_id" in _index_names(db_path)
    assert _dump_data_tables(db_path) == dump_before


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-27"])
def test_prg_27_v11_read_only_inspection_refuses_without_writing(
    tmp_path, _prg_id
):
    db_path = str(tmp_path / "tx.db")
    transaction_id = create_versioned_db(db_path, 11)
    assert _schema_version(db_path) == 11
    file_hash = hashlib.sha256(Path(db_path).read_bytes()).hexdigest()

    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 11"):
        load_transaction(transaction_id, db_path, readonly=True)
    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 11"):
        query_transactions(db_path, readonly=True)

    assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash
    assert _schema_version(db_path) == 11
