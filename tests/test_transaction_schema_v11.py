"""Schema v11 migration and future-schema refusal tests (EXC-13, EXC-16)."""

import hashlib
import sqlite3
from pathlib import Path

import pytest

from rpacore.persistence import load_transaction, query_transactions, save_transaction
from rpacore.transaction import Transaction
from tests.test_persistence import _schema_version, create_versioned_db

_V10_EXCEPTION_COLUMNS = [
    "id",
    "step_id",
    "exception_type",
    "message",
    "action",
    "retry_number",
    "occurred_at",
    "screenshot_path",
    "halts_remaining_steps",
    "code",
]

_EXPECTED_TABLES = {
    "exceptions",
    "rpacore_schema_versions",
    "steps",
    "transaction_artifacts",
    "transaction_history",
    "transaction_metadata",
    "transactions",
}


def _table_names(db_path: str) -> set[str]:
    conn = sqlite3.connect(db_path)
    try:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%'"
            )
        }
    finally:
        conn.close()


def _exception_columns(db_path: str) -> list[tuple]:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute("PRAGMA table_info(exceptions)").fetchall()
    finally:
        conn.close()


@pytest.mark.parametrize(
    "source",
    [
        pytest.param("fresh", id="EXC-13-fresh"),
        pytest.param("v10", id="EXC-13-v10"),
    ],
)
def test_EXC_13_v11_adds_two_exception_columns_and_no_table(tmp_path, source) -> None:
    db_path = str(tmp_path / "tx.db")
    if source == "v10":
        create_versioned_db(db_path, 10)
        assert _schema_version(db_path) == 10
        assert [row[1] for row in _exception_columns(db_path)] == _V10_EXCEPTION_COLUMNS
        tables_before = _table_names(db_path)

    query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 11
    columns = _exception_columns(db_path)
    assert [row[1] for row in columns] == _V10_EXCEPTION_COLUMNS + [
        "original_exception_class",
        "cause_exception_classes",
    ]
    # table_info rows are (cid, name, type, notnull, dflt_value, pk).
    original, causes = columns[-2], columns[-1]
    assert (original[2], original[3], original[4]) == ("TEXT", 1, "''")
    assert (causes[2], causes[3], causes[4]) == ("TEXT", 1, "'[]'")
    if source == "v10":
        assert _table_names(db_path) == tables_before
    else:
        assert _table_names(db_path) == _EXPECTED_TABLES


def test_EXC_16_future_schema_marker_refuses_all_paths_without_writing(tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    query_transactions(db_path, readonly=False)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = 12 WHERE component = 'transactions'"
        )
        conn.commit()
    finally:
        conn.close()
    assert _schema_version(db_path) == 12
    file_hash = hashlib.sha256(Path(db_path).read_bytes()).hexdigest()

    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 12"):
        save_transaction(Transaction(reference="ref"), db_path)
    assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash

    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 12"):
        load_transaction("tx-1", db_path, readonly=False)
    assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash

    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 12"):
        load_transaction("tx-1", db_path, readonly=True)
    assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash
