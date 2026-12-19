"""Schema v11 migration and future-schema refusal tests (EXC-13 to EXC-17)."""

import hashlib
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

import rpacore._transaction_schema as transaction_schema_module
from rpacore.cli import main
from rpacore.exceptions import BusinessException, SystemException
from rpacore.persistence import load_transaction, query_transactions, save_transaction
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import Artifact, HistoryEvent, Transaction
from tests.test_persistence import (
    _schema_version,
    create_versioned_db,
    downgrade_current_db_to_v9,
)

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
    "transaction_purges",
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


def _raw_exception_columns(db_path: str) -> list[tuple]:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(
            "SELECT original_exception_class, cause_exception_classes "
            "FROM exceptions ORDER BY id"
        ).fetchall()
    finally:
        conn.close()


@pytest.mark.parametrize(
    "source",
    [
        pytest.param("fresh", id="EXC-13-fresh"),
        pytest.param("v10", id="EXC-13-v10"),
    ],
)
def test_EXC_13_v11_adds_two_exception_columns(tmp_path, source) -> None:
    db_path = str(tmp_path / "tx.db")
    if source == "v10":
        create_versioned_db(db_path, 10)
        assert _schema_version(db_path) == 10
        assert [row[1] for row in _exception_columns(db_path)] == _V10_EXCEPTION_COLUMNS
        tables_before = _table_names(db_path)

    query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 12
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
        assert _table_names(db_path) == tables_before | {"transaction_purges"}
    else:
        assert _table_names(db_path) == _EXPECTED_TABLES


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-16"])
def test_EXC_16_future_schema_marker_refuses_all_paths_without_writing(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    query_transactions(db_path, readonly=False)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = 13 WHERE component = 'transactions'"
        )
        conn.commit()
    finally:
        conn.close()
    assert _schema_version(db_path) == 13
    file_hash = hashlib.sha256(Path(db_path).read_bytes()).hexdigest()

    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 13"):
        save_transaction(Transaction(reference="ref"), db_path)
    assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash

    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 13"):
        load_transaction("tx-1", db_path, readonly=False)
    assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash

    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 13"):
        load_transaction("tx-1", db_path, readonly=True)
    assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash


def _downgrade_current_db_to_v10(db_path: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("ALTER TABLE exceptions DROP COLUMN original_exception_class")
        conn.execute("ALTER TABLE exceptions DROP COLUMN cause_exception_classes")
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = 10 WHERE component = 'transactions'"
        )
        conn.commit()
    finally:
        conn.close()


def _dump_data_tables(db_path: str) -> dict[str, list[tuple]]:
    conn = sqlite3.connect(db_path)
    try:
        dump = {
            table: conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
            for table in (
                "transactions",
                "steps",
                "transaction_history",
                "transaction_metadata",
                "transaction_artifacts",
            )
        }
        dump["exceptions"] = conn.execute(
            f"SELECT {', '.join(_V10_EXCEPTION_COLUMNS)} FROM exceptions ORDER BY id"
        ).fetchall()
        return dump
    finally:
        conn.close()


def _rich_transactions() -> list[Transaction]:
    stamp = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    validate = Step("validate", 1, arguments={"invoice": 42})
    validate.status = Status.SUCCESSFUL
    charge = Step("charge", 2)
    charge.status = Status.SUCCESSFUL
    successful = Transaction(
        id="exc14-ok",
        reference="ok-ref",
        status=Status.SUCCESSFUL,
        created_at=stamp,
        started_at=stamp,
        finished_at=stamp,
        state={"phase": "done"},
        metadata={"run_id": "exc14", "count": 2},
        artifacts=[
            Artifact(
                id="art-ok",
                name="receipt",
                path="receipt.pdf",
                kind="document",
                created_at=stamp,
                metadata={"pages": 1},
            )
        ],
        steps=[validate, charge],
        definition_identity="tests.transaction_schema_v11/v1",
    )
    successful.append_history(HistoryEvent.TRANSACTION_STARTED, status=Status.IN_PROGRESS, timestamp=stamp)
    successful.append_history(HistoryEvent.STEP_STARTED, status=Status.IN_PROGRESS, step=validate, timestamp=stamp)
    successful.append_history(HistoryEvent.STEP_SUCCEEDED, status=Status.SUCCESSFUL, step=validate, timestamp=stamp)
    successful.append_history(HistoryEvent.TRANSACTION_COMPLETED, status=Status.SUCCESSFUL, timestamp=stamp)

    business = BusinessException(
        "bad input",
        action="check",
        retry_number=1,
        occurred_at=stamp,
        screenshot_path="shot-business.png",
        code="acme.input",
    )
    business.original_exception_class = "tests.test_transaction_schema_v11.VendorBusiness"
    business.cause_exception_classes = ("builtins.OSError",)
    system = SystemException(
        "io down",
        action="fetch",
        retry_number=2,
        occurred_at=stamp,
        screenshot_path="shot-system.png",
        code="acme.io",
    )
    system.original_exception_class = "builtins.KeyError"
    system.cause_exception_classes = ("builtins.OSError", "builtins.ValueError")
    check = Step("check", 1, arguments={"doc": "x"})
    check.status = Status.FAILED
    check.exceptions = [business, system]
    later = Step("later", 2)
    later.status = Status.SKIPPED
    failed = Transaction(
        id="exc14-failed",
        reference="failed-ref",
        status=Status.FAILED,
        retry_count=2,
        created_at=stamp,
        started_at=stamp,
        finished_at=stamp,
        state={"phase": "failed"},
        metadata={"run_id": "exc14"},
        artifacts=[
            Artifact(
                id="art-failed",
                name="dump",
                path="dump.json",
                kind="diagnostic",
                created_at=stamp,
                metadata={"reason": "exc14"},
            )
        ],
        steps=[check, later],
        definition_identity="tests.transaction_schema_v11/v1",
    )
    failed.append_history(HistoryEvent.TRANSACTION_STARTED, status=Status.IN_PROGRESS, timestamp=stamp)
    failed.append_history(HistoryEvent.STEP_FAILED, status=Status.FAILED, step=check, retry_number=2, timestamp=stamp)
    failed.append_history(HistoryEvent.STEP_SKIPPED, status=Status.SKIPPED, step=later, retry_number=2, timestamp=stamp)
    failed.append_history(HistoryEvent.TRANSACTION_COMPLETED, status=Status.FAILED, retry_number=2, timestamp=stamp)
    return [successful, failed]


def test_EXC_14_v10_migration_preserves_every_row(tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    for transaction in _rich_transactions():
        save_transaction(transaction, db_path)
    _downgrade_current_db_to_v10(db_path)
    assert _schema_version(db_path) == 10
    assert [row[1] for row in _exception_columns(db_path)] == _V10_EXCEPTION_COLUMNS
    before = _dump_data_tables(db_path)
    assert {table: len(rows) for table, rows in before.items()} == {
        "transactions": 2,
        "steps": 4,
        "transaction_history": 8,
        "transaction_metadata": 3,
        "transaction_artifacts": 2,
        "exceptions": 2,
    }
    tables_before = _table_names(db_path)

    query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 12
    assert _table_names(db_path) == tables_before | {"transaction_purges"}
    assert _dump_data_tables(db_path) == before
    assert _raw_exception_columns(db_path) == [("", "[]")] * len(before["exceptions"])

    loaded = load_transaction("exc14-failed", db_path, readonly=True)
    assert [
        (exc.original_exception_class, exc.cause_exception_classes)
        for exc in loaded.steps[0].exceptions
    ] == [("", ()), ("", ())]


@pytest.mark.parametrize(
    "version",
    [pytest.param(version, id=f"EXC-14-v{version}") for version in range(1, 10)],
)
def test_EXC_14_earlier_sources_reach_v11(tmp_path, version) -> None:
    db_path = str(tmp_path / "tx.db")
    create_versioned_db(db_path, version)
    assert _schema_version(db_path) == version

    query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 12


def test_EXC_14_rich_v9_source_loads_with_empty_classes(tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    for transaction in _rich_transactions():
        save_transaction(transaction, db_path)
    downgrade_current_db_to_v9(db_path)
    assert _schema_version(db_path) == 9

    query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 12
    loaded = load_transaction("exc14-failed", db_path, readonly=True)
    loaded_exceptions = loaded.steps[0].exceptions
    assert [(str(exc), exc.code) for exc in loaded_exceptions] == [
        ("bad input", "acme.input"),
        ("io down", "acme.io"),
    ]
    assert [
        (exc.original_exception_class, exc.cause_exception_classes)
        for exc in loaded_exceptions
    ] == [("", ()), ("", ())]
    assert _raw_exception_columns(db_path) == [("", "[]"), ("", "[]")]


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-15"])
def test_EXC_15_failed_v11_migration_rolls_back(_exc_id, tmp_path, monkeypatch) -> None:
    db_path = str(tmp_path / "tx.db")
    for transaction in _rich_transactions():
        save_transaction(transaction, db_path)
    _downgrade_current_db_to_v10(db_path)
    assert _schema_version(db_path) == 10
    before = _dump_data_tables(db_path)
    tables_before = _table_names(db_path)
    real_migration = transaction_schema_module._migrate_transactions_to_v11

    def failing_migration(conn) -> None:
        real_migration(conn)
        raise RuntimeError("v11 migration boom")

    monkeypatch.setattr(
        transaction_schema_module, "_migrate_transactions_to_v11", failing_migration
    )

    with pytest.raises(RuntimeError, match="v11 migration boom"):
        query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 10
    assert [row[1] for row in _exception_columns(db_path)] == _V10_EXCEPTION_COLUMNS
    assert _table_names(db_path) == tables_before
    assert _dump_data_tables(db_path) == before

    monkeypatch.undo()
    query_transactions(db_path, readonly=False)

    assert _schema_version(db_path) == 12
    assert _raw_exception_columns(db_path) == [("", "[]")] * len(before["exceptions"])
    assert load_transaction("exc14-failed", db_path, readonly=True).steps[0].exceptions


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-17"])
def test_EXC_17_v10_inspection_refuses_without_writing(_exc_id, tmp_path, capsys) -> None:
    db_path = str(tmp_path / "tx.db")
    transaction_id = create_versioned_db(db_path, 10)
    assert _schema_version(db_path) == 10
    unsupported = (
        "Unsupported transaction schema version 10; expected 12; "
        "inspection does not migrate databases"
    )
    file_hash = hashlib.sha256(Path(db_path).read_bytes()).hexdigest()

    with pytest.raises(RuntimeError, match="Unsupported transaction schema version 10"):
        load_transaction(transaction_id, db_path, readonly=True)
    assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash

    for argv in (
        ["transaction", "show", "--db", db_path, transaction_id],
        ["transaction", "list", "--db", db_path],
        ["transaction", "export", "--db", db_path, "--format", "json"],
        [
            "transaction",
            "export",
            "--db",
            db_path,
            "--format",
            "json",
            "--transaction-id",
            transaction_id,
        ],
        [
            "transaction",
            "export",
            "--db",
            db_path,
            "--format",
            "ndjson",
            "--transaction-id",
            transaction_id,
        ],
    ):
        capsys.readouterr()
        assert main(argv) == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert unsupported in captured.err
        assert hashlib.sha256(Path(db_path).read_bytes()).hexdigest() == file_hash
