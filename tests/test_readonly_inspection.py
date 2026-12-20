"""Explicit transaction migration and read-only inspection contracts (P10-181)."""

import ast
import inspect
import logging
import sqlite3
import time
import warnings
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

import rpacore
import rpacore._sqlite as sqlite_module
import rpacore._transaction_schema as transaction_schema_module
import rpacore.persistence as persistence_module
import rpacore.runner as runner_module
from rpacore import (
    Transaction,
    TransactionDatabaseMigration,
    list_transactions,
    load_transaction,
    migrate_transaction_database,
    purge_transactions,
    query_queue_items,
    query_transactions,
    save_transaction,
)
from rpacore.persistence import iter_transactions
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.queue import QueueItem, SqliteQueue
from rpacore.recovery import resume_transaction
from rpacore.runner import run_queue_loop
from rpacore.status import Status
from rpacore.step import Step
from tests.test_persistence import create_legacy_db, create_versioned_db


def snapshot(path):
    """Include absent sidecars, before the first inspection connection."""
    return {
        suffix: candidate.read_bytes() if candidate.exists() else None
        for suffix in ("", "-journal", "-wal", "-shm")
        for candidate in (Path(f"{path}{suffix}"),)
    }


def transaction_version(path) -> int:
    conn = sqlite3.connect(path)
    try:
        row = conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'transactions'"
        ).fetchone()
        return int(row[0])
    finally:
        conn.close()


def journal_mode(path) -> str:
    conn = sqlite3.connect(path)
    try:
        return str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    finally:
        conn.close()


def switch_to_wal(path) -> None:
    conn = sqlite3.connect(path)
    try:
        assert str(conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]).lower() == "wal"
    finally:
        conn.close()


def sqlite_master_rows(path):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name, tbl_name"
        ).fetchall()
    finally:
        conn.close()


def table_rows(path) -> dict[str, list[tuple]]:
    conn = sqlite3.connect(path)
    try:
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
            ).fetchall()
        ]
        rows = {}
        for table in tables:
            quoted = '"' + table.replace('"', '""') + '"'
            rows[table] = sorted(conn.execute(f"SELECT * FROM {quoted}"), key=repr)
        return rows
    finally:
        conn.close()


# Each public inspection call in its default mode, consuming iter_transactions.
DEFAULT_READERS = {
    "load": lambda path: load_transaction("any", path),
    "list": list_transactions,
    "iter": lambda path: list(iter_transactions(path)),
    "query": query_transactions,
}


@pytest.mark.parametrize(
    "source_version",
    [0, *range(1, 12)],
    ids=lambda version: "MIG-01-legacy" if version == 0 else f"MIG-01-v{version}",
)
def test_mig_01_older_schema_migrates_and_reports(source_version, tmp_path) -> None:
    db_path = str(tmp_path / "transactions.db")
    if source_version == 0:
        transaction_id = create_legacy_db(db_path)
    else:
        transaction_id = create_versioned_db(db_path, source_version)

    result = migrate_transaction_database(db_path)

    assert result == TransactionDatabaseMigration(
        previous_version=source_version, current_version=12, journal_converted=False
    )
    assert result.migrated is True
    assert transaction_version(db_path) == 12
    loaded = load_transaction(transaction_id, db_path)
    assert loaded.id == transaction_id


def _unexpected_journal_pragma(connection) -> str:
    raise AssertionError("a current rollback-journal database must not run a journal pragma")


@pytest.mark.parametrize("held_write", [False, True], ids=["MIG-02", "MIG-02-held-write"])
def test_mig_02_current_database_left_unchanged(
    held_write, tmp_path, monkeypatch
) -> None:
    path = tmp_path / "transactions.db"
    transaction = Transaction(
        reference="current", definition_identity="tests.readonly/v1"
    )
    save_transaction(transaction, str(path))
    monkeypatch.setattr(
        persistence_module, "configure_rollback_journal", _unexpected_journal_pragma
    )

    if not held_write:
        before = snapshot(path)
        result = migrate_transaction_database(str(path))

        assert result == TransactionDatabaseMigration(12, 12, False)
        assert result.migrated is False
        assert result.journal_converted is False
        assert snapshot(path) == before
        return

    holder = sqlite3.connect(path, isolation_level=None, timeout=1)
    try:
        holder.execute("BEGIN IMMEDIATE")
        holder.execute(
            "INSERT INTO transactions "
            "(id, reference, status, retry_count, created_at, created_at_utc, state) "
            "VALUES ('held', 'held', 'pending', 0, '', '', '{}')"
        )
        before = snapshot(path)
        result = migrate_transaction_database(str(path))

        assert snapshot(path) == before
        assert result == TransactionDatabaseMigration(12, 12, False)
        holder.execute("COMMIT")
    finally:
        holder.close()

    conn = sqlite3.connect(path)
    try:
        assert conn.execute("SELECT 1 FROM transactions WHERE id = 'held'").fetchone()
    finally:
        conn.close()


@pytest.mark.parametrize("scenario", ["missing", "race"], ids=["MIG-03-missing", "MIG-03-race"])
def test_mig_03_missing_path_creates_nothing(scenario, tmp_path, monkeypatch) -> None:
    path = tmp_path / "missing.db"

    if scenario == "missing":
        with pytest.raises(FileNotFoundError) as excinfo:
            migrate_transaction_database(str(path))
        assert str(path.resolve()) in str(excinfo.value)
    else:
        real_is_file = Path.is_file

        def is_file(candidate):
            return True if candidate == path.resolve() else real_is_file(candidate)

        monkeypatch.setattr(sqlite_module.Path, "is_file", is_file)
        with pytest.raises(sqlite3.OperationalError):
            migrate_transaction_database(str(path))

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "bad_path", [42, "  ", ":memory:"], ids=["MIG-09-type", "MIG-09-blank", "MIG-09-memory"]
)
def test_mig_09_invalid_path_refused_before_io(bad_path, monkeypatch) -> None:
    with pytest.raises((TypeError, ValueError)) as expected:
        load_transaction("x", bad_path, readonly=False)

    def fail_if_called(*args, **kwargs):
        raise AssertionError("connect_sqlite must not be called for an invalid path")

    monkeypatch.setattr(persistence_module, "connect_sqlite", fail_if_called)
    with pytest.raises((TypeError, ValueError)) as refused:
        migrate_transaction_database(bad_path)

    assert type(refused.value) is type(expected.value)
    assert str(refused.value) == str(expected.value)


def test_mig_03_not_sqlite_file_refused_unchanged(tmp_path) -> None:
    path = tmp_path / "garbage.db"
    path.write_bytes(b"x" * 4096)
    before = snapshot(path)

    with pytest.raises(RuntimeError) as excinfo:
        migrate_transaction_database(str(path))

    assert str(excinfo.value) == f"Transaction database is not an SQLite database: {path}"
    assert snapshot(path) == before


def test_mig_01_empty_file_initialized(tmp_path) -> None:
    path = tmp_path / "empty.db"
    path.write_bytes(b"")

    result = migrate_transaction_database(str(path))

    assert result == TransactionDatabaseMigration(0, 12, False)
    assert transaction_version(path) == 12
    assert list_transactions(str(path)) == []


def test_mig_10_public_exports() -> None:
    assert rpacore.migrate_transaction_database is persistence_module.migrate_transaction_database
    assert rpacore.TransactionDatabaseMigration is persistence_module.TransactionDatabaseMigration
    assert "migrate_transaction_database" in rpacore.__all__
    assert "TransactionDatabaseMigration" in rpacore.__all__


def _make_future_db(path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE rpacore_schema_versions ("
            "component TEXT PRIMARY KEY, version INTEGER NOT NULL)"
        )
        conn.execute("INSERT INTO rpacore_schema_versions VALUES ('transactions', 99)")
        conn.commit()
    finally:
        conn.close()


def _make_unknown_component_db(path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE rpacore_schema_versions ("
            "component TEXT PRIMARY KEY, version INTEGER NOT NULL)"
        )
        conn.execute("INSERT INTO rpacore_schema_versions VALUES ('mystery', 1)")
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("scenario", "message"),
    [
        ("future", "transaction schema version 99"),
        ("unknown-component", "schema component 'mystery'"),
        ("future-wal", "transaction schema version 99"),
    ],
    ids=["MIG-04-future", "MIG-04-unknown-component", "MIG-04-future-wal"],
)
def test_mig_04_future_or_unknown_schema_refused(scenario, message, tmp_path) -> None:
    path = tmp_path / "transactions.db"
    if scenario == "unknown-component":
        _make_unknown_component_db(path)
    else:
        _make_future_db(path)
    if scenario == "future-wal":
        switch_to_wal(path)

    before = snapshot(path)
    with pytest.raises(RuntimeError, match=message):
        migrate_transaction_database(str(path))

    assert snapshot(path) == before
    if scenario == "future-wal":
        assert journal_mode(path) == "wal"


@pytest.mark.parametrize(
    "failure", ["steps-collision", "late-step"], ids=["MIG-05", "MIG-05-late-step"]
)
def test_mig_05_failed_step_rolls_back(failure, tmp_path, monkeypatch) -> None:
    path = str(tmp_path / "transactions.db")
    create_versioned_db(path, 9)
    if failure == "steps-collision":
        # The v10 migration refuses a database that still has the pre-v10 steps table.
        conn = sqlite3.connect(path)
        try:
            conn.execute("CREATE TABLE steps (id TEXT PRIMARY KEY)")
            conn.commit()
        finally:
            conn.close()
        expected = "both steps and skills exist"
    else:
        # Fail after v10 has already changed the schema, so rollback is proven.
        def fail_late(connection) -> None:
            raise RuntimeError("forced late migration failure")

        monkeypatch.setattr(transaction_schema_module, "_migrate_transactions_to_v11", fail_late)
        expected = "forced late migration failure"

    before = snapshot(path)
    master_before = sqlite_master_rows(path)
    rows_before = table_rows(path)

    with pytest.raises(RuntimeError, match=expected):
        migrate_transaction_database(path)

    assert transaction_version(path) == 9
    assert sqlite_master_rows(path) == master_before
    assert table_rows(path) == rows_before
    assert snapshot(path) == before


def test_mig_06_wal_database_converted_and_migrated(tmp_path) -> None:
    path = tmp_path / "transactions.db"
    transaction_id = create_versioned_db(str(path), 11)
    switch_to_wal(path)

    result = migrate_transaction_database(str(path))

    assert result == TransactionDatabaseMigration(11, 12, True)
    assert result.migrated is True
    assert result.journal_converted is True
    assert journal_mode(path) == "delete"
    assert load_transaction(transaction_id, str(path)).id == transaction_id
    assert not Path(f"{path}-wal").exists()
    assert not Path(f"{path}-shm").exists()


def test_mig_11_current_wal_database_converted(tmp_path) -> None:
    path = tmp_path / "transactions.db"
    transaction = Transaction(reference="current", definition_identity="tests.readonly/v1")
    save_transaction(transaction, str(path))
    switch_to_wal(path)

    result = migrate_transaction_database(str(path))

    assert result == TransactionDatabaseMigration(12, 12, True)
    assert result.migrated is False
    assert result.journal_converted is True
    assert journal_mode(path) == "delete"
    assert load_transaction(transaction.id, str(path)).id == transaction.id
    assert not Path(f"{path}-wal").exists()
    assert not Path(f"{path}-shm").exists()


def test_mig_07_peer_migration_reports_not_migrated(tmp_path, monkeypatch) -> None:
    """A peer migrates between our unlocked probe and BEGIN IMMEDIATE.

    The outer call must report previous_version 12 with migrated False: its
    first read (11) is stale by the time it takes the write lock and re-reads.
    """
    path = str(tmp_path / "transactions.db")
    create_versioned_db(path, 11)
    real_ensure_supported_schema = transaction_schema_module.ensure_supported_schema
    state = {"in_peer": False, "done": False}
    first_reads: list[int] = []

    def wrapper(conn, *, component, supported_version, label=None):
        version = real_ensure_supported_schema(
            conn,
            component=component,
            supported_version=supported_version,
            label=label,
        )
        if state["in_peer"] or state["done"] or component != "transactions":
            return version
        first_reads.append(version)
        state["in_peer"] = True
        try:
            migrate_transaction_database(path)
        finally:
            state["in_peer"] = False
            state["done"] = True
        return version

    monkeypatch.setattr(transaction_schema_module, "ensure_supported_schema", wrapper)

    result = migrate_transaction_database(path)

    assert first_reads == [11]
    assert result.previous_version == 12
    assert result.migrated is False
    assert transaction_version(path) == 12


def test_mig_08_held_write_lock_fails_visibly(tmp_path) -> None:
    path = tmp_path / "transactions.db"
    create_versioned_db(str(path), 11)
    holder = sqlite3.connect(path, isolation_level=None, timeout=1)
    try:
        holder.execute("BEGIN IMMEDIATE")
        holder.execute(
            "INSERT INTO transactions (id, reference, status, retry_count, created_at) "
            "VALUES ('held', 'held', 'pending', 0, '')"
        )

        with pytest.raises(sqlite3.OperationalError, match="locked"):
            migrate_transaction_database(str(path))
    finally:
        if holder.in_transaction:
            holder.rollback()
        holder.close()

    assert transaction_version(path) == 11


def test_rdo_01_probe_p3_creates_nothing(tmp_path) -> None:
    path = tmp_path / "typo.db"

    with pytest.raises(FileNotFoundError) as excinfo:
        load_transaction("nope", str(path))

    assert str(path.resolve()) in str(excinfo.value)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("reader", ["list", "iter"], ids=["RDO-02-list", "RDO-02-iter"])
def test_rdo_02_missing_path_list_iter_create_nothing(reader, tmp_path) -> None:
    path = tmp_path / "typo.db"
    assert not path.exists()

    if reader == "list":
        with pytest.raises(FileNotFoundError) as excinfo:
            list_transactions(str(path))
        assert str(path.resolve()) in str(excinfo.value)
    else:
        iterator = iter_transactions(str(path))
        assert not path.exists()
        with pytest.raises(FileNotFoundError) as excinfo:
            list(iterator)
        assert str(path.resolve()) in str(excinfo.value)

    assert not path.exists()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "reader", ["load", "list", "iter"], ids=lambda reader: f"RDO-03-{reader}"
)
def test_rdo_03_current_database_read_without_writing(reader, tmp_path) -> None:
    source_path = tmp_path / "source.db"
    transactions = [
        Transaction(reference=f"current-{index}", definition_identity="tests.readonly/v1")
        for index in range(3)
    ]
    for transaction in transactions:
        save_transaction(transaction, str(source_path))
    data = source_path.read_bytes()
    default_path = tmp_path / "default.db"
    explicit_path = tmp_path / "explicit.db"
    default_path.write_bytes(data)
    explicit_path.write_bytes(data)
    expected_ids = {transaction.id for transaction in transactions}

    before = snapshot(default_path)
    explicit_before = snapshot(explicit_path)
    if reader == "load":
        default_result = load_transaction(transactions[0].id, str(default_path))
        explicit_result = load_transaction(
            transactions[0].id, str(explicit_path), readonly=False
        )
        assert default_result.id == transactions[0].id
    elif reader == "list":
        default_result = list_transactions(str(default_path))
        explicit_result = list_transactions(str(explicit_path), readonly=False)
        assert len(default_result) == len(transactions)
        assert {transaction.id for transaction in default_result} == expected_ids
        assert [transaction.id for transaction in default_result] == [
            transaction.id for transaction in explicit_result
        ]
    else:
        default_result = list(iter_transactions(str(default_path)))
        explicit_result = list(iter_transactions(str(explicit_path), readonly=False))
        assert len(default_result) == len(transactions)
        assert {transaction.id for transaction in default_result} == expected_ids
        assert [transaction.id for transaction in default_result] == [
            transaction.id for transaction in explicit_result
        ]

    assert default_result == explicit_result
    assert snapshot(default_path) == before
    assert snapshot(explicit_path) == explicit_before


@pytest.mark.parametrize(
    ("reader", "source_version"),
    [
        pytest.param(
            reader,
            version,
            id=f"RDO-05-{reader}-{'legacy' if version == 0 else f'v{version}'}",
        )
        for reader in ("load", "list", "iter", "query")
        for version in (0, 1, 11)
    ],
)
def test_rdo_05_older_schema_refused_with_remedy(reader, source_version, tmp_path) -> None:
    path = tmp_path / "transactions.db"
    if source_version == 0:
        create_legacy_db(str(path))
    else:
        create_versioned_db(str(path), source_version)
    before = snapshot(path)

    with pytest.raises(RuntimeError) as excinfo:
        DEFAULT_READERS[reader](str(path))

    assert type(excinfo.value) is RuntimeError
    message = str(excinfo.value)
    assert message.startswith(
        f"Unsupported transaction schema version {source_version}; expected 12"
    )
    assert "inspection does not migrate databases" in message
    assert "call migrate_transaction_database()" in message
    assert snapshot(path) == before


@pytest.mark.parametrize(
    ("reader", "state"),
    [
        pytest.param(reader, state, id=f"RDO-08-{reader}-{state}")
        for reader in ("load", "list", "iter", "query")
        for state in ("missing", "v11")
    ],
)
def test_rdo_08_explicit_writer_creates_or_migrates(reader, state, tmp_path) -> None:
    path = tmp_path / "transactions.db"

    if state == "missing":
        assert not path.exists()
        if reader == "load":
            with pytest.raises(KeyError):
                load_transaction("nope", str(path), readonly=False)
        elif reader == "list":
            assert list_transactions(str(path), readonly=False) == []
        elif reader == "iter":
            assert list(iter_transactions(str(path), readonly=False)) == []
        else:
            page = query_transactions(str(path), readonly=False)
            assert page.transactions == ()
            assert page.has_more is False
            assert page.next_cursor is None
            assert page.format_version == 1
        assert path.is_file()
    else:
        transaction_id = create_versioned_db(str(path), 11)
        if reader == "load":
            loaded = load_transaction(transaction_id, str(path), readonly=False)
            assert loaded.id == transaction_id
            assert loaded.reference == "v1-ref"
        elif reader == "list":
            result = list_transactions(str(path), readonly=False)
            assert len(result) == 1
            assert result[0].id == transaction_id
            assert result[0].reference == "v1-ref"
        elif reader == "iter":
            result = list(iter_transactions(str(path), readonly=False))
            assert len(result) == 1
            assert result[0].id == transaction_id
            assert result[0].reference == "v1-ref"
        else:
            page = query_transactions(str(path), readonly=False)
            assert len(page.transactions) == 1
            assert page.transactions[0].id == transaction_id
            assert page.transactions[0].reference == "v1-ref"
            assert page.has_more is False
            assert page.next_cursor is None
            assert page.format_version == 1
        assert path.is_file()

    assert transaction_version(path) == 12


@pytest.mark.parametrize(
    "reader", ["load", "list", "iter"], ids=lambda reader: f"RDO-04-{reader}"
)
def test_rdo_04_reads_beside_held_write_transaction(reader, tmp_path) -> None:
    path = tmp_path / "transactions.db"
    committed = [
        Transaction(reference=f"committed-{index}", definition_identity="tests.readonly/v1")
        for index in range(2)
    ]
    for transaction in committed:
        save_transaction(transaction, str(path))

    holder = sqlite3.connect(path, isolation_level=None, timeout=1)
    try:
        holder.execute("BEGIN IMMEDIATE")
        holder.execute(
            "INSERT INTO transactions "
            "(id, reference, status, retry_count, created_at, created_at_utc, state) "
            "VALUES ('held', 'held', 'pending', 0, '', '', '{}')"
        )

        started = time.monotonic()
        if reader == "load":
            result = [load_transaction(transaction.id, str(path)) for transaction in committed]
        elif reader == "list":
            result = list_transactions(str(path))
        else:
            result = list(iter_transactions(str(path)))
        elapsed = time.monotonic() - started

        holder.execute("COMMIT")
    finally:
        holder.close()

    assert elapsed < 1
    assert len(result) == len(committed)
    assert {transaction.id for transaction in result} == {transaction.id for transaction in committed}
    assert {transaction.reference for transaction in result} == {
        transaction.reference for transaction in committed
    }
    assert "held" not in {transaction.id for transaction in result}
    refreshed = list_transactions(str(path))
    assert "held" in {transaction.id for transaction in refreshed}
    assert len(refreshed) == len(committed) + 1


def test_rdo_11_readonly_signature() -> None:
    for function in (
        load_transaction,
        list_transactions,
        iter_transactions,
        query_transactions,
    ):
        signature = inspect.signature(function)
        assert "readonly" in signature.parameters
        parameter = signature.parameters["readonly"]
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
        assert parameter.default is True
        assert parameter.annotation in (bool, "bool")


@pytest.mark.parametrize(
    ("reader", "value"),
    [
        pytest.param(reader, value, id=f"RDO-10-{reader}-{value}")
        for reader in ("load", "list", "iter", "query")
        for value in (None, 0, 1, "yes")
    ],
)
def test_rdo_10_non_bool_readonly_refused_before_io(reader, value, tmp_path) -> None:
    path = tmp_path / "typo.db"
    assert not path.exists()

    with pytest.raises(TypeError) as excinfo:
        if reader == "load":
            load_transaction("nope", str(path), readonly=value)
        elif reader == "list":
            list_transactions(str(path), readonly=value)
        elif reader == "iter":
            iterator = iter_transactions(str(path), readonly=value)
            assert not path.exists()
            list(iterator)
        else:
            query_transactions(str(path), readonly=value)

    assert str(excinfo.value).startswith("readonly expected bool")
    assert type(value).__name__ in str(excinfo.value)
    assert repr(value) in str(excinfo.value)
    assert not path.exists()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "reader",
    ["load-default", "load-readonly", "list", "iter", "query"],
    ids=lambda reader: f"RDO-06-{reader}",
)
def test_rdo_06_wal_refused_before_open(reader, tmp_path) -> None:
    path = tmp_path / "transactions.db"
    transaction = Transaction(reference="wal", definition_identity="tests.readonly/v1")
    save_transaction(transaction, str(path))
    switch_to_wal(path)
    assert not Path(f"{path}-wal").exists()
    before = snapshot(path)

    with pytest.raises(RuntimeError) as excinfo:
        if reader == "load-default":
            load_transaction(transaction.id, str(path))
        elif reader == "load-readonly":
            load_transaction(transaction.id, str(path), readonly=True)
        else:
            DEFAULT_READERS[reader](str(path))

    assert type(excinfo.value) is RuntimeError
    message = str(excinfo.value)
    assert "uses the WAL journal" in message
    assert "migrate_transaction_database" in message
    assert snapshot(path) == before
    assert not Path(f"{path}-wal").exists()
    assert not Path(f"{path}-shm").exists()


@pytest.mark.parametrize("component", ["queue", "purge"], ids=["RDO-06-queue", "RDO-06-purge"])
def test_rdo_06_queue_and_purge_messages_unchanged(component, tmp_path) -> None:
    if component == "queue":
        path = tmp_path / "queue.db"
        queue = SqliteQueue({"db_path": str(path)})
        queue.add(QueueItem(reference="queued", payload={}))
        switch_to_wal(path)
        before = snapshot(path)
        with pytest.raises(RuntimeError) as excinfo:
            query_queue_items(str(path))
        expected = (
            f"Queue database uses the WAL journal, which read-only inspection "
            f"does not open: {path}"
        )
    else:
        path = tmp_path / "transactions.db"
        save_transaction(
            Transaction(reference="wal", definition_identity="tests.readonly/v1"),
            str(path),
        )
        switch_to_wal(path)
        before = snapshot(path)
        with pytest.raises(RuntimeError) as excinfo:
            purge_transactions(
                str(path),
                finished_before=datetime.now(timezone.utc),
                queue_db_path=None,
                dry_run=True,
            )
        expected = (
            f"Transaction database uses the WAL journal, which a dry run "
            f"does not open: {path}"
        )

    assert str(excinfo.value) == expected
    assert snapshot(path) == before


@pytest.mark.parametrize("reader", list(DEFAULT_READERS), ids=lambda reader: f"RDO-07-{reader}")
def test_rdo_07_not_sqlite_refused(reader, tmp_path) -> None:
    path = tmp_path / "garbage.db"
    path.write_bytes(b"x" * 4096)
    before = path.read_bytes()

    with pytest.raises(RuntimeError) as excinfo:
        DEFAULT_READERS[reader](str(path))

    assert str(excinfo.value) == f"Transaction database is not an SQLite database: {path}"
    assert path.read_bytes() == before
    assert not Path(f"{path}-wal").exists()
    assert not Path(f"{path}-shm").exists()


def test_rdo_07_empty_file_refused(tmp_path) -> None:
    path = tmp_path / "empty.db"
    path.write_bytes(b"")

    with pytest.raises(RuntimeError) as excinfo:
        load_transaction("any", str(path))

    assert str(excinfo.value) == f"Transaction database is not an SQLite database: {path}"
    assert path.read_bytes() == b""


def test_rdo_03_listing_probes_header_once(tmp_path, monkeypatch) -> None:
    path = str(tmp_path / "transactions.db")
    for index in range(3):
        save_transaction(
            Transaction(reference=f"t{index}", definition_identity="tests.readonly/v1"), path
        )
    calls = []
    real_probe = persistence_module.require_rollback_journal_header

    def counting_probe(*args, **kwargs):
        calls.append(args)
        return real_probe(*args, **kwargs)

    monkeypatch.setattr(persistence_module, "require_rollback_journal_header", counting_probe)

    assert len(list_transactions(path)) == 3
    assert len(list(iter_transactions(path))) == 3
    assert len(calls) == 2


class _NoopStep(Step):
    def __init__(self) -> None:
        super().__init__("noop", 1)

    def execute(self, ctx) -> None:
        pass


def _downgrade_to_v11(path) -> None:
    """Undo exactly what the v12 migration adds, as the installed smoke does."""
    conn = sqlite3.connect(path)
    try:
        conn.execute("DROP TABLE transaction_purges")
        conn.execute("DROP INDEX idx_exceptions_step_id")
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = 11 WHERE component = 'transactions'"
        )
        conn.commit()
    finally:
        conn.close()
    assert transaction_version(path) == 11


@pytest.mark.parametrize(
    "scenario",
    ["save-missing", "resume-v11", "bound-load-v11", "queue-loop-missing", "queue-loop-v11"],
    ids=[
        "RDO-12-save-missing",
        "RDO-12-resume-v11",
        "RDO-12-bound-load-v11",
        "RDO-12-queue-loop-missing",
        "RDO-12-queue-loop-v11",
    ],
)
def test_rdo_12_rpacore_writers_still_create_and_migrate(scenario, tmp_path) -> None:
    path = tmp_path / "transactions.db"

    if scenario == "save-missing":
        save_transaction(
            Transaction(reference="saved", definition_identity="tests.readonly/v1"),
            str(path),
        )
    elif scenario == "resume-v11":
        step = Step("interrupted", 1)
        step.status = Status.IN_PROGRESS
        transaction = Transaction(
            reference="resume",
            definition_identity="tests.readonly/v1",
            status=Status.IN_PROGRESS,
            steps=[step],
        )
        save_transaction(transaction, str(path))
        _downgrade_to_v11(path)

        resumed = resume_transaction(
            transaction.id,
            [Step("interrupted", 1)],
            definition_identity=transaction.definition_identity,
            db_path=str(path),
        )

        assert resumed.id == transaction.id
    elif scenario == "bound-load-v11":
        transaction = Transaction(reference="bound", definition_identity="tests.readonly/v1")
        save_transaction(transaction, str(path))
        _downgrade_to_v11(path)

        loaded, revision = runner_module._load_bound_transaction_with_retries(
            transaction.id,
            db_path=str(path),
            log=logging.getLogger(__name__),
            queue_item_id="item-1",
            worker_id="worker-1",
            clock=runner_module._SYSTEM_CLOCK,
        )

        assert loaded.id == transaction.id
        conn = sqlite3.connect(path)
        try:
            stored_revision = conn.execute(
                "SELECT revision FROM transactions WHERE id = ?", (transaction.id,)
            ).fetchone()[0]
        finally:
            conn.close()
        assert revision == stored_revision
    else:
        if scenario == "queue-loop-v11":
            save_transaction(
                Transaction(reference="seed", definition_identity="tests.readonly/v1"),
                str(path),
            )
            _downgrade_to_v11(path)
        queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
        queue.add(QueueItem(reference="queued", payload={}))

        summary = run_queue_loop(
            queue,
            Engine(max_retries=0),
            lambda item: Transaction(
                reference=item.reference,
                definition_identity="tests.readonly/v1",
                steps=[_NoopStep()],
            ),
            {},
            EnvCredentialProvider(),
            transaction_db_path=str(path),
        )

        assert summary.completed == 1

    assert transaction_version(path) == 12


def test_rdo_12_internal_calls_pass_readonly() -> None:
    names = {
        "load_transaction",
        "list_transactions",
        "iter_transactions",
        "query_transactions",
        "_load_transaction_with_revision",
    }
    root = Path(__file__).resolve().parents[1] / "rpacore"
    bad: list[str] = []
    seen: set[str] = set()
    trees = {}
    for source in root.rglob("*.py"):
        tree = ast.parse(source.read_text(encoding="utf-8"))
        trees[source.name] = tree
        for call in ast.walk(tree):
            if not isinstance(call, ast.Call):
                continue
            name = getattr(call.func, "id", getattr(call.func, "attr", None))
            if name in names:
                seen.add(name)
                if not any(keyword.arg == "readonly" for keyword in call.keywords):
                    bad.append(f"{source}:{call.lineno}")

    assert bad == []
    # Guard against the name extraction silently matching nothing.
    assert seen
    cli_queries = [
        call
        for call in ast.walk(trees["_transaction_cli.py"])
        if isinstance(call, ast.Call) and getattr(call.func, "id", None) == "query_transactions"
    ]
    assert len(cli_queries) == 1
    readonly = {keyword.arg: keyword.value for keyword in cli_queries[0].keywords}["readonly"]
    assert isinstance(readonly, ast.Constant) and readonly.value is True


@pytest.mark.parametrize(
    "reader,readonly",
    [("list", True), ("list", False), ("iter", True), ("iter", False)],
    ids=[
        "SINCE-01-list-readonly",
        "SINCE-01-list-writer",
        "SINCE-01-iter-readonly",
        "SINCE-01-iter-writer",
    ],
)
def test_since_01_naive_datetime_refused_before_open(reader, readonly, tmp_path) -> None:
    path = tmp_path / "transactions.db"

    with pytest.raises(ValueError) as excinfo:
        if reader == "list":
            list_transactions(str(path), since=datetime(2026, 1, 1), readonly=readonly)
        else:
            list(iter_transactions(str(path), since=datetime(2026, 1, 1), readonly=readonly))

    assert str(excinfo.value) == "since must be timezone-aware"
    assert type(excinfo.value) is ValueError
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "reader,readonly",
    [("list", True), ("list", False), ("iter", True), ("iter", False)],
    ids=[
        "SINCE-02-list",
        "SINCE-02-list-writer",
        "SINCE-02-iter",
        "SINCE-02-iter-writer",
    ],
)
def test_since_02_date_refused_before_open(reader, readonly, tmp_path) -> None:
    path = tmp_path / "transactions.db"

    with pytest.raises(TypeError) as excinfo:
        if reader == "list":
            list_transactions(str(path), since=date(2026, 1, 1), readonly=readonly)
        else:
            list(iter_transactions(str(path), since=date(2026, 1, 1), readonly=readonly))

    assert str(excinfo.value) == "since must be datetime or None"
    assert type(excinfo.value) is TypeError
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("reader", ["list", "iter"], ids=["SINCE-03-list", "SINCE-03-iter"])
def test_since_03_aware_since_selects_by_utc(reader, tmp_path) -> None:
    path = tmp_path / "transactions.db"
    transaction = Transaction(
        reference="at-noon",
        definition_identity="tests.readonly/v1",
        created_at=datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc),
    )
    save_transaction(transaction, str(path))
    west = timezone(timedelta(hours=-3))

    def ids(since):
        if reader == "list":
            return [t.id for t in list_transactions(str(path), since=since)]
        return [t.id for t in iter_transactions(str(path), since=since)]

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert ids(datetime(2026, 1, 1, 10, 0, tzinfo=west)) == []
        assert ids(datetime(2026, 1, 1, 13, 0, tzinfo=timezone.utc)) == []
        assert ids(datetime(2026, 1, 1, 11, 0, tzinfo=timezone.utc)) == [transaction.id]

    assert [w for w in caught if w.category is FutureWarning] == []


@pytest.mark.parametrize(
    "scenario",
    ["default-current", "writer-missing", "writer-v11"],
    ids=["RDO-09-default-current", "RDO-09-writer-missing", "RDO-09-writer-v11"],
)
def test_rdo_09_no_future_warning_in_any_mode(scenario, tmp_path) -> None:
    path = tmp_path / "transactions.db"
    readonly = scenario == "default-current"
    transaction = Transaction(reference="row", definition_identity="tests.readonly/v1")
    template = None
    if scenario == "default-current":
        save_transaction(transaction, str(path))
    elif scenario == "writer-v11":
        save_transaction(transaction, str(path))
        _downgrade_to_v11(path)
        template = path.read_bytes()

    since = datetime(2026, 1, 1, tzinfo=timezone.utc)
    calls = [
        ("load", lambda target: load_transaction(transaction.id, target, readonly=readonly)),
        ("list", lambda target: list_transactions(target, since=since, readonly=readonly)),
        (
            "iter",
            lambda target: list(iter_transactions(target, since=since, readonly=readonly)),
        ),
        (
            "query",
            lambda target: query_transactions(target, since=since, readonly=readonly),
        ),
    ]

    def selected(result):
        if hasattr(result, "transactions"):
            return [summary.id for summary in result.transactions]
        if isinstance(result, list):
            return [item.id for item in result]
        return [result.id]

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        for name, call in calls:
            if scenario == "writer-missing":
                target = str(tmp_path / f"missing-{name}.db")
            elif template is not None:
                # A fresh v11 file per call: the first writer call migrates its own copy.
                per_call = tmp_path / f"{name}.db"
                per_call.write_bytes(template)
                target = str(per_call)
            else:
                target = str(path)
            if scenario == "writer-missing" and name == "load":
                with pytest.raises(KeyError):
                    call(target)
            elif scenario == "writer-missing":
                assert selected(call(target)) == []
            else:
                assert selected(call(target)) == [transaction.id]

    assert [w for w in caught if w.category is FutureWarning] == []
