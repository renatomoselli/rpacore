"""Explicit transaction migration contracts (P10-181 S1)."""

import sqlite3
from pathlib import Path

import pytest

import rpacore
import rpacore._sqlite as sqlite_module
import rpacore._transaction_schema as transaction_schema_module
import rpacore.persistence as persistence_module
from rpacore import (
    Transaction,
    TransactionDatabaseMigration,
    load_transaction,
    migrate_transaction_database,
    save_transaction,
)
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
