"""Explicit transaction migration contracts (P10-181 S1)."""

import sqlite3
from pathlib import Path

import pytest

import rpacore
import rpacore._sqlite as sqlite_module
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
