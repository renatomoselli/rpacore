"""Transaction schema migrations and write-side preparation."""

import sqlite3
from datetime import datetime, timezone

from rpacore._sqlite import (
    SCHEMA_VERSION_TABLE,
    TRANSACTION_SCHEMA_VERSION,
    component_schema_version,
    ensure_column,
    ensure_database_compatibility,
    ensure_schema_version_table,
    ensure_supported_schema,
    table_columns,
)
from rpacore.exceptions import SystemException


_SCHEMA_TABLE = SCHEMA_VERSION_TABLE
_TRANSACTION_SCHEMA_COMPONENT = "transactions"
_TRANSACTION_SCHEMA_VERSION = TRANSACTION_SCHEMA_VERSION
_MIGRATION_BATCH_SIZE = 500


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table_name,),
    ).fetchone()
    return row is not None


def _component_schema_version(conn: sqlite3.Connection, component: str) -> int:
    return component_schema_version(conn, component)


def _record_component_schema_version(conn: sqlite3.Connection, component: str, version: int) -> None:
    conn.execute(
        f"INSERT INTO {_SCHEMA_TABLE} (component, version) VALUES (?, ?) "
        "ON CONFLICT(component) DO UPDATE SET version = excluded.version",
        (component, version),
    )


def _migrate_transactions_to_v1(conn: sqlite3.Connection) -> None:
    """Create or migrate the v1 transaction persistence schema."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS transactions (
            id          TEXT PRIMARY KEY,
            reference   TEXT NOT NULL,
            status      TEXT NOT NULL,
            retry_count INTEGER NOT NULL,
            created_at  TEXT NOT NULL DEFAULT ''
        )
    """)
    ensure_column(conn, "transactions", "created_at", "created_at TEXT NOT NULL DEFAULT ''")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS skills (
            id              TEXT PRIMARY KEY,
            transaction_id  TEXT NOT NULL,
            name            TEXT NOT NULL,
            execution_order INTEGER NOT NULL,
            status          TEXT NOT NULL,
            arguments       TEXT NOT NULL DEFAULT '{}',
            UNIQUE (transaction_id, name, execution_order),
            FOREIGN KEY (transaction_id) REFERENCES transactions(id)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS exceptions (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            skill_id          TEXT NOT NULL,
            exception_type    TEXT NOT NULL,
            message           TEXT NOT NULL,
            action            TEXT NOT NULL,
            retry_number      INTEGER NOT NULL,
            datetime_occurred TEXT NOT NULL,
            screenshot_path   TEXT NOT NULL DEFAULT '',
            stops_execution   INTEGER NOT NULL DEFAULT 0,
            FOREIGN KEY (skill_id) REFERENCES skills(id) ON DELETE CASCADE
        )
    """)
    ensure_column(conn, "exceptions", "stops_execution", "stops_execution INTEGER NOT NULL DEFAULT 0")
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 1)


def _migrate_transactions_to_v2(conn: sqlite3.Connection) -> None:
    """Add durable transaction state.

    This migration is additive and forward-only. Older v1 code can coexist with
    the extra column, but the component schema version remains v2.
    """
    ensure_column(conn, "transactions", "state", "state TEXT NOT NULL DEFAULT '{}'")
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 2)


def _migrate_transactions_to_v3(conn: sqlite3.Connection) -> None:
    """Add truthful transaction timestamps and append-only history storage."""
    ensure_column(conn, "transactions", "started_at", "started_at TEXT")
    ensure_column(conn, "transactions", "finished_at", "finished_at TEXT")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS transaction_history (
            transaction_id        TEXT NOT NULL,
            sequence              INTEGER NOT NULL,
            timestamp             TEXT NOT NULL,
            event                 TEXT NOT NULL CHECK (
                event IN (
                    'transaction_started',
                    'skill_started',
                    'skill_succeeded',
                    'skill_failed',
                    'skill_skipped',
                    'skill_interrupted',
                    'retry_scheduled',
                    'transaction_resumed',
                    'transaction_completed'
                )
            ),
            status                TEXT NOT NULL CHECK (
                status IN ('pending', 'in_progress', 'successful', 'failed', 'skipped')
            ),
            retry_number          INTEGER NOT NULL,
            skill_name            TEXT NOT NULL DEFAULT '',
            skill_execution_order INTEGER,
            PRIMARY KEY (transaction_id, sequence),
            FOREIGN KEY (transaction_id) REFERENCES transactions(id) ON DELETE CASCADE
        )
    """)
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 3)


def _migrate_transactions_to_v4(conn: sqlite3.Connection) -> None:
    """Add exact-match top-level transaction metadata storage."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS transaction_metadata (
            transaction_id TEXT NOT NULL,
            key            TEXT NOT NULL,
            value_json     TEXT NOT NULL,
            PRIMARY KEY (transaction_id, key),
            FOREIGN KEY (transaction_id) REFERENCES transactions(id) ON DELETE CASCADE
        )
    """)
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 4)


def _migrate_transactions_to_v5(conn: sqlite3.Connection) -> None:
    """Add dedicated artifact audit storage."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS transaction_artifacts (
            transaction_id TEXT NOT NULL,
            sequence       INTEGER NOT NULL,
            id             TEXT NOT NULL,
            name           TEXT NOT NULL,
            path           TEXT NOT NULL,
            kind           TEXT NOT NULL DEFAULT '',
            created_at     TEXT NOT NULL,
            metadata       TEXT NOT NULL DEFAULT '{}',
            PRIMARY KEY (transaction_id, id),
            UNIQUE (transaction_id, sequence),
            FOREIGN KEY (transaction_id) REFERENCES transactions(id) ON DELETE CASCADE
        )
    """)
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 5)


def _migrate_transactions_to_v6(conn: sqlite3.Connection) -> None:
    """Add queue-attempt identity and an optimistic persistence revision."""
    ensure_column(conn, "transactions", "revision", "revision INTEGER NOT NULL DEFAULT 0")
    ensure_column(conn, "transactions", "queue_item_id", "queue_item_id TEXT NOT NULL DEFAULT ''")
    ensure_column(conn, "transactions", "claim_token", "claim_token TEXT NOT NULL DEFAULT ''")
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 6)


def _migrate_transactions_to_v7(conn: sqlite3.Connection) -> None:
    """Add UTC query keys and indexes for deterministic transaction inspection."""
    ensure_column(
        conn,
        "transactions",
        "created_at_utc",
        "created_at_utc TEXT NOT NULL DEFAULT ''",
    )
    last_id: str | None = None
    while True:
        if last_id is None:
            rows = conn.execute(
                "SELECT id, created_at, created_at_utc FROM transactions ORDER BY id LIMIT ?",
                (_MIGRATION_BATCH_SIZE,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT id, created_at, created_at_utc FROM transactions "
                "WHERE id > ? ORDER BY id LIMIT ?",
                (last_id, _MIGRATION_BATCH_SIZE),
            ).fetchall()
        if not rows:
            break
        updates = [
            (
                _legacy_utc_timestamp(
                    row["created_at"],
                    path="transactions.created_at",
                    transaction_id=row["id"],
                ),
                row["id"],
            )
            for row in rows
            if not row["created_at_utc"]
        ]
        if updates:
            conn.executemany(
                "UPDATE transactions SET created_at_utc = ? WHERE id = ?",
                updates,
            )
        last_id = str(rows[-1]["id"])
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_transactions_created_at_utc_id "
        "ON transactions (created_at_utc DESC, id ASC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_transactions_status_created_at_utc_id "
        "ON transactions (status, created_at_utc DESC, id ASC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_transaction_metadata_key_value_transaction "
        "ON transaction_metadata (key, value_json, transaction_id)"
    )
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 7)


def _migrate_transactions_to_v8(conn: sqlite3.Connection) -> None:
    """Add durable terminal outcome truth and optional failure codes."""
    ensure_column(
        conn,
        "transactions",
        "outcome_category",
        "outcome_category TEXT NOT NULL DEFAULT 'unknown'",
    )
    ensure_column(
        conn,
        "transactions",
        "retry_disposition",
        "retry_disposition TEXT NOT NULL DEFAULT 'unknown'",
    )
    ensure_column(
        conn,
        "transactions",
        "failure_code",
        "failure_code TEXT NOT NULL DEFAULT ''",
    )
    ensure_column(conn, "exceptions", "code", "code TEXT NOT NULL DEFAULT ''")
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 8)


def _migrate_transactions_to_v9(conn: sqlite3.Connection) -> None:
    """Add immutable caller-supplied automation definition identity."""
    ensure_column(
        conn,
        "transactions",
        "definition_identity",
        "definition_identity TEXT NOT NULL DEFAULT ''",
    )
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 9)


def _migrate_transactions_to_v10(conn: sqlite3.Connection) -> None:
    """Translate the retired Skill persistence vocabulary to Step vocabulary."""
    # A caller may repair an older schema marker after the physical vocabulary
    # migration has already completed. Keep that recovery path idempotent while
    # refusing the ambiguous case where both generations of tables exist.
    has_steps = _table_exists(conn, "steps")
    has_skills = _table_exists(conn, "skills")
    if has_steps and has_skills:
        raise RuntimeError("Conflicting transaction tables: both steps and skills exist")
    if has_steps:
        exception_columns = table_columns(conn, "exceptions")
        history_columns = table_columns(conn, "transaction_history")
        history_sql_row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
            ("transaction_history",),
        ).fetchone()
        history_sql = "" if history_sql_row is None else str(history_sql_row["sql"])
        if not {
            "step_id",
            "occurred_at",
            "halts_remaining_steps",
        }.issubset(exception_columns) or not {
            "step_name",
            "step_execution_order",
        }.issubset(history_columns) or "skill_" in history_sql:
            raise RuntimeError(
                "Conflicting transaction schema: steps table has legacy child columns"
            )
        _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 10)
        return
    if not has_skills:
        raise RuntimeError("Cannot migrate transaction schema v9: skills table is missing")

    conn.execute("""
        CREATE TABLE steps (
            id              TEXT PRIMARY KEY,
            transaction_id  TEXT NOT NULL,
            name            TEXT NOT NULL,
            execution_order INTEGER NOT NULL,
            status          TEXT NOT NULL,
            arguments       TEXT NOT NULL DEFAULT '{}',
            UNIQUE (transaction_id, name, execution_order),
            FOREIGN KEY (transaction_id) REFERENCES transactions(id)
        )
    """)
    conn.execute(
        "INSERT INTO steps "
        "(id, transaction_id, name, execution_order, status, arguments) "
        "SELECT id, transaction_id, name, execution_order, status, arguments FROM skills"
    )
    conn.execute("""
        CREATE TABLE exceptions_v10 (
            id                    INTEGER PRIMARY KEY AUTOINCREMENT,
            step_id               TEXT NOT NULL,
            exception_type        TEXT NOT NULL,
            message               TEXT NOT NULL,
            action                TEXT NOT NULL,
            retry_number          INTEGER NOT NULL,
            occurred_at           TEXT NOT NULL,
            screenshot_path       TEXT NOT NULL DEFAULT '',
            halts_remaining_steps INTEGER NOT NULL DEFAULT 0,
            code                  TEXT NOT NULL DEFAULT '',
            FOREIGN KEY (step_id) REFERENCES steps(id) ON DELETE CASCADE
        )
    """)
    conn.execute(
        "INSERT INTO exceptions_v10 "
        "(id, step_id, exception_type, message, action, retry_number, occurred_at, "
        "screenshot_path, halts_remaining_steps, code) "
        "SELECT id, skill_id, exception_type, message, action, retry_number, "
        "datetime_occurred, screenshot_path, stops_execution, code FROM exceptions"
    )
    conn.execute("""
        CREATE TABLE transaction_history_v10 (
            transaction_id      TEXT NOT NULL,
            sequence            INTEGER NOT NULL,
            timestamp           TEXT NOT NULL,
            event               TEXT NOT NULL CHECK (
                event IN (
                    'transaction_started',
                    'step_started',
                    'step_succeeded',
                    'step_failed',
                    'step_skipped',
                    'step_interrupted',
                    'retry_scheduled',
                    'transaction_resumed',
                    'transaction_completed'
                )
            ),
            status               TEXT NOT NULL CHECK (
                status IN ('pending', 'in_progress', 'successful', 'failed', 'skipped')
            ),
            retry_number         INTEGER NOT NULL,
            step_name            TEXT NOT NULL DEFAULT '',
            step_execution_order INTEGER,
            PRIMARY KEY (transaction_id, sequence),
            FOREIGN KEY (transaction_id) REFERENCES transactions(id) ON DELETE CASCADE
        )
    """)
    conn.execute(
        "INSERT INTO transaction_history_v10 "
        "(transaction_id, sequence, timestamp, event, status, retry_number, "
        "step_name, step_execution_order) "
        "SELECT transaction_id, sequence, timestamp, "
        "CASE event "
        "WHEN 'skill_started' THEN 'step_started' "
        "WHEN 'skill_succeeded' THEN 'step_succeeded' "
        "WHEN 'skill_failed' THEN 'step_failed' "
        "WHEN 'skill_skipped' THEN 'step_skipped' "
        "WHEN 'skill_interrupted' THEN 'step_interrupted' "
        "ELSE event END, status, retry_number, skill_name, skill_execution_order "
        "FROM transaction_history"
    )
    for legacy_table, migrated_table in (
        ("skills", "steps"),
        ("exceptions", "exceptions_v10"),
        ("transaction_history", "transaction_history_v10"),
    ):
        legacy_count = int(
            conn.execute(f"SELECT count(*) FROM {legacy_table}").fetchone()[0]
        )
        migrated_count = int(
            conn.execute(f"SELECT count(*) FROM {migrated_table}").fetchone()[0]
        )
        if migrated_count != legacy_count:
            raise RuntimeError(
                f"Transaction schema v10 migration row-count mismatch for "
                f"{legacy_table}: expected {legacy_count}, copied {migrated_count}"
            )
    for migrated_table in ("steps", "exceptions_v10", "transaction_history_v10"):
        violations = conn.execute(
            f"PRAGMA foreign_key_check({migrated_table})"
        ).fetchall()
        if violations:
            raise RuntimeError(
                f"Transaction schema v10 migration created invalid foreign keys "
                f"in {migrated_table}"
            )
    conn.execute("DROP TABLE exceptions")
    conn.execute("DROP TABLE skills")
    conn.execute("DROP TABLE transaction_history")
    conn.execute("ALTER TABLE exceptions_v10 RENAME TO exceptions")
    conn.execute("ALTER TABLE transaction_history_v10 RENAME TO transaction_history")
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 10)


def _migrate_transactions_to_v11(conn: sqlite3.Connection) -> None:
    """Add durable original exception class and cause chain storage."""
    ensure_column(
        conn,
        "exceptions",
        "original_exception_class",
        "original_exception_class TEXT NOT NULL DEFAULT ''",
    )
    ensure_column(
        conn,
        "exceptions",
        "cause_exception_classes",
        "cause_exception_classes TEXT NOT NULL DEFAULT '[]'",
    )
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 11)


def _migrate_transactions_to_v12(conn: sqlite3.Connection) -> None:
    """Add durable purge records for transaction retention."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS transaction_purges (
            sequence        INTEGER PRIMARY KEY AUTOINCREMENT,
            started_at      TEXT NOT NULL,
            finished_at     TEXT,
            finished_before TEXT NOT NULL,
            statuses        TEXT NOT NULL,
            operator        TEXT NOT NULL,
            reason          TEXT NOT NULL,
            deleted         TEXT NOT NULL
        )
    """)
    # A purge deletes steps; without this index SQLite scans every exception
    # row once per deleted step to enforce the step_id cascade.
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_exceptions_step_id ON exceptions (step_id)"
    )
    _record_component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT, 12)


def _ensure_schema(conn: sqlite3.Connection) -> int:
    """Confirm a current transaction schema, or migrate it in one write transaction.

    Callers invoke this outside a transaction, so a migration never joins one.
    Returns the version found: the current version when no migration was
    needed, otherwise the version read under the write lock before the
    migration steps ran (0 for a database with no version table).
    """
    # Read compatibility and version without a transaction first: a current
    # schema needs no write lock, mirroring queue ``_ensure_schema``. A behind
    # schema is re-read under ``BEGIN IMMEDIATE`` below, because a concurrent
    # preparation may have migrated it in between.
    ensure_database_compatibility(conn)
    found_version = ensure_supported_schema(
        conn,
        component=_TRANSACTION_SCHEMA_COMPONENT,
        supported_version=_TRANSACTION_SCHEMA_VERSION,
        label="transaction",
    )
    if found_version == _TRANSACTION_SCHEMA_VERSION:
        return found_version
    # sqlite3's connection context manager does not begin a transaction for
    # DDL. Start one explicitly so a failed migration cannot leave its columns
    # or indexes ahead of the component schema marker.
    conn.execute("BEGIN IMMEDIATE")
    try:
        ensure_database_compatibility(conn)
        ensure_supported_schema(
            conn,
            component=_TRANSACTION_SCHEMA_COMPONENT,
            supported_version=_TRANSACTION_SCHEMA_VERSION,
            label="transaction",
        )
        ensure_schema_version_table(conn)
        previous_version = _component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT)
        current_version = previous_version
        # Pre-version-table private-development databases (version 0 with a
        # transactions table) are migrated by the v1 migration, which adds
        # missing columns without rewriting existing execution truth.
        if current_version < 1:
            _migrate_transactions_to_v1(conn)
            current_version = 1
        if current_version < 2:
            _migrate_transactions_to_v2(conn)
            current_version = 2
        if current_version < 3:
            _migrate_transactions_to_v3(conn)
            current_version = 3
        if current_version < 4:
            _migrate_transactions_to_v4(conn)
            current_version = 4
        if current_version < 5:
            _migrate_transactions_to_v5(conn)
            current_version = 5
        if current_version < 6:
            _migrate_transactions_to_v6(conn)
            current_version = 6
        if current_version < 7:
            _migrate_transactions_to_v7(conn)
            current_version = 7
        if current_version < 8:
            _migrate_transactions_to_v8(conn)
            current_version = 8
        if current_version < 9:
            _migrate_transactions_to_v9(conn)
            current_version = 9
        if current_version < 10:
            _migrate_transactions_to_v10(conn)
            current_version = 10
        if current_version < 11:
            _migrate_transactions_to_v11(conn)
            current_version = 11
        if current_version < 12:
            _migrate_transactions_to_v12(conn)
            current_version = 12
        if current_version != _TRANSACTION_SCHEMA_VERSION:
            raise RuntimeError(
                "Unsupported transaction schema version "
                f"{current_version}; expected {_TRANSACTION_SCHEMA_VERSION}"
            )
    except Exception:
        conn.rollback()
        raise
    else:
        conn.commit()
    return previous_version


def _is_aware_timestamp(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


def _legacy_utc_timestamp(
    value: str | None,
    *,
    path: str,
    transaction_id: str,
) -> str:
    """Normalize a legacy timestamp for query ordering without inventing UTC."""
    if not value:
        return ""
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError as exc:
        raise SystemException(
            f"Persisted transaction timestamp is invalid for transaction {transaction_id!r} "
            f"at {path}: {value!r}",
            action="repair transaction timestamps in the persistence database",
        ) from exc
    if not _is_aware_timestamp(timestamp):
        return ""
    return timestamp.astimezone(timezone.utc).isoformat()
