"""Persistence — SQLite-backed save/load for transactions and steps."""

import base64
import binascii
import hashlib
import json
import sqlite3
import warnings
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date, datetime, time, timezone

from rpacore._json_state import validate_json_object
from rpacore._sqlite import (
    SCHEMA_VERSION_TABLE,
    TRANSACTION_SCHEMA_VERSION,
    component_schema_version,
    configure_rollback_journal,
    connect_sqlite,
    ensure_column,
    ensure_database_compatibility,
    ensure_schema_version_table,
    ensure_supported_schema,
    require_current_schema,
    table_columns,
)
from rpacore._transaction_read import (
    _read_transaction_rows,
    _timestamp_from_storage,
    _transaction_from_rows,
)
from rpacore.exceptions import BusinessException, DefinitionIdentityError, SystemException
from rpacore.step import Step
from rpacore.status import Status
from rpacore.transaction import Artifact, Transaction


_SCHEMA_TABLE = SCHEMA_VERSION_TABLE
_TRANSACTION_SCHEMA_COMPONENT = "transactions"
_TRANSACTION_SCHEMA_VERSION = TRANSACTION_SCHEMA_VERSION
_QUERY_PAGE_FORMAT_VERSION = 1
_QUERY_MAX_LIMIT = 1_000
_MIGRATION_BATCH_SIZE = 500
# UTC sort/filter key for list/iter. Saves and the v7 migration fill
# created_at_utc from every aware created_at, so a non-empty created_at beside
# an empty created_at_utc is a naive isoformat() value, compared as UTC. Rows
# with no creation time get '' and fail any since, sorting last.
_CREATED_AT_EFFECTIVE_KEY = (
    "CASE WHEN created_at_utc <> '' THEN created_at_utc "
    "WHEN created_at = '' THEN '' ELSE created_at || '+00:00' END"
)


@dataclass(frozen=True)
class TransactionSummary:
    """Small immutable transaction record returned by read-only queries."""

    id: str
    reference: str
    status: Status
    retry_count: int
    created_at: datetime | None


@dataclass(frozen=True)
class TransactionPage:
    """One versioned page of transaction summaries."""

    transactions: tuple[TransactionSummary, ...]
    has_more: bool
    next_cursor: str | None
    format_version: int = _QUERY_PAGE_FORMAT_VERSION


class TransactionFenceError(RuntimeError):
    """Raised when a queue checkpoint no longer owns its claim or revision."""


def _connect(db_path: str, *, readonly: bool = False) -> sqlite3.Connection:
    return connect_sqlite(
        db_path,
        field="transaction_db_path",
        readonly=readonly,
    )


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


def _ensure_schema(conn: sqlite3.Connection) -> bool:
    """Confirm a current transaction schema, or migrate it in one write transaction.

    Callers invoke this outside a transaction, so a migration never joins one.
    Returns True only when this call committed a migration.
    """
    # Read compatibility and version without a transaction first: a current
    # schema needs no write lock, mirroring queue ``_ensure_schema``. A behind
    # schema is re-read under ``BEGIN IMMEDIATE`` below, because a concurrent
    # preparation may have migrated it in between.
    ensure_database_compatibility(conn)
    if (
        ensure_supported_schema(
            conn,
            component=_TRANSACTION_SCHEMA_COMPONENT,
            supported_version=_TRANSACTION_SCHEMA_VERSION,
            label="transaction",
        )
        == _TRANSACTION_SCHEMA_VERSION
    ):
        return False
    # sqlite3's connection context manager does not begin a transaction for
    # DDL. Start one explicitly so a failed migration cannot leave its columns
    # or indexes ahead of the component schema marker.
    conn.execute("BEGIN IMMEDIATE")
    migrated = False
    try:
        ensure_database_compatibility(conn)
        ensure_supported_schema(
            conn,
            component=_TRANSACTION_SCHEMA_COMPONENT,
            supported_version=_TRANSACTION_SCHEMA_VERSION,
            label="transaction",
        )
        ensure_schema_version_table(conn)
        current_version = _component_schema_version(conn, _TRANSACTION_SCHEMA_COMPONENT)
        if current_version == 0 and _table_exists(conn, "transactions"):
            # Pre-version-table private-development databases are migrated by
            # the v1 migration, which adds missing columns without rewriting
            # existing execution truth.
            current_version = 0
        migrated = current_version < _TRANSACTION_SCHEMA_VERSION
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
    return migrated


def _step_id(transaction_id: str, step: Step) -> str:
    return f"{transaction_id}:{step.name}:{step.execution_order}"


def _canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _metadata_to_storage(
    metadata: dict[str, object],
    *,
    path: str = "transaction.metadata",
) -> dict[str, str]:
    validate_json_object(metadata, path=path)
    return {key: _canonical_json(value) for key, value in metadata.items()}


def _artifact_metadata_to_storage(artifact: Artifact, index: int) -> str:
    path = f"transaction.artifacts[{index}].metadata"
    validate_json_object(artifact.metadata, path=path)
    return _canonical_json(artifact.metadata)


def _is_aware_timestamp(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


def _timestamp_to_storage(value: datetime | None, *, legacy_value: str | None = None) -> str:
    """Return a UTC timestamp, preserving an unchanged legacy-naive value."""
    if value is None:
        return ""
    if not _is_aware_timestamp(value):
        if legacy_value:
            try:
                legacy_timestamp = datetime.fromisoformat(legacy_value)
            except ValueError:
                legacy_timestamp = None
            if legacy_timestamp is not None and not _is_aware_timestamp(legacy_timestamp):
                if value == legacy_timestamp:
                    return legacy_value
        raise ValueError("transaction timestamps must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat()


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


def _query_timestamp(value: datetime | None, *, field: str) -> str | None:
    """Normalize one public UTC query boundary or reject an ambiguous value."""
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise TypeError(f"{field} must be datetime or None")
    if not _is_aware_timestamp(value):
        raise ValueError(f"{field} must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat()


def _since_timestamp(value: object) -> str | None:
    """Normalize a list/iter ``since`` boundary to a UTC ISO string.

    Naive datetimes and dates are still read as UTC but warn; they become an
    error in 0.5. Call this directly from the public function: ``stacklevel=3``
    attributes the warning to that function's caller.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        if _is_aware_timestamp(value):
            return _query_timestamp(value, field="since")
        boundary = value.replace(tzinfo=timezone.utc)
        reading = "without a timezone is read as UTC"
    elif isinstance(value, date):
        boundary = datetime.combine(value, time(), tzinfo=timezone.utc)
        reading = "as a date is read as midnight UTC"
    else:
        raise TypeError("since must be datetime or None")
    warnings.warn(
        f"since {reading}; pass a timezone-aware datetime. "
        "This will raise an error in rpacore 0.5.",
        FutureWarning,
        stacklevel=3,
    )
    return boundary.isoformat()


def _transaction_id_query(
    *,
    status: Status | None,
    normalized_since: str | None,
    metadata_json: dict[str, str],
    limit: int | None,
) -> tuple[str, list[object]]:
    query = "SELECT id FROM transactions WHERE 1=1"
    params: list[object] = []
    if status is not None:
        query += " AND status = ?"
        params.append(str(status))
    if normalized_since is not None:
        query += " AND " + _CREATED_AT_EFFECTIVE_KEY + " >= ?"
        params.append(normalized_since)
    for key, value_json in sorted(metadata_json.items()):
        query += (
            " AND EXISTS ("
            "SELECT 1 FROM transaction_metadata tm "
            "WHERE tm.transaction_id = transactions.id "
            "AND tm.key = ? AND tm.value_json = ?)"
        )
        params.extend([key, value_json])
    query += " ORDER BY " + _CREATED_AT_EFFECTIVE_KEY + " DESC, id ASC"
    if limit is not None:
        query += " LIMIT ?"
        params.append(limit)
    return query, params


def _serialized_transaction(
    transaction: Transaction,
) -> tuple[str, dict[str, str], list[tuple[str, int, str, str, str, str, str]]]:
    """Validate and serialize durable values before opening SQLite."""
    transaction.validate_for_execution()
    state_json = json.dumps(transaction.state)
    metadata_json = _metadata_to_storage(transaction.metadata)
    artifact_rows = [
        (
            artifact.id,
            index + 1,
            artifact.name,
            artifact.path,
            artifact.kind,
            artifact.created_at.isoformat(),
            _artifact_metadata_to_storage(artifact, index),
        )
        for index, artifact in enumerate(transaction.artifacts)
    ]
    return state_json, metadata_json, artifact_rows


def _write_transaction_rows(
    conn: sqlite3.Connection,
    transaction: Transaction,
    *,
    state_json: str,
    metadata_json: dict[str, str],
    artifact_rows: list[tuple[str, int, str, str, str, str, str]],
    expected_revision: int | None,
    queue_item_id: str = "",
    claim_token: str = "",
) -> int:
    """Write one full transaction snapshot and return its new revision."""
    identity_row = conn.execute(
        "SELECT definition_identity FROM transactions WHERE id = ?",
        (transaction.id,),
    ).fetchone()
    if (
        identity_row is not None
        and identity_row["definition_identity"] != transaction.definition_identity
    ):
        raise DefinitionIdentityError(
            f"Persisted transaction {transaction.id!r} definition identity is immutable"
        )

    legacy_values: sqlite3.Row | None = None
    timestamps = (transaction.created_at, transaction.started_at, transaction.finished_at)
    if any(value is not None and not _is_aware_timestamp(value) for value in timestamps):
        legacy_values = conn.execute(
            "SELECT created_at, started_at, finished_at FROM transactions WHERE id = ?",
            (transaction.id,),
        ).fetchone()
    created_at = _timestamp_to_storage(
        transaction.created_at,
        legacy_value=None if legacy_values is None else legacy_values["created_at"],
    )
    created_at_utc = _legacy_utc_timestamp(
        created_at,
        path="transactions.created_at",
        transaction_id=transaction.id,
    )
    started_at = _timestamp_to_storage(
        transaction.started_at,
        legacy_value=None if legacy_values is None else legacy_values["started_at"],
    )
    finished_at = _timestamp_to_storage(
        transaction.finished_at,
        legacy_value=None if legacy_values is None else legacy_values["finished_at"],
    )

    conn.execute(
        "INSERT OR IGNORE INTO transactions "
        "(id, reference, status, retry_count, outcome_category, retry_disposition, failure_code, "
        "created_at, created_at_utc, started_at, finished_at, state, definition_identity) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            transaction.id,
            transaction.reference,
            transaction.status,
            transaction.retry_count,
            transaction.outcome_category,
            transaction.retry_disposition,
            transaction.failure_code,
            created_at,
            created_at_utc,
            started_at or None,
            finished_at or None,
            state_json,
            transaction.definition_identity,
        ),
    )
    params: tuple[object, ...] = (
        transaction.reference,
        transaction.status,
        transaction.retry_count,
        transaction.outcome_category,
        transaction.retry_disposition,
        transaction.failure_code,
        created_at,
        created_at_utc,
        started_at or None,
        finished_at or None,
        state_json,
    )
    if expected_revision is None:
        result = conn.execute(
            "UPDATE transactions SET reference = ?, status = ?, retry_count = ?, "
            "outcome_category = ?, retry_disposition = ?, failure_code = ?, "
            "created_at = CASE WHEN created_at = '' THEN ? ELSE created_at END, "
            "created_at_utc = CASE WHEN created_at_utc = '' THEN ? ELSE created_at_utc END, "
            "started_at = ?, finished_at = ?, state = ?, revision = revision + 1 "
            "WHERE id = ?",
            (*params, transaction.id),
        )
    else:
        result = conn.execute(
            "UPDATE transactions SET reference = ?, status = ?, retry_count = ?, "
            "outcome_category = ?, retry_disposition = ?, failure_code = ?, "
            "created_at = CASE WHEN created_at = '' THEN ? ELSE created_at END, "
            "created_at_utc = CASE WHEN created_at_utc = '' THEN ? ELSE created_at_utc END, "
            "started_at = ?, finished_at = ?, state = ?, revision = revision + 1, "
            "queue_item_id = ?, claim_token = ? "
            "WHERE id = ? AND revision = ?",
            (*params, queue_item_id, claim_token, transaction.id, expected_revision),
        )
        if result.rowcount != 1:
            raise TransactionFenceError(
                f"Transaction {transaction.id!r} revision {expected_revision} is stale"
            )

    conn.execute("DELETE FROM steps WHERE transaction_id = ?", (transaction.id,))
    for step in transaction.steps:
        sid = _step_id(transaction.id, step)
        conn.execute(
            "INSERT INTO steps "
            "(id, transaction_id, name, execution_order, status, arguments) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                sid,
                transaction.id,
                step.name,
                step.execution_order,
                step.status,
                json.dumps(step.arguments),
            ),
        )
        for exc in step.exceptions:
            conn.execute(
                "INSERT INTO exceptions "
                "(step_id, exception_type, message, action, retry_number, "
                "occurred_at, screenshot_path, halts_remaining_steps, code) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    sid,
                    "business" if isinstance(exc, BusinessException) else "system",
                    str(exc),
                    exc.action,
                    exc.retry_number,
                    exc.occurred_at.isoformat(),
                    exc.screenshot_path,
                    1 if exc.halts_remaining_steps else 0,
                    exc.code,
                ),
            )
    for entry in transaction.history:
        conn.execute(
            "INSERT OR IGNORE INTO transaction_history "
            "(transaction_id, sequence, timestamp, event, status, retry_number, "
            "step_name, step_execution_order) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                transaction.id,
                entry.sequence,
                entry.timestamp.isoformat(),
                entry.event,
                entry.status,
                entry.retry_number,
                entry.step_name,
                entry.step_execution_order,
            ),
        )
    conn.execute("DELETE FROM transaction_metadata WHERE transaction_id = ?", (transaction.id,))
    for key, value_json in metadata_json.items():
        conn.execute(
            "INSERT INTO transaction_metadata (transaction_id, key, value_json) VALUES (?, ?, ?)",
            (transaction.id, key, value_json),
        )
    conn.execute("DELETE FROM transaction_artifacts WHERE transaction_id = ?", (transaction.id,))
    for artifact_id, sequence, name, path, kind, created_at, artifact_metadata in artifact_rows:
        conn.execute(
            "INSERT INTO transaction_artifacts "
            "(transaction_id, sequence, id, name, path, kind, created_at, metadata) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                transaction.id,
                sequence,
                artifact_id,
                name,
                path,
                kind,
                created_at,
                artifact_metadata,
            ),
        )
    row = conn.execute(
        "SELECT revision FROM transactions WHERE id = ?", (transaction.id,)
    ).fetchone()
    if row is None:
        raise RuntimeError(f"Transaction disappeared while saving: {transaction.id!r}")
    return int(row["revision"])


def save_transaction(transaction: Transaction, db_path: str = "rpacore.db") -> None:
    """Persist a non-queue transaction snapshot unconditionally.

    Queue runners use an internal fenced save instead. Calling this function for
    a queue-bound transaction deliberately advances its revision, causing any
    concurrent queue runner with an older revision to fail closed.
    """
    state_json, metadata_json, artifact_rows = _serialized_transaction(transaction)

    conn = _connect(db_path)
    try:
        _ensure_schema(conn)
        with conn:
            _write_transaction_rows(
                conn,
                transaction,
                state_json=state_json,
                metadata_json=metadata_json,
                artifact_rows=artifact_rows,
                expected_revision=None,
            )
    finally:
        conn.close()


def _prepare_transaction_database(db_path: str) -> None:
    """Create or migrate transaction storage before a queue item is claimed."""
    conn = _connect(db_path)
    try:
        ensure_database_compatibility(conn)
        ensure_supported_schema(
            conn,
            component=_TRANSACTION_SCHEMA_COMPONENT,
            supported_version=_TRANSACTION_SCHEMA_VERSION,
            label="transaction",
        )
        configure_rollback_journal(conn)
        _ensure_schema(conn)
    finally:
        conn.close()


def load_transaction(
    transaction_id: str,
    db_path: str = "rpacore.db",
    *,
    readonly: bool | None = None,
) -> Transaction:
    """Load one coherent transaction; default mode may migrate older storage."""
    transaction, _ = _load_transaction_with_revision(transaction_id, db_path, readonly=readonly)
    return transaction


def _load_transaction_with_revision(
    transaction_id: str,
    db_path: str,
    *,
    readonly: bool | None = False,
) -> tuple[Transaction, int]:
    """Load domain rows and their fencing revision from the same snapshot."""
    # None means default mode.
    conn = _connect(db_path, readonly=bool(readonly))
    try:
        if readonly:
            ensure_database_compatibility(conn)
            require_current_schema(
                conn,
                component=_TRANSACTION_SCHEMA_COMPONENT,
                supported_version=_TRANSACTION_SCHEMA_VERSION,
                label="transaction",
            )
        else:
            migrated = _ensure_schema(conn)
            if readonly is None and migrated:
                warnings.warn(
                    "load_transaction created or migrated the transaction database because "
                    "readonly defaults to False. In rpacore 0.5 the default becomes "
                    "readonly=True, which never creates or migrates a database. "
                    "Pass readonly=True to read without writing, or readonly=False to "
                    "keep this behavior.",
                    FutureWarning,
                    stacklevel=3,
                )
        conn.execute("BEGIN")
        rows = _read_transaction_rows(conn, transaction_id)
    finally:
        conn.close()
    return _transaction_from_rows(rows), int(rows.header["revision"])


def _query_statuses(statuses: Iterable[Status] | None) -> tuple[str, ...]:
    if statuses is None:
        return ()
    if isinstance(statuses, (str, Status)):
        raise TypeError("statuses must be an iterable of Status values")
    values: set[str] = set()
    for status in statuses:
        if not isinstance(status, Status):
            raise TypeError("statuses must contain only Status values")
        values.add(str(status))
    if not values:
        raise ValueError("statuses must not be empty; pass None for every status")
    return tuple(sorted(values))


def _query_filter_fingerprint(
    *,
    statuses: tuple[str, ...],
    since: str | None,
    until: str | None,
    reference: str | None,
    metadata: dict[str, str],
) -> str:
    serialized = json.dumps(
        {
            "metadata": metadata,
            "reference": reference,
            "since": since,
            "statuses": statuses,
            "until": until,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _encode_query_cursor(*, created_at_utc: str, transaction_id: str, filters: str) -> str:
    payload = json.dumps(
        {
            "created_at_utc": created_at_utc,
            "filters": filters,
            "id": transaction_id,
            "version": _QUERY_PAGE_FORMAT_VERSION,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def _decode_query_cursor(cursor: str, *, filters: str) -> tuple[str, str]:
    if not isinstance(cursor, str) or not cursor:
        raise ValueError("cursor must be a non-empty query cursor")
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
    except (binascii.Error, UnicodeEncodeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("cursor is not a valid transaction query cursor") from exc
    if not isinstance(payload, dict):
        raise ValueError("cursor is not a valid transaction query cursor")
    if payload.get("version") != _QUERY_PAGE_FORMAT_VERSION:
        raise ValueError("cursor has an unsupported transaction query version")
    if payload.get("filters") != filters:
        raise ValueError("cursor does not match the transaction query filters")
    created_at_utc = payload.get("created_at_utc")
    transaction_id = payload.get("id")
    if not isinstance(created_at_utc, str) or not isinstance(transaction_id, str):
        raise ValueError("cursor is not a valid transaction query cursor")
    return created_at_utc, transaction_id


def query_transactions(
    db_path: str = "rpacore.db",
    *,
    statuses: Iterable[Status] | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    reference: str | None = None,
    metadata_filter: dict[str, object] | None = None,
    cursor: str | None = None,
    limit: int = 100,
    readonly: bool = True,
) -> TransactionPage:
    """Return one deterministic, read-only page of lightweight transactions.

    Results sort by normalized UTC creation time descending, then transaction id
    ascending. A cursor fixes its filter set and continues after the last item
    in that ordering. The query snapshots one page only: inserts before the
    cursor are not included in later pages, while inserts after it may appear.
    Timezone-naive legacy timestamps remain loadable but have no UTC query key;
    they sort after timestamped rows and do not match time-window filters.
    """
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise TypeError("limit must be an integer from 1 through 1000")
    if limit < 1 or limit > _QUERY_MAX_LIMIT:
        raise ValueError("limit must be an integer from 1 through 1000")
    if reference is not None and not isinstance(reference, str):
        raise TypeError("reference must be str or None")

    normalized_statuses = _query_statuses(statuses)
    normalized_since = _query_timestamp(since, field="since")
    normalized_until = _query_timestamp(until, field="until")
    if normalized_since is not None and normalized_until is not None:
        if normalized_since > normalized_until:
            raise ValueError("since must be earlier than or equal to until")
    metadata_json = (
        _metadata_to_storage(metadata_filter, path="metadata_filter")
        if metadata_filter is not None
        else {}
    )
    filters = _query_filter_fingerprint(
        statuses=normalized_statuses,
        since=normalized_since,
        until=normalized_until,
        reference=reference,
        metadata=metadata_json,
    )
    cursor_position = None if cursor is None else _decode_query_cursor(cursor, filters=filters)

    conn = _connect(db_path, readonly=readonly)
    try:
        if readonly:
            ensure_database_compatibility(conn)
            require_current_schema(
                conn,
                component=_TRANSACTION_SCHEMA_COMPONENT,
                supported_version=_TRANSACTION_SCHEMA_VERSION,
                label="transaction",
            )
        else:
            _ensure_schema(conn)

        query = "SELECT id, reference, status, retry_count, created_at_utc FROM transactions"
        params: list[object] = []
        for index, (key, value_json) in enumerate(sorted(metadata_json.items())):
            alias = f"tm_{index}"
            query += (
                f" JOIN transaction_metadata {alias} ON {alias}.transaction_id = transactions.id "
                f"AND {alias}.key = ? AND {alias}.value_json = ?"
            )
            params.extend([key, value_json])
        query += " WHERE 1=1"
        if normalized_statuses:
            placeholders = ", ".join("?" for _ in normalized_statuses)
            query += f" AND status IN ({placeholders})"
            params.extend(normalized_statuses)
        if normalized_since is not None or normalized_until is not None:
            query += " AND created_at_utc != ''"
        if normalized_since is not None:
            query += " AND created_at_utc >= ?"
            params.append(normalized_since)
        if normalized_until is not None:
            query += " AND created_at_utc <= ?"
            params.append(normalized_until)
        if reference is not None:
            query += " AND reference = ?"
            params.append(reference)
        if cursor_position is not None:
            cursor_created_at, cursor_id = cursor_position
            query += (
                " AND (created_at_utc < ? OR (created_at_utc = ? AND id > ?))"
            )
            params.extend([cursor_created_at, cursor_created_at, cursor_id])
        query += " ORDER BY created_at_utc DESC, id ASC LIMIT ?"
        params.append(limit + 1)
        rows = conn.execute(query, params).fetchall()
    finally:
        conn.close()

    has_more = len(rows) > limit
    page_rows = rows[:limit]
    transactions = tuple(
        TransactionSummary(
            id=row["id"],
            reference=row["reference"],
            status=Status(row["status"]),
            retry_count=row["retry_count"],
            created_at=_timestamp_from_storage(
                row["created_at_utc"],
                path="transactions.created_at_utc",
                transaction_id=row["id"],
            ),
        )
        for row in page_rows
    )
    next_cursor = None
    if has_more and page_rows:
        last_row = page_rows[-1]
        next_cursor = _encode_query_cursor(
            created_at_utc=last_row["created_at_utc"],
            transaction_id=last_row["id"],
            filters=filters,
        )
    return TransactionPage(
        transactions=transactions,
        has_more=has_more,
        next_cursor=next_cursor,
    )


def list_transactions(
    db_path: str = "rpacore.db",
    *,
    status: Status | None = None,
    since: datetime | None = None,
    metadata_filter: dict[str, object] | None = None,
    limit: int = 100,
    readonly: bool | None = None,
) -> list[Transaction]:
    """Return transactions matching optional filters, newest first by UTC instant.

    Args:
        db_path: Path to the SQLite database.
        status:  Only return transactions with this status. Returns all if None.
        since:   Only return transactions created at or after this instant.
                  Pass a timezone-aware datetime; a naive datetime or a date
                  is read as UTC with a FutureWarning. Legacy rows stored
                  without a timezone compare as UTC.
        metadata_filter:
                  Exact-match filter for top-level transaction metadata values.
        limit:   Maximum number of results. Defaults to 100.

    A selected transaction removed by concurrent cleanup before its deferred
    load is omitted. Every other load failure propagates.
    """
    # None means default mode.
    resolved = False if readonly is None else bool(readonly)
    normalized_since = _since_timestamp(since)
    metadata_json = (
        _metadata_to_storage(metadata_filter, path="metadata_filter")
        if metadata_filter is not None
        else {}
    )
    conn = _connect(db_path, readonly=resolved)
    try:
        if resolved:
            ensure_database_compatibility(conn)
            require_current_schema(
                conn,
                component=_TRANSACTION_SCHEMA_COMPONENT,
                supported_version=_TRANSACTION_SCHEMA_VERSION,
                label="transaction",
            )
        else:
            migrated = _ensure_schema(conn)
            if readonly is None and migrated:
                warnings.warn(
                    "list_transactions created or migrated the transaction database because "
                    "readonly defaults to False. In rpacore 0.5 the default becomes "
                    "readonly=True, which never creates or migrates a database. "
                    "Pass readonly=True to read without writing, or readonly=False to "
                    "keep this behavior.",
                    FutureWarning,
                    stacklevel=2,
                )
        query, params = _transaction_id_query(
            status=status,
            normalized_since=normalized_since,
            metadata_json=metadata_json,
            limit=limit,
        )
        rows = conn.execute(query, params).fetchall()
        transaction_ids = [row["id"] for row in rows]
    finally:
        conn.close()

    transactions: list[Transaction] = []
    for transaction_id in transaction_ids:
        try:
            transaction = load_transaction(
                transaction_id,
                db_path,
                readonly=resolved,
            )
        except KeyError:
            continue
        transactions.append(transaction)
    return transactions


def iter_transactions(
    db_path: str = "rpacore.db",
    *,
    status: Status | None = None,
    since: datetime | None = None,
    metadata_filter: dict[str, object] | None = None,
    readonly: bool | None = None,
) -> Iterator[Transaction]:
    """Yield a fixed matching transaction set, newest first by UTC instant.

    Filters match :func:`list_transactions`, without its limit; argument
    errors and the ``since`` warning surface on the first iteration.

    Matching identifiers are snapshotted and the inspection connection is
    closed before the first transaction is yielded. Inserts after iteration
    starts are excluded, while updates to a snapshotted transaction are visible
    when that transaction is loaded. A transaction deleted before its deferred
    load is omitted. Every other load failure propagates.
    """
    # None means default mode.
    resolved = False if readonly is None else bool(readonly)
    normalized_since = _since_timestamp(since)
    metadata_json = (
        _metadata_to_storage(metadata_filter, path="metadata_filter")
        if metadata_filter is not None
        else {}
    )
    conn = _connect(db_path, readonly=resolved)
    try:
        if resolved:
            ensure_database_compatibility(conn)
            require_current_schema(
                conn,
                component=_TRANSACTION_SCHEMA_COMPONENT,
                supported_version=_TRANSACTION_SCHEMA_VERSION,
                label="transaction",
            )
        else:
            migrated = _ensure_schema(conn)
            if readonly is None and migrated:
                warnings.warn(
                    "iter_transactions created or migrated the transaction database because "
                    "readonly defaults to False. In rpacore 0.5 the default becomes "
                    "readonly=True, which never creates or migrates a database. "
                    "Pass readonly=True to read without writing, or readonly=False to "
                    "keep this behavior.",
                    FutureWarning,
                    stacklevel=2,
                )
        query, params = _transaction_id_query(
            status=status,
            normalized_since=normalized_since,
            metadata_json=metadata_json,
            limit=None,
        )
        transaction_ids = [row["id"] for row in conn.execute(query, params)]
    finally:
        conn.close()

    for transaction_id in transaction_ids:
        try:
            transaction = load_transaction(
                transaction_id,
                db_path,
                readonly=resolved,
            )
        except KeyError:
            continue
        yield transaction
