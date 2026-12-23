"""Queue — SQLite-backed, priority-ordered work queue with atomic claiming."""

from __future__ import annotations

import json
import socket
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Iterable, NamedTuple, Protocol, runtime_checkable

from rpacore._clock import _Clock, _SYSTEM_CLOCK
from rpacore._json_state import JsonStateError, validate_json_object
from rpacore._queue_retry import (
    DUE_AVAILABLE_AT,
    available_at_text,
    checked_priority,
    deadline_text,
    finished_at_text,
    parse_available_at,
    parse_deadline,
    retry_available_at,
    retry_policy,
)
from rpacore._queue_read import (
    ATTEMPT_SELECT,
    ATTEMPT_ORDER,
    ITEM_SELECT,
    ITEM_ORDER,
    POISON_SELECT,
    POISON_ORDER,
    load_payload,
    readonly_queue_transaction,
    row_to_attempt,
    row_to_item,
    row_to_poison_event,
    status_filter_clause,
)
from rpacore._sqlite import (
    SCHEMA_VERSION_TABLE,
    QUEUE_SCHEMA_VERSION,
    configure_rollback_journal,
    connect_sqlite,
    ensure_column,
    ensure_database_compatibility,
    ensure_schema_version_table,
    ensure_supported_schema,
    validate_durable_sqlite_path,
)
from rpacore._sqlite_retry import _run_preparation_with_retries
from rpacore._validation import type_error, value_error
from rpacore.config_validation import optional_config
from rpacore.logger import get_logger


class QueueStatus(StrEnum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    SUCCESSFUL = "successful"
    FAILED = "failed"


class QueueAttemptOutcome(StrEnum):
    """Final disposition for one claimed queue attempt."""

    SUCCESSFUL = "successful"
    RETRY_SCHEDULED = "retry_scheduled"
    FAILED = "failed"
    LEASE_EXPIRED = "lease_expired"
    ADMIN_OVERRIDE = "admin_override"


class QueueLeaseLostError(RuntimeError):
    """Raised when a worker no longer owns an in-progress queue item lease."""


@dataclass(frozen=True)
class QueueAdminEvent:
    """An audited administrative queue-state override."""

    sequence: int
    item_id: str
    action: str
    reason: str
    previous_status: QueueStatus
    new_status: QueueStatus
    created_at: datetime


@dataclass(frozen=True)
class QueueAttempt:
    """One claimed queue attempt and its eventual durable outcome."""

    sequence: int
    item_id: str
    claim_token: str
    claimed_by: str
    started_at: datetime
    finished_at: datetime | None
    outcome: QueueAttemptOutcome | None


@dataclass(frozen=True)
class QueuePoisonEvent:
    """A malformed pending payload quarantined without claiming it."""

    sequence: int
    item_id: str
    error_type: str
    created_at: datetime


@dataclass
class QueueItem:
    """A single work item in the queue."""

    reference: str
    payload: dict[str, object]
    id: str = field(default_factory=lambda: __import__("uuid").uuid4().hex)
    status: QueueStatus = QueueStatus.PENDING
    retry_count: int = 0
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    claimed_by: str = ""
    claimed_at: datetime | None = None
    claim_token: str = ""
    transaction_id: str = ""
    available_at: datetime | None = None
    fresh_attempt: bool = False
    priority: int = 0
    deadline: datetime | None = None
    finished_at: datetime | None = None


@runtime_checkable
class QueueProvider(Protocol):
    """Protocol for queue backends."""

    def add(self, item: QueueItem) -> None: ...
    def next_item(self, worker_id: str = "") -> QueueItem | None: ...
    def bind_transaction(
        self, item_id: str, transaction_id: str, *, claimed_by: str, claim_token: str
    ) -> None: ...
    def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None: ...
    def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None: ...
    def fail(
        self, item_id: str, *, retry: bool = True, claimed_by: str, claim_token: str
    ) -> QueueAttemptOutcome | None: ...


_DEFAULT_DB_PATH = "queue.db"
_DEFAULT_LEASE_TIMEOUT = 30
_DEFAULT_MAX_RETRIES = 3
_SCHEMA_TABLE = SCHEMA_VERSION_TABLE
_QUEUE_SCHEMA_COMPONENT = "queue"
_QUEUE_SCHEMA_VERSION = QUEUE_SCHEMA_VERSION
_PREPARE_ATTEMPTS = 3
_PREPARE_RETRY_DELAY_SECONDS = 0.05


def _connect(db_path: str) -> sqlite3.Connection:
    return connect_sqlite(db_path, field="queue.db_path")


def _record_queue_schema_version(conn: sqlite3.Connection, version: int) -> None:
    conn.execute(
        f"INSERT INTO {_SCHEMA_TABLE} (component, version) VALUES (?, ?) "
        "ON CONFLICT(component) DO UPDATE SET version = excluded.version",
        (_QUEUE_SCHEMA_COMPONENT, version),
    )


def _migrate_queue_to_v1(conn: sqlite3.Connection) -> None:
    """Create the original queue item schema."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS queue_items (
            id           TEXT PRIMARY KEY,
            reference    TEXT NOT NULL,
            payload      TEXT NOT NULL DEFAULT '{}',
            status       TEXT NOT NULL DEFAULT 'pending',
            retry_count  INTEGER NOT NULL DEFAULT 0,
            created_at   TEXT NOT NULL,
            claimed_by   TEXT NOT NULL DEFAULT '',
            claimed_at   TEXT
        )
    """)
    _record_queue_schema_version(conn, 1)


def _migrate_queue_to_v2(conn: sqlite3.Connection) -> None:
    """Add durable transaction binding and queue inspection indexes."""
    ensure_column(conn, "queue_items", "transaction_id", "transaction_id TEXT NOT NULL DEFAULT ''")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_queue_items_created_at_id "
        "ON queue_items (created_at ASC, id ASC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_queue_items_status_created_at_id "
        "ON queue_items (status, created_at ASC, id ASC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_queue_items_reference_status "
        "ON queue_items (reference, status)"
    )
    _record_queue_schema_version(conn, 2)


def _migrate_queue_to_v3(conn: sqlite3.Connection) -> None:
    """Add per-attempt claim credentials and audited operator overrides.

    A pre-v3 in-progress row has no credential that can distinguish its current
    worker from a later worker using the same label. Invalidate those leases so
    they must be reacquired with a token before any further mutation.
    """
    ensure_column(conn, "queue_items", "claim_token", "claim_token TEXT NOT NULL DEFAULT ''")
    conn.execute(
        "UPDATE queue_items SET status = 'pending', claimed_by = '', claimed_at = NULL "
        "WHERE status = 'in_progress'"
    )
    conn.execute("""
        CREATE TABLE IF NOT EXISTS queue_admin_events (
            sequence        INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id         TEXT NOT NULL,
            action          TEXT NOT NULL,
            reason          TEXT NOT NULL,
            previous_status TEXT NOT NULL,
            new_status      TEXT NOT NULL,
            created_at      TEXT NOT NULL,
            FOREIGN KEY (item_id) REFERENCES queue_items(id)
        )
    """)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_queue_admin_events_item_sequence "
        "ON queue_admin_events (item_id, sequence)"
    )
    _record_queue_schema_version(conn, 3)


def _migrate_queue_to_v4(conn: sqlite3.Connection) -> None:
    """Add append-only claim attempts and corrupt-payload dispositions.

    Existing rows predate attempt tracking. Their history remains intact in
    ``queue_items``; only claims created after this migration receive attempt
    rows. The upgrade is offline under the same queue migration policy as v3.
    """
    conn.execute("""
        CREATE TABLE IF NOT EXISTS queue_attempts (
            sequence    INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id     TEXT NOT NULL,
            claim_token TEXT NOT NULL,
            claimed_by  TEXT NOT NULL,
            started_at  TEXT NOT NULL,
            finished_at TEXT,
            outcome     TEXT NOT NULL DEFAULT '',
            UNIQUE (item_id, claim_token),
            FOREIGN KEY (item_id) REFERENCES queue_items(id)
        )
    """)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_queue_attempts_item_sequence "
        "ON queue_attempts (item_id, sequence)"
    )
    conn.execute("""
        CREATE TABLE IF NOT EXISTS queue_poison_events (
            sequence   INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id    TEXT NOT NULL,
            error_type TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (item_id) REFERENCES queue_items(id)
        )
    """)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_queue_poison_events_item_sequence "
        "ON queue_poison_events (item_id, sequence)"
    )
    _record_queue_schema_version(conn, 4)


def _migrate_queue_to_v5(conn: sqlite3.Connection) -> None:
    """Persist delivery eligibility without rewriting existing items/history."""
    conn.execute("ALTER TABLE queue_items ADD COLUMN available_at TEXT")
    _record_queue_schema_version(conn, 5)


def _migrate_queue_to_v6(conn: sqlite3.Connection) -> None:
    """Persist the one-attempt fresh flag without rewriting existing items/history."""
    conn.execute(
        "ALTER TABLE queue_items ADD COLUMN fresh_attempt INTEGER NOT NULL DEFAULT 0"
    )
    _record_queue_schema_version(conn, 6)


def _migrate_queue_to_v7(conn: sqlite3.Connection) -> None:
    """Persist claim priority/deadline without rewriting existing items/history."""
    conn.execute("ALTER TABLE queue_items ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
    conn.execute("ALTER TABLE queue_items ADD COLUMN deadline TEXT")
    conn.execute(
        "CREATE INDEX idx_queue_items_claim_order ON queue_items "
        "(status, priority DESC, deadline IS NULL, deadline, created_at, id)"
    )
    _record_queue_schema_version(conn, 7)


_MIGRATION_BATCH_SIZE = 500
_FINISHED_STATUSES = (QueueStatus.SUCCESSFUL.value, QueueStatus.FAILED.value)
_FINISH_TIME_SOURCES = (
    ("queue_attempts", "finished_at"),
    ("queue_admin_events", "created_at"),
    ("queue_poison_events", "created_at"),
)


def _parse_stored_time(raw: object) -> datetime | None:
    """Parse one legacy timestamp, reading a value without an offset as UTC.

    Unparsable values are skipped: one corrupt legacy row must not block the
    upgrade for every worker.
    """
    if not isinstance(raw, str):
        return None
    try:
        value = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        value = value.replace(tzinfo=timezone.utc)
    return value


def _backfill_finished_at(conn: sqlite3.Connection, migration_time: datetime) -> None:
    """Fill finished_at for terminal items in id-ordered pages."""
    # Item ids are non-empty text, so "" sorts below every id: the same keyset
    # query serves the first page and the rest.
    last_id = ""
    while True:
        rows = conn.execute(
            "SELECT id, created_at FROM queue_items WHERE status IN (?, ?) AND id > ? "
            "ORDER BY id LIMIT ?",
            (*_FINISHED_STATUSES, last_id, _MIGRATION_BATCH_SIZE),
        ).fetchall()
        if not rows:
            break
        item_ids = [row["id"] for row in rows]
        placeholders = ", ".join("?" for _ in item_ids)
        candidates: dict[str, list[datetime]] = {item_id: [] for item_id in item_ids}
        for table, column in _FINISH_TIME_SOURCES:
            for item_id, raw in conn.execute(
                f"SELECT item_id, {column} FROM {table} WHERE item_id IN ({placeholders})",
                item_ids,
            ):
                parsed = _parse_stored_time(raw)
                if parsed is not None:
                    candidates[item_id].append(parsed)
        updates = []
        for row in rows:
            times = candidates[row["id"]]
            latest = max(times) if times else _parse_stored_time(row["created_at"])
            updates.append(
                (
                    finished_at_text(latest if latest is not None else migration_time),
                    row["id"],
                )
            )
        conn.executemany("UPDATE queue_items SET finished_at = ? WHERE id = ?", updates)
        last_id = item_ids[-1]


def _migrate_queue_to_v8(
    conn: sqlite3.Connection, *, clock: _Clock = _SYSTEM_CLOCK
) -> None:
    """Add item finish times, durable purge records and their lookup indexes."""
    conn.execute("ALTER TABLE queue_items ADD COLUMN finished_at TEXT")
    _backfill_finished_at(conn, clock.now_utc())
    conn.execute("""
        CREATE TABLE IF NOT EXISTS queue_purges (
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
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_queue_items_status_finished_at "
        "ON queue_items (status, finished_at, id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_queue_items_transaction_id "
        "ON queue_items (transaction_id)"
    )
    _record_queue_schema_version(conn, 8)


def _ensure_schema(
    conn: sqlite3.Connection, *, clock: _Clock = _SYSTEM_CLOCK
) -> None:
    """Run sequential queue migrations after rejecting future schemas."""
    with conn:
        ensure_database_compatibility(conn)
        current_version = ensure_supported_schema(
            conn,
            component=_QUEUE_SCHEMA_COMPONENT,
            supported_version=_QUEUE_SCHEMA_VERSION,
        )
        if current_version < _QUEUE_SCHEMA_VERSION and not conn.in_transaction:
            # DDL must roll back with the marker. Re-read after acquiring the
            # lock: another constructor may have completed these migrations.
            conn.execute("BEGIN IMMEDIATE")
            ensure_database_compatibility(conn)
            current_version = ensure_supported_schema(
                conn, component=_QUEUE_SCHEMA_COMPONENT,
                supported_version=_QUEUE_SCHEMA_VERSION,
            )
        ensure_schema_version_table(conn)
        if current_version < 1:
            _migrate_queue_to_v1(conn)
            current_version = 1
        if current_version < 2:
            _migrate_queue_to_v2(conn)
            current_version = 2
        if current_version < 3:
            _migrate_queue_to_v3(conn)
            current_version = 3
        if current_version < 4:
            _migrate_queue_to_v4(conn)
            current_version = 4
        if current_version < 5:
            _migrate_queue_to_v5(conn)
            current_version = 5
        if current_version < 6:
            _migrate_queue_to_v6(conn)
            current_version = 6
        if current_version < 7:
            _migrate_queue_to_v7(conn)
            current_version = 7
        if current_version < 8:
            _migrate_queue_to_v8(conn, clock=clock)
            current_version = 8
        if current_version != _QUEUE_SCHEMA_VERSION:
            raise RuntimeError(
                f"Unsupported queue schema version {current_version}; "
                f"expected {_QUEUE_SCHEMA_VERSION}"
            )


def _prepare_queue_database(
    db_path: str, *, clock: _Clock = _SYSTEM_CLOCK
) -> None:
    """Create or migrate queue storage once, on a fresh connection."""
    conn = _connect(db_path)
    try:
        # These checks must precede the persistent journal policy. The
        # checks inside _ensure_schema protect every later connection.
        ensure_database_compatibility(conn)
        ensure_supported_schema(
            conn,
            component=_QUEUE_SCHEMA_COMPONENT,
            supported_version=_QUEUE_SCHEMA_VERSION,
        )
        configure_rollback_journal(conn)
        _ensure_schema(conn, clock=clock)
    finally:
        conn.close()


def _limit_offset_clause(*, limit: int | None, offset: int) -> tuple[str, list[int]]:
    if isinstance(limit, bool) or (limit is not None and not isinstance(limit, int)):
        raise type_error("queue.list_items.limit", "int | None", limit)
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise type_error("queue.list_items.offset", "int", offset)
    if limit is not None and limit < 0:
        raise value_error("queue.list_items.limit", "int >= 0 | None", limit)
    if offset < 0:
        raise value_error("queue.list_items.offset", "int >= 0", offset)

    if limit is None:
        if offset == 0:
            return "", []
        return " LIMIT -1 OFFSET ?", [offset]
    return " LIMIT ? OFFSET ?", [limit, offset]


# Shared claim conditions: the read-only probes compose these same fragments
# so they agree with next_item by construction.
_STALE_IN_PROGRESS = (
    "status = 'in_progress' AND claimed_at IS NOT NULL "
    "AND (CAST(strftime('%s', ?) AS INTEGER) - CAST(strftime('%s', claimed_at) AS INTEGER)) > ?"
)

# Claim selection: eligible pending items by priority, deadline (none last),
# creation time and id. idx_queue_items_claim_order (schema v7) serves it.
_CLAIM_SELECT = (
    f"SELECT * FROM queue_items WHERE status = 'pending' AND {DUE_AVAILABLE_AT} "
    "ORDER BY priority DESC, deadline IS NULL, deadline, created_at ASC, id ASC LIMIT 1"
)
# A claim or quarantine write applies only while the selected row is still
# pending, due, and holds the validated available_at, deadline and priority.
_SELECTED_ROW_FENCE = (
    "WHERE id = ? AND status = 'pending' "
    "AND available_at IS ? AND deadline IS ? AND priority = ? "
    f"AND {DUE_AVAILABLE_AT}"
)


def _selected_row_fence_params(row: sqlite3.Row, now: datetime) -> tuple[object, ...]:
    return (row["id"], row["available_at"], row["deadline"], row["priority"], available_at_text(now))


_INSERT_ITEM = (
    "INSERT INTO queue_items "
    "(id, reference, payload, status, retry_count, created_at, claimed_by, claimed_at, "
    "claim_token, transaction_id, available_at, fresh_attempt, priority, deadline, finished_at) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)

_TERMINAL_STATUSES = (QueueStatus.SUCCESSFUL, QueueStatus.FAILED)


def _finished_at_for(status: QueueStatus | str, now: datetime) -> str | None:
    """Return the stored finish time for a status: now when terminal, else null."""
    return finished_at_text(now) if status in _TERMINAL_STATUSES else None


def _insert_finished_at(item: QueueItem, now: datetime) -> str | None:
    """Return the stored finish time for one inserted item, or refuse it."""
    if item.status not in _TERMINAL_STATUSES and item.finished_at is not None:
        raise value_error(
            "queue.finished_at",
            "null for a pending or in_progress item",
            item.finished_at,
        )
    if item.finished_at is not None:
        return finished_at_text(item.finished_at)
    return _finished_at_for(item.status, now)


def _insert_row(item: QueueItem, *, now: datetime) -> tuple[object, ...]:
    """Validate one item and build its insert parameters without touching storage."""
    priority = checked_priority(item.priority)
    available_text = available_at_text(item.available_at)
    deadline = deadline_text(item.deadline)
    finished_text = _insert_finished_at(item, now)
    validate_json_object(item.payload, path="queue item payload")
    return (
        item.id,
        item.reference,
        json.dumps(item.payload),
        item.status,
        item.retry_count,
        item.created_at.isoformat(),
        item.claimed_by,
        item.claimed_at.isoformat() if item.claimed_at else None,
        item.claim_token,
        item.transaction_id,
        available_text,
        1 if item.fresh_attempt else 0,
        priority,
        deadline,
        finished_text,
    )


def _insert_item(conn: sqlite3.Connection, item: QueueItem, *, now: datetime) -> None:
    conn.execute(_INSERT_ITEM, _insert_row(item, now=now))


def _reference_exists(
    conn: sqlite3.Connection,
    reference: str,
    statuses: tuple[QueueStatus, ...] | None,
) -> bool:
    """Return whether an item with this reference matches the status selection.

    ``statuses`` follows the shared rule: None means any status and an empty
    selection matches nothing, answered without a query.
    """
    if statuses == ():
        return False
    status_filter, status_values = status_filter_clause(statuses)
    row = conn.execute(
        f"SELECT 1 FROM queue_items WHERE reference = ?{status_filter} LIMIT 1",
        [reference, *status_values],
    ).fetchone()
    return row is not None


@contextmanager
def _write_transaction(db_path: str) -> Iterator[sqlite3.Connection]:
    """Open storage, ensure the schema, and hold one write transaction."""
    conn = _connect(db_path)
    try:
        with conn:
            _ensure_schema(conn)
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()


def _open_attempt(
    conn: sqlite3.Connection,
    *,
    item_id: str,
    claim_token: str,
    claimed_by: str,
    started_at: datetime,
) -> None:
    conn.execute(
        "INSERT INTO queue_attempts "
        "(item_id, claim_token, claimed_by, started_at) VALUES (?, ?, ?, ?)",
        (item_id, claim_token, claimed_by, started_at.isoformat()),
    )


def _close_attempt(
    conn: sqlite3.Connection,
    *,
    item_id: str,
    claim_token: str,
    outcome: QueueAttemptOutcome,
    finished_at: datetime,
) -> None:
    """Record one final outcome when the claim was created under schema v4."""
    conn.execute(
        "UPDATE queue_attempts SET outcome = ?, finished_at = ? "
        "WHERE item_id = ? AND claim_token = ? AND outcome = ''",
        (outcome, finished_at.isoformat(), item_id, claim_token),
    )


def _admin_reason(reason: object) -> str:
    """Return the stripped administrative reason, refusing a blank or non-str one."""
    if not isinstance(reason, str) or not reason.strip():
        raise value_error("queue.admin.reason", "non-empty str", reason)
    return reason.strip()


def _record_admin_event(
    conn: sqlite3.Connection,
    *,
    item_id: str,
    action: str,
    reason: str,
    previous_status: QueueStatus | str,
    new_status: QueueStatus | str,
    created_at: datetime,
) -> None:
    """Append one audited administrative transition in the caller's transaction."""
    conn.execute(
        "INSERT INTO queue_admin_events "
        "(item_id, action, reason, previous_status, new_status, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (item_id, action, reason, previous_status, new_status, created_at.isoformat()),
    )


def _record_poison_event(
    conn: sqlite3.Connection,
    *,
    item_id: str,
    error_type: str,
    created_at: datetime,
) -> None:
    conn.execute(
        "INSERT INTO queue_poison_events (item_id, error_type, created_at) VALUES (?, ?, ?)",
        (item_id, error_type, created_at.isoformat()),
    )


class QueueSettings(NamedTuple):
    db_path: str
    lease_timeout: int
    max_retries: int
    retry_delay: float
    retry_backoff: float


def queue_settings(cfg: dict[str, object]) -> QueueSettings:
    """Validate one [queue] section without opening storage."""
    validation_config = {f"queue.{key}": value for key, value in cfg.items()}
    db_path = optional_config(
        validation_config,
        "queue.db_path",
        str,
        _DEFAULT_DB_PATH,
    )
    lease_timeout = optional_config(
        validation_config,
        "queue.lease_timeout",
        int,
        _DEFAULT_LEASE_TIMEOUT,
    )
    max_retries = optional_config(
        validation_config,
        "queue.max_retries",
        int,
        _DEFAULT_MAX_RETRIES,
    )
    if lease_timeout <= 0:
        raise value_error("queue.lease_timeout", "int > 0", lease_timeout)
    if max_retries < 0:
        raise value_error("queue.max_retries", "int >= 0", max_retries)
    retry_delay, retry_backoff = retry_policy(cfg)
    validate_durable_sqlite_path(db_path, field="queue.db_path")
    return QueueSettings(db_path, lease_timeout, max_retries, retry_delay, retry_backoff)


class SqliteQueue:
    """Priority-ordered work queue backed by SQLite.

    Multi-worker safe: uses BEGIN IMMEDIATE to atomically claim items so
    two workers cannot claim the same item simultaneously.

    Stale reclaim: items left IN_PROGRESS longer than lease_timeout seconds
    are treated as abandoned and returned to delayed PENDING on next_item().

    Retry: fail() increments retry_count. With retry=True it resets to PENDING
    with a durable eligibility time if under max_retries; otherwise FAILED. With
    retry=False it marks FAILED immediately.

    Config keys (all from the [queue] section of config.toml):
        db_path        (str)  Path to the SQLite file. Default: "queue.db"
        lease_timeout  (int)  Seconds before an IN_PROGRESS item is reclaimed. Default: 30
        max_retries    (int)  Max times an item may be retried on fail. Default: 3
        retry_delay    (number) Base delivery delay, 0..86400 seconds. Default: 1
        retry_backoff  (number) Delivery delay multiplier >= 1. Default: 2
    """

    def __init__(self, config: dict[str, object] | None = None) -> None:
        cfg: dict[str, object] = config or {}
        settings = queue_settings(cfg)

        self.db_path: str = settings.db_path
        self.lease_timeout: int = settings.lease_timeout
        self.max_retries: int = settings.max_retries
        self.retry_delay: float = settings.retry_delay
        self.retry_backoff: float = settings.retry_backoff
        self._clock: _Clock = _SYSTEM_CLOCK

        # The constructor is the only queue entry point that retries: it
        # prepares storage before any runner can protect it. The logger is
        # resolved only if a retry happens, so a construction that never
        # waits leaves the application's logging configuration untouched.
        _run_preparation_with_retries(
            lambda: _prepare_queue_database(self.db_path, clock=self._clock),
            max_attempts=_PREPARE_ATTEMPTS,
            delay_seconds=_PREPARE_RETRY_DELAY_SECONDS,
            clock=self._clock,
            log_source=get_logger,
            event="queue_prepare_retry",
            operation="prepare_queue_database",
            worker_id="",
            queue_item_id="",
        )

    def get_item(self, item_id: str) -> QueueItem | None:
        """Return a queue item by ID, or None if not found."""
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
            row = conn.execute(
                f"{ITEM_SELECT} WHERE id = ?", (item_id,)
            ).fetchone()
            return row_to_item(row) if row else None
        finally:
            conn.close()

    def add(self, item: QueueItem) -> None:
        """Insert a new item into the queue."""
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
                _insert_item(conn, item, now=self._clock.now_utc())
        finally:
            conn.close()

    def add_many(self, items: Iterable[QueueItem]) -> None:
        """Insert every item in one transaction; any failure stores none of them."""
        # An empty status selection skips nothing, so every item is inserted.
        self.add_many_once(items, active_statuses=())

    def list_items(
        self,
        *,
        statuses: Iterable[QueueStatus] | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> list[QueueItem]:
        """Return queue items, optionally filtered by status, in deterministic order."""
        status_filter, status_values = status_filter_clause(statuses)
        limit_clause, limit_params = _limit_offset_clause(limit=limit, offset=offset)

        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
            rows = conn.execute(
                f"{ITEM_SELECT} WHERE 1=1"
                f"{status_filter} ORDER BY {ITEM_ORDER}{limit_clause}",
                [*status_values, *limit_params],
            ).fetchall()
            return [row_to_item(row) for row in rows]
        finally:
            conn.close()

    def has_reference(
        self,
        reference: str,
        *,
        statuses: Iterable[QueueStatus] | None = None,
    ) -> bool:
        """Return True when a queue item exists for reference and optional statuses."""
        selection = None if statuses is None else tuple(statuses)

        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
            return _reference_exists(conn, reference, selection)
        finally:
            conn.close()

    def add_many_once(
        self,
        items: Iterable[QueueItem],
        *,
        active_statuses: Iterable[QueueStatus] | None = (QueueStatus.PENDING, QueueStatus.IN_PROGRESS),
    ) -> tuple[bool, ...]:
        """Insert each item unless an item with its reference is active; one transaction.

        Returns one flag per item: True when it was added, False when it was
        skipped. ``active_statuses`` follows the shared rule: None means any
        status and an empty selection matches nothing. Earlier inserts of the
        same call are visible to later reference checks.
        """
        materialized = tuple(items)
        if not materialized:
            return ()
        selection = None if active_statuses is None else tuple(active_statuses)
        # Validate and build every row before taking the write lock.
        now = self._clock.now_utc()
        rows = [_insert_row(item, now=now) for item in materialized]
        results: list[bool] = []
        with _write_transaction(self.db_path) as conn:
            for item, row in zip(materialized, rows, strict=True):
                if _reference_exists(conn, item.reference, selection):
                    results.append(False)
                    continue
                conn.execute(_INSERT_ITEM, row)
                results.append(True)
        return tuple(results)

    def add_once(
        self,
        item: QueueItem,
        *,
        active_statuses: Iterable[QueueStatus] | None = (QueueStatus.PENDING, QueueStatus.IN_PROGRESS),
    ) -> bool:
        """Insert item unless another item with the same reference is active.

        Unlike ``add_many_once``, a skipped duplicate is not validated: its
        fields cannot be stored.
        """
        selection = None if active_statuses is None else tuple(active_statuses)
        with _write_transaction(self.db_path) as conn:
            if _reference_exists(conn, item.reference, selection):
                # The skip commits an empty transaction; nothing was written.
                return False
            _insert_item(conn, item, now=self._clock.now_utc())
        return True

    def _has_due(self, conn: sqlite3.Connection, now: datetime) -> bool:
        """Apply next_item's delivery conditions without loading any payload."""
        pending = conn.execute(
            f"SELECT 1 FROM queue_items WHERE status = 'pending' AND {DUE_AVAILABLE_AT} LIMIT 1",
            (available_at_text(now),),
        ).fetchone()
        if pending is not None:
            return True
        if self.retry_delay != 0:
            return False
        stale = conn.execute(
            f"SELECT 1 FROM queue_items WHERE {_STALE_IN_PROGRESS} "
            "AND retry_count < ? LIMIT 1",
            (now.isoformat(), self.lease_timeout, self.max_retries),
        ).fetchone()
        return stale is not None

    def has_due_item(self) -> bool:
        """Return True exactly when next_item called now would deliver an item.

        Read-only: opens the queue database read-only, writes nothing and
        loads no payload, so a due pending item whose payload next_item
        would quarantine still counts as due. A stale in-progress item
        counts only when retry_delay is 0, it is stale under next_item's
        rule, and its retry budget is not spent.
        """
        now = self._clock.now_utc()
        with readonly_queue_transaction(self.db_path) as conn:
            return self._has_due(conn, now)

    def next_due_at(self) -> datetime | None:
        """Return the earliest moment next_item could next deliver or reclaim.

        Read-only, like has_due_item. Returns the queue clock's now when an
        item is already due, otherwise the earliest of the pending
        available_at values and the reclaim moments that next_item's
        whole-second stale rule gives in-progress items, or None when
        there is no such candidate. Raises ValueError naming
        queue.available_at when the earliest pending available_at is not
        canonical UTC text.
        """
        now = self._clock.now_utc()
        with readonly_queue_transaction(self.db_path) as conn:
            if self._has_due(conn, now):
                return now
            candidates: list[datetime] = []
            # An aggregate query always returns one row, NULL when nothing matched.
            (earliest_pending,) = conn.execute(
                "SELECT MIN(available_at) FROM queue_items WHERE status = 'pending'"
            ).fetchone()
            pending_at = parse_available_at(earliest_pending)
            if pending_at is not None:
                candidates.append(pending_at)
            (earliest_claimed,) = conn.execute(
                "SELECT MIN(CAST(strftime('%s', claimed_at) AS INTEGER)) "
                "FROM queue_items WHERE status = 'in_progress' AND claimed_at IS NOT NULL"
            ).fetchone()
            if earliest_claimed is not None:
                # _STALE_IN_PROGRESS compares whole seconds with ">", hence the +1.
                candidates.append(
                    datetime.fromtimestamp(
                        earliest_claimed + self.lease_timeout + 1, timezone.utc
                    )
                )
            return min(candidates) if candidates else None

    def next_item(self, worker_id: str = "") -> QueueItem | None:
        """Atomically claim the highest-priority eligible PENDING item, or None if none is due.

        Also reclaims stale IN_PROGRESS items (older than lease_timeout seconds)
        back to delayed PENDING before selecting. No delivery wait is performed.
        """
        if not worker_id:
            worker_id = socket.gethostname()

        now = self._clock.now_utc()
        conn = _connect(self.db_path)
        transaction_started = False
        try:
            with conn:
                _ensure_schema(conn)

            # Reclaim stale items in a short write transaction before selecting.
            conn.execute("BEGIN IMMEDIATE")
            transaction_started = True
            stale_rows = conn.execute(
                "SELECT id, retry_count, claimed_by, claim_token FROM queue_items "
                f"WHERE {_STALE_IN_PROGRESS}",
                (now.isoformat(), self.lease_timeout),
            ).fetchall()
            for stale in stale_rows:
                retry_count = int(stale["retry_count"]) + 1
                new_status = "pending" if retry_count <= self.max_retries else "failed"
                claimed_by = "" if new_status == "pending" else stale["claimed_by"]
                due = retry_available_at(now, retry_count, self.retry_delay, self.retry_backoff) if new_status == "pending" else None
                result = conn.execute(
                    "UPDATE queue_items SET status = ?, retry_count = ?, claimed_by = ?, "
                    "claimed_at = NULL, claim_token = '', available_at = ?, finished_at = ? "
                    "WHERE id = ? AND status = 'in_progress' AND claim_token = ?",
                    (
                        new_status, retry_count, claimed_by, due,
                        _finished_at_for(new_status, now),
                        stale["id"], stale["claim_token"],
                    ),
                )
                if result.rowcount == 1 and stale["claim_token"]:
                    _close_attempt(
                        conn,
                        item_id=stale["id"],
                        claim_token=stale["claim_token"],
                        outcome=QueueAttemptOutcome.LEASE_EXPIRED,
                        finished_at=now,
                    )
            conn.execute("COMMIT")
            transaction_started = False

            while True:
                # Validate outside the write lock. A guarded UPDATE below keeps
                # claiming atomic when multiple workers race for the same row.
                now_text = available_at_text(self._clock.now_utc())
                row = conn.execute(_CLAIM_SELECT, (now_text,)).fetchone()

                if row is None:
                    return None

                # Refuse corrupt ordering fields before any claim or quarantine write.
                parse_available_at(row["available_at"])
                parse_deadline(row["deadline"])
                checked_priority(row["priority"])
                try:
                    payload = load_payload(row["payload"])
                except (json.JSONDecodeError, JsonStateError) as exc:
                    conn.execute("BEGIN IMMEDIATE")
                    transaction_started = True
                    now = self._clock.now_utc()
                    result = conn.execute(
                        "UPDATE queue_items SET status = 'failed', claimed_by = '', "
                        "claimed_at = NULL, claim_token = '', available_at = NULL, finished_at = ? "
                        + _SELECTED_ROW_FENCE,
                        (finished_at_text(now), *_selected_row_fence_params(row, now)),
                    )
                    if result.rowcount == 1:
                        _record_poison_event(
                            conn,
                            item_id=row["id"],
                            error_type=type(exc).__name__,
                            created_at=now,
                        )
                    conn.execute("COMMIT")
                    transaction_started = False
                    continue
                now = self._clock.now_utc()
                claim_token = uuid.uuid4().hex

                conn.execute("BEGIN IMMEDIATE")
                transaction_started = True
                result = conn.execute(
                    "UPDATE queue_items SET status = 'in_progress', claimed_by = ?, claimed_at = ?, "
                    "claim_token = ?, available_at = NULL "
                    + _SELECTED_ROW_FENCE,
                    (worker_id, now.isoformat(), claim_token, *_selected_row_fence_params(row, now)),
                )
                if result.rowcount != 1:
                    conn.execute("COMMIT")
                    transaction_started = False
                    continue
                _open_attempt(
                    conn,
                    item_id=row["id"],
                    claim_token=claim_token,
                    claimed_by=worker_id,
                    started_at=now,
                )
                updated = conn.execute(
                    "SELECT * FROM queue_items WHERE id = ?", (row["id"],)
                ).fetchone()
                item = row_to_item(updated, payload=payload)
                conn.execute("COMMIT")
                transaction_started = False
                return item
        except Exception:
            if transaction_started:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def bind_transaction(
        self,
        item_id: str,
        transaction_id: str,
        *,
        claimed_by: str,
        claim_token: str,
    ) -> None:
        """Bind a persisted transaction id to the currently claimed queue item."""
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
                result = conn.execute(
                    "UPDATE queue_items SET transaction_id = ? "
                    "WHERE id = ? AND status = 'in_progress' AND claimed_by = ? "
                    "AND claim_token = ? AND claim_token != ''",
                    (transaction_id, item_id, claimed_by, claim_token),
                )
                if result.rowcount != 1:
                    raise QueueLeaseLostError(
                        f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
                    )
        finally:
            conn.close()

    def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        """Extend the currently claimed queue item lease for its owner."""
        now = self._clock.now_utc()
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
                result = conn.execute(
                    "UPDATE queue_items SET claimed_at = ? "
                    "WHERE id = ? AND status = 'in_progress' AND claimed_by = ? "
                    "AND claim_token = ? AND claim_token != ''",
                    (now.isoformat(), item_id, claimed_by, claim_token),
                )
                if result.rowcount != 1:
                    raise QueueLeaseLostError(
                        f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
                    )
        finally:
            conn.close()

    def consume_fresh_attempt(
        self, item_id: str, *, claimed_by: str, claim_token: str
    ) -> None:
        """Clear the fresh-attempt flag for the currently claimed queue item."""
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
                result = conn.execute(
                    "UPDATE queue_items SET fresh_attempt = 0 "
                    "WHERE id = ? AND status = 'in_progress' AND claimed_by = ? "
                    "AND claim_token = ? AND claim_token != ''",
                    (item_id, claimed_by, claim_token),
                )
                if result.rowcount != 1:
                    raise QueueLeaseLostError(
                        f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
                    )
        finally:
            conn.close()

    def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        """Mark an item successful when the supplied claim is still current."""
        now = self._clock.now_utc()
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
                result = conn.execute(
                    "UPDATE queue_items SET status = 'successful', finished_at = ?, "
                    "claimed_at = NULL, claim_token = '', available_at = NULL "
                    "WHERE id = ? AND status = 'in_progress' AND claimed_by = ? "
                    "AND claim_token = ? AND claim_token != ''",
                    (finished_at_text(now), item_id, claimed_by, claim_token),
                )
                if result.rowcount != 1:
                    raise QueueLeaseLostError(
                        f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
                    )
                _close_attempt(
                    conn,
                    item_id=item_id,
                    claim_token=claim_token,
                    outcome=QueueAttemptOutcome.SUCCESSFUL,
                    finished_at=now,
                )
        finally:
            conn.close()

    def fail(
        self,
        item_id: str,
        *,
        retry: bool = True,
        claimed_by: str,
        claim_token: str,
    ) -> QueueAttemptOutcome:
        """Close the current attempt and return its actual durable disposition."""
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
                row = conn.execute(
                    "SELECT retry_count FROM queue_items "
                    "WHERE id = ? AND status = 'in_progress' AND claimed_by = ? "
                    "AND claim_token = ? AND claim_token != ''",
                    (item_id, claimed_by, claim_token),
                ).fetchone()
                if row is None:
                    raise QueueLeaseLostError(
                        f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
                    )
                new_count = row["retry_count"] + 1
                new_status = "pending" if retry and new_count <= self.max_retries else "failed"
                next_claimed_by = "" if new_status == "pending" else claimed_by
                now = self._clock.now_utc()
                due = retry_available_at(now, new_count, self.retry_delay, self.retry_backoff) if new_status == "pending" else None
                result = conn.execute(
                    "UPDATE queue_items SET status = ?, retry_count = ?, claimed_by = ?, "
                    "claimed_at = NULL, claim_token = '', available_at = ?, finished_at = ? "
                    "WHERE id = ? AND status = 'in_progress' AND claimed_by = ? "
                    "AND claim_token = ? AND claim_token != ''",
                    (
                        new_status, new_count, next_claimed_by, due,
                        _finished_at_for(new_status, now),
                        item_id, claimed_by, claim_token,
                    ),
                )
                if result.rowcount != 1:
                    raise QueueLeaseLostError(
                        f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
                    )
                outcome = (
                    QueueAttemptOutcome.RETRY_SCHEDULED
                    if new_status == "pending"
                    else QueueAttemptOutcome.FAILED
                )
                _close_attempt(
                    conn,
                    item_id=item_id,
                    claim_token=claim_token,
                    outcome=outcome,
                    finished_at=now,
                )
                return outcome
        finally:
            conn.close()

    def force_complete(self, item_id: str, *, reason: str) -> None:
        """Administratively mark an item successful and record the reason."""
        self._force_transition(item_id, QueueStatus.SUCCESSFUL, reason=reason, retry=False)

    def force_fail(self, item_id: str, *, reason: str, retry: bool = False) -> None:
        """Administratively fail or requeue an item and record the reason."""
        self._force_transition(item_id, QueueStatus.FAILED, reason=reason, retry=retry)

    def requeue(
        self, item_id: str, *, reason: str, reset_retries: bool = True
    ) -> None:
        """Return a FAILED item to PENDING under its bound transaction, audited.

        ``reset_retries=False`` keeps ``retry_count``. A bound item is flagged
        ``fresh_attempt`` so its next resume re-runs business-failed steps once.
        """
        reason = _admin_reason(reason)
        now = self._clock.now_utc()
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT status, payload, transaction_id, retry_count "
                    "FROM queue_items WHERE id = ?",
                    (item_id,),
                ).fetchone()
                if row is None:
                    raise KeyError(f"Queue item not found: {item_id!r}")
                if row["status"] != QueueStatus.FAILED:
                    raise ValueError(
                        f"Queue item {item_id!r} is not failed "
                        f"(status: {row['status']}); only failed items can be requeued"
                    )
                try:
                    load_payload(row["payload"])
                except (json.JSONDecodeError, JsonStateError):
                    raise ValueError(
                        f"Queue item {item_id!r} payload is poisoned; "
                        "requeue would quarantine it again"
                    ) from None
                conn.execute(
                    "UPDATE queue_items SET status = 'pending', retry_count = ?, "
                    "claimed_by = '', claimed_at = NULL, claim_token = '', "
                    "available_at = NULL, finished_at = NULL, fresh_attempt = ? "
                    "WHERE id = ? AND status = 'failed'",
                    (
                        0 if reset_retries else int(row["retry_count"]),
                        1 if row["transaction_id"] != "" else 0,
                        item_id,
                    ),
                )
                _record_admin_event(
                    conn,
                    item_id=item_id,
                    action="requeue",
                    reason=reason,
                    previous_status=QueueStatus.FAILED,
                    new_status=QueueStatus.PENDING,
                    created_at=now,
                )
        finally:
            conn.close()

    def _force_transition(
        self,
        item_id: str,
        requested_status: QueueStatus,
        *,
        reason: str,
        retry: bool,
    ) -> None:
        reason = _admin_reason(reason)
        now = self._clock.now_utc()
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
                # Acquire the write lock before reading the claim token.  An
                # override must transition and close the same claim it audits,
                # rather than a claim acquired between a deferred read and its
                # later update.
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT status, retry_count, claim_token FROM queue_items WHERE id = ?", (item_id,)
                ).fetchone()
                if row is None:
                    raise KeyError(f"Queue item not found: {item_id!r}")
                retry_count = int(row["retry_count"])
                new_status = requested_status
                if requested_status == QueueStatus.FAILED:
                    if retry and retry_count + 1 > self.max_retries:
                        # Raising inside the locked block rolls back: nothing is written.
                        raise ValueError(
                            f"Queue item {item_id!r} retry budget is exhausted "
                            f"(retry_count {retry_count}, max_retries {self.max_retries}); "
                            "use requeue to give it a fresh attempt"
                        )
                    retry_count += 1
                    if retry:
                        new_status = QueueStatus.PENDING
                due = retry_available_at(now, retry_count, self.retry_delay, self.retry_backoff) if new_status == QueueStatus.PENDING else None
                conn.execute(
                    "UPDATE queue_items SET status = ?, retry_count = ?, claimed_by = '', "
                    "claimed_at = NULL, claim_token = '', available_at = ?, finished_at = ? "
                    "WHERE id = ?",
                    (
                        new_status, retry_count, due,
                        _finished_at_for(new_status, now),
                        item_id,
                    ),
                )
                if row["claim_token"]:
                    _close_attempt(
                        conn,
                        item_id=item_id,
                        claim_token=row["claim_token"],
                        outcome=QueueAttemptOutcome.ADMIN_OVERRIDE,
                        finished_at=now,
                    )
                _record_admin_event(
                    conn,
                    item_id=item_id,
                    action=(
                        "force_complete"
                        if requested_status == QueueStatus.SUCCESSFUL
                        else "force_fail"
                    ),
                    reason=reason,
                    previous_status=row["status"],
                    new_status=new_status,
                    created_at=now,
                )
        finally:
            conn.close()

    def list_admin_events(self, item_id: str | None = None) -> list[QueueAdminEvent]:
        """Return administrative overrides in durable sequence order."""
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
            if item_id is None:
                rows = conn.execute(
                    "SELECT * FROM queue_admin_events ORDER BY sequence"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM queue_admin_events WHERE item_id = ? ORDER BY sequence",
                    (item_id,),
                ).fetchall()
            return [
                QueueAdminEvent(
                    sequence=row["sequence"],
                    item_id=row["item_id"],
                    action=row["action"],
                    reason=row["reason"],
                    previous_status=QueueStatus(row["previous_status"]),
                    new_status=QueueStatus(row["new_status"]),
                    created_at=datetime.fromisoformat(row["created_at"]),
                )
                for row in rows
            ]
        finally:
            conn.close()

    def list_attempts(self, item_id: str | None = None) -> list[QueueAttempt]:
        """Return recorded post-v4 claim attempts in durable sequence order.

        Rows that existed before queue schema v4 have no invented historical
        attempt records; attempts begin when a v4 queue claim is created.
        """
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
            if item_id is None:
                rows = conn.execute(
                    f"{ATTEMPT_SELECT} ORDER BY {ATTEMPT_ORDER}"
                ).fetchall()
            else:
                rows = conn.execute(
                    f"{ATTEMPT_SELECT} WHERE item_id = ? ORDER BY {ATTEMPT_ORDER}",
                    (item_id,),
                ).fetchall()
            return [row_to_attempt(row) for row in rows]
        finally:
            conn.close()

    def list_poison_events(self, item_id: str | None = None) -> list[QueuePoisonEvent]:
        """Return malformed-payload quarantines in durable sequence order."""
        conn = _connect(self.db_path)
        try:
            with conn:
                _ensure_schema(conn)
            if item_id is None:
                rows = conn.execute(
                    f"{POISON_SELECT} ORDER BY {POISON_ORDER}"
                ).fetchall()
            else:
                rows = conn.execute(
                    f"{POISON_SELECT} WHERE item_id = ? ORDER BY {POISON_ORDER}",
                    (item_id,),
                ).fetchall()
            return [row_to_poison_event(row) for row in rows]
        finally:
            conn.close()
