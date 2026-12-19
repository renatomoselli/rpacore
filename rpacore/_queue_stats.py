"""Read-only queue statistics: one consistent summary per read transaction.

The summary opens existing current-schema storage through
``open_readonly_queue`` only and never migrates, claims, or repairs it. Every
figure is read inside one ``BEGIN`` read transaction, so counts add up even
while workers run. Oldest-timestamp sorts happen in SQL (``julianday`` honours
offsets) and are parsed in Python, attaching ``timezone.utc`` to naive text so
every returned timestamp is aware.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from rpacore._clock import _SYSTEM_CLOCK, _is_aware_datetime
from rpacore._queue_read import readonly_queue_transaction
from rpacore._queue_retry import (
    DUE_AVAILABLE_AT,
    available_at_text,
    parse_available_at,
)

_clock = _SYSTEM_CLOCK

_STATUS_COUNTS = "SELECT status, COUNT(*) FROM queue_items GROUP BY status"
_PENDING_COUNTS = (
    "SELECT "
    f"COALESCE(SUM(CASE WHEN {DUE_AVAILABLE_AT} THEN 1 ELSE 0 END), 0), "
    "COALESCE(SUM(CASE WHEN retry_count > 0 THEN 1 ELSE 0 END), 0), "
    "MIN(CASE WHEN available_at > ? THEN available_at END) "
    "FROM queue_items WHERE status = 'pending'"
)
_OLDEST_PENDING_CREATED_AT = (
    "SELECT created_at FROM queue_items WHERE status = 'pending' "
    "ORDER BY julianday(created_at), created_at LIMIT 1"
)
_OLDEST_IN_PROGRESS_CLAIMED_AT = (
    "SELECT claimed_at FROM queue_items WHERE status = 'in_progress' "
    "AND claimed_at IS NOT NULL ORDER BY julianday(claimed_at), claimed_at LIMIT 1"
)
_POISONED_COUNT = (
    "SELECT COUNT(*) FROM queue_items AS i WHERE i.status = 'failed' "
    "AND EXISTS (SELECT 1 FROM queue_poison_events AS p WHERE p.item_id = i.id)"
)


@dataclass(frozen=True)
class QueueStats:
    """One versioned, point-in-time summary of persisted queue records."""

    generated_at: datetime
    pending: int
    in_progress: int
    successful: int
    failed: int
    pending_due: int
    pending_delayed: int
    pending_retrying: int
    poisoned: int
    oldest_pending_created_at: datetime | None
    next_available_at: datetime | None
    oldest_in_progress_claimed_at: datetime | None
    format_version: int = 1


def query_queue_stats(db_path: str) -> QueueStats:
    """Return one read-only summary of a current-schema queue database."""
    from rpacore.queue import QueueStatus

    with readonly_queue_transaction(db_path) as connection:
        now = _as_utc(_clock.now_utc())
        now_text = available_at_text(now)

        counts = {status: 0 for status in QueueStatus}
        for raw_status, count in connection.execute(_STATUS_COUNTS):
            counts[QueueStatus(raw_status)] = int(count)

        due, retrying, next_available = connection.execute(
            _PENDING_COUNTS, (now_text, now_text)
        ).fetchone()
        oldest_pending = connection.execute(_OLDEST_PENDING_CREATED_AT).fetchone()
        oldest_claimed = connection.execute(_OLDEST_IN_PROGRESS_CLAIMED_AT).fetchone()
        (poisoned,) = connection.execute(_POISONED_COUNT).fetchone()

    pending = counts[QueueStatus.PENDING]
    pending_due = int(due)
    return QueueStats(
        generated_at=now,
        pending=pending,
        in_progress=counts[QueueStatus.IN_PROGRESS],
        successful=counts[QueueStatus.SUCCESSFUL],
        failed=counts[QueueStatus.FAILED],
        pending_due=pending_due,
        pending_delayed=pending - pending_due,
        pending_retrying=int(retrying),
        poisoned=int(poisoned),
        oldest_pending_created_at=_stored_timestamp(
            None if oldest_pending is None else oldest_pending[0]
        ),
        next_available_at=parse_available_at(next_available),
        oldest_in_progress_claimed_at=_stored_timestamp(
            None if oldest_claimed is None else oldest_claimed[0]
        ),
    )


def _as_utc(value: datetime) -> datetime:
    """Return an aware UTC datetime; naive values are taken as UTC."""
    if not _is_aware_datetime(value):
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _stored_timestamp(raw: str | None) -> datetime | None:
    """Parse one stored timestamp strictly, or None when the row is absent."""
    if raw is None:
        return None
    return _as_utc(datetime.fromisoformat(raw))
