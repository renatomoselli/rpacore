"""Storage purge: validate, delete old finished records, keep durable audit.

One batch of at most ``_BATCH_SIZE`` queue items is deleted per write
transaction. A queue purge that also deletes bound transactions is not part of
this slice.
"""

from __future__ import annotations

import getpass
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType

from rpacore._clock import _SYSTEM_CLOCK, _Clock
from rpacore._purge_rules import QUEUE_TABLES, delete_queue_rows, queue_candidates
from rpacore._queue_retry import finished_at_text, utc_text
from rpacore._sqlite import connect_sqlite
from rpacore._validation import type_error, value_error
from rpacore.queue import QueueStatus, _admin_reason, _prepare_queue_database

_BATCH_SIZE = 500
_clock: _Clock = _SYSTEM_CLOCK


@dataclass(frozen=True)
class PurgedDatabase:
    """What one purge did to one database file."""

    component: str
    deleted: Mapping[str, int]
    purge_id: int | None
    free_bytes: int
    vacuumed: bool = False
    vacuum_error: str | None = None


@dataclass(frozen=True)
class PurgeResult:
    """One purge run's durable record ids and per-database counts."""

    dry_run: bool
    finished_before: datetime
    statuses: tuple[str, ...]
    databases: tuple[PurgedDatabase, ...]
    kept_referenced: int
    kept_unverified: int
    kept_unfinished: int
    format_version: int = 1


def purge_queue_items(
    db_path: str,
    *,
    finished_before: datetime,
    statuses: Iterable[QueueStatus] = (QueueStatus.SUCCESSFUL, QueueStatus.FAILED),
    transaction_db_path: str | None = None,
    dry_run: bool = False,
    reason: str | None = None,
    operator: str | None = None,
    vacuum: bool = False,
) -> PurgeResult:
    """Delete finished queue items older than ``finished_before``.

    Deletes one batch and writes one ``queue_purges`` record with the rows it
    deleted.
    """
    cutoff = _validated_cutoff(finished_before)
    selected = _validated_statuses(statuses)
    if dry_run:
        raise NotImplementedError("queue purge dry runs are not implemented")
    if vacuum:
        raise NotImplementedError("queue purge VACUUM is not implemented")
    if transaction_db_path is not None:
        raise NotImplementedError("queue purge with a transaction database is not implemented")
    reason_text = _admin_reason(reason)
    operator_text = _operator_text(operator)
    path = Path(db_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"Queue database not found: {path}")

    _prepare_queue_database(str(path))
    conn = connect_sqlite(str(path), field="queue.db_path")
    try:
        cutoff_text = finished_at_text(cutoff)
        assert cutoff_text is not None
        started_at = utc_text(_clock.now_utc())
        conn.execute("BEGIN IMMEDIATE")
        try:
            cursor = conn.execute(
                "INSERT INTO queue_purges "
                "(started_at, finished_at, finished_before, statuses, operator, reason, deleted) "
                "VALUES (?, NULL, ?, ?, ?, ?, ?)",
                (
                    started_at,
                    cutoff_text,
                    json.dumps(list(selected), sort_keys=True),
                    operator_text,
                    reason_text,
                    json.dumps({table: 0 for table in QUEUE_TABLES}, sort_keys=True),
                ),
            )
            purge_id = cursor.lastrowid
            assert purge_id is not None
            rows = queue_candidates(
                conn,
                "main",
                statuses=selected,
                cutoff_text=cutoff_text,
                after=None,
                limit=_BATCH_SIZE,
            )
            deleted = delete_queue_rows(
                conn, "main", (row["id"] for row in rows), count_only=False
            )
            if rows:
                conn.execute(
                    "UPDATE queue_purges SET deleted = ? WHERE sequence = ?",
                    (json.dumps(deleted, sort_keys=True), purge_id),
                )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        conn.execute(
            "UPDATE queue_purges SET finished_at = ? WHERE sequence = ?",
            (utc_text(_clock.now_utc()), purge_id),
        )
        conn.commit()
        free_bytes = _free_bytes(conn)
    finally:
        conn.close()

    return PurgeResult(
        dry_run=False,
        finished_before=cutoff,
        statuses=selected,
        databases=(
            PurgedDatabase(
                component="queue",
                deleted=MappingProxyType(dict(deleted)),
                purge_id=purge_id,
                free_bytes=free_bytes,
            ),
        ),
        kept_referenced=0,
        kept_unverified=0,
        kept_unfinished=0,
    )


def _validated_cutoff(finished_before: object) -> datetime:
    if not isinstance(finished_before, datetime):
        raise type_error("finished_before", "aware datetime", finished_before)
    if finished_before.utcoffset() is None:
        raise value_error("finished_before", "aware datetime", finished_before)
    return finished_before.astimezone(timezone.utc)


def _validated_statuses(statuses: Iterable[object]) -> tuple[str, ...]:
    """Return the sorted successful/failed selection, refusing any other status.

    Shared with the transaction purge: both status enums carry the same
    ``successful``/``failed`` values.
    """
    allowed = {"successful", "failed"}
    items = tuple(statuses)
    selected: set[str] = set()
    for status in items:
        value = getattr(status, "value", status)
        if not isinstance(value, str) or value not in allowed:
            raise value_error("statuses", "successful or failed", status)
        selected.add(value)
    if not selected:
        raise value_error("statuses", "at least one of successful or failed", items)
    return tuple(sorted(selected))


def _operator_text(operator: str | None) -> str:
    if operator is not None:
        if not isinstance(operator, str) or not operator.strip():
            raise value_error("operator", "non-empty str", operator)
        return operator.strip()
    try:
        return getpass.getuser()
    except Exception:
        return ""


def _free_bytes(conn) -> int:
    freelist_count = int(conn.execute("PRAGMA freelist_count").fetchone()[0])
    page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
    return freelist_count * page_size
