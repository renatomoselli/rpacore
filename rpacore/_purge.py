"""Storage purge: validate, delete old finished records, keep durable audit.

One batch of at most ``_BATCH_SIZE`` queue items is deleted per write
transaction. With a transaction database the batch runs on one connection whose
main database is the transaction file and which attaches the queue file, so an
item and its finished bound transaction commit together or not at all.
"""

from __future__ import annotations

import getpass
import json
import os
import sqlite3
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType

import rpacore.persistence as persistence
from rpacore._clock import _SYSTEM_CLOCK, _Clock
from rpacore._purge_rules import (
    QUEUE_TABLES,
    TRANSACTION_TABLES,
    bound_transaction_plan,
    delete_queue_rows,
    delete_transaction_rows,
    queue_candidates,
    referenced_transactions,
    transaction_candidates,
    transaction_finish_time,
)
from rpacore._queue_read import open_readonly_queue
from rpacore._queue_retry import finished_at_text, utc_text
from rpacore._sqlite import (
    QUEUE_SCHEMA_VERSION,
    TRANSACTION_SCHEMA_VERSION,
    connect_sqlite,
    database_header_journal_mode,
    ensure_database_compatibility,
    qualified_schema_version,
    require_current_schema,
    require_delete_journal_mode,
)
from rpacore._validation import type_error, value_error
from rpacore.queue import QueueStatus, _admin_reason, _prepare_queue_database
from rpacore.status import Status

_BATCH_SIZE = 31
_BATCH_PAUSE_SECONDS = 0.1
_clock: _Clock = _SYSTEM_CLOCK


def _after_batch_deletes() -> None:
    """Test seam: runs after a batch's deletes and record update, before COMMIT."""


@contextmanager
def _write_transaction(conn: sqlite3.Connection) -> Iterator[None]:
    """Run one write transaction, rolling back and re-raising on any error."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


def _resolve_database_pair(
    db_path: str,
    other_path: str | None,
    *,
    label: str,
    other_label: str,
) -> tuple[Path, Path | None, bool]:
    """Resolve one or two database files and say whether they are the same file.

    Each given path must name an existing file; the returned other path is None
    when it was not given, and same_file is False in that case.
    """
    path = Path(db_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"{label} database not found: {path}")
    if other_path is None:
        return path, None, False
    other = Path(other_path).resolve()
    if not other.is_file():
        raise FileNotFoundError(f"{other_label} database not found: {other}")
    try:
        same_file = os.path.samefile(path, other)
    except OSError:
        same_file = other == path
    return path, other, same_file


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
    """Delete finished queue items older than ``finished_before`` in batches.

    Deletes at most ``_BATCH_SIZE`` items per write transaction and writes one
    ``queue_purges`` record in the queue database, plus one ``transaction_purges``
    record when a transaction database is given; each record is updated with the
    rows its batches deleted. Returns the kept counts for transactions left
    unfinished, referenced by remaining items, or unverifiable without a queue.
    """
    cutoff = _validated_cutoff(finished_before)
    selected = _validated_statuses(statuses)
    if vacuum and dry_run:
        raise value_error("vacuum", "False when dry_run is True", vacuum)
    if dry_run:
        return _dry_run_queue(
            db_path,
            cutoff=cutoff,
            selected=selected,
            transaction_db_path=transaction_db_path,
        )
    reason_text = _admin_reason(reason)
    operator_text = _operator_text(operator)
    queue_path, transaction_path, same_file = _resolve_database_pair(
        db_path, transaction_db_path, label="Queue", other_label="Transaction"
    )

    _prepare_queue_database(str(queue_path))
    if transaction_path is not None:
        transaction_conn = persistence._connect(str(transaction_path))
        try:
            persistence._ensure_schema(transaction_conn)
        finally:
            transaction_conn.close()

    if transaction_path is not None:
        conn = persistence._connect(str(transaction_path))
        queue_schema = "main"
        if not same_file:
            conn.execute(
                "ATTACH DATABASE ? AS queue_store", (str(queue_path),)
            )
            queue_schema = "queue_store"
    else:
        conn = connect_sqlite(str(queue_path), field="queue.db_path")
        queue_schema = "main"
    try:
        cutoff_text = finished_at_text(cutoff)
        assert cutoff_text is not None
        _require_current_components(
            conn,
            queue_schema=queue_schema,
            has_transaction_file=transaction_path is not None,
        )
        if transaction_path is not None:
            require_delete_journal_mode(conn, "main", label="Purge across files")
        started_at = utc_text(_clock.now_utc())
        with _write_transaction(conn):
            queue_purge_id = _insert_purge_record(
                conn,
                f"{queue_schema}.queue_purges",
                started_at=started_at,
                cutoff_text=cutoff_text,
                selected=selected,
                operator_text=operator_text,
                reason_text=reason_text,
                tables=QUEUE_TABLES,
            )
            transaction_purge_id: int | None = None
            if transaction_path is not None:
                transaction_purge_id = _insert_purge_record(
                    conn,
                    "main.transaction_purges",
                    started_at=started_at,
                    cutoff_text=cutoff_text,
                    selected=selected,
                    operator_text=operator_text,
                    reason_text=reason_text,
                    tables=TRANSACTION_TABLES,
                )

        deleted = {table: 0 for table in QUEUE_TABLES}
        transaction_deleted = {table: 0 for table in TRANSACTION_TABLES}
        kept_unverified: set[str] = set()
        kept_unfinished: set[str] = set()
        kept_referenced: set[str] = set()
        while True:
            # A non-empty batch deletes exactly the rows it selected under
            # BEGIN IMMEDIATE, so the next probe cannot select them again.
            with _write_transaction(conn):
                rows = queue_candidates(
                    conn,
                    queue_schema,
                    statuses=selected,
                    cutoff_text=cutoff_text,
                    after=None,
                    limit=_BATCH_SIZE,
                )
                if not rows:
                    # The final probe selected nothing; an empty transaction
                    # commits nothing, so breaking out is safe.
                    break
                for table, count in delete_queue_rows(
                    conn, queue_schema, (row["id"] for row in rows), count_only=False
                ).items():
                    deleted[table] += count
                bound_ids = [
                    str(row["transaction_id"])
                    for row in rows
                    if row["transaction_id"]
                ]
                if transaction_path is None:
                    kept_unverified.update(bound_ids)
                else:
                    deletable, batch_unfinished, batch_referenced = (
                        bound_transaction_plan(
                            conn,
                            "main",
                            queue_schema,
                            transaction_ids=bound_ids,
                            batch_item_ids=(row["id"] for row in rows),
                        )
                    )
                    kept_unfinished |= batch_unfinished
                    kept_referenced |= batch_referenced
                    if deletable:
                        # A transaction an earlier batch kept but this one
                        # deletes is no longer kept.
                        kept_unfinished.difference_update(deletable)
                        kept_referenced.difference_update(deletable)
                        for table, count in delete_transaction_rows(
                            conn, "main", deletable, count_only=False
                        ).items():
                            transaction_deleted[table] += count
                _update_purge_record(
                    conn, f"{queue_schema}.queue_purges", queue_purge_id, deleted
                )
                if transaction_purge_id is not None:
                    _update_purge_record(
                        conn,
                        "main.transaction_purges",
                        transaction_purge_id,
                        transaction_deleted,
                    )
                _after_batch_deletes()
            if len(rows) == _BATCH_SIZE:
                # No lock is held here; a full final batch pauses once before
                # the empty probe, which is accepted.
                _clock.sleep(_BATCH_PAUSE_SECONDS)
        finished_at = utc_text(_clock.now_utc())
        with _write_transaction(conn):
            _finish_purge_record(
                conn, f"{queue_schema}.queue_purges", queue_purge_id, finished_at
            )
            if transaction_purge_id is not None:
                _finish_purge_record(
                    conn, "main.transaction_purges", transaction_purge_id, finished_at
                )
        free_bytes_by_path = {queue_path: _free_bytes(conn, queue_schema)}
        if transaction_path is not None:
            free_bytes_by_path[transaction_path] = _free_bytes(conn, "main")
    finally:
        conn.close()

    # VACUUM cannot run inside the purge transaction: each file is vacuumed on
    # its own fresh connection after the purge connection is closed. A failure
    # is reported per file and never undoes the committed purge. Only a file
    # the run deleted rows from is vacuumed; free_bytes is still read for all.
    vacuum_paths: list[Path] = []
    if transaction_path is not None and same_file:
        if any(deleted.values()) or any(transaction_deleted.values()):
            vacuum_paths.append(queue_path)
    else:
        if any(deleted.values()):
            vacuum_paths.append(queue_path)
        if transaction_path is not None and any(transaction_deleted.values()):
            vacuum_paths.append(transaction_path)

    vacuum_outcomes: dict[Path, tuple[bool, str | None]] = {}
    if vacuum:
        for path in vacuum_paths:
            vacuumed, vacuum_error, free_after = _vacuum_database(path)
            vacuum_outcomes[path] = (vacuumed, vacuum_error)
            if free_after is not None:
                free_bytes_by_path[path] = free_after

    queue_vacuumed, queue_vacuum_error = vacuum_outcomes.get(queue_path, (False, None))
    databases = [
        PurgedDatabase(
            component="queue",
            deleted=MappingProxyType(dict(deleted)),
            purge_id=queue_purge_id,
            free_bytes=free_bytes_by_path[queue_path],
            vacuumed=queue_vacuumed,
            vacuum_error=queue_vacuum_error,
        )
    ]
    if transaction_purge_id is not None:
        assert transaction_path is not None
        transaction_key = queue_path if same_file else transaction_path
        transaction_vacuumed, transaction_vacuum_error = vacuum_outcomes.get(
            transaction_key, (False, None)
        )
        databases.append(
            PurgedDatabase(
                component="transactions",
                deleted=MappingProxyType(dict(transaction_deleted)),
                purge_id=transaction_purge_id,
                free_bytes=free_bytes_by_path[transaction_path],
                vacuumed=transaction_vacuumed,
                vacuum_error=transaction_vacuum_error,
            )
        )
    return PurgeResult(
        dry_run=False,
        finished_before=cutoff,
        statuses=selected,
        databases=tuple(databases),
        kept_referenced=len(kept_referenced),
        kept_unverified=len(kept_unverified),
        kept_unfinished=len(kept_unfinished),
    )


def _dry_run_queue(
    db_path: str,
    *,
    cutoff: datetime,
    selected: tuple[str, ...],
    transaction_db_path: str | None,
) -> PurgeResult:
    """Count what a queue purge would delete, on read-only connections.

    The keyset walk never deletes, so references are judged as if every item
    already walked had been deleted - the state the real run reaches batch by
    batch - and an already-counted bound transaction is not counted again.
    """
    cutoff_text = finished_at_text(cutoff)
    assert cutoff_text is not None
    queue_path, transaction_path, same_file = _resolve_database_pair(
        db_path, transaction_db_path, label="Queue", other_label="Transaction"
    )

    if transaction_path is not None:
        conn = _open_readonly_database(
            transaction_path,
            component="transactions",
            label="transaction",
            supported_version=TRANSACTION_SCHEMA_VERSION,
        )
        queue_schema = "main"
    else:
        conn = _open_readonly_database(
            queue_path,
            component="queue",
            label="queue",
            supported_version=QUEUE_SCHEMA_VERSION,
        )
        queue_schema = "main"
    try:
        if transaction_path is not None and not same_file:
            _attach_readonly(
                conn,
                queue_path,
                schema="queue_store",
                component="queue",
                label="queue",
                supported_version=QUEUE_SCHEMA_VERSION,
            )
            queue_schema = "queue_store"
        if transaction_path is not None:
            _require_current_components(
                conn, queue_schema=queue_schema, has_transaction_file=True
            )
        deleted = {table: 0 for table in QUEUE_TABLES}
        transaction_deleted = {table: 0 for table in TRANSACTION_TABLES}
        kept_unverified: set[str] = set()
        kept_unfinished: set[str] = set()
        kept_referenced: set[str] = set()
        # Transactions already counted (deleted in this simulated walk): a
        # transaction kept by an earlier batch can become deletable in a later
        # one, so the kept counters below hold the final state, not a running sum.
        counted_transactions: set[str] = set()
        processed_item_ids: set[str] = set()
        after: tuple[str, str] | None = None
        conn.execute("BEGIN")
        try:
            while True:
                rows = queue_candidates(
                    conn,
                    queue_schema,
                    statuses=selected,
                    cutoff_text=cutoff_text,
                    after=after,
                    limit=_BATCH_SIZE,
                )
                if not rows:
                    break
                after = (str(rows[-1]["finished_at"]), str(rows[-1]["id"]))
                item_ids = [str(row["id"]) for row in rows]
                for table, count in delete_queue_rows(
                    conn, queue_schema, item_ids, count_only=True
                ).items():
                    deleted[table] += count
                bound_ids = [
                    str(row["transaction_id"])
                    for row in rows
                    if row["transaction_id"]
                    and str(row["transaction_id"]) not in counted_transactions
                ]
                if transaction_path is None:
                    kept_unverified.update(bound_ids)
                else:
                    processed_item_ids.update(item_ids)
                    deletable, batch_unfinished, batch_referenced = (
                        bound_transaction_plan(
                            conn,
                            "main",
                            queue_schema,
                            transaction_ids=bound_ids,
                            batch_item_ids=processed_item_ids,
                        )
                    )
                    kept_unfinished |= batch_unfinished
                    kept_referenced |= batch_referenced
                    if deletable:
                        kept_unfinished.difference_update(deletable)
                        kept_referenced.difference_update(deletable)
                        counted_transactions.update(deletable)
                        for table, count in delete_transaction_rows(
                            conn, "main", deletable, count_only=True
                        ).items():
                            transaction_deleted[table] += count
            queue_free_bytes = _free_bytes(conn, queue_schema)
            transaction_free_bytes = (
                _free_bytes(conn, "main") if transaction_path is not None else 0
            )
        finally:
            conn.execute("ROLLBACK")
    finally:
        conn.close()

    databases = [
        PurgedDatabase(
            component="queue",
            deleted=MappingProxyType(dict(deleted)),
            purge_id=None,
            free_bytes=queue_free_bytes,
        )
    ]
    if transaction_path is not None:
        databases.append(
            PurgedDatabase(
                component="transactions",
                deleted=MappingProxyType(dict(transaction_deleted)),
                purge_id=None,
                free_bytes=transaction_free_bytes,
            )
        )
    return PurgeResult(
        dry_run=True,
        finished_before=cutoff,
        statuses=selected,
        databases=tuple(databases),
        kept_referenced=len(kept_referenced),
        kept_unverified=len(kept_unverified),
        kept_unfinished=len(kept_unfinished),
    )


def _plan_transaction_batch(
    rows: Iterable[sqlite3.Row],
    cutoff: datetime,
    referenced: set[str],
    queue_declared: bool,
) -> tuple[list[str], int, int, int]:
    """Split one transaction batch into deletable ids and kept counts.

    Returns ``(deletable, kept_unfinished, kept_referenced, kept_unverified)``.
    A row with no readable finish time is unfinished; a finished row before the
    cutoff is kept when a queue item references it, and without a declared queue
    when it still carries a queue binding that cannot be checked.
    """
    deletable: list[str] = []
    kept_unfinished = 0
    kept_referenced = 0
    kept_unverified = 0
    for row in rows:
        finish = transaction_finish_time(row)
        if finish is None:
            kept_unfinished += 1
        elif finish < cutoff:
            transaction_id = str(row["id"])
            if transaction_id in referenced:
                kept_referenced += 1
            elif not queue_declared and row["queue_item_id"]:
                kept_unverified += 1
            else:
                deletable.append(transaction_id)
    return deletable, kept_unfinished, kept_referenced, kept_unverified


def purge_transactions(
    db_path: str,
    *,
    finished_before: datetime,
    queue_db_path: str | None,
    statuses: Iterable[Status] = (Status.SUCCESSFUL, Status.FAILED),
    dry_run: bool = False,
    reason: str | None = None,
    operator: str | None = None,
    vacuum: bool = False,
) -> PurgeResult:
    """Delete finished transactions older than ``finished_before``.

    ``queue_db_path`` is required: the queue database whose items may still
    reference a transaction, or ``None`` to declare there is no SQLite queue.
    A transaction a queue item references, or whose binding cannot be checked,
    is kept.
    """
    cutoff = _validated_cutoff(finished_before)
    selected = _validated_statuses(statuses)
    if vacuum and dry_run:
        raise value_error("vacuum", "False when dry_run is True", vacuum)
    if dry_run:
        return _dry_run_transactions(
            db_path,
            cutoff=cutoff,
            selected=selected,
            queue_db_path=queue_db_path,
        )
    reason_text = _admin_reason(reason)
    operator_text = _operator_text(operator)
    transaction_path, queue_path, same_file = _resolve_database_pair(
        db_path, queue_db_path, label="Transaction", other_label="Queue"
    )

    prepare_conn = persistence._connect(str(transaction_path))
    try:
        persistence._ensure_schema(prepare_conn)
    finally:
        prepare_conn.close()

    conn = persistence._connect(str(transaction_path))
    queue_conn: sqlite3.Connection | None = None
    try:
        if queue_path is not None and not same_file:
            queue_conn = open_readonly_queue(str(queue_path))
        if same_file:
            _require_current_components(
                conn, queue_schema="main", has_transaction_file=True
            )
        cutoff_text = finished_at_text(cutoff)
        assert cutoff_text is not None
        started_at = utc_text(_clock.now_utc())
        with _write_transaction(conn):
            purge_id = _insert_purge_record(
                conn,
                "main.transaction_purges",
                started_at=started_at,
                cutoff_text=cutoff_text,
                selected=selected,
                operator_text=operator_text,
                reason_text=reason_text,
                tables=TRANSACTION_TABLES,
            )

        deleted = {table: 0 for table in TRANSACTION_TABLES}
        kept_referenced = 0
        kept_unverified = 0
        kept_unfinished = 0
        after_id: str | None = None
        while True:
            with _write_transaction(conn):
                rows = transaction_candidates(
                    conn,
                    "main",
                    statuses=selected,
                    after_id=after_id,
                    limit=_BATCH_SIZE,
                )
                if not rows:
                    break
                # Kept rows stay in the table, so the id keyset moves past them.
                after_id = str(rows[-1]["id"])
                eligible = []
                for row in rows:
                    finish = transaction_finish_time(row)
                    if finish is not None and finish < cutoff:
                        eligible.append(row)
                referenced: set[str] = set()
                if eligible and queue_path is not None:
                    bindings = [
                        (str(row["queue_item_id"]), str(row["id"]))
                        for row in eligible
                        if row["queue_item_id"]
                    ]
                    eligible_ids = [str(row["id"]) for row in eligible]
                    if queue_conn is None:
                        referenced = referenced_transactions(
                            conn, "main", eligible_ids, bindings
                        )
                    else:
                        queue_conn.execute("BEGIN")
                        try:
                            referenced = referenced_transactions(
                                queue_conn, "main", eligible_ids, bindings
                            )
                        finally:
                            queue_conn.execute("ROLLBACK")
                (
                    deletable,
                    batch_unfinished,
                    batch_referenced,
                    batch_unverified,
                ) = _plan_transaction_batch(
                    rows, cutoff, referenced, queue_path is not None
                )
                kept_unfinished += batch_unfinished
                kept_referenced += batch_referenced
                kept_unverified += batch_unverified
                if deletable:
                    for table, count in delete_transaction_rows(
                        conn, "main", deletable, count_only=False
                    ).items():
                        deleted[table] += count
                    _update_purge_record(
                        conn, "main.transaction_purges", purge_id, deleted
                    )
                _after_batch_deletes()
            if len(rows) == _BATCH_SIZE:
                _clock.sleep(_BATCH_PAUSE_SECONDS)

        finished_at = utc_text(_clock.now_utc())
        with _write_transaction(conn):
            _finish_purge_record(
                conn, "main.transaction_purges", purge_id, finished_at
            )
        free_bytes = _free_bytes(conn, "main")
    finally:
        conn.close()
        if queue_conn is not None:
            queue_conn.close()

    vacuumed = False
    vacuum_error = None
    if vacuum and any(deleted.values()):
        # The queue file is only read, so only the transaction file is vacuumed.
        vacuumed, vacuum_error, free_after = _vacuum_database(transaction_path)
        if free_after is not None:
            free_bytes = free_after

    return PurgeResult(
        dry_run=False,
        finished_before=cutoff,
        statuses=selected,
        databases=(
            PurgedDatabase(
                component="transactions",
                deleted=MappingProxyType(dict(deleted)),
                purge_id=purge_id,
                free_bytes=free_bytes,
                vacuumed=vacuumed,
                vacuum_error=vacuum_error,
            ),
        ),
        kept_referenced=kept_referenced,
        kept_unverified=kept_unverified,
        kept_unfinished=kept_unfinished,
    )


def _dry_run_transactions(
    db_path: str,
    *,
    cutoff: datetime,
    selected: tuple[str, ...],
    queue_db_path: str | None,
) -> PurgeResult:
    """Count what a transaction purge would delete, reading every file read-only."""
    transaction_path, queue_path, same_file = _resolve_database_pair(
        db_path, queue_db_path, label="Transaction", other_label="Queue"
    )

    conn = _open_readonly_database(
        transaction_path,
        component="transactions",
        label="transaction",
        supported_version=TRANSACTION_SCHEMA_VERSION,
    )
    try:
        queue_schema = "main"
        if queue_path is not None and not same_file:
            _attach_readonly(
                conn,
                queue_path,
                schema="queue_store",
                component="queue",
                label="queue",
                supported_version=QUEUE_SCHEMA_VERSION,
            )
            queue_schema = "queue_store"
        elif same_file:
            _require_current_components(
                conn, queue_schema="main", has_transaction_file=True
            )
        deleted = {table: 0 for table in TRANSACTION_TABLES}
        kept_referenced = 0
        kept_unverified = 0
        kept_unfinished = 0
        after_id: str | None = None
        conn.execute("BEGIN")
        try:
            while True:
                rows = transaction_candidates(
                    conn,
                    "main",
                    statuses=selected,
                    after_id=after_id,
                    limit=_BATCH_SIZE,
                )
                if not rows:
                    break
                after_id = str(rows[-1]["id"])
                eligible = []
                for row in rows:
                    finish = transaction_finish_time(row)
                    if finish is not None and finish < cutoff:
                        eligible.append(row)
                referenced: set[str] = set()
                if eligible and queue_path is not None:
                    bindings = [
                        (str(row["queue_item_id"]), str(row["id"]))
                        for row in eligible
                        if row["queue_item_id"]
                    ]
                    referenced = referenced_transactions(
                        conn,
                        queue_schema,
                        [str(row["id"]) for row in eligible],
                        bindings,
                    )
                (
                    deletable,
                    batch_unfinished,
                    batch_referenced,
                    batch_unverified,
                ) = _plan_transaction_batch(
                    rows, cutoff, referenced, queue_path is not None
                )
                kept_unfinished += batch_unfinished
                kept_referenced += batch_referenced
                kept_unverified += batch_unverified
                if deletable:
                    for table, count in delete_transaction_rows(
                        conn, "main", deletable, count_only=True
                    ).items():
                        deleted[table] += count
            free_bytes = _free_bytes(conn, "main")
        finally:
            conn.execute("ROLLBACK")
    finally:
        conn.close()

    return PurgeResult(
        dry_run=True,
        finished_before=cutoff,
        statuses=selected,
        databases=(
            PurgedDatabase(
                component="transactions",
                deleted=MappingProxyType(dict(deleted)),
                purge_id=None,
                free_bytes=free_bytes,
            ),
        ),
        kept_referenced=kept_referenced,
        kept_unverified=kept_unverified,
        kept_unfinished=kept_unfinished,
    )


def _open_readonly_database(
    path: Path,
    *,
    component: str,
    label: str,
    supported_version: int,
) -> sqlite3.Connection:
    """Probe the header, then open one current-schema database read-only.

    The header is read before SQLite opens the file, so a WAL database is
    refused without creating or touching its sidecars.
    """
    _require_readable_header(path, label=label)
    conn = connect_sqlite(str(path), field=f"{label}_db_path", readonly=True)
    try:
        ensure_database_compatibility(conn)
        require_current_schema(
            conn,
            component=component,
            supported_version=supported_version,
            label=label,
        )
    except BaseException:
        conn.close()
        raise
    return conn


def _attach_readonly(
    conn: sqlite3.Connection,
    path: Path,
    *,
    schema: str,
    component: str,
    label: str,
    supported_version: int,
) -> None:
    """Attach another database read-only after probing its header."""
    _require_readable_header(path, label=label)
    conn.execute(
        f"ATTACH DATABASE ? AS {schema}", (f"{path.as_uri()}?mode=ro",)
    )
    version = qualified_schema_version(conn, schema, component)
    if version != supported_version:
        raise RuntimeError(
            f"Unsupported {label} schema version {version}; expected "
            f"{supported_version}; a dry run does not migrate databases"
        )


def _require_readable_header(path: Path, *, label: str) -> None:
    header_journal_mode = database_header_journal_mode(
        str(path), field=f"{label}_db_path"
    )
    if header_journal_mode == "not_sqlite":
        raise RuntimeError(f"{label.capitalize()} database is not an SQLite database: {path}")
    if header_journal_mode == "wal":
        raise RuntimeError(
            f"{label.capitalize()} database uses the WAL journal, which a dry run "
            f"does not open: {path}"
        )


def _require_current_components(
    conn: sqlite3.Connection,
    *,
    queue_schema: str,
    has_transaction_file: bool,
) -> None:
    queue_version = qualified_schema_version(conn, queue_schema, "queue")
    if queue_version != QUEUE_SCHEMA_VERSION:
        raise RuntimeError(
            f"Unsupported queue schema version {queue_version}; "
            f"expected {QUEUE_SCHEMA_VERSION}"
        )
    if has_transaction_file:
        transaction_version = qualified_schema_version(conn, "main", "transactions")
        if transaction_version != TRANSACTION_SCHEMA_VERSION:
            raise RuntimeError(
                f"Unsupported transaction schema version {transaction_version}; "
                f"expected {TRANSACTION_SCHEMA_VERSION}"
            )


def _insert_purge_record(
    conn: sqlite3.Connection,
    table: str,
    *,
    started_at: str,
    cutoff_text: str,
    selected: tuple[str, ...],
    operator_text: str,
    reason_text: str,
    tables: tuple[str, ...],
) -> int:
    cursor = conn.execute(
        f"INSERT INTO {table} "
        "(started_at, finished_at, finished_before, statuses, operator, reason, deleted) "
        "VALUES (?, NULL, ?, ?, ?, ?, ?)",
        (
            started_at,
            cutoff_text,
            json.dumps(list(selected), sort_keys=True),
            operator_text,
            reason_text,
            json.dumps({name: 0 for name in tables}, sort_keys=True),
        ),
    )
    purge_id = cursor.lastrowid
    assert purge_id is not None
    return int(purge_id)


def _update_purge_record(
    conn: sqlite3.Connection, table: str, purge_id: int, deleted: Mapping[str, int]
) -> None:
    conn.execute(
        f"UPDATE {table} SET deleted = ? WHERE sequence = ?",
        (json.dumps(dict(deleted), sort_keys=True), purge_id),
    )


def _finish_purge_record(
    conn: sqlite3.Connection, table: str, purge_id: int, finished_at: str
) -> None:
    conn.execute(
        f"UPDATE {table} SET finished_at = ? WHERE sequence = ?",
        (finished_at, purge_id),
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


def _free_bytes(conn: sqlite3.Connection, schema: str = "main") -> int:
    freelist_count = int(
        conn.execute(f"PRAGMA {schema}.freelist_count").fetchone()[0]
    )
    page_size = int(conn.execute(f"PRAGMA {schema}.page_size").fetchone()[0])
    return freelist_count * page_size


def _vacuum_database(path: Path) -> tuple[bool, str | None, int | None]:
    """VACUUM one database on a fresh connection.

    Returns whether it succeeded, the exception type name when it did not, and
    the free bytes read after a successful VACUUM.
    """
    conn: sqlite3.Connection | None = None
    try:
        conn = connect_sqlite(str(path), field="db_path")
        conn.execute("VACUUM")
        return True, None, _free_bytes(conn)
    except Exception as error:  # a failed VACUUM is reported, never re-raised
        return False, type(error).__name__, None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
