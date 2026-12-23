"""Storage purge: validate, delete old finished records, keep durable audit.

A real run deletes in short write transactions: at most ``_BATCH_SIZE`` queue
items, or ``_BATCH_SIZE`` transactions, per batch, with eligibility read again
inside each batch and a pause without the write lock after every write
transaction but the last. With a transaction database a queue purge runs on one
connection whose main database is the transaction file and which attaches the
queue file, so an item and its finished bound transaction commit together or
not at all.

A dry run walks the same candidates through the same batch classes on
read-only connections, counting instead of deleting, so both runs apply one
set of eligibility and reference rules.
"""

from __future__ import annotations

import getpass
import json
import os
import sqlite3
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType
from typing import NamedTuple

import rpacore.persistence as persistence
from rpacore._clock import _SYSTEM_CLOCK, _Clock
from rpacore._purge_rules import (
    FINISHED_STATUSES,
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
from rpacore._queue_retry import utc_text
from rpacore._sqlite import (
    QUEUE_SCHEMA_VERSION,
    TRANSACTION_SCHEMA_VERSION,
    connect_sqlite,
    ensure_database_compatibility,
    qualified_schema_version,
    require_delete_journal_mode,
    require_rollback_journal_header,
    sqlite_file_uri,
)
from rpacore._validation import type_error, value_error
from rpacore.queue import QueueStatus, _admin_reason, _prepare_queue_database
from rpacore.status import Status

# Rows deleted per write transaction; measured so one full batch of fully
# populated items with bound transactions holds the write lock under 100 ms.
_BATCH_SIZE = 31
# Finished transactions judged per write transaction; deletes stay capped at
# _BATCH_SIZE. Transaction finish times are compared in Python, so recent rows
# are read before they are skipped; a wide window keeps them from costing a
# pause every _BATCH_SIZE rows. Measured against 100,000 fully populated
# transactions: a window that judges 500 eligible rows, looks up their
# references and deletes 31 held the write lock under 40 ms.
_TRANSACTION_SCAN_LIMIT = 500
# A waiting SQLite connection tries again about every 100 ms, so it can miss one
# short pause after another until its busy timeout. On a slow disk the pause
# therefore grows with the time the lock was held, capped so a computer that
# slept during a transaction does not pause for hours.
_PAUSE_MIN_SECONDS = 0.1
_PAUSE_MAX_SECONDS = 1.0
# Not time.monotonic: before Python 3.13 it advances in 16 ms steps on Windows.
_perf_counter = time.perf_counter
_clock: _Clock = _SYSTEM_CLOCK

_TRANSACTION_RECORD = "main.transaction_purges"
_COMPONENT_VERSIONS = {
    "queue": ("queue", QUEUE_SCHEMA_VERSION),
    "transactions": ("transaction", TRANSACTION_SCHEMA_VERSION),
}

# Looks up which of the given transaction ids a queue item still names; the
# second argument pairs each transaction's ``queue_item_id`` with its id.
_ReferenceLookup = Callable[[Sequence[str], Sequence[tuple[str, str]]], set[str]]


def _after_batch_deletes() -> None:
    """Test seam: runs in every batch that judged rows, before COMMIT.

    By then the batch's deletes, possibly none, and its record update are done.
    """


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


@dataclass(frozen=True)
class _Request:
    """Validated purge arguments, checked before any storage is touched."""

    cutoff: datetime
    statuses: tuple[str, ...]
    operator: str
    reason: str | None

    @property
    def cutoff_text(self) -> str:
        return utc_text(self.cutoff)


class _Kept(NamedTuple):
    """Transactions a run kept, by reason."""

    referenced: int
    unverified: int
    unfinished: int


@dataclass(frozen=True)
class _Section:
    """One database's share of a run, before VACUUM outcomes are known."""

    component: str
    file: Path
    deleted: Mapping[str, int]
    purge_id: int | None
    free_bytes: int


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
    unfinished, referenced by remaining items, or unverifiable without a
    transaction database.
    """
    request = _validated_request(
        finished_before, statuses, dry_run=dry_run, vacuum=vacuum,
        operator=operator, reason=reason,
    )
    queue_path, transaction_path, same_file = _resolve_database_pair(
        db_path, transaction_db_path, label="Queue", other_label="Transaction"
    )
    if dry_run:
        return _dry_run_queue(request, queue_path, transaction_path, same_file)

    _prepare_queue_database(str(queue_path))
    if transaction_path is not None:
        _prepare_transaction_database(transaction_path)

    with _queue_purge_connection(
        queue_path, transaction_path, same_file, readonly=False
    ) as (conn, queue_schema):
        if transaction_path is not None:
            require_delete_journal_mode(conn, "main", label="Purge across files")
        batches = _QueueBatches(
            conn,
            queue_schema,
            with_transactions=transaction_path is not None,
            count_only=False,
        )
        queue_record = f"{queue_schema}.queue_purges"
        record_counts = {queue_record: batches.deleted}
        if transaction_path is not None:
            record_counts[_TRANSACTION_RECORD] = batches.transaction_deleted
        records = _PurgeRecords.start(conn, request, record_counts)

        def run_batch() -> bool:
            rows = queue_candidates(
                conn,
                queue_schema,
                statuses=request.statuses,
                cutoff_text=request.cutoff_text,
                after=None,
                limit=_BATCH_SIZE,
            )
            if not rows:
                return False
            # The rows are deleted under this BEGIN IMMEDIATE, so the next
            # batch's candidates cannot include them again.
            batches.apply(rows)
            records.update()
            _after_batch_deletes()
            return len(rows) == _BATCH_SIZE

        _run_batches(conn, run_batch)
        records.finish()
        sections = [
            _Section(
                "queue", queue_path, batches.deleted, records.ids[queue_record],
                _free_bytes(conn, queue_schema),
            )
        ]
        if transaction_path is not None:
            sections.append(
                _Section(
                    "transactions",
                    queue_path if same_file else transaction_path,
                    batches.transaction_deleted,
                    records.ids[_TRANSACTION_RECORD],
                    _free_bytes(conn, "main"),
                )
            )

    return _result(request, sections, batches.kept(), dry_run=False, vacuum=vacuum)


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
    is kept. A separate queue file is only read, never prepared or written.
    """
    request = _validated_request(
        finished_before, statuses, dry_run=dry_run, vacuum=vacuum,
        operator=operator, reason=reason,
    )
    transaction_path, queue_path, same_file = _resolve_database_pair(
        db_path, queue_db_path, label="Transaction", other_label="Queue"
    )
    if dry_run:
        return _dry_run_transactions(request, transaction_path, queue_path, same_file)

    _prepare_transaction_database(transaction_path)
    with closing(persistence._connect(str(transaction_path))) as conn:
        references: _ReferenceLookup | None = None
        queue_conn: sqlite3.Connection | None = None
        if queue_path is not None and same_file:
            _require_current(conn, "main", "queue")
            references = _reference_lookup(conn, "main")
        elif queue_path is not None:
            # Items bind only transactions they create, so a finished
            # transaction does not normally gain references; each batch still
            # reads them inside its write transaction, so one added before
            # that batch keeps the transaction. Reading the separate queue
            # file needs only a read-only connection.
            queue_conn = open_readonly_queue(str(queue_path))
            references = _separate_reference_lookup(queue_conn)
        try:
            batches = _TransactionBatches(
                conn, request, references=references, count_only=False
            )
            records = _PurgeRecords.start(
                conn, request, {_TRANSACTION_RECORD: batches.deleted}
            )

            def run_batch() -> bool:
                more = batches.step()
                if batches.last_examined:
                    records.update()
                    _after_batch_deletes()
                return more

            _run_batches(conn, run_batch)
            records.finish()
            section = _Section(
                "transactions", transaction_path, batches.deleted,
                records.ids[_TRANSACTION_RECORD], _free_bytes(conn, "main"),
            )
        finally:
            if queue_conn is not None:
                queue_conn.close()

    # The queue file is only read, so only the transaction file is vacuumed.
    return _result(request, [section], batches.kept(), dry_run=False, vacuum=vacuum)


def _dry_run_queue(
    request: _Request,
    queue_path: Path,
    transaction_path: Path | None,
    same_file: bool,
) -> PurgeResult:
    """Count what a queue purge would delete, reading every file read-only."""
    with _queue_purge_connection(
        queue_path, transaction_path, same_file, readonly=True
    ) as (conn, queue_schema):
        batches = _QueueBatches(
            conn,
            queue_schema,
            with_transactions=transaction_path is not None,
            count_only=True,
        )
        with _read_transaction(conn):
            after: tuple[str, str] | None = None
            while rows := queue_candidates(
                conn,
                queue_schema,
                statuses=request.statuses,
                cutoff_text=request.cutoff_text,
                after=after,
                limit=_BATCH_SIZE,
            ):
                after = (str(rows[-1]["finished_at"]), str(rows[-1]["id"]))
                batches.apply(rows)
            sections = [
                _Section(
                    "queue", queue_path, batches.deleted, None,
                    _free_bytes(conn, queue_schema),
                )
            ]
            if transaction_path is not None:
                sections.append(
                    _Section(
                        "transactions", transaction_path,
                        batches.transaction_deleted, None, _free_bytes(conn, "main"),
                    )
                )
    return _result(request, sections, batches.kept(), dry_run=True, vacuum=False)


def _dry_run_transactions(
    request: _Request,
    transaction_path: Path,
    queue_path: Path | None,
    same_file: bool,
) -> PurgeResult:
    """Count what a transaction purge would delete, reading every file read-only."""
    with closing(_open_readonly_database(transaction_path, "transactions")) as conn:
        references: _ReferenceLookup | None = None
        if queue_path is not None and same_file:
            _require_current(conn, "main", "queue")
            references = _reference_lookup(conn, "main")
        elif queue_path is not None:
            _attach_readonly(conn, queue_path, schema="queue_store", component="queue")
            references = _reference_lookup(conn, "queue_store")
        batches = _TransactionBatches(
            conn, request, references=references, count_only=True
        )
        with _read_transaction(conn):
            while batches.step():
                pass
            section = _Section(
                "transactions", transaction_path, batches.deleted, None,
                _free_bytes(conn, "main"),
            )
    return _result(request, [section], batches.kept(), dry_run=True, vacuum=False)


class _QueueBatches:
    """Delete, or only count, queue item batches and their bound transactions.

    One instance serves a real run (``count_only=False``) or a dry run
    (``count_only=True``) with the same rules. A dry run deletes nothing, so it
    treats every item it already walked, and every transaction it already
    counted, as deleted: the state a real run reaches batch by batch.
    """

    def __init__(
        self,
        conn: sqlite3.Connection,
        queue_schema: str,
        *,
        with_transactions: bool,
        count_only: bool,
    ) -> None:
        self._conn = conn
        self._queue_schema = queue_schema
        self._with_transactions = with_transactions
        self._count_only = count_only
        self._walked_items: set[str] = set()
        self._walked_transactions: set[str] = set()
        self.deleted = dict.fromkeys(QUEUE_TABLES, 0)
        self.transaction_deleted = dict.fromkeys(TRANSACTION_TABLES, 0)
        # Transaction ids, so a transaction kept by several batches counts once.
        self.kept_referenced: set[str] = set()
        self.kept_unverified: set[str] = set()
        self.kept_unfinished: set[str] = set()

    def apply(self, rows: Sequence[sqlite3.Row]) -> None:
        item_ids = [str(row["id"]) for row in rows]
        _add_counts(
            self.deleted,
            delete_queue_rows(
                self._conn, self._queue_schema, item_ids, count_only=self._count_only
            ),
        )
        bound = [str(row["transaction_id"]) for row in rows if row["transaction_id"]]
        if not self._with_transactions:
            self.kept_unverified.update(bound)
            return
        if self._count_only:
            self._walked_items.update(item_ids)
            bound = [tx for tx in bound if tx not in self._walked_transactions]
            deleted_items: set[str] = self._walked_items
        else:
            deleted_items = set(item_ids)
        deletable, unfinished, referenced = bound_transaction_plan(
            self._conn,
            "main",
            self._queue_schema,
            transaction_ids=bound,
            batch_item_ids=deleted_items,
        )
        self.kept_unfinished |= unfinished
        self.kept_referenced |= referenced
        if not deletable:
            return
        # A transaction an earlier batch kept but this one deletes is no longer kept.
        self.kept_unfinished.difference_update(deletable)
        self.kept_referenced.difference_update(deletable)
        if self._count_only:
            self._walked_transactions.update(deletable)
        _add_counts(
            self.transaction_deleted,
            delete_transaction_rows(
                self._conn, "main", deletable, count_only=self._count_only
            ),
        )

    def kept(self) -> _Kept:
        return _Kept(
            len(self.kept_referenced),
            len(self.kept_unverified),
            len(self.kept_unfinished),
        )


class _TransactionBatches:
    """Delete, or only count, finished transactions in id order.

    Each step reads at most ``_TRANSACTION_SCAN_LIMIT`` finished rows after the
    previous step's last examined id and deletes at most ``_BATCH_SIZE`` of them.
    Kept and recent rows stay in the table, so the id keyset moves past every
    examined row and each is judged once per run.
    """

    def __init__(
        self,
        conn: sqlite3.Connection,
        request: _Request,
        *,
        references: _ReferenceLookup | None,
        count_only: bool,
    ) -> None:
        self._conn = conn
        self._request = request
        self._references = references
        self._count_only = count_only
        self._after_id: str | None = None
        self.last_examined = 0
        self.deleted = dict.fromkeys(TRANSACTION_TABLES, 0)
        self.kept_referenced = 0
        self.kept_unverified = 0
        self.kept_unfinished = 0

    def step(self) -> bool:
        """Judge the next rows and return whether more may remain.

        ``last_examined`` then holds how many rows this step judged.
        """
        rows = transaction_candidates(
            self._conn,
            "main",
            statuses=self._request.statuses,
            after_id=self._after_id,
            limit=_TRANSACTION_SCAN_LIMIT,
        )
        self.last_examined = 0
        if not rows:
            return False
        cutoff = self._request.cutoff
        judged = [(row, transaction_finish_time(row)) for row in rows]
        eligible = [
            row for row, finish in judged if finish is not None and finish < cutoff
        ]
        referenced: set[str] = set()
        if eligible and self._references is not None:
            referenced = self._references(
                [str(row["id"]) for row in eligible],
                [
                    (str(row["queue_item_id"]), str(row["id"]))
                    for row in eligible
                    if row["queue_item_id"]
                ],
            )

        deletable: list[str] = []
        examined = 0
        for row, finish in judged:
            examined += 1
            transaction_id = str(row["id"])
            if finish is None:
                self.kept_unfinished += 1
            elif finish >= cutoff:
                continue
            elif transaction_id in referenced:
                self.kept_referenced += 1
            elif self._references is None and row["queue_item_id"]:
                # No SQLite queue was declared, so this binding cannot be checked.
                self.kept_unverified += 1
            else:
                deletable.append(transaction_id)
                if len(deletable) == _BATCH_SIZE:
                    break
        self._after_id = str(rows[examined - 1]["id"])
        if deletable:
            _add_counts(
                self.deleted,
                delete_transaction_rows(
                    self._conn, "main", deletable, count_only=self._count_only
                ),
            )
        self.last_examined = examined
        return examined < len(rows) or len(rows) == _TRANSACTION_SCAN_LIMIT

    def kept(self) -> _Kept:
        return _Kept(self.kept_referenced, self.kept_unverified, self.kept_unfinished)


class _PurgeRecords:
    """The durable ``*_purges`` rows of one real run, one per database written.

    Each record is bound to the live counts mapping its batches add to, so an
    update writes every record's own counts.
    """

    def __init__(
        self,
        conn: sqlite3.Connection,
        counts: Mapping[str, Mapping[str, int]],
        ids: Mapping[str, int],
    ) -> None:
        self._conn = conn
        self._counts = counts
        self.ids = ids

    @classmethod
    def start(
        cls,
        conn: sqlite3.Connection,
        request: _Request,
        counts: Mapping[str, Mapping[str, int]],
    ) -> _PurgeRecords:
        """Commit one record per table in ``counts``, then pause for waiting writers."""
        reason = request.reason
        if reason is None:
            raise RuntimeError("A real purge run needs a validated reason")
        started_at = utc_text(_clock.now_utc())
        with _spaced_write_transaction(conn):
            ids = {
                table: _insert_purge_record(
                    conn,
                    table,
                    started_at=started_at,
                    cutoff_text=request.cutoff_text,
                    selected=request.statuses,
                    operator_text=request.operator,
                    reason_text=reason,
                    tables=tuple(table_counts),
                )
                for table, table_counts in counts.items()
            }
        return cls(conn, counts, ids)

    def update(self) -> None:
        """Store every record's running counts; called inside the batch's commit."""
        for table, table_counts in self._counts.items():
            _update_purge_record(self._conn, table, self.ids[table], table_counts)

    def finish(self) -> None:
        finished_at = utc_text(_clock.now_utc())
        with _write_transaction(self._conn):
            for table, purge_id in self.ids.items():
                _finish_purge_record(self._conn, table, purge_id, finished_at)


def _run_batches(conn: sqlite3.Connection, run_batch: Callable[[], bool]) -> None:
    """Run one write transaction per batch until a batch reports nothing left."""
    more = True
    while more:
        with _spaced_write_transaction(conn):
            more = run_batch()


@contextmanager
def _spaced_write_transaction(conn: sqlite3.Connection) -> Iterator[None]:
    """Run a write transaction that another one of the same run follows.

    After the commit, wait with no transaction open for as long as the write
    lock was held, within ``_PAUSE_MIN_SECONDS`` and ``_PAUSE_MAX_SECONDS``, so a
    waiting worker outlasts one transaction instead of several in a row.
    """
    with _write_transaction(conn):
        started = _perf_counter()
        yield
    held = _perf_counter() - started
    _clock.sleep(min(max(_PAUSE_MIN_SECONDS, held), _PAUSE_MAX_SECONDS))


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


@contextmanager
def _read_transaction(conn: sqlite3.Connection) -> Iterator[None]:
    """Hold one read snapshot; a dry run never commits anything."""
    conn.execute("BEGIN")
    try:
        yield
    finally:
        conn.execute("ROLLBACK")


@contextmanager
def _queue_purge_connection(
    queue_path: Path,
    transaction_path: Path | None,
    same_file: bool,
    *,
    readonly: bool,
) -> Iterator[tuple[sqlite3.Connection, str]]:
    """Open the queue purge connection and yield it with the queue schema name.

    With a separate transaction file, main is the transaction file and the
    queue file is attached as ``queue_store`` - the checkpoint fence's order,
    so one commit covers both files. Every component the run touches must be
    at the current schema version.
    """
    if readonly:
        conn = (
            _open_readonly_database(queue_path, "queue")
            if transaction_path is None
            else _open_readonly_database(transaction_path, "transactions")
        )
    elif transaction_path is None:
        conn = connect_sqlite(str(queue_path), field="queue.db_path")
    else:
        conn = persistence._connect(str(transaction_path))
    with closing(conn):
        queue_schema = "main"
        if transaction_path is not None and not same_file:
            queue_schema = "queue_store"
            if readonly:
                _attach_readonly(conn, queue_path, schema=queue_schema, component="queue")
            else:
                conn.execute(f"ATTACH DATABASE ? AS {queue_schema}", (str(queue_path),))
        _require_current(conn, queue_schema, "queue")
        if transaction_path is not None:
            _require_current(conn, "main", "transactions")
        yield conn, queue_schema


def _reference_lookup(conn: sqlite3.Connection, queue_schema: str) -> _ReferenceLookup:
    """Look references up on a connection that already sees the queue tables."""

    def lookup(
        ids: Sequence[str], bindings: Sequence[tuple[str, str]]
    ) -> set[str]:
        return referenced_transactions(conn, queue_schema, ids, bindings)

    return lookup


def _separate_reference_lookup(queue_conn: sqlite3.Connection) -> _ReferenceLookup:
    """Look references up in one short read transaction on the queue connection."""

    def lookup(
        ids: Sequence[str], bindings: Sequence[tuple[str, str]]
    ) -> set[str]:
        with _read_transaction(queue_conn):
            return referenced_transactions(queue_conn, "main", ids, bindings)

    return lookup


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


def _prepare_transaction_database(path: Path) -> None:
    """Migrate an existing transaction database to the current schema."""
    with closing(persistence._connect(str(path))) as conn:
        persistence._ensure_schema(conn)


def _open_readonly_database(path: Path, component: str) -> sqlite3.Connection:
    """Probe the header, then open one current-schema database read-only.

    The header is read before SQLite opens the file, so a WAL database is
    refused without creating or touching its sidecars.
    """
    label, _ = _COMPONENT_VERSIONS[component]
    require_rollback_journal_header(
        str(path),
        field=f"{label}_db_path",
        label=label,
        reader="a dry run",
    )
    conn = connect_sqlite(str(path), field=f"{label}_db_path", readonly=True)
    try:
        ensure_database_compatibility(conn)
        _require_current(conn, "main", component)
    except BaseException:
        conn.close()
        raise
    return conn


def _attach_readonly(
    conn: sqlite3.Connection, path: Path, *, schema: str, component: str
) -> None:
    """Attach another database read-only after probing its header."""
    label, _ = _COMPONENT_VERSIONS[component]
    require_rollback_journal_header(
        str(path),
        field=f"{label}_db_path",
        label=label,
        reader="a dry run",
    )
    conn.execute(
        f"ATTACH DATABASE ? AS {schema}", (sqlite_file_uri(path, mode="ro"),)
    )
    _require_current(conn, schema, component)


def _require_current(conn: sqlite3.Connection, schema: str, component: str) -> None:
    """Refuse a component that is not at the current schema version.

    A purge migrates only the files it writes, before this check; a file it
    only reads, and every file of a dry run, must already be current.
    """
    label, supported = _COMPONENT_VERSIONS[component]
    version = qualified_schema_version(conn, schema, component)
    if version != supported:
        raise RuntimeError(
            f"Unsupported {label} schema version {version}; expected {supported}; "
            "a purge does not migrate a database it only reads"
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
            json.dumps(dict.fromkeys(tables, 0), sort_keys=True),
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


def _validated_request(
    finished_before: object,
    statuses: Iterable[object],
    *,
    dry_run: bool,
    vacuum: bool,
    operator: str | None,
    reason: str | None,
) -> _Request:
    """Check every argument without I/O; a real run also needs a reason."""
    cutoff = _validated_cutoff(finished_before)
    selected = _validated_statuses(statuses)
    if vacuum and dry_run:
        raise value_error("vacuum", "False when dry_run is True", vacuum)
    operator_text = _operator_text(operator)
    reason_text = None if dry_run else _admin_reason(reason)
    return _Request(cutoff, selected, operator_text, reason_text)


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
    items = tuple(statuses)
    selected: set[str] = set()
    for status in items:
        value = getattr(status, "value", status)
        if not isinstance(value, str) or value not in FINISHED_STATUSES:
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
    except Exception:  # noqa: BLE001 - a missing user name only empties the operator field
        return ""


def _add_counts(target: dict[str, int], counts: Mapping[str, int]) -> None:
    for table, count in counts.items():
        target[table] += count


def _result(
    request: _Request,
    sections: Sequence[_Section],
    kept: _Kept,
    *,
    dry_run: bool,
    vacuum: bool,
) -> PurgeResult:
    """Build the result, running the requested VACUUM once per purged file.

    VACUUM cannot run inside the purge transaction: each file is vacuumed on a
    fresh connection after the purge connection closed. A failure is reported
    per file and never undoes the committed purge. Only a file the run deleted
    rows from is vacuumed; two components in one file share its outcome.
    """
    outcomes: dict[Path, tuple[bool, str | None, int | None]] = {}
    if vacuum:
        for section in sections:
            if section.file not in outcomes and any(
                other.file == section.file and any(other.deleted.values())
                for other in sections
            ):
                outcomes[section.file] = _vacuum_database(section.file)
    databases = []
    for section in sections:
        vacuumed, vacuum_error, free_after = outcomes.get(
            section.file, (False, None, None)
        )
        databases.append(
            PurgedDatabase(
                component=section.component,
                deleted=MappingProxyType(dict(section.deleted)),
                purge_id=section.purge_id,
                free_bytes=section.free_bytes if free_after is None else free_after,
                vacuumed=vacuumed,
                vacuum_error=vacuum_error,
            )
        )
    return PurgeResult(
        dry_run=dry_run,
        finished_before=request.cutoff,
        statuses=request.statuses,
        databases=tuple(databases),
        kept_referenced=kept.referenced,
        kept_unverified=kept.unverified,
        kept_unfinished=kept.unfinished,
    )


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
    except Exception as error:  # noqa: BLE001 - a failed VACUUM is reported, never re-raised
        return False, type(error).__name__, None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001 - closing in a finally must not hide the purge result
                pass
