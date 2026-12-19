"""Pure purge selection and deletion rules shared by dry and real runs.

The functions here run SQL over one connection and schema name and never
start, commit or roll back a transaction.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable, Sequence

QUEUE_TABLES = (
    "queue_items",
    "queue_attempts",
    "queue_admin_events",
    "queue_poison_events",
)

TRANSACTION_TABLES = (
    "transactions",
    "steps",
    "exceptions",
    "transaction_history",
    "transaction_metadata",
    "transaction_artifacts",
)

# Children before the parent: queue child tables have no ON DELETE CASCADE.
_QUEUE_DELETE_ORDER = (
    "queue_attempts",
    "queue_admin_events",
    "queue_poison_events",
    "queue_items",
)

_FINISHED_TRANSACTION_STATUSES = ("successful", "failed")

# ``exceptions`` goes first through its step ids; then these, children first.
_TRANSACTION_DELETE_ORDER = (
    "steps",
    "transaction_history",
    "transaction_metadata",
    "transaction_artifacts",
    "transactions",
)


def queue_candidates(
    conn: sqlite3.Connection,
    qs: str,
    *,
    statuses: Sequence[str],
    cutoff_text: str,
    after: tuple[str, str] | None,
    limit: int,
) -> list[sqlite3.Row]:
    """Return finished items before the cutoff, oldest finish time first."""
    if not statuses:
        return []
    placeholders = ", ".join("?" for _ in statuses)
    query = (
        f"SELECT id, transaction_id FROM {qs}.queue_items "
        f"WHERE status IN ({placeholders}) AND finished_at < ?"
    )
    params: list[object] = [*statuses, cutoff_text]
    if after is not None:
        query += " AND (finished_at > ? OR (finished_at = ? AND id > ?))"
        params.extend([after[0], after[0], after[1]])
    query += " ORDER BY finished_at, id LIMIT ?"
    params.append(limit)
    return conn.execute(query, params).fetchall()


def bound_transaction_plan(
    conn: sqlite3.Connection,
    ts: str,
    qs: str,
    *,
    transaction_ids: Iterable[str],
    batch_item_ids: Iterable[str],
) -> tuple[tuple[str, ...], set[str], set[str]]:
    """Split a batch's bound transactions into deletable and kept transactions.

    Returns ``(deletable, kept_unfinished, kept_referenced)`` as transaction id
    sets, so a caller accumulating across batches counts each transaction once.
    A transaction that no longer exists counts nothing; only a successful or
    failed one is deletable, and only when no queue item outside the batch still
    names it by ``queue_item_id`` or ``transaction_id``.
    """
    ids = tuple(sorted({value for value in transaction_ids if value}))
    if not ids:
        return (), set(), set()
    placeholders = ", ".join("?" for _ in ids)
    rows = conn.execute(
        f"SELECT id, status, queue_item_id FROM {ts}.transactions "
        f"WHERE id IN ({placeholders})",
        ids,
    ).fetchall()
    if not rows:
        return (), set(), set()
    finished = tuple(
        str(row[0]) for row in rows if str(row[1]) in _FINISHED_TRANSACTION_STATUSES
    )
    unfinished = {
        str(row[0])
        for row in rows
        if str(row[1]) not in _FINISHED_TRANSACTION_STATUSES
    }
    if not finished:
        return (), unfinished, set()

    batch = set(batch_item_ids)
    finished_set = set(finished)
    item_bindings = tuple(
        str(row[2]) for row in rows if row[2] and str(row[0]) in finished_set
    )
    referenced: set[str] = set()

    # One IN list per statement: the batch exclusion happens in Python.
    query = (
        f"SELECT transaction_id, id FROM {qs}.queue_items WHERE "
        f"transaction_id IN ({', '.join('?' for _ in finished)})"
    )
    referenced.update(
        str(transaction_id)
        for transaction_id, item_id in conn.execute(query, finished)
        if str(item_id) not in batch
    )
    if item_bindings:
        query = (
            f"SELECT DISTINCT t.id, qi.id FROM {ts}.transactions t "
            f"JOIN {qs}.queue_items qi ON qi.id = t.queue_item_id WHERE "
            f"t.queue_item_id IN ({', '.join('?' for _ in item_bindings)})"
        )
        referenced.update(
            str(transaction_id)
            for transaction_id, item_id in conn.execute(query, item_bindings)
            if str(item_id) not in batch
        )

    deletable = tuple(tx for tx in finished if tx not in referenced)
    return deletable, unfinished, referenced.intersection(finished)


def _count_or_delete(
    conn: sqlite3.Connection,
    qualified_table: str,
    where: str,
    params: Iterable[object],
    *,
    count_only: bool,
) -> int:
    """Count or delete the rows matching ``where`` with one identical predicate."""
    if count_only:
        (count,) = conn.execute(
            f"SELECT COUNT(*) FROM {qualified_table} WHERE {where}", tuple(params)
        ).fetchone()
        return int(count)
    return int(
        conn.execute(
            f"DELETE FROM {qualified_table} WHERE {where}", tuple(params)
        ).rowcount
    )


def delete_queue_rows(
    conn: sqlite3.Connection,
    qs: str,
    item_ids: Iterable[str],
    *,
    count_only: bool,
) -> dict[str, int]:
    """Delete (or count) one item set's child rows then the items themselves."""
    ids = tuple(item_ids)
    if not ids:
        return {table: 0 for table in QUEUE_TABLES}
    placeholders = ", ".join("?" for _ in ids)
    counts: dict[str, int] = {}
    for table in _QUEUE_DELETE_ORDER:
        column = "id" if table == "queue_items" else "item_id"
        counts[table] = _count_or_delete(
            conn,
            f"{qs}.{table}",
            f"{column} IN ({placeholders})",
            ids,
            count_only=count_only,
        )
    return counts


def delete_transaction_rows(
    conn: sqlite3.Connection,
    ts: str,
    transaction_ids: Iterable[str],
    *,
    count_only: bool,
) -> dict[str, int]:
    """Delete (or count) one transaction set's child rows then the transactions."""
    ids = tuple(transaction_ids)
    if not ids:
        return {table: 0 for table in TRANSACTION_TABLES}
    placeholders = ", ".join("?" for _ in ids)
    counts: dict[str, int] = {}
    # ``steps`` has no ON DELETE CASCADE, so exceptions go through their step ids.
    counts["exceptions"] = _count_or_delete(
        conn,
        f"{ts}.exceptions",
        f"step_id IN (SELECT id FROM {ts}.steps "
        f"WHERE transaction_id IN ({placeholders}))",
        ids,
        count_only=count_only,
    )
    for table in _TRANSACTION_DELETE_ORDER:
        column = "id" if table == "transactions" else "transaction_id"
        counts[table] = _count_or_delete(
            conn,
            f"{ts}.{table}",
            f"{column} IN ({placeholders})",
            ids,
            count_only=count_only,
        )
    return {table: counts[table] for table in TRANSACTION_TABLES}
