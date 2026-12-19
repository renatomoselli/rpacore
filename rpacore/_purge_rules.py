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

# Children before the parent: queue child tables have no ON DELETE CASCADE.
_QUEUE_DELETE_ORDER = (
    "queue_attempts",
    "queue_admin_events",
    "queue_poison_events",
    "queue_items",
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
        where = f"{column} IN ({placeholders})"
        if count_only:
            (count,) = conn.execute(
                f"SELECT COUNT(*) FROM {qs}.{table} WHERE {where}", ids
            ).fetchone()
        else:
            count = conn.execute(
                f"DELETE FROM {qs}.{table} WHERE {where}", ids
            ).rowcount
        counts[table] = int(count)
    return counts
