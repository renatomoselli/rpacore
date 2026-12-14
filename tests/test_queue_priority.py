"""Queue claim priority and deadline ordering (schema v7)."""

import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

import rpacore.queue as queue_module
from rpacore import QueueItem, QueueStatus, SqliteQueue, get_queue_item, query_queue_items
from tests.test_queue_retry import STAMP, legacy_database, queue_at

_DEADLINE = datetime(2026, 10, 28, 13, 30, 15, 123456, tzinfo=timezone.utc)
_DEFAULTS = {
    "transaction_id": "",
    "claim_token": "",
    "available_at": None,
    "fresh_attempt": 0,
    "priority": 0,
    "deadline": None,
}


def _rows(db_path, table, order_by):
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute(f'SELECT * FROM "{table}" ORDER BY {order_by}')]


def _tables(db_path):
    with closing(sqlite3.connect(db_path)) as conn:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'"
            )
        }


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-01"])
def test_pri_01_priority_visible_on_all_read_paths(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    item = QueueItem(
        id="item-1", reference="job", payload={"k": 1}, priority=37, deadline=_DEADLINE
    )
    queue.add(item)

    assert queue.get_item("item-1").priority == 37
    assert queue.get_item("item-1").deadline == _DEADLINE
    assert [record.priority for record in queue.list_items()] == [37]
    assert [record.deadline for record in queue.list_items()] == [_DEADLINE]
    assert get_queue_item("item-1", queue.db_path).priority == 37
    assert get_queue_item("item-1", queue.db_path).deadline == _DEADLINE
    page = query_queue_items(queue.db_path)
    assert [record.priority for record in page.records] == [37]
    assert [record.deadline for record in page.records] == [_DEADLINE]
    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == "item-1"
    assert claimed.priority == 37
    assert claimed.deadline == _DEADLINE


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-04"])
def test_pri_04_highest_priority_claimed_first(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    queue.add(
        QueueItem(
            id="low", reference="low", payload={}, created_at=STAMP, priority=-5
        )
    )
    queue.add(
        QueueItem(
            id="high",
            reference="high",
            payload={},
            created_at=STAMP + timedelta(minutes=1),
            priority=10,
        )
    )

    first = queue.next_item("worker")
    second = queue.next_item("worker")

    assert first is not None and first.id == "high" and first.priority == 10
    assert second is not None and second.id == "low" and second.priority == -5


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-08"])
def test_pri_08_default_items_claim_in_creation_order(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    # Inserted out of order; two share created_at so id breaks the tie.
    queue.add(QueueItem(id="c-id", reference="c", payload={}, created_at=STAMP + timedelta(seconds=1)))
    queue.add(QueueItem(id="b-id", reference="b", payload={}, created_at=STAMP))
    queue.add(QueueItem(id="a-id", reference="a", payload={}, created_at=STAMP))

    claimed = [queue.next_item("worker").id for _ in range(3)]

    assert claimed == ["a-id", "b-id", "c-id"]
    default = queue.get_item("a-id")
    assert default.priority == 0 and default.deadline is None


@pytest.mark.parametrize(
    "version", range(1, 7), ids=[f"PRI-14-v{version}" for version in range(1, 7)]
)
def test_pri_14_migration_to_v7_preserves_every_row(tmp_path, version):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    before_tables = _tables(path)
    before_items = _rows(path, "queue_items", "id")
    before_other = {
        table: _rows(path, table, "sequence")
        for table in before_tables
        if table not in {"queue_items", "rpacore_schema_versions"}
    }
    assert len(before_items) == 4

    queue = queue_at(tmp_path)

    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 7
    after_items = _rows(path, "queue_items", "id")
    assert [row["id"] for row in after_items] == [row["id"] for row in before_items]
    for before, after in zip(before_items, after_items, strict=True):
        for column, value in before.items():
            expected = value
            if version < 3 and before["id"] == f"{1:032x}":
                # The pre-existing v3 step invalidates credentialless leases.
                expected = {
                    "status": "pending",
                    "claimed_by": "",
                    "claimed_at": None,
                }.get(column, value)
            assert after[column] == expected
        for column in after.keys() - before.keys():
            assert after[column] == _DEFAULTS[column]
    for table, rows in before_other.items():
        assert _rows(path, table, "sequence") == rows
    for table in ("queue_attempts", "queue_admin_events", "queue_poison_events"):
        if table not in before_other:
            assert _rows(path, table, "sequence") == []

    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == f"{0:032x}"
    assert claimed.priority == 0 and claimed.deadline is None


@pytest.mark.parametrize(
    "version", range(1, 7), ids=[f"PRI-15-v{version}" for version in range(1, 7)]
)
def test_pri_15_migration_records_v7_and_claim_index(tmp_path, version):
    path = tmp_path / "queue.db"
    legacy_database(path, version)

    SqliteQueue({"db_path": str(path)})

    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 7
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'idx_queue_items_claim_order'"
        ).fetchone()
    assert row is not None
    assert "priority DESC" in row[0]
    assert "deadline IS NULL" in row[0]


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-15-fresh"])
def test_pri_15_fresh_database_records_v7_and_claim_index(tmp_path, _pri_id):
    path = tmp_path / "fresh.db"

    SqliteQueue({"db_path": str(path)})

    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 7
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'idx_queue_items_claim_order'"
        ).fetchone()
    assert row is not None
    assert "priority DESC" in row[0]


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-05"])
def test_pri_05_earliest_deadline_first_none_last(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    # Equal priority; created_at order is the reverse of the expected claim order.
    queue.add(QueueItem(id="undated", reference="u", payload={}, created_at=STAMP, priority=5))
    queue.add(QueueItem(
        id="later", reference="l", payload={}, created_at=STAMP + timedelta(minutes=1),
        priority=5, deadline=_DEADLINE + timedelta(days=1),
    ))
    queue.add(QueueItem(
        id="earliest", reference="e", payload={}, created_at=STAMP + timedelta(minutes=2),
        priority=5, deadline=_DEADLINE,
    ))

    claimed = [queue.next_item("worker").id for _ in range(3)]

    assert claimed == ["earliest", "later", "undated"]


def test_add_once_stores_priority_and_deadline(tmp_path):
    queue = queue_at(tmp_path)
    item = QueueItem(id="once", reference="job", payload={}, priority=7, deadline=_DEADLINE)

    assert queue.add_once(item) is True
    stored = queue.get_item("once")
    assert stored.priority == 7 and stored.deadline == _DEADLINE

    duplicate = QueueItem(id="copy", reference="job", payload={}, priority=99)
    assert queue.add_once(duplicate) is False
    assert queue.get_item("once").priority == 7
    assert queue.get_item("copy") is None


def test_stale_selection_reselects_next_priority_after_race(tmp_path, monkeypatch):
    queue = queue_at(tmp_path)
    competitor = queue_at(tmp_path)
    queue.add(QueueItem(id="high", reference="h", payload={}, created_at=STAMP, priority=10))
    queue.add(QueueItem(
        id="low", reference="l", payload={}, created_at=STAMP + timedelta(minutes=1), priority=-5
    ))
    original = queue_module.load_payload
    raced = False

    def decode(raw):
        nonlocal raced
        if not raced:
            raced = True
            claimed = competitor.next_item("competitor")
            assert claimed is not None and claimed.id == "high"
        return original(raw)

    monkeypatch.setattr(queue_module, "load_payload", decode)
    claimed = queue.next_item("stale-reader")

    assert claimed is not None and claimed.id == "low" and claimed.priority == -5
    assert queue.get_item("high").claimed_by == "competitor"
    assert len(queue.list_attempts()) == 2


def test_poison_at_priority_head_quarantined_then_next_priority_claimed(tmp_path):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="poison", reference="p", payload={}, created_at=STAMP, priority=10))
    queue.add(QueueItem(
        id="mid", reference="m", payload={}, created_at=STAMP + timedelta(minutes=1),
        priority=5, deadline=_DEADLINE,
    ))
    queue.add(QueueItem(
        id="low", reference="l", payload={}, created_at=STAMP + timedelta(minutes=2), priority=0
    ))
    with closing(sqlite3.connect(queue.db_path)) as conn, conn:
        conn.execute("UPDATE queue_items SET payload = 'not json' WHERE id = 'poison'")

    claimed = queue.next_item("worker")

    assert claimed is not None and claimed.id == "mid"
    assert claimed.priority == 5 and claimed.deadline == _DEADLINE
    with closing(sqlite3.connect(queue.db_path)) as conn:
        assert conn.execute(
            "SELECT status FROM queue_items WHERE id = 'poison'"
        ).fetchone()[0] == QueueStatus.FAILED.value
    events = queue.list_poison_events()
    assert len(events) == 1 and events[0].item_id == "poison"
    remaining = queue.get_item("low")
    assert remaining.priority == 0 and remaining.deadline is None
