"""Queue claim priority and deadline ordering (schema v7)."""

import json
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


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-06-undated"])
def test_pri_06_undated_earliest_created_first_id_tiebreak(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    # Inserted out of order; two share created_at so id breaks the tie.
    queue.add(QueueItem(id="c-id", reference="c", payload={}, created_at=STAMP + timedelta(seconds=1), priority=5))
    queue.add(QueueItem(id="b-id", reference="b", payload={}, created_at=STAMP, priority=5))
    queue.add(QueueItem(id="a-id", reference="a", payload={}, created_at=STAMP, priority=5))

    claimed = [queue.next_item("worker").id for _ in range(3)]

    assert claimed == ["a-id", "b-id", "c-id"]


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-06-same-deadline"])
def test_pri_06_same_deadline_earliest_created_first_id_tiebreak(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    # Identical deadline; inserted out of created_at order, id breaks the tie.
    queue.add(QueueItem(
        id="c-id", reference="c", payload={}, created_at=STAMP + timedelta(seconds=1),
        priority=5, deadline=_DEADLINE,
    ))
    queue.add(QueueItem(
        id="b-id", reference="b", payload={}, created_at=STAMP, priority=5, deadline=_DEADLINE,
    ))
    queue.add(QueueItem(
        id="a-id", reference="a", payload={}, created_at=STAMP, priority=5, deadline=_DEADLINE,
    ))

    claimed = [queue.next_item("worker").id for _ in range(3)]

    assert claimed == ["a-id", "b-id", "c-id"]


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-09"])
def test_pri_09_offset_deadline_stored_as_canonical_utc_text(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    deadline = datetime(2026, 10, 28, 9, 30, 15, 123456, tzinfo=timezone(timedelta(hours=-3)))
    queue.add(QueueItem(id="item-1", reference="job", payload={}, created_at=STAMP, deadline=deadline))

    with closing(sqlite3.connect(queue.db_path)) as conn:
        raw = conn.execute("SELECT deadline FROM queue_items WHERE id = 'item-1'").fetchone()[0]
    assert raw == deadline.astimezone(timezone.utc).isoformat(timespec="microseconds")
    assert raw == "2026-10-28T12:30:15.123456+00:00"

    for record in (
        queue.get_item("item-1"),
        queue.list_items()[0],
        get_queue_item("item-1", queue.db_path),
        query_queue_items(queue.db_path).records[0],
    ):
        assert record.deadline == deadline
        assert record.deadline.tzinfo is not None
        assert record.deadline.utcoffset() == timedelta(0)
    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == "item-1"
    assert claimed.deadline == deadline
    assert claimed.deadline.tzinfo is not None
    assert claimed.deadline.utcoffset() == timedelta(0)


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-11"])
def test_pri_11_past_deadline_stays_claimable_unchanged(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    past = STAMP - timedelta(days=1)
    queue.add(QueueItem(id="late", reference="l", payload={}, created_at=STAMP, deadline=past))

    pending = queue.get_item("late")
    assert pending.status == QueueStatus.PENDING
    assert pending.deadline == past
    assert pending.retry_count == 0
    assert pending.available_at is None

    claimed = queue.next_item("worker")

    assert claimed is not None and claimed.id == "late"
    assert claimed.deadline == past
    assert claimed.retry_count == 0


@pytest.mark.parametrize(
    "corrupt",
    ["2026-10-28T13:30:15+00:00", "not-a-deadline"],
    ids=["PRI-12-noncanonical", "PRI-12-garbage"],
)
def test_pri_12_corrupt_deadline_blocks_claim_and_leaves_row(tmp_path, corrupt):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="top", reference="t", payload={}, created_at=STAMP, priority=10, deadline=_DEADLINE))
    queue.add(QueueItem(id="low", reference="l", payload={}, created_at=STAMP, priority=0))
    with closing(sqlite3.connect(queue.db_path)) as conn, conn:
        conn.execute("UPDATE queue_items SET deadline = ? WHERE id = 'top'", (corrupt,))

    def top_row():
        with closing(sqlite3.connect(queue.db_path)) as conn:
            return conn.execute(
                "SELECT status, priority, deadline, retry_count, available_at, "
                "claimed_by, claimed_at, claim_token FROM queue_items WHERE id = 'top'"
            ).fetchone()

    before = top_row()
    assert before == ("pending", 10, corrupt, 0, None, "", None, "")

    with pytest.raises(ValueError, match=r"queue\.deadline must use canonical UTC microseconds"):
        queue.next_item("worker")
    with pytest.raises(ValueError, match=r"queue\.deadline must use canonical UTC microseconds"):
        queue.next_item("worker")

    assert top_row() == before
    with closing(sqlite3.connect(queue.db_path)) as conn:
        low_status = conn.execute(
            "SELECT status FROM queue_items WHERE id = 'low'"
        ).fetchone()[0]
    assert low_status == QueueStatus.PENDING.value
    assert queue.list_attempts() == []
    assert queue.list_poison_events() == []


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-12-poison-payload"])
def test_pri_12_corrupt_deadline_refused_before_poison_quarantine(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="top", reference="t", payload={}, created_at=STAMP, priority=10, deadline=_DEADLINE))
    queue.add(QueueItem(id="low", reference="l", payload={}, created_at=STAMP, priority=0))
    with closing(sqlite3.connect(queue.db_path)) as conn, conn:
        conn.execute(
            "UPDATE queue_items SET deadline = 'not-a-deadline', payload = 'not-json' WHERE id = 'top'"
        )

    with pytest.raises(ValueError, match=r"queue\.deadline must use canonical UTC microseconds"):
        queue.next_item("worker")

    with closing(sqlite3.connect(queue.db_path)) as conn:
        rows = conn.execute(
            "SELECT id, status, deadline, payload FROM queue_items ORDER BY id"
        ).fetchall()
    assert rows == [
        ("low", "pending", None, "{}"),
        ("top", "pending", "not-a-deadline", "not-json"),
    ]
    assert queue.list_attempts() == []
    assert queue.list_poison_events() == []


@pytest.mark.parametrize("poison", [False, True], ids=["PRI-12-stale-valid", "PRI-12-stale-poison"])
def test_pri_12_stale_selection_deadline_corrupted_during_decode(tmp_path, monkeypatch, poison):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="changed", reference="c", payload={}, created_at=STAMP, priority=10, deadline=_DEADLINE))
    original_decode = queue_module.load_payload

    def corrupt_deadline(raw):
        with closing(sqlite3.connect(queue.db_path)) as conn, conn:
            conn.execute("UPDATE queue_items SET deadline = 'not-a-deadline' WHERE id = 'changed'")
        if poison:
            raise json.JSONDecodeError("stale payload", raw, 0)
        return original_decode(raw)

    monkeypatch.setattr(queue_module, "load_payload", corrupt_deadline)
    with pytest.raises(ValueError, match=r"queue\.deadline must use canonical UTC microseconds"):
        queue.next_item("worker")

    with closing(sqlite3.connect(queue.db_path)) as conn:
        row = conn.execute(
            "SELECT status, deadline FROM queue_items WHERE id = 'changed'"
        ).fetchone()
    assert row == ("pending", "not-a-deadline")
    assert queue.list_attempts() == []
    assert queue.list_poison_events() == []


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-12-unselected"])
def test_pri_12_corrupt_deadline_on_unselected_row_does_not_block(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="valid", reference="v", payload={}, created_at=STAMP, priority=10, deadline=_DEADLINE))
    queue.add(QueueItem(id="corrupt", reference="c", payload={}, created_at=STAMP, priority=0, deadline=_DEADLINE))
    with closing(sqlite3.connect(queue.db_path)) as conn, conn:
        conn.execute("UPDATE queue_items SET deadline = 'not-a-deadline' WHERE id = 'corrupt'")

    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == "valid"

    with pytest.raises(ValueError, match=r"queue\.deadline must use canonical UTC microseconds"):
        queue.next_item("worker")
    with closing(sqlite3.connect(queue.db_path)) as conn:
        row = conn.execute(
            "SELECT status, deadline FROM queue_items WHERE id = 'corrupt'"
        ).fetchone()
    assert row == ("pending", "not-a-deadline")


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
