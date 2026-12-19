"""Queue claim priority and deadline ordering (schema v7)."""

import json
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone

import pytest

import rpacore.queue as queue_module
from rpacore import QueueItem, QueueStatus, SqliteQueue, get_queue_item, query_queue_items
from rpacore.cli import main
from tests.test_queue_retry import STAMP, legacy_database, queue_at

_DEADLINE = datetime(2026, 10, 28, 13, 30, 15, 123456, tzinfo=timezone.utc)
_DEFAULTS = {
    "transaction_id": "",
    "claim_token": "",
    "available_at": None,
    "fresh_attempt": 0,
    "priority": 0,
    "deadline": None,
    "finished_at": None,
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
        ).fetchone()[0] == 8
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
            expected = _DEFAULTS[column]
            if column == "finished_at" and before["status"] in ("successful", "failed"):
                # v8 backfills terminal items with their latest recorded time.
                expected = STAMP.isoformat(timespec="microseconds")
            assert after[column] == expected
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
        ).fetchone()[0] == 8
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
        ).fetchone()[0] == 8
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


@pytest.mark.parametrize(
    "priority",
    [True, False, 1.5, "3", None],
    ids=[
        "PRI-02-bool-true",
        "PRI-02-bool-false",
        "PRI-02-float",
        "PRI-02-str",
        "PRI-02-none",
    ],
)
@pytest.mark.parametrize("method", ["add", "add_once"])
def test_pri_02_non_int_priority_rejected_and_nothing_stored(tmp_path, priority, method):
    queue = queue_at(tmp_path)

    with pytest.raises(TypeError, match=r"queue\.priority"):
        getattr(queue, method)(
            QueueItem(id="bad", reference="bad", payload={}, priority=priority)
        )

    assert queue.list_items() == []


@pytest.mark.parametrize(
    "priority", [-101, 101], ids=["PRI-03-below-range", "PRI-03-above-range"]
)
@pytest.mark.parametrize("method", ["add", "add_once"])
def test_pri_03_out_of_range_priority_rejected_and_nothing_stored(tmp_path, priority, method):
    queue = queue_at(tmp_path)

    with pytest.raises(ValueError, match=r"queue\.priority"):
        getattr(queue, method)(
            QueueItem(id="bad", reference="bad", payload={}, priority=priority)
        )

    assert queue.list_items() == []


@pytest.mark.parametrize(
    "priority", [-100, 100], ids=["PRI-03-boundary-minus-100", "PRI-03-boundary-plus-100"]
)
@pytest.mark.parametrize("method", ["add", "add_once"])
def test_pri_03_boundary_priorities_accepted(tmp_path, priority, method):
    queue = queue_at(tmp_path)

    getattr(queue, method)(
        QueueItem(id="edge", reference="edge", payload={}, priority=priority)
    )

    assert queue.get_item("edge").priority == priority


@pytest.mark.parametrize("method", ["add", "add_once"])
@pytest.mark.parametrize(
    "value,error",
    [
        (STAMP.replace(tzinfo=None), ValueError),
        ("2026-10-28T13:30:15+00:00", TypeError),
        (123, TypeError),
        (date(2026, 10, 28), TypeError),
    ],
    ids=["PRI-10-naive", "PRI-10-str", "PRI-10-int", "PRI-10-date"],
)
def test_pri_10_invalid_deadline_rejected_and_nothing_stored(tmp_path, value, error, method):
    queue = queue_at(tmp_path)

    with pytest.raises(error, match=r"queue\.deadline"):
        getattr(queue, method)(
            QueueItem(id="bad", reference="bad", payload={}, deadline=value)
        )

    assert queue.list_items() == []


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-07"])
def test_pri_07_future_available_at_never_claimed_whatever_priority(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    due = STAMP + timedelta(minutes=5)
    queue.add(QueueItem(
        id="low", reference="l", payload={}, created_at=STAMP, priority=0,
        deadline=_DEADLINE + timedelta(days=1),
    ))
    queue.add(QueueItem(
        id="top", reference="t", payload={}, created_at=STAMP, priority=100,
        deadline=_DEADLINE, available_at=due,
    ))

    first = queue.next_item("worker")
    assert first is not None and first.id == "low"
    top = queue.get_item("top")
    assert top.status is QueueStatus.PENDING and top.available_at == due
    assert top.priority == 100 and top.deadline == _DEADLINE

    # Only the future item remains pending: nothing is eligible.
    assert queue.next_item("worker") is None
    queue._clock.now = due - timedelta(microseconds=1)
    assert queue.next_item("worker") is None

    queue._clock.now = due
    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == "top"
    assert claimed.priority == 100 and claimed.deadline == _DEADLINE
    assert claimed.available_at is None


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-13-fail-retry"])
def test_pri_13_fields_preserved_through_fail_retry(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(
        id="item-1", reference="job", payload={}, created_at=STAMP,
        priority=42, deadline=_DEADLINE,
    ))
    claimed = queue.next_item("worker")
    assert claimed is not None
    assert (claimed.priority, claimed.deadline) == (42, _DEADLINE)

    queue.fail(
        claimed.id, retry=True,
        claimed_by=claimed.claimed_by, claim_token=claimed.claim_token,
    )

    stored = queue.get_item("item-1")
    assert stored.status is QueueStatus.PENDING
    assert (stored.priority, stored.deadline) == (42, _DEADLINE)


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-13-stale-reclaim"])
def test_pri_13_fields_preserved_through_stale_reclaim(tmp_path, _pri_id):
    queue = queue_at(tmp_path, retry_delay=0)
    queue.add(QueueItem(
        id="item-1", reference="job", payload={}, created_at=STAMP,
        priority=42, deadline=_DEADLINE,
    ))
    claimed = queue.next_item("worker")
    assert claimed is not None
    assert (claimed.priority, claimed.deadline) == (42, _DEADLINE)

    # Past the default 30s lease; the reclaiming call reclaims and, with
    # retry_delay=0, immediately reclaims it for the new worker.
    queue._clock.now += timedelta(seconds=31)
    reclaimed = queue.next_item("replacement")

    assert reclaimed is not None and reclaimed.id == "item-1"
    assert reclaimed.status is QueueStatus.IN_PROGRESS
    assert (reclaimed.priority, reclaimed.deadline) == (42, _DEADLINE)
    stored = queue.get_item("item-1")
    assert (stored.priority, stored.deadline) == (42, _DEADLINE)


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-13-requeue"])
def test_pri_13_fields_preserved_through_requeue(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(
        id="item-1", reference="job", payload={}, created_at=STAMP,
        priority=42, deadline=_DEADLINE,
    ))
    claimed = queue.next_item("worker")
    assert claimed is not None
    queue.fail(
        claimed.id, retry=False,
        claimed_by=claimed.claimed_by, claim_token=claimed.claim_token,
    )
    failed = queue.get_item("item-1")
    assert failed.status is QueueStatus.FAILED
    assert (failed.priority, failed.deadline) == (42, _DEADLINE)

    queue.requeue("item-1", reason="operator retry")

    stored = queue.get_item("item-1")
    assert stored.status is QueueStatus.PENDING
    assert (stored.priority, stored.deadline) == (42, _DEADLINE)


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-13-force-fail-retry"])
def test_pri_13_fields_preserved_through_force_fail_retry(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(
        id="item-1", reference="job", payload={}, created_at=STAMP,
        priority=42, deadline=_DEADLINE,
    ))
    claimed = queue.next_item("worker")
    assert claimed is not None
    assert (claimed.priority, claimed.deadline) == (42, _DEADLINE)

    queue.force_fail("item-1", reason="operator retry", retry=True)

    stored = queue.get_item("item-1")
    assert stored.status is QueueStatus.PENDING
    assert (stored.priority, stored.deadline) == (42, _DEADLINE)


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-16"])
def test_pri_16_future_schema_version_refused_before_any_change(tmp_path, _pri_id):
    path = tmp_path / "queue.db"
    legacy_database(path, 7)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = 9 WHERE component = 'queue'"
        )
    before = path.read_bytes()

    with pytest.raises(RuntimeError, match="Unsupported queue schema version 9"):
        SqliteQueue({"db_path": str(path)})

    assert path.read_bytes() == before


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-17"])
def test_pri_17_v6_inspection_refused_and_file_unchanged(tmp_path, capsys, _pri_id):
    path = tmp_path / "queue.db"
    legacy_database(path, 6)
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()}

    with pytest.raises(RuntimeError, match="inspection does not migrate databases"):
        get_queue_item(f"{0:032x}", str(path))
    with pytest.raises(RuntimeError, match="inspection does not migrate databases"):
        query_queue_items(str(path))

    assert main(["queue", "list", "--db", str(path)]) == 1
    result = capsys.readouterr()
    assert result.out == ""
    assert "RuntimeError" in result.err

    assert {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()} == before
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(before)


def test_add_once_duplicate_short_circuits_insert_validation(tmp_path):
    # PRI-02/03/10 mandate SqliteQueue.add; add_once checks the duplicate
    # before _insert_item validation, as it already did for payload checks.
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="original", reference="job", payload={}, priority=3, deadline=_DEADLINE))

    assert queue.add_once(
        QueueItem(id="copy", reference="job", payload={}, priority=True)
    ) is False
    assert queue.add_once(
        QueueItem(id="copy", reference="job", payload={}, deadline=STAMP.replace(tzinfo=None))
    ) is False

    stored = queue.get_item("original")
    assert (stored.priority, stored.deadline) == (3, _DEADLINE)
    assert queue.get_item("copy") is None


@pytest.mark.parametrize(
    "priority,error",
    [(True, TypeError), (101, ValueError)],
    ids=["PRI-02-before-payload", "PRI-03-before-payload"],
)
def test_priority_validated_before_payload(tmp_path, priority, error):
    queue = queue_at(tmp_path)

    with pytest.raises(error, match=r"queue\.priority"):
        queue.add(QueueItem(
            id="bad", reference="bad", payload={"bad": object()}, priority=priority
        ))

    assert queue.list_items() == []


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-13-terminal-transitions"])
def test_pri_13_fields_preserved_through_terminal_transitions(tmp_path, _pri_id):
    queue = queue_at(tmp_path, max_retries=0)
    for item_id, priority in (("done", 44), ("forced", 43), ("exhausted", 42)):
        queue.add(QueueItem(
            id=item_id, reference=item_id, payload={}, created_at=STAMP,
            priority=priority, deadline=_DEADLINE,
        ))

    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == "done"
    queue.complete(
        claimed.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )
    stored = queue.get_item("done")
    assert stored.status is QueueStatus.SUCCESSFUL
    assert (stored.priority, stored.deadline) == (44, _DEADLINE)

    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == "forced"
    queue.force_fail(claimed.id, reason="operator stop", retry=False)
    stored = queue.get_item("forced")
    assert stored.status is QueueStatus.FAILED
    assert (stored.priority, stored.deadline) == (43, _DEADLINE)

    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == "exhausted"
    queue.fail(
        claimed.id, retry=True,
        claimed_by=claimed.claimed_by, claim_token=claimed.claim_token,
    )
    stored = queue.get_item("exhausted")
    assert stored.status is QueueStatus.FAILED
    assert (stored.priority, stored.deadline) == (42, _DEADLINE)


@pytest.mark.parametrize(
    "stored,error",
    [(500, ValueError), (1.9, TypeError), ("abc", TypeError)],
    ids=["out-of-range", "float", "text"],
)
def test_stored_corrupt_priority_refused_on_read_and_claim(tmp_path, stored, error):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="item-1", reference="job", payload={}, priority=3, deadline=_DEADLINE))
    with closing(sqlite3.connect(queue.db_path)) as conn, conn:
        conn.execute("UPDATE queue_items SET priority = ? WHERE id = 'item-1'", (stored,))

    with pytest.raises(error, match=r"queue\.priority"):
        queue.get_item("item-1")
    with pytest.raises(error, match=r"queue\.priority"):
        queue.next_item("worker")

    with closing(sqlite3.connect(queue.db_path)) as conn:
        assert conn.execute(
            "SELECT status FROM queue_items WHERE id = 'item-1'"
        ).fetchone()[0] == "pending"
    assert queue.list_attempts() == []


def test_stored_corrupt_priority_refused_before_poison_quarantine(tmp_path):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="item-1", reference="job", payload={}, priority=3))
    with closing(sqlite3.connect(queue.db_path)) as conn, conn:
        conn.execute("UPDATE queue_items SET priority = 'abc', payload = 'not-json' WHERE id = 'item-1'")

    with pytest.raises(TypeError, match=r"queue\.priority"):
        queue.next_item("worker")

    with closing(sqlite3.connect(queue.db_path)) as conn:
        assert conn.execute(
            "SELECT status, priority, payload FROM queue_items WHERE id = 'item-1'"
        ).fetchone() == ("pending", "abc", "not-json")
    assert queue.list_attempts() == []
    assert queue.list_poison_events() == []


@pytest.mark.parametrize(
    "poison", [False, True], ids=["PRI-04-stale-priority", "PRI-04-stale-priority-poison"]
)
def test_pri_04_stale_priority_change_reselects_in_new_order(tmp_path, monkeypatch, poison):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="selected", reference="s", payload={}, created_at=STAMP, priority=10))
    queue.add(QueueItem(id="other", reference="o", payload={}, created_at=STAMP, priority=0))
    original_decode = queue_module.load_payload
    swapped = False

    def swap_priorities(raw):
        nonlocal swapped
        if not swapped:
            swapped = True
            with closing(sqlite3.connect(queue.db_path)) as conn, conn:
                conn.execute(
                    "UPDATE queue_items SET priority = CASE id WHEN 'selected' THEN -100 ELSE 100 END"
                )
            if poison:
                raise json.JSONDecodeError("stale payload", raw, 0)
        return original_decode(raw)

    monkeypatch.setattr(queue_module, "load_payload", swap_priorities)
    claimed = queue.next_item("worker")

    assert claimed is not None and claimed.id == "other" and claimed.priority == 100
    selected = queue.get_item("selected")
    assert selected.status is QueueStatus.PENDING and selected.priority == -100
    assert len(queue.list_attempts()) == 1
    assert queue.list_poison_events() == []


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-12-blob"])
def test_pri_12_blob_deadline_refused_with_named_value_error(tmp_path, _pri_id):
    queue = queue_at(tmp_path)
    queue.add(QueueItem(id="item-1", reference="job", payload={}, priority=3, deadline=_DEADLINE))
    with closing(sqlite3.connect(queue.db_path)) as conn, conn:
        conn.execute(
            "UPDATE queue_items SET deadline = ? WHERE id = 'item-1'",
            (b"2026-10-28T13:30:15.000000+00:00",),
        )
        assert conn.execute(
            "SELECT typeof(deadline) FROM queue_items WHERE id = 'item-1'"
        ).fetchone()[0] == "blob"

    with pytest.raises(ValueError, match=r"queue\.deadline must use canonical UTC microseconds"):
        queue.get_item("item-1")
    with pytest.raises(ValueError, match=r"queue\.deadline must use canonical UTC microseconds"):
        queue.next_item("worker")

    with closing(sqlite3.connect(queue.db_path)) as conn:
        assert conn.execute(
            "SELECT status FROM queue_items WHERE id = 'item-1'"
        ).fetchone()[0] == "pending"
    assert queue.list_attempts() == []
