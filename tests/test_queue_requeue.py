"""Audited requeue of failed queue items (schema v6 fresh_attempt flag)."""

import sqlite3
from contextlib import closing
from datetime import timedelta

import pytest

import rpacore.queue as queue_module
from rpacore import (
    QueueItem,
    QueueStatus,
    SqliteQueue,
    get_queue_item,
    query_queue_items,
)
from tests.test_queue_retry import legacy_database, queue_at


def _queue(tmp_path):
    return queue_at(
        tmp_path, max_retries=1, retry_delay=0, lease_timeout=30
    )


def _exhausted(tmp_path, mode):
    """Probe P6 shape: max_retries=1, item ends FAILED with retry_count 2 (or 1 by force_fail)."""
    queue = _queue(tmp_path)
    item = QueueItem(
        reference="job", payload={"k": 1}, transaction_id="tx-bound"
    )
    queue.add(item)
    if mode == "force_fail":
        claimed = queue.next_item("worker-a")
        queue.force_fail(item.id, reason="operator stop")
    elif mode == "stale_reclaim":
        queue.next_item("worker-a")
        queue._clock.now += timedelta(seconds=31)
        claimed = queue.next_item("worker-b")
        assert claimed is not None and claimed.claimed_by == "worker-b"
        queue._clock.now += timedelta(seconds=31)
        assert queue.next_item("worker-c") is None
    else:  # fail
        for worker in ("worker-a", "worker-b"):
            claimed = queue.next_item(worker)
            assert claimed is not None
            queue.fail(
                item.id,
                retry=True,
                claimed_by=claimed.claimed_by,
                claim_token=claimed.claim_token,
            )
    stored = queue.get_item(item.id)
    assert stored.status is QueueStatus.FAILED
    return queue, stored


@pytest.mark.parametrize(
    "mode",
    ["fail", "stale_reclaim", "force_fail"],
    ids=["RQ-01-fail", "RQ-01-stale-reclaim", "RQ-01-force-fail"],
)
def test_requeue_resets_failed_item_fields(tmp_path, mode):
    queue, failed = _exhausted(tmp_path, mode)

    queue.requeue(failed.id, reason="upstream fixed")

    stored = queue.get_item(failed.id)
    assert stored.status is QueueStatus.PENDING
    assert stored.retry_count == 0
    assert stored.claimed_by == ""
    assert stored.claim_token == ""
    assert stored.claimed_at is None
    assert stored.available_at is None
    assert stored.transaction_id == "tx-bound"
    assert stored.reference == "job"
    assert stored.payload == {"k": 1}
    assert stored.fresh_attempt is True


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-02"])
def test_requeue_writes_admin_event_in_same_update(tmp_path, _rq_id):
    queue, failed = _exhausted(tmp_path, "fail")

    queue.requeue(failed.id, reason="  upstream fixed  ")

    events = queue.list_admin_events(failed.id)
    assert len(events) == 1
    event = events[0]
    assert event.action == "requeue"
    assert event.reason == "upstream fixed"
    assert event.previous_status is QueueStatus.FAILED
    assert event.new_status is QueueStatus.PENDING
    assert queue.get_item(failed.id).status is QueueStatus.PENDING


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-02-atomicity"])
def test_requeue_admin_event_failure_rolls_back_status_change(tmp_path, monkeypatch, _rq_id):
    queue, failed = _exhausted(tmp_path, "fail")

    def failing_insert(*args, **kwargs):
        raise RuntimeError("forced admin-event failure")

    monkeypatch.setattr(queue_module, "_record_admin_event", failing_insert)

    with pytest.raises(RuntimeError, match="forced admin-event failure"):
        queue.requeue(failed.id, reason="upstream fixed")

    stored = queue.get_item(failed.id)
    assert stored.status is QueueStatus.FAILED
    assert stored.retry_count == failed.retry_count
    assert [e for e in queue.list_admin_events(failed.id) if e.action == "requeue"] == []


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-04"])
def test_requeue_flag_visible_on_all_read_paths(tmp_path, _rq_id):
    path = tmp_path / "queue.db"
    legacy_database(path, 5)
    failed_id = f"{3:032x}"
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("DELETE FROM queue_items WHERE id != ?", (failed_id,))
    queue = SqliteQueue({"db_path": str(path), "retry_delay": 0})
    # The writable open migrated the v5 file to v6 before the requeue.
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 6
    assert queue.get_item(failed_id).status is QueueStatus.FAILED

    queue.requeue(failed_id, reason="upstream fixed")

    assert queue.get_item(failed_id).fresh_attempt is True
    assert get_queue_item(failed_id, str(path)).fresh_attempt is True
    page = query_queue_items(str(path))
    assert [record.fresh_attempt for record in page.records] == [True]
    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == failed_id
    assert claimed.fresh_attempt is True


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-11"])
def test_add_with_fresh_attempt_delivers_flag(tmp_path, _rq_id):
    queue = _queue(tmp_path)
    item = QueueItem(reference="job", payload={}, fresh_attempt=True)
    queue.add(item)

    assert queue.get_item(item.id).fresh_attempt is True
    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == item.id
    assert claimed.fresh_attempt is True


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-37"])
def test_v5_to_v6_migration_preserves_every_row(tmp_path, _rq_id):
    path = tmp_path / "queue.db"
    legacy_database(path, 5)
    item_columns = (
        "id, reference, payload, status, retry_count, created_at, claimed_by, "
        "claimed_at, transaction_id, claim_token, available_at"
    )

    def snapshot(conn):
        return {
            "items": conn.execute(
                f"SELECT {item_columns} FROM queue_items ORDER BY id"
            ).fetchall(),
            "attempts": conn.execute(
                "SELECT * FROM queue_attempts ORDER BY sequence"
            ).fetchall(),
            "admin": conn.execute(
                "SELECT * FROM queue_admin_events ORDER BY sequence"
            ).fetchall(),
            "poison": conn.execute(
                "SELECT * FROM queue_poison_events ORDER BY sequence"
            ).fetchall(),
        }

    with closing(sqlite3.connect(path)) as conn:
        before = snapshot(conn)

    SqliteQueue({"db_path": str(path)})

    with closing(sqlite3.connect(path)) as conn:
        assert snapshot(conn) == before
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 6
        assert conn.execute(
            "SELECT DISTINCT fresh_attempt FROM queue_items"
        ).fetchall() == [(0,)]
