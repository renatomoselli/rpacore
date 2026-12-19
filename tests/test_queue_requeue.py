"""Audited requeue of failed queue items (schema v6 fresh_attempt flag)."""

import sqlite3
import threading
from contextlib import closing
from datetime import timedelta

import pytest

import rpacore.queue as queue_module
from rpacore import (
    QueueAttemptOutcome,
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


def _exhausted(tmp_path, mode, *, transaction_id="tx-bound", fresh_attempt=False):
    """Probe P6 shape: max_retries=1, item ends FAILED with retry_count 2 (or 1 by force_fail)."""
    queue = _queue(tmp_path)
    item = QueueItem(
        reference="job",
        payload={"k": 1},
        transaction_id=transaction_id,
        fresh_attempt=fresh_attempt,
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
    # The writable open migrated the v5 file to v7 before the requeue.
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 8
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


def _poison_payload(db_path, item_id, payload):
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(
            "UPDATE queue_items SET payload = ? WHERE id = ?", (payload, item_id)
        )


def _raw_item_row(db_path, item_id):
    with closing(sqlite3.connect(db_path)) as conn:
        return conn.execute(
            "SELECT * FROM queue_items WHERE id = ?", (item_id,)
        ).fetchone()


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-03"])
def test_requeue_without_reset_keeps_retry_count(tmp_path, _rq_id):
    queue, failed = _exhausted(tmp_path, "fail")

    queue.requeue(failed.id, reason="upstream fixed", reset_retries=False)

    stored = queue.get_item(failed.id)
    assert stored.status is QueueStatus.PENDING
    assert stored.retry_count == failed.retry_count
    assert stored.claimed_by == ""
    assert stored.claim_token == ""
    assert stored.claimed_at is None
    assert stored.available_at is None
    assert stored.transaction_id == "tx-bound"
    assert stored.fresh_attempt is True


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-05"])
def test_requeue_unbound_item_leaves_flag_false(tmp_path, _rq_id):
    queue, failed = _exhausted(
        tmp_path, "fail", transaction_id="", fresh_attempt=True
    )
    assert failed.status is QueueStatus.FAILED
    assert failed.transaction_id == ""
    assert failed.fresh_attempt is True

    queue.requeue(failed.id, reason="upstream fixed")

    stored = queue.get_item(failed.id)
    assert stored.status is QueueStatus.PENDING
    assert stored.transaction_id == ""
    assert stored.fresh_attempt is False


@pytest.mark.parametrize(
    "status",
    [QueueStatus.PENDING, QueueStatus.IN_PROGRESS, QueueStatus.SUCCESSFUL],
    ids=["RQ-06-pending", "RQ-06-in-progress", "RQ-06-successful"],
)
def test_requeue_refuses_non_failed_status(tmp_path, status):
    queue = _queue(tmp_path)
    item = QueueItem(
        reference="job", payload={"k": 1}, transaction_id="tx-bound"
    )
    queue.add(item)
    if status is not QueueStatus.PENDING:
        claimed = queue.next_item("worker")
        assert claimed is not None
        if status is QueueStatus.SUCCESSFUL:
            queue.complete(
                item.id,
                claimed_by=claimed.claimed_by,
                claim_token=claimed.claim_token,
            )
    before = queue.get_item(item.id)
    assert before.status is status
    before_events = queue.list_admin_events(item.id)

    with pytest.raises(ValueError) as excinfo:
        queue.requeue(item.id, reason="upstream fixed")

    assert "is not failed" in str(excinfo.value)
    assert queue.get_item(item.id) == before
    assert queue.list_admin_events(item.id) == before_events


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-06-status-before-payload"])
def test_requeue_checks_status_before_payload(tmp_path, _rq_id):
    queue = _queue(tmp_path)
    item = QueueItem(
        reference="job", payload={"k": 1}, transaction_id="tx-bound"
    )
    queue.add(item)
    secret = "poison-secret-not-json"
    _poison_payload(queue.db_path, item.id, secret)
    before_row = _raw_item_row(queue.db_path, item.id)
    before_events = queue.list_admin_events(item.id)

    with pytest.raises(ValueError) as excinfo:
        queue.requeue(item.id, reason="upstream fixed")

    message = str(excinfo.value)
    assert "is not failed" in message
    assert "payload is poisoned" not in message
    assert secret not in message
    assert _raw_item_row(queue.db_path, item.id) == before_row
    assert queue.list_admin_events(item.id) == before_events


@pytest.mark.parametrize(
    "payload,secret",
    [
        ("poison-secret-not-json", "poison-secret-not-json"),
        ('["poison-secret-array"]', "poison-secret-array"),
    ],
    ids=["RQ-07", "RQ-07-non-object-json"],
)
def test_requeue_refuses_poisoned_failed_payload(tmp_path, payload, secret):
    queue, failed = _exhausted(tmp_path, "fail")
    _poison_payload(queue.db_path, failed.id, payload)
    before_row = _raw_item_row(queue.db_path, failed.id)
    before_events = queue.list_admin_events(failed.id)

    with pytest.raises(ValueError) as excinfo:
        queue.requeue(failed.id, reason="upstream fixed")

    message = str(excinfo.value)
    assert "payload is poisoned" in message
    assert secret not in message
    assert _raw_item_row(queue.db_path, failed.id) == before_row
    assert queue.list_admin_events(failed.id) == before_events


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-08"])
def test_requeue_unknown_id_raises_key_error_without_event(tmp_path, _rq_id):
    queue, failed = _exhausted(tmp_path, "fail")

    with pytest.raises(KeyError):
        queue.requeue("missing-id", reason="upstream fixed")

    assert queue.list_admin_events() == []
    assert queue.get_item(failed.id) == failed


@pytest.mark.parametrize(
    "reason",
    [
        pytest.param("", id="RQ-09-empty"),
        pytest.param("   ", id="RQ-09-whitespace"),
        pytest.param(None, id="RQ-09-none"),
        pytest.param(123, id="RQ-09-int"),
    ],
)
def test_requeue_rejects_invalid_reason_before_opening_database(tmp_path, reason):
    queue = _queue(tmp_path)
    path = tmp_path / "queue.db"
    path.unlink()

    with pytest.raises(ValueError, match="queue.admin.reason"):
        queue.requeue("any-id", reason=reason)

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-10"])
def test_concurrent_requeue_exactly_one_succeeds(tmp_path, _rq_id):
    queue, failed = _exhausted(tmp_path, "fail")
    barrier = threading.Barrier(2)
    outcomes = []

    def attempt():
        contender = SqliteQueue({"db_path": queue.db_path, "retry_delay": 0})
        try:
            barrier.wait(timeout=10)
            contender.requeue(failed.id, reason="upstream fixed")
            outcomes.append("ok")
        except ValueError as exc:
            outcomes.append(str(exc))
        except Exception as exc:  # surfaced by the assertions below
            outcomes.append(f"unexpected {type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=attempt) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
        assert not thread.is_alive()

    assert outcomes.count("ok") == 1
    refusals = [outcome for outcome in outcomes if outcome != "ok"]
    assert len(refusals) == 1 and "is not failed" in refusals[0]
    events = [
        event
        for event in queue.list_admin_events(failed.id)
        if event.action == "requeue"
    ]
    assert len(events) == 1
    assert queue.get_item(failed.id).status is QueueStatus.PENDING


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-23"])
def test_force_fail_retry_past_budget_raises_and_writes_nothing(tmp_path, _rq_id):
    queue, failed = _exhausted(tmp_path, "fail")
    before = queue.get_item(failed.id)

    with pytest.raises(ValueError) as excinfo:
        queue.force_fail(failed.id, reason="try again", retry=True)

    assert "requeue" in str(excinfo.value)
    # The message reports the stored count, not the refused increment.
    assert "retry_count 2, max_retries 1" in str(excinfo.value)
    stored = queue.get_item(failed.id)
    assert stored == before
    assert stored.status is QueueStatus.FAILED
    assert stored.retry_count == 2
    assert queue.list_admin_events(failed.id) == []


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-23-zero-budget"])
def test_force_fail_retry_with_zero_budget_raises_and_writes_nothing(
    tmp_path, _rq_id
):
    queue = queue_at(tmp_path, max_retries=0, retry_delay=0, lease_timeout=30)
    item = QueueItem(reference="job", payload={}, transaction_id="tx-bound")
    queue.add(item)
    claimed = queue.next_item("worker")
    assert claimed is not None
    queue.fail(
        item.id,
        retry=False,
        claimed_by=claimed.claimed_by,
        claim_token=claimed.claim_token,
    )
    before = queue.get_item(item.id)
    assert before.status is QueueStatus.FAILED

    with pytest.raises(ValueError) as excinfo:
        queue.force_fail(item.id, reason="try again", retry=True)

    assert "requeue" in str(excinfo.value)
    assert queue.get_item(item.id) == before
    assert queue.list_admin_events(item.id) == []


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-23-boundary"])
def test_force_fail_retry_at_budget_boundary_requeues(tmp_path, _rq_id):
    queue = queue_at(tmp_path, max_retries=2, retry_delay=5, lease_timeout=30)
    item = QueueItem(reference="job", payload={}, transaction_id="tx-bound")
    queue.add(item)
    claimed = queue.next_item("worker-a")
    assert claimed is not None
    queue.fail(
        item.id,
        retry=True,
        claimed_by=claimed.claimed_by,
        claim_token=claimed.claim_token,
    )
    queue._clock.now += timedelta(seconds=6)
    claimed = queue.next_item("worker-b")
    assert claimed is not None and claimed.retry_count == 1

    queue.force_fail(item.id, reason="try again", retry=True)

    stored = queue.get_item(item.id)
    assert stored.status is QueueStatus.PENDING
    assert stored.retry_count == 2
    assert stored.available_at is not None
    attempts = queue.list_attempts(item.id)
    assert attempts[-1].outcome is QueueAttemptOutcome.ADMIN_OVERRIDE
    events = queue.list_admin_events(item.id)
    assert len(events) == 1
    assert events[0].action == "force_fail"
    assert events[0].previous_status is QueueStatus.IN_PROGRESS
    assert events[0].new_status is QueueStatus.PENDING


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-23-claimed"])
def test_force_fail_retry_past_budget_preserves_live_claim(tmp_path, _rq_id):
    queue = queue_at(tmp_path, max_retries=1, retry_delay=0, lease_timeout=30)
    item = QueueItem(reference="job", payload={}, transaction_id="tx-bound")
    queue.add(item)
    claimed = queue.next_item("worker-a")
    assert claimed is not None
    queue.fail(
        item.id,
        retry=True,
        claimed_by=claimed.claimed_by,
        claim_token=claimed.claim_token,
    )
    claimed = queue.next_item("worker-b")
    assert claimed is not None and claimed.status is QueueStatus.IN_PROGRESS
    before = queue.get_item(item.id)
    attempts_before = queue.list_attempts(item.id)
    assert attempts_before[-1].outcome is None

    with pytest.raises(ValueError, match="requeue"):
        queue.force_fail(item.id, reason="try again", retry=True)

    assert queue.get_item(item.id) == before
    attempts = queue.list_attempts(item.id)
    assert len(attempts) == len(attempts_before)
    assert attempts[-1].outcome is None
    assert queue.list_admin_events(item.id) == []


@pytest.mark.parametrize("version", [4, 5], ids=["RQ-37-v4", "RQ-37-v5"])
def test_v4_v5_to_v7_preserves_every_row(tmp_path, version):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    if version == 5:
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute(
                "UPDATE queue_items SET available_at = ? "
                "WHERE id = (SELECT MIN(id) FROM queue_items)",
                ("2026-10-28T13:00:00+00:00",),
            )

    def snapshot(conn, item_columns):
        columns = ", ".join(f'"{column}"' for column in item_columns)
        return {
            "items": conn.execute(
                f"SELECT {columns} FROM queue_items ORDER BY id"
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
        item_columns = [
            row[1] for row in conn.execute("PRAGMA table_info(queue_items)")
        ]
        before = snapshot(conn, item_columns)
    assert len(before["items"]) == 4
    assert before["attempts"] and before["admin"] and before["poison"]

    SqliteQueue({"db_path": str(path)})

    with closing(sqlite3.connect(path)) as conn:
        assert snapshot(conn, item_columns) == before
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 8
        assert conn.execute(
            "SELECT DISTINCT fresh_attempt FROM queue_items"
        ).fetchall() == [(0,)]
        if version == 4:
            assert conn.execute(
                "SELECT DISTINCT available_at FROM queue_items"
            ).fetchall() == [(None,)]


@pytest.mark.parametrize(
    "version", [1, 2, 3], ids=["RQ-37-v1", "RQ-37-v2", "RQ-37-v3"]
)
def test_v1_to_v3_legacy_files_reach_v7(tmp_path, version):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    with closing(sqlite3.connect(path)) as conn:
        ids_before = [
            row[0] for row in conn.execute("SELECT id FROM queue_items ORDER BY id")
        ]

    SqliteQueue({"db_path": str(path)})

    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 8
        columns = {
            row[1] for row in conn.execute("PRAGMA table_info(queue_items)")
        }
        assert {
            "transaction_id",
            "claim_token",
            "available_at",
            "fresh_attempt",
        } <= columns
        assert conn.execute(
            "SELECT DISTINCT fresh_attempt FROM queue_items"
        ).fetchall() == [(0,)]
        assert [
            row[0] for row in conn.execute("SELECT id FROM queue_items ORDER BY id")
        ] == ids_before


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-38-v9"])
def test_queue_schema_v9_refused_before_any_mutation(tmp_path, _rq_id):
    path = tmp_path / "queue.db"
    legacy_database(path, 6)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = 9 WHERE component = 'queue'"
        )
    before = {
        p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()
    }

    with pytest.raises(RuntimeError, match="Unsupported queue schema version 9"):
        SqliteQueue({"db_path": str(path)})
    with pytest.raises(RuntimeError, match="Unsupported queue schema version 9"):
        get_queue_item(f"{0:032x}", str(path))
    with pytest.raises(RuntimeError, match="Unsupported queue schema version 9"):
        query_queue_items(str(path))

    assert {
        p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()
    } == before
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 9
