"""Tests for SqliteQueue.has_due_item and next_due_at (WRK-09 to WRK-12)."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from rpacore._sqlite import QUEUE_SCHEMA_VERSION
from rpacore.queue import QueueItem, QueueStatus, SqliteQueue
from rpacore.testing import check_queue_provider
from tests.test_queue import _ManualClock

_NOW = datetime(2026, 7, 27, 12, 0, 0, tzinfo=timezone.utc)


def _make_queue(tmp_path, *, now: datetime = _NOW, **kwargs) -> tuple[SqliteQueue, _ManualClock]:
    config = {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0, **kwargs}
    queue = SqliteQueue(config)
    clock = _ManualClock(now)
    queue._clock = clock
    return queue, clock


def _add(queue: SqliteQueue, reference: str, *, available_at=None) -> QueueItem:
    item = QueueItem(
        reference=reference,
        payload={},
        created_at=_NOW,
        available_at=available_at,
    )
    queue.add(item)
    return item


def _claimed(queue: SqliteQueue, reference: str = "claimed") -> QueueItem:
    _add(queue, reference)
    claimed = queue.next_item("worker-a")
    assert claimed is not None
    return claimed


def _update(queue: SqliteQueue, sql: str, params) -> None:
    conn = sqlite3.connect(queue.db_path)
    try:
        conn.execute(sql, params)
        conn.commit()
    finally:
        conn.close()


def _rows(queue: SqliteQueue) -> list[tuple]:
    conn = sqlite3.connect(queue.db_path)
    try:
        return conn.execute(
            "SELECT status, retry_count, claimed_at, claim_token, available_at "
            "FROM queue_items ORDER BY id"
        ).fetchall()
    finally:
        conn.close()


@contextmanager
def _write_lock(queue: SqliteQueue):
    lock = sqlite3.connect(queue.db_path)
    try:
        lock.execute("BEGIN IMMEDIATE")
        yield lock
    finally:
        lock.rollback()
        lock.close()


# ---------------------------------------------------------------------------
# WRK-09: read-only probes under another connection's BEGIN IMMEDIATE
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-09"])
def test_WRK_09_probes_answer_for_due_item_while_begin_immediate_held(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    item = _add(queue, "due")
    before = _rows(queue)

    with _write_lock(queue):
        assert queue.has_due_item() is True
        assert queue.next_due_at() == _NOW

    assert _rows(queue) == before
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-09"])
def test_WRK_09_probes_answer_for_delayed_item_while_begin_immediate_held(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    future = _NOW + timedelta(hours=1)
    item = _add(queue, "delayed", available_at=future)
    before = _rows(queue)

    with _write_lock(queue):
        assert queue.has_due_item() is False
        assert queue.next_due_at() == future

    assert _rows(queue) == before
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING
    assert stored.available_at == future


# ---------------------------------------------------------------------------
# WRK-10: has_due_item mirrors next_item's delivery conditions
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_pending_with_no_available_at_is_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    _add(queue, "due-null")
    assert queue.has_due_item() is True


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_pending_with_past_available_at_is_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    _add(queue, "due-past", available_at=_NOW - timedelta(seconds=1))
    assert queue.has_due_item() is True


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_pending_with_future_available_at_is_not_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    _add(queue, "future", available_at=_NOW + timedelta(seconds=1))
    assert queue.has_due_item() is False


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_stale_in_progress_with_zero_retry_delay_is_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    claimed = _claimed(queue)
    # Exactly lease_timeout seconds elapsed: next_item's rule is "greater
    # than", so not yet stale. One second more and it is delivered at once
    # because retry_delay is 0.
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(seconds=30)).isoformat(), claimed.id),
    )
    assert queue.has_due_item() is False
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(seconds=31)).isoformat(), claimed.id),
    )
    assert queue.has_due_item() is True


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_stale_in_progress_with_positive_retry_delay_is_not_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30, retry_delay=5)
    claimed = _claimed(queue)
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(seconds=100)).isoformat(), claimed.id),
    )
    # With a positive retry delay next_item reclaims the stale item to a
    # delayed pending row instead of delivering it in the same call.
    assert queue.has_due_item() is False
    queue.retry_delay = 0
    assert queue.has_due_item() is True


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_stale_in_progress_with_budget_spent_is_not_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30, max_retries=2)
    claimed = _claimed(queue)
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ?, retry_count = 1 WHERE id = ?",
        ((_NOW - timedelta(seconds=100)).isoformat(), claimed.id),
    )
    assert queue.has_due_item() is True
    _update(queue, "UPDATE queue_items SET retry_count = 2 WHERE id = ?", (claimed.id,))
    assert queue.has_due_item() is False


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_fresh_in_progress_is_not_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    _claimed(queue)
    assert queue.has_due_item() is False


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_due_pending_with_corrupt_payload_is_still_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    item = _add(queue, "corrupt-payload")
    _update(queue, "UPDATE queue_items SET payload = ? WHERE id = ?", ("not json {", item.id))
    # The probe does not load payloads; next_item would quarantine this row,
    # which still counts as delivering work now.
    assert queue.has_due_item() is True
    assert queue.next_due_at() == _NOW


# ---------------------------------------------------------------------------
# WRK-11: next_due_at earliest candidate
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_no_items_returns_none(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    assert queue.next_due_at() is None


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_due_item_returns_queue_clock_now(_wrk_id, tmp_path) -> None:
    now = datetime(2026, 7, 27, 12, 0, 0, 123456, tzinfo=timezone.utc)
    queue, clock = _make_queue(tmp_path, now=now)
    _add(queue, "due")
    result = queue.next_due_at()
    assert result == now
    assert result is not None and result.tzinfo == timezone.utc


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_delayed_pending_returns_its_available_at(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    future = _NOW + timedelta(hours=2, microseconds=123456)
    _add(queue, "delayed", available_at=future)
    result = queue.next_due_at()
    assert result == future
    assert result is not None and result.tzinfo == timezone.utc


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_claimed_item_returns_reclaim_moment_before_it(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=60)
    _claimed(queue)  # claimed_at == _NOW
    clock.now = _NOW + timedelta(seconds=10)
    result = queue.next_due_at()
    assert result == _NOW + timedelta(seconds=61)
    assert result is not None and result.tzinfo == timezone.utc


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_reclaim_moment_floors_claimed_at_to_whole_seconds(_wrk_id, tmp_path) -> None:
    claimed_at = datetime(2026, 7, 27, 12, 0, 0, 987654, tzinfo=timezone.utc)
    queue, clock = _make_queue(tmp_path, now=claimed_at, lease_timeout=30)
    _claimed(queue)
    clock.now = claimed_at + timedelta(seconds=5)
    # strftime('%s', claimed_at) drops the microseconds, so reclaim is at
    # floor(claimed_at) + lease_timeout + 1.
    assert queue.next_due_at() == datetime(2026, 7, 27, 12, 0, 31, tzinfo=timezone.utc)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_claimed_at_without_microseconds(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    claimed = _claimed(queue)
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ("2026-07-27T12:00:00+00:00", claimed.id),
    )
    clock.now = _NOW + timedelta(seconds=10)
    assert queue.next_due_at() == _NOW + timedelta(seconds=31)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_renew_lease_moves_reclaim_moment(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    claimed = _claimed(queue)  # claimed_at == _NOW
    assert queue.next_due_at() == _NOW + timedelta(seconds=31)

    clock.now = _NOW + timedelta(seconds=10)
    queue.renew_lease(
        claimed.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )
    assert queue.next_due_at() == _NOW + timedelta(seconds=41)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_unreadable_claimed_at_is_ignored(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    claimed = _claimed(queue)
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ("not-a-date", claimed.id),
    )
    assert queue.next_due_at() is None

    future = _NOW + timedelta(hours=1)
    _add(queue, "delayed", available_at=future)
    assert queue.next_due_at() == future


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_null_claimed_at_is_not_a_candidate(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    claimed = _claimed(queue)
    _update(queue, "UPDATE queue_items SET claimed_at = NULL WHERE id = ?", (claimed.id,))
    assert queue.next_due_at() is None


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_corrupt_pending_available_at_raises_naming_queue_available_at(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    item = _add(queue, "corrupt-available", available_at=_NOW + timedelta(hours=1))
    # Non-canonical: no microseconds, so it is not its own canonical UTC text.
    _update(
        queue,
        "UPDATE queue_items SET available_at = ? WHERE id = ?",
        ("2026-08-01T12:00:00+00:00", item.id),
    )
    with pytest.raises(ValueError) as exc_info:
        queue.next_due_at()
    assert "queue.available_at" in str(exc_info.value)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_earliest_of_delayed_pending_and_reclaim_wins(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    _claimed(queue)  # reclaim moment _NOW + 31s
    _add(queue, "delayed-late", available_at=_NOW + timedelta(hours=1))
    assert queue.next_due_at() == _NOW + timedelta(seconds=31)

    _add(queue, "delayed-early", available_at=_NOW + timedelta(seconds=10))
    assert queue.next_due_at() == _NOW + timedelta(seconds=10)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_claimed_candidate_ignores_positive_retry_delay(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30, retry_delay=5)
    claimed = _claimed(queue)  # claimed_at == _NOW
    clock.now = _NOW + timedelta(seconds=10)

    # Fresh claim: the reclaim moment is the wake time even though
    # has_due_item is False (next_item would only reclaim it to a delayed
    # pending row, not deliver it now).
    assert queue.has_due_item() is False
    assert queue.next_due_at() == _NOW + timedelta(seconds=31)

    # Stale claim: the reclaim moment is in the past; the design returns it
    # as-is (the worker then claims immediately and next_item reclaims).
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(seconds=100)).isoformat(), claimed.id),
    )
    assert queue.has_due_item() is False
    assert queue.next_due_at() == _NOW - timedelta(seconds=69)
    stored = queue.get_item(claimed.id)
    assert stored is not None and stored.status is QueueStatus.IN_PROGRESS
    assert stored.retry_count == 0


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_claimed_candidate_ignores_spent_retry_budget(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30, max_retries=2)
    claimed = _claimed(queue)
    _update(queue, "UPDATE queue_items SET retry_count = 2 WHERE id = ?", (claimed.id,))

    # Budget spent: has_due_item is False either way, but the reclaim
    # moment still wakes a future worker to fail the exhausted item.
    assert queue.has_due_item() is False
    assert queue.next_due_at() == _NOW + timedelta(seconds=31)
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(seconds=100)).isoformat(), claimed.id),
    )
    assert queue.has_due_item() is False
    assert queue.next_due_at() == _NOW - timedelta(seconds=69)
    stored = queue.get_item(claimed.id)
    assert stored is not None and stored.status is QueueStatus.IN_PROGRESS
    assert stored.retry_count == 2


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_stale_branch_returns_exact_now_and_leaves_row(_wrk_id, tmp_path) -> None:
    now = datetime(2026, 7, 27, 12, 0, 0, 123456, tzinfo=timezone.utc)
    queue, clock = _make_queue(tmp_path, now=now, lease_timeout=30)
    claimed = _claimed(queue)
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ((now - timedelta(seconds=100)).isoformat(), claimed.id),
    )

    # retry_delay is 0 and budget remains, so the stale item is due now:
    # next_due_at returns the clock's now (with microseconds), not the
    # whole-second reclaim moment in the past.
    assert queue.next_due_at() == now
    stored = queue.get_item(claimed.id)
    assert stored is not None and stored.status is QueueStatus.IN_PROGRESS
    assert stored.retry_count == 0


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_due_row_short_circuits_corrupt_available_at(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    corrupt = _add(queue, "corrupt", available_at=_NOW + timedelta(hours=1))
    _update(
        queue,
        "UPDATE queue_items SET available_at = ? WHERE id = ?",
        ("2026-08-01T12:00:00+00:00", corrupt.id),
    )
    # has_due_item compares raw text and never parses: future-sorting
    # corrupt text is simply not due, past-sorting corrupt text is due.
    assert queue.has_due_item() is False

    _add(queue, "due")
    assert queue.has_due_item() is True
    # A due row exists, so next_due_at answers now before parsing the
    # corrupt pending available_at (design step order).
    assert queue.next_due_at() == _NOW


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_corrupt_available_at_raises_despite_claimed_candidate(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    _claimed(queue)  # reclaim candidate _NOW + 31s, nothing due
    corrupt = _add(queue, "corrupt", available_at=_NOW + timedelta(hours=1))
    _update(
        queue,
        "UPDATE queue_items SET available_at = ? WHERE id = ?",
        ("2026-08-01T12:00:00+00:00", corrupt.id),
    )

    with pytest.raises(ValueError, match="queue\\.available_at"):
        queue.next_due_at()


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_pending_available_exactly_now_is_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    _add(queue, "due-exact", available_at=_NOW)
    _add(queue, "delayed", available_at=_NOW + timedelta(hours=1))

    assert queue.has_due_item() is True
    assert queue.next_due_at() == _NOW


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_unreadable_claimed_at_does_not_shadow_readable_one(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    first = _claimed(queue, "claimed-first")
    second = _claimed(queue, "claimed-second")
    _update(queue, "UPDATE queue_items SET claimed_at = ? WHERE id = ?", ("not-a-date", first.id))

    assert queue.next_due_at() == _NOW + timedelta(seconds=31)
    assert second.id != first.id


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_earliest_of_two_claimed_reclaim_moments_wins(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    _claimed(queue, "claimed-later")
    later = _claimed(queue, "claimed-earlier")
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(seconds=10)).isoformat(), later.id),
    )

    assert queue.next_due_at() == _NOW + timedelta(seconds=21)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-11"])
def test_WRK_11_exact_lease_boundary_returns_next_second(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    claimed = _claimed(queue)
    _update(
        queue,
        "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(seconds=30)).isoformat(), claimed.id),
    )

    # Whole-second rule is strictly greater-than: at exactly lease_timeout
    # elapsed the item is not yet reclaimable; it becomes so one second
    # later.
    assert queue.has_due_item() is False
    assert queue.next_due_at() == _NOW + timedelta(seconds=1)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-10"])
def test_WRK_10_terminal_status_rows_are_never_due(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path, lease_timeout=30)
    done = _claimed(queue, "done")
    failed = _claimed(queue, "failed")
    _update(
        queue,
        "UPDATE queue_items SET status = 'successful', claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(hours=1)).isoformat(), done.id),
    )
    _update(
        queue,
        "UPDATE queue_items SET status = 'failed', claimed_at = ? WHERE id = ?",
        ((_NOW - timedelta(hours=1)).isoformat(), failed.id),
    )

    assert queue.has_due_item() is False
    assert queue.next_due_at() is None


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-09"])
def test_WRK_09_probes_refuse_future_schema_without_modifying_file(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    _add(queue, "due")
    _update(
        queue,
        "UPDATE rpacore_schema_versions SET version = ? WHERE component = 'queue'",
        (QUEUE_SCHEMA_VERSION + 1,),
    )
    db_path = Path(queue.db_path)
    before = db_path.read_bytes()

    with pytest.raises(RuntimeError, match="schema version"):
        queue.has_due_item()
    with pytest.raises(RuntimeError, match="schema version"):
        queue.next_due_at()
    assert db_path.read_bytes() == before


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-09"])
def test_WRK_09_probes_refuse_wal_database(_wrk_id, tmp_path) -> None:
    queue, clock = _make_queue(tmp_path)
    _add(queue, "due")
    conn = sqlite3.connect(queue.db_path)
    try:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(RuntimeError, match="WAL"):
        queue.has_due_item()
    with pytest.raises(RuntimeError, match="WAL"):
        queue.next_due_at()


# ---------------------------------------------------------------------------
# WRK-12: SqliteQueue passes the conformance kit, probes included
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-12"])
def test_WRK_12_sqlite_queue_passes_kit_and_probe_cases_run(_wrk_id, tmp_path) -> None:
    class _CountingQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.has_due_item_calls = 0
            self.next_due_at_calls = 0

        def has_due_item(self):
            self.has_due_item_calls += 1
            return super().has_due_item()

        def next_due_at(self):
            self.next_due_at_calls += 1
            return super().next_due_at()

    instances: list[_CountingQueue] = []

    def factory() -> _CountingQueue:
        queue = _CountingQueue(
            {
                "db_path": str(tmp_path / f"kit-{len(instances)}.db"),
                "retry_delay": 0,
            }
        )
        instances.append(queue)
        return queue

    assert check_queue_provider(factory, local_checkpoints=False) is None

    # One instance for the methods check plus one per case that runs:
    # 33 cases in total, minus the 3 repeat-settle cases skipped when
    # local_checkpoints=False. If the due-probe or due-time cases were
    # skipped instead of run, this count and the probe counts below
    # would both fall short.
    assert len(instances) == 1 + 30
    assert instances[0].has_due_item_calls == 0
    assert instances[0].next_due_at_calls == 0
    assert sum(queue.has_due_item_calls for queue in instances) == 5
    assert sum(queue.next_due_at_calls for queue in instances) == 5
    # The due-time cases trail the due-probe cases.
    assert [queue.has_due_item_calls for queue in instances[-10:-5]] == [1] * 5
    assert [queue.next_due_at_calls for queue in instances[-5:]] == [1] * 5
