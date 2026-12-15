"""Tests for rpacore.run_queue_worker (WRK-01 to WRK-04, WRK-06, WRK-14, WRK-18, WRK-21, WRK-34)."""

from __future__ import annotations

import ast
import json
import logging
import os
import random
import re
import signal
import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
from datetime import datetime, timedelta, timezone, tzinfo
from pathlib import Path
from typing import Any, Callable

import pytest

import rpacore.runner as runner_module
from tests.fake_remote_queue import FakeRemoteQueue, NoProbeQueue
from tests.sink_helpers import assert_no_sink_wrapper

from rpacore import (
    BusinessException,
    QueueLeaseLostError,
    QueueRunSummary,
    QueueWorkerStopReason,
    QueueWorkerSummary,
    run_queue_loop,
    run_queue_worker,
)
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.queue import QueueAttemptOutcome, QueueItem, QueueStatus, SqliteQueue
from rpacore.step import Step
from rpacore.transaction import Transaction as _Transaction


class Transaction(_Transaction):
    """Test transaction with the suite's explicit automation identity."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("definition_identity", "tests.worker/v1")
        super().__init__(*args, **kwargs)


_CREDS = EnvCredentialProvider()


def _sqlite_queue(tmp_path, name: str = "queue.db") -> SqliteQueue:
    return SqliteQueue({"db_path": str(tmp_path / name), "retry_delay": 0})


def test_WRK_01_worker_processes_item_added_later_without_returning(tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    stop_event = threading.Event()
    ran: list[str] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            ran.append(ctx.transaction.reference)
            stop_event.set()

    item = QueueItem(reference="added-later", payload={})

    def add_later() -> None:
        time.sleep(0.1)
        queue.add(item)

    adder = threading.Thread(target=add_later)
    failsafe = threading.Timer(2, stop_event.set)
    adder.start()
    failsafe.start()
    try:
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            stop_event=stop_event,
            poll_interval=0.05,
        )
    finally:
        failsafe.cancel()
        adder.join(timeout=2)

    assert ran == ["added-later"]
    assert summary.processed == summary.completed == 1
    stored = queue.get_item(item.id)
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL


def test_WRK_14_stop_event_set_in_flight_finishes_item_and_claims_no_more(tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    first = QueueItem(reference="first", payload={})
    second = QueueItem(reference="second", payload={})
    queue.add(first)
    queue.add(second)
    stop_event = threading.Event()
    ran: list[str] = []

    class StopStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            ran.append(ctx.transaction.reference)
            stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=lambda queued: Transaction(
            reference=queued.reference, steps=[StopStep("step", 1)]
        ),
        config={},
        credentials=_CREDS,
        worker_id="worker",
        stop_event=stop_event,
        poll_interval=0.05,
    )

    assert len(ran) == 1
    assert summary.processed == summary.completed == 1
    assert summary.failed == 0
    by_reference = {first.reference: first, second.reference: second}
    processed_item = by_reference[ran[0]]
    pending_item = second if processed_item is first else first
    stored_processed = queue.get_item(processed_item.id)
    stored_pending = queue.get_item(pending_item.id)
    assert stored_processed is not None and stored_processed.status is QueueStatus.SUCCESSFUL
    assert stored_pending is not None and stored_pending.status is QueueStatus.PENDING


def test_WRK_18_worker_returns_worker_summary_with_stop_reason(tmp_path, caplog) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="only", payload={})
    queue.add(item)
    stop_event = threading.Event()
    finished: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.summary")

    class SuccessStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            pass

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[SuccessStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            logger=logger,
            after_item=after_item,
            stop_event=stop_event,
            on_finish=finished.append,
            poll_interval=0.05,
        )

    assert isinstance(summary, QueueWorkerSummary)
    assert isinstance(summary, QueueRunSummary)
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert summary.stop_reason == "stop_event"
    assert summary.scopes_entered == 0
    assert summary.processed == summary.completed == 1
    assert summary.failed == 0
    assert finished == [summary]
    assert finished[0] is summary
    completed_records = [
        record for record in caplog.records
        if record.__dict__.get("event") == "queue_run_completed"
    ]
    assert len(completed_records) == 1
    assert completed_records[0].__dict__.get("stop_reason") == "stop_event"
    assert completed_records[0].__dict__.get("scopes_entered") == 0


class _FakeQueue:
    """In-memory queue stub that drains a fixed list of items."""

    def __init__(self, items: list[QueueItem]) -> None:
        self._items = list(items)
        self._claim_sequence = 0
        self.completed: list[str] = []
        self.failed: list[str] = []

    def next_item(self, worker_id: str = "") -> QueueItem | None:
        if not self._items:
            return None
        item = self._items.pop(0)
        self._claim_sequence += 1
        item.claimed_by = worker_id
        item.claim_token = f"test-claim-{self._claim_sequence}"
        return item

    def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        self.completed.append(item_id)

    def bind_transaction(self, item_id: str, transaction_id: str, *, claimed_by: str, claim_token: str) -> None:
        pass

    def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        pass

    def fail(self, item_id: str, *, retry: bool = True, claimed_by: str, claim_token: str) -> QueueAttemptOutcome:
        self.failed.append(item_id)
        return QueueAttemptOutcome.RETRY_SCHEDULED if retry else QueueAttemptOutcome.FAILED


def test_WRK_21_run_queue_loop_still_stops_on_lease_loss_with_todays_message(caplog) -> None:
    first = QueueItem(id="first", reference="first", payload={})
    second = QueueItem(id="second", reference="second", payload={})

    class LeaseLostQueue(_FakeQueue):
        def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            raise QueueLeaseLostError("claim lost during complete")

    queue = LeaseLostQueue([first, second])

    class SuccessStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            pass

    logger = logging.getLogger("test.worker.lease-loss-loop")
    with caplog.at_level(logging.ERROR, logger=logger.name):
        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[SuccessStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            logger=logger,
        )

    assert summary == QueueRunSummary(processed=1, failed=1, lease_lost=1)
    assert queue.completed == []
    assert [item.id for item in queue._items] == [second.id]
    lost_records = [
        record for record in caplog.records
        if record.__dict__.get("event") == "queue_item_lease_lost"
    ]
    assert len(lost_records) == 1
    assert "stopping worker" in lost_records[0].getMessage()
    assert "continuing with the next claim" not in lost_records[0].getMessage()


def test_WRK_20_worker_continues_after_lease_loss(caplog) -> None:
    first = QueueItem(id="first", reference="first", payload={})
    second = QueueItem(id="second", reference="second", payload={})

    class FirstLeaseLostQueue(_FakeQueue):
        def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            if item_id == "first":
                raise QueueLeaseLostError("claim lost during complete")
            self.completed.append(item_id)

    queue = FirstLeaseLostQueue([first, second])
    stop_event = threading.Event()

    class SuccessStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            pass

    def after_item(queued, transaction, error) -> None:
        if queued.id == "second":
            stop_event.set()

    logger = logging.getLogger("test.worker.lease-loss-continues")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[SuccessStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            logger=logger,
            after_item=after_item,
            stop_event=stop_event,
            poll_interval=0.05,
        )

    assert summary.processed == 2
    assert summary.completed == 1
    assert summary.failed == 1
    assert summary.lease_lost == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert queue.completed == ["second"]
    assert queue.failed == []
    lost_records = [
        record for record in caplog.records
        if record.__dict__.get("event") == "queue_item_lease_lost"
    ]
    assert len(lost_records) == 1
    assert "continuing with the next claim" in lost_records[0].getMessage()
    assert "stopping worker" not in lost_records[0].getMessage()


# ---------------------------------------------------------------------------
# S5: fake-clock helpers for the WRK-02/03/04/06 idle-timing tests
# ---------------------------------------------------------------------------

_T0 = datetime(2026, 7, 27, 12, 0, 0, tzinfo=timezone.utc)


class _FakeClock:
    """Manual clock: ``sleep`` records, advances ``now`` and may stop the worker."""

    def __init__(self, now: datetime = _T0) -> None:
        self._start = now
        self.now = now
        self.sleeps: list[float] = []
        self.stop_event: threading.Event | None = None
        self.stop_after_sleeps: int | None = None
        self.on_sleep: Callable[["_FakeClock"], None] | None = None

    def now_utc(self) -> datetime:
        return self.now

    def monotonic(self) -> float:
        return (self.now - self._start).total_seconds()

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += timedelta(seconds=seconds)
        if self.on_sleep is not None:
            self.on_sleep(self)
        if (
            self.stop_event is not None
            and self.stop_after_sleeps is not None
            and len(self.sleeps) >= self.stop_after_sleeps
        ):
            self.stop_event.set()


class _CountingSqliteQueue(SqliteQueue):
    """SqliteQueue recording the fake-clock time of every claim attempt."""

    def __init__(self, config) -> None:
        super().__init__(config)
        self.next_item_calls: list[datetime] = []

    def next_item(self, worker_id: str = ""):
        self.next_item_calls.append(self._clock.now_utc())
        return super().next_item(worker_id)


class _NoopStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        pass


def _success_transaction(queued: QueueItem) -> Transaction:
    return Transaction(reference=queued.reference, steps=[_NoopStep("step", 1)])


def _fake_sqlite_queue(tmp_path, clock: _FakeClock) -> _CountingSqliteQueue:
    queue = _CountingSqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0}
    )
    queue._clock = clock
    return queue


def _expected_backoff_waits(
    worker_id: str, bases: list[float]
) -> list[float]:
    """Replay the documented draw order: one uniform(0.75, 1.0) per wait."""
    rng = random.Random(worker_id)
    return [base * rng.uniform(0.75, 1.0) for base in bases]


def test_WRK_02_worker_wakes_at_due_time_within_quarter_poll_interval(tmp_path) -> None:
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    due = _T0 + timedelta(seconds=5)
    item = QueueItem(
        reference="delayed", payload={}, created_at=_T0, available_at=due
    )
    queue.add(item)
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk02",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=2.0,
        max_poll_interval=30.0,
    )

    assert summary.completed == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL
    # Exactly one claim, and it happens at/after the due time but no later
    # than due + poll_interval/4 (poll_interval=2.0 here, so the bound is
    # 0.5s; plus float-to-microsecond rounding slack).
    assert len(queue.next_item_calls) == 1
    claim_time = queue.next_item_calls[0]
    assert claim_time >= due
    assert (claim_time - due).total_seconds() <= 0.5 + 1e-6
    # The fake clock only advances via idle sleeps, so the sleeps sum to the
    # claim time; the last (crossing) wait therefore ended within a quarter
    # of poll_interval after the due time.
    assert clock.sleeps
    assert abs(sum(clock.sleeps) - (claim_time - _T0).total_seconds()) < 1e-6


def test_WRK_02_naive_next_due_at_raises_type_error_naming_next_due_at() -> None:
    class NaiveDueQueue(FakeRemoteQueue):
        def next_due_at(self):
            return datetime(2026, 7, 27, 12, 0, 0)  # naive: no tzinfo

    with pytest.raises(TypeError, match="next_due_at"):
        run_queue_worker(
            queue=NaiveDueQueue(),
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk02-naive",
            poll_interval=1.0,
        )


def test_WRK_03_empty_polls_backoff_doubles_capped_at_max_poll_interval() -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 5
    queue = NoProbeQueue(FakeRemoteQueue(), clock=clock)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk03",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=4.0,
    )

    # Bases 1, 2, 4, 4, 4 (doubling capped at max_poll_interval), each wait
    # base * uniform(0.75, 1.0) from Random("wrk03") in draw order.
    assert clock.sleeps == _expected_backoff_waits(
        "wrk03", [1.0, 2.0, 4.0, 4.0, 4.0]
    )
    assert queue.call_count("next_item") == 5
    assert summary.processed == summary.completed == summary.failed == 0
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT


def test_WRK_03_backoff_restarts_at_poll_interval_after_a_claim() -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 4
    item = QueueItem(reference="arrives-third", payload={})

    class ArriveOnThirdClaim(NoProbeQueue):
        def __init__(self) -> None:
            super().__init__(FakeRemoteQueue(), clock=clock)
            self.claims = 0

        def next_item(self, worker_id: str = ""):
            self.claims += 1
            if self.claims == 3:
                self.add(item)
            return super().next_item(worker_id)

    queue = ArriveOnThirdClaim()
    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk03-restart",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # Two empty waits (bases 1, 2), the claim on poll 3 resets the base, so
    # the next empty waits restart at bases 1, 2 — not 4, 8.
    expected = _expected_backoff_waits("wrk03-restart", [1.0, 2.0, 1.0, 2.0])
    assert clock.sleeps == expected
    assert clock.sleeps[2] == expected[2]
    assert queue.claims == 5
    assert summary.processed == summary.completed == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT


def test_WRK_04_no_next_item_while_due_at_in_far_future(tmp_path) -> None:
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    due = _T0 + timedelta(hours=1)
    queue.add(
        QueueItem(
            reference="far-delayed", payload={}, created_at=_T0, available_at=due
        )
    )
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 4

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk04-far",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    assert queue.next_item_calls == []
    assert len(clock.sleeps) == 4
    assert clock.now < due
    assert summary.processed == 0
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    # Exact seeded replay: each future-due poll draws backoff first, then
    # wake jitter, and sleeps the min of the two waits.
    replay_rng = random.Random("wrk04-far")
    base = 1.0
    replay_now = _T0
    expected_sleeps = []
    for _ in range(4):
        backoff_wait = base * replay_rng.uniform(0.75, 1.0)
        base = min(base * 2, 30.0)
        wake_wait = (due - replay_now).total_seconds() + replay_rng.uniform(0.0, 0.25)
        expected_sleeps.append(min(backoff_wait, wake_wait))
        replay_now += timedelta(seconds=expected_sleeps[-1])
    assert clock.sleeps == expected_sleeps


def test_WRK_04_first_next_item_only_after_clock_reaches_due(tmp_path) -> None:
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    due = _T0 + timedelta(seconds=2)
    item = QueueItem(
        reference="near-delayed", payload={}, created_at=_T0, available_at=due
    )
    queue.add(item)
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk04-near",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    assert summary.completed == 1
    assert queue.next_item_calls
    assert all(at >= due for at in queue.next_item_calls)
    assert (queue.next_item_calls[0] - due).total_seconds() <= 0.25 + 1e-6


def test_WRK_06_provider_without_probes_claims_every_poll_with_backoff() -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    item = QueueItem(reference="appears-later", payload={})

    def add_after_second_sleep(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 2:
            inner.add(item)

    clock.on_sleep = add_after_second_sleep
    queue = NoProbeQueue(inner, clock=clock)
    assert not callable(getattr(queue, "next_due_at", None))
    assert not callable(getattr(queue, "has_due_item", None))

    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk06",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # Claims on every poll: two empty, then the item that appeared during
    # the second idle wait is claimed on the third poll.
    assert inner.call_count("next_item") == 3
    assert clock.sleeps == _expected_backoff_waits("wrk06", [1.0, 2.0])
    assert summary.processed == summary.completed == 1
    stored = inner.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL


class _FixedDueQueue(FakeRemoteQueue):
    """Fake provider whose ``next_due_at`` always returns one fixed value."""

    def __init__(self, due_value) -> None:
        super().__init__()
        self._due_value = due_value
        self.probe_calls = 0

    def next_due_at(self):
        self.probe_calls += 1
        return self._due_value


def test_WRK_04_next_due_at_none_never_claims_and_backs_off() -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 3
    queue = _FixedDueQueue(None)
    queue._clock = clock

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk04-none",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    assert queue.probe_calls == 3
    assert queue.call_count("next_item") == 0
    assert clock.sleeps == _expected_backoff_waits("wrk04-none", [1.0, 2.0, 4.0])
    assert summary.processed == 0
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT


class _OffsetlessTzInfo(tzinfo):
    def utcoffset(self, dt):
        return None

    def dst(self, dt):
        return None

    def tzname(self, dt):
        return None


@pytest.mark.parametrize(
    "due_value",
    [
        pytest.param("not-a-datetime", id="nondatetime"),
        pytest.param(
            datetime(2100, 1, 1, tzinfo=_OffsetlessTzInfo()), id="offsetless"
        ),
    ],
)
def test_WRK_02_invalid_next_due_at_raises_and_finishes_once(due_value) -> None:
    queue = _FixedDueQueue(due_value)
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(TypeError, match="next_due_at"):
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk02-invalid",
            on_finish=finishes.append,
            poll_interval=1.0,
        )

    assert len(finishes) == 1
    assert finishes[0].stop_reason is None
    assert queue.call_count("next_item") == 0


def test_WRK_04_past_due_at_claims_immediately_without_jitter_draw() -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 1
    queue = _FixedDueQueue(datetime(2026, 1, 1, tzinfo=timezone.utc))
    queue._clock = clock
    queue.add(QueueItem(reference="already-due", payload={}))
    claim_nows: list[datetime] = []

    def after_item(queued, transaction, error) -> None:
        claim_nows.append(clock.now)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk04-past",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # No idle sleep preceded the claim, and the first empty wait after it
    # is the virgin backoff draw: no wake jitter was ever consumed.
    assert claim_nows == [_T0]
    assert clock.sleeps == _expected_backoff_waits("wrk04-past", [1.0])
    assert summary.processed == summary.completed == 1


class _ArrivesOnClaimQueue(NoProbeQueue):
    def __init__(self, inner, *, clock, item, claim_number: int = 3) -> None:
        super().__init__(inner, clock=clock)
        self._item = item
        self._claim_number = claim_number
        self.claims = 0

    def next_item(self, worker_id: str = ""):
        self.claims += 1
        if self.claims == self._claim_number:
            self.add(self._item)
        return super().next_item(worker_id)


class _BusinessFailStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise BusinessException("bad data", action=self.name)


def test_WRK_03_backoff_resets_on_claim_receipt_for_failed_item() -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 4
    item = QueueItem(reference="fails", payload={})
    queue = _ArrivesOnClaimQueue(FakeRemoteQueue(), clock=clock, item=item)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=lambda queued: Transaction(
            reference=queued.reference, steps=[_BusinessFailStep("step", 1)]
        ),
        config={},
        credentials=_CREDS,
        worker_id="wrk03-reset-fail",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # Two empty waits (bases 1, 2), the failed claim still resets the base,
    # so the following empty waits restart at bases 1, 2.
    assert clock.sleeps == _expected_backoff_waits(
        "wrk03-reset-fail", [1.0, 2.0, 1.0, 2.0]
    )
    assert summary.processed == 1
    assert summary.failed == summary.terminal_failed == 1


def test_WRK_03_backoff_resets_on_claim_receipt_for_lease_lost_item() -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 4
    inner = FakeRemoteQueue()
    inner.fail_next("complete", QueueLeaseLostError("lost during complete"))
    item = QueueItem(reference="lease-lost", payload={})
    queue = _ArrivesOnClaimQueue(inner, clock=clock, item=item)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk03-reset-lost",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    assert clock.sleeps == _expected_backoff_waits(
        "wrk03-reset-lost", [1.0, 2.0, 1.0, 2.0]
    )
    assert summary.processed == 1
    assert summary.failed == summary.lease_lost == 1


def test_WRK_06_noncallable_next_due_at_claims_every_poll() -> None:
    # S5 interim: has_due_item timing lands in S6. A present-but-non-callable
    # next_due_at must not be treated as a probe (and must not raise).
    class NonCallableDueQueue(FakeRemoteQueue):
        next_due_at = None
        has_due_calls = 0

        def has_due_item(self):
            self.has_due_calls += 1
            return False

    clock = _FakeClock()
    queue = NonCallableDueQueue()
    queue._clock = clock
    queue.add(QueueItem(reference="due-now", payload={}))
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk06-noncallable",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    assert summary.processed == summary.completed == 1
    assert queue.has_due_calls == 0
    assert clock.sleeps == []


def test_WRK_03_backoff_cap_overshoot_doubling() -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 4
    queue = NoProbeQueue(FakeRemoteQueue(), clock=clock)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk03-cap",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=3.0,
    )

    # Bases 1, 2, 3, 3: doubling overshoots the cap and clamps to it.
    assert clock.sleeps == _expected_backoff_waits(
        "wrk03-cap", [1.0, 2.0, 3.0, 3.0]
    )
    assert queue.call_count("next_item") == 4
    assert summary.processed == 0


def test_worker_sink_error_unwraps_once_and_stops(tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    first = QueueItem(reference="sink-first", payload={})
    second = QueueItem(reference="sink-second", payload={})
    queue.add(first)
    queue.add(second)
    boom = RuntimeError("sink failed")
    summaries: list[QueueWorkerSummary] = []

    def sink(fact) -> None:
        raise boom

    class SuccessStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            pass

    with pytest.raises(RuntimeError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[SuccessStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            on_finish=summaries.append,
            transition_sink=sink,
            poll_interval=0.05,
        )

    assert excinfo.value is boom
    assert_no_sink_wrapper(excinfo.value)
    assert len(summaries) == 1
    summary = summaries[0]
    assert summary.stop_reason is None
    assert (summary.processed, summary.completed, summary.failed) == (1, 0, 1)
    assert summary.retry_scheduled == 1
    stored = [queue.get_item(first.id), queue.get_item(second.id)]
    assert all(item is not None for item in stored)
    assert {item.status for item in stored if item is not None} == {QueueStatus.PENDING}
    assert sorted(item.retry_count for item in stored if item is not None) == [0, 1]


def test_worker_preparation_stop_returns_stop_event_summary(tmp_path, monkeypatch, caplog) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="never-claimed", payload={})
    queue.add(item)
    stop_event = threading.Event()

    class StopClock:
        def __init__(self) -> None:
            self.sleeps: list[float] = []

        def now_utc(self) -> datetime:
            return datetime(2026, 7, 27, tzinfo=timezone.utc)

        def sleep(self, seconds: float) -> None:
            self.sleeps.append(seconds)
            stop_event.set()

    clock = StopClock()
    queue._clock = clock

    def flaky_prepare(path) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(runner_module, "_prepare_transaction_database", flaky_prepare)
    summaries: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.preparation-stop")

    class SuccessStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            pass

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[SuccessStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            logger=logger,
            stop_event=stop_event,
            transaction_db_path=str(tmp_path / "transactions.db"),
            on_finish=summaries.append,
            poll_interval=0.05,
        )

    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert summary.processed == summary.completed == summary.failed == 0
    assert clock.sleeps == [0.05]
    assert summaries == [summary]
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING
    completed_records = [
        record for record in caplog.records
        if record.__dict__.get("event") == "queue_run_completed"
    ]
    assert len(completed_records) == 1
    assert completed_records[0].__dict__.get("stop_reason") == "stop_event"


def test_WRK_34_import_and_worker_run_leave_signal_handlers_unchanged(tmp_path) -> None:
    script = textwrap.dedent("""\
        import json
        import signal
        import sys
        import threading

        names = ("SIGINT", "SIGTERM", "SIGBREAK")

        def current_handlers():
            handlers = {}
            for name in names:
                signum = getattr(signal, name, None)
                if signum is not None:
                    handlers[name] = signal.getsignal(signum)
            return handlers

        before = current_handlers()
        import rpacore
        from rpacore import Engine, EnvCredentialProvider, SqliteQueue, Transaction, run_queue_worker

        after_import = current_handlers()
        queue = SqliteQueue({"db_path": sys.argv[1], "retry_delay": 0})
        stop_event = threading.Event()
        threading.Timer(0.3, stop_event.set).start()
        summary = run_queue_worker(
            queue,
            Engine(),
            lambda item: Transaction(
                item.reference, definition_identity="tests.worker-signals/v1"
            ),
            {},
            EnvCredentialProvider(),
            stop_event=stop_event,
            poll_interval=0.05,
        )
        after_run = current_handlers()
        print(json.dumps({
            "names": sorted(before),
            "import_unchanged": before == after_import,
            "run_unchanged": before == after_run,
            "stop_reason": summary.stop_reason.value if summary.stop_reason is not None else None,
        }))
        """)
    env = os.environ.copy()
    repo_root = Path(__file__).resolve().parents[1]
    existing_python_path = env.get("PYTHONPATH")
    env["PYTHONPATH"] = (
        str(repo_root)
        if existing_python_path is None
        else str(repo_root) + os.pathsep + existing_python_path
    )
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path / "queue.db")],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 0, (result.stdout, result.stderr)
    payload = json.loads(result.stdout.strip().splitlines()[-1])
    expected_names = {
        name for name in ("SIGINT", "SIGTERM", "SIGBREAK")
        if getattr(signal, name, None) is not None
    }
    assert set(payload["names"]) == expected_names
    assert payload["import_unchanged"] is True
    assert payload["run_unchanged"] is True
    assert payload["stop_reason"] == "stop_event"


def _signal_import_offenders(root: Path) -> list[str]:
    """Files under ``root`` that import the signal module in any form (design N6)."""
    offenders: list[str] = []
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import) and any(
                alias.name == "signal" or alias.name.startswith("signal.")
                for alias in node.names
            ):
                offenders.append(f"{path}:{node.lineno}")
            elif isinstance(node, ast.ImportFrom) and node.module == "signal":
                offenders.append(f"{path}:{node.lineno}")
    return offenders


def test_WRK_34_rpacore_source_never_calls_signal_signal() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    assert _signal_import_offenders(repo_root / "rpacore") == []


def test_WRK_34_signal_import_scan_flags_planted_imports(tmp_path) -> None:
    (tmp_path / "aliased.py").write_text("import signal as sig\nsig.signal(2, sig.SIG_DFL)\n", encoding="utf-8")
    (tmp_path / "from_import.py").write_text("from signal import signal\nsignal(2, None)\n", encoding="utf-8")
    (tmp_path / "star.py").write_text("from signal import *\n", encoding="utf-8")
    (tmp_path / "clean.py").write_text("import os\n", encoding="utf-8")

    offenders = _signal_import_offenders(tmp_path)

    assert len(offenders) == 3
    assert {Path(offender.rsplit(":", 1)[0]).name for offender in offenders} == {
        "aliased.py", "from_import.py", "star.py"
    }


def test_signal_recipe_restores_handlers_when_worker_raises() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    docs = (repo_root / "docs" / "extension-points.md").read_text(encoding="utf-8")
    match = re.search(
        r"<!-- recipe-file: worker_signals\.py -->\n```python\n(.*?)\n```", docs, re.DOTALL
    )
    assert match is not None
    namespace: dict[str, Any] = {}
    exec(match.group(1), namespace)
    received: dict[str, Any] = {}

    def raising_worker(*args, **kwargs):
        received.update(kwargs)
        raise RuntimeError("worker boom")

    namespace["run_queue_worker"] = raising_worker
    names = ("SIGINT", "SIGTERM", "SIGBREAK")
    before = {
        name: signal.getsignal(getattr(signal, name))
        for name in names
        if getattr(signal, name, None) is not None
    }
    caller_event = threading.Event()
    with pytest.raises(RuntimeError, match="worker boom"):
        namespace["run_until_signalled"](stop_event=caller_event)
    after = {
        name: signal.getsignal(getattr(signal, name))
        for name in names
        if getattr(signal, name, None) is not None
    }

    assert received["stop_event"] is caller_event
    assert after == before
