"""Tests for rpacore.run_queue_worker (WRK-01 to WRK-21, WRK-34)."""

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
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any, Callable

import pytest

import rpacore._worker as worker_module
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-01"])
def test_WRK_01_worker_processes_item_added_later_without_returning(_wrk_id, tmp_path) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-14"])
def test_WRK_14_stop_event_set_in_flight_finishes_item_and_claims_no_more(_wrk_id, tmp_path) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-18"])
def test_WRK_18_worker_returns_worker_summary_with_stop_reason(_wrk_id, tmp_path, caplog) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-21"])
def test_WRK_21_run_queue_loop_still_stops_on_lease_loss_with_todays_message(_wrk_id, caplog) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-20"])
def test_WRK_20_worker_continues_after_lease_loss(_wrk_id, caplog) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-02"])
def test_WRK_02_worker_wakes_at_due_time_within_quarter_poll_interval(_wrk_id, tmp_path) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-02"])
def test_WRK_02_naive_next_due_at_raises_type_error_naming_next_due_at(_wrk_id) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-03"])
def test_WRK_03_empty_polls_backoff_doubles_capped_at_max_poll_interval(_wrk_id) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-03"])
def test_WRK_03_backoff_restarts_at_poll_interval_after_a_claim(_wrk_id) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-04"])
def test_WRK_04_no_next_item_while_due_at_in_far_future(_wrk_id, tmp_path) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-04"])
def test_WRK_04_first_next_item_only_after_clock_reaches_due(_wrk_id, tmp_path) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-06"])
def test_WRK_06_provider_without_probes_claims_every_poll_with_backoff(_wrk_id) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-04"])
def test_WRK_04_next_due_at_none_never_claims_and_backs_off(_wrk_id) -> None:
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
@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-02"])
def test_WRK_02_invalid_next_due_at_raises_and_finishes_once(_wrk_id, due_value) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-04"])
def test_WRK_04_past_due_at_claims_immediately_without_jitter_draw(_wrk_id) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-03"])
def test_WRK_03_backoff_resets_on_claim_receipt_for_failed_item(_wrk_id) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-03"])
def test_WRK_03_backoff_resets_on_claim_receipt_for_lease_lost_item(_wrk_id) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-06"])
def test_WRK_06_noncallable_next_due_at_claims_every_poll(_wrk_id) -> None:
    # A present-but-non-callable next_due_at must not be treated as a probe
    # (and must not raise): the provider falls back to has_due_item mode,
    # whose first poll claims without probing, so this due item is claimed
    # before has_due_item is ever called.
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-03"])
def test_WRK_03_backoff_cap_overshoot_doubling(_wrk_id) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-34"])
def test_WRK_34_import_and_worker_run_leave_signal_handlers_unchanged(_wrk_id, tmp_path) -> None:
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-34"])
def test_WRK_34_rpacore_source_never_calls_signal_signal(_wrk_id) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    assert _signal_import_offenders(repo_root / "rpacore") == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-34"])
def test_WRK_34_signal_import_scan_flags_planted_imports(_wrk_id, tmp_path) -> None:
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


# ---------------------------------------------------------------------------
# S6: has_due_item reclaim timing, probe/claim lock rules, prompt idle stop
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-05"])
def test_WRK_05_first_poll_reclaims_expired_lease_without_probing_has_due_only_provider(_wrk_id,
    tmp_path, monkeypatch
) -> None:
    clock = _FakeClock()
    events: list[str] = []

    class HasDueOnlyQueue(SqliteQueue):
        next_due_at = None

        def has_due_item(self):
            events.append("has_due_item")
            return super().has_due_item()

        def next_item(self, worker_id: str = ""):
            events.append("next_item")
            return super().next_item(worker_id)

    queue = HasDueOnlyQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "retry_delay": 0,
            "lease_timeout": 30,
        }
    )
    queue._clock = clock
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    item = QueueItem(reference="expired-lease", payload={}, created_at=_T0)
    queue.add(item)
    claimed = queue.next_item("dead-worker")
    assert claimed is not None
    conn = sqlite3.connect(queue.db_path)
    try:
        conn.execute(
            "UPDATE queue_items SET claimed_at = ? WHERE id = ?",
            ((_T0 - timedelta(seconds=100)).isoformat(), item.id),
        )
        conn.commit()
    finally:
        conn.close()
    events.clear()

    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk05-expired",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # The worker's first poll reclaims the expired lease by claiming at
    # once: has_due_item is not consulted before that claim.
    assert events == ["next_item"]
    assert summary.processed == summary.completed == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-05"])
def test_WRK_05_reclaim_pass_only_after_lease_timeout_despite_false_probe(_wrk_id,
    monkeypatch,
) -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 6

    class ReclaimQueue(FakeRemoteQueue):
        next_due_at = None

        def __init__(self) -> None:
            super().__init__(lease_timeout=5)
            self._clock = clock
            self.has_due_times: list[float] = []
            self.next_item_times: list[float] = []

        def has_due_item(self):
            self.has_due_times.append(clock.monotonic())
            return False

        def next_item(self, worker_id: str = ""):
            self.next_item_times.append(clock.monotonic())
            return None

    queue = ReclaimQueue()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk05-reclaim",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # One backoff draw per idle wait, bases 1, 2, 4, 8, 16, 30 (capped).
    waits = _expected_backoff_waits(
        "wrk05-reclaim", [1.0, 2.0, 4.0, 8.0, 16.0, 30.0]
    )
    assert clock.sleeps == waits
    # Cumulative poll times, replaying the fake clock's timedelta rounding.
    poll_times: list[float] = []
    replay_now = _T0
    for wait in waits:
        replay_now += timedelta(seconds=wait)
        poll_times.append((replay_now - _T0).total_seconds())
    # Poll sequence: claim at t0 (first poll, no probe), probe+idle, probe+
    # idle (elapsed still < 5s), then reclaim claims only: after three waits
    # at least 5.25s have passed, and each later single wait is >= 6s. The
    # sixth sleep sets the stop event, so no poll follows it.
    assert queue.next_item_times == [0.0, poll_times[2], poll_times[3], poll_times[4]]
    assert queue.has_due_times == poll_times[:2]
    claim_times = queue.next_item_times
    assert all(
        later - earlier >= 5.0
        for earlier, later in zip(claim_times, claim_times[1:], strict=False)
    )
    assert summary.processed == summary.completed == summary.failed == 0
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-05"])
def test_WRK_05_probe_true_claims_before_reclaim_interval(_wrk_id, monkeypatch) -> None:
    clock = _FakeClock()
    events: list[str] = []
    item = QueueItem(reference="probe-true", payload={})

    class ProbeTrueQueue(FakeRemoteQueue):
        next_due_at = None

        def __init__(self) -> None:
            super().__init__(lease_timeout=30)
            self._clock = clock
            self.due = False

        def has_due_item(self):
            events.append("has_due_item")
            return self.due

        def next_item(self, worker_id: str = ""):
            events.append("next_item")
            return super().next_item(worker_id)

    queue = ProbeTrueQueue()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)

    def add_and_mark_due(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            queue.add(item)
            queue.due = True

    clock.on_sleep = add_and_mark_due
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk05-probe-true",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # First poll claimed empty without probing; the next poll probed True
    # (well before the 30s reclaim interval) and claimed that same poll.
    assert events == ["next_item", "has_due_item", "next_item"]
    assert summary.processed == summary.completed == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-07"])
def test_WRK_07_builtin_next_due_at_transient_lock_treated_as_due(_wrk_id,
    tmp_path, monkeypatch
) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="due-now", payload={})
    queue.add(item)
    real_next_due_at = SqliteQueue.next_due_at
    probe_calls = [0]

    def flaky_next_due_at(self):
        probe_calls[0] += 1
        if probe_calls[0] == 1:
            raise sqlite3.OperationalError("database is locked")
        return real_next_due_at(self)

    monkeypatch.setattr(SqliteQueue, "next_due_at", flaky_next_due_at)
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk07-next-due",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=0.05,
    )

    # The lock-contended first probe counted as due and claimed that same
    # poll; no exception escaped and no second probe was needed.
    assert probe_calls[0] == 1
    assert summary.processed == summary.completed == 1
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-07"])
def test_WRK_07_builtin_has_due_item_transient_lock_treated_as_due(_wrk_id,
    tmp_path, monkeypatch
) -> None:
    clock = _FakeClock()

    class HasDueOnlySqliteQueue(SqliteQueue):
        next_due_at = None

    queue = HasDueOnlySqliteQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "retry_delay": 0,
            "lease_timeout": 30,
        }
    )
    queue._clock = clock
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    item = QueueItem(reference="arrives-after-first-poll", payload={}, created_at=_T0)

    def add_after_first_sleep(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            queue.add(item)

    clock.on_sleep = add_after_first_sleep
    real_has_due_item = SqliteQueue.has_due_item
    probe_calls = [0]

    def flaky_has_due_item(self):
        probe_calls[0] += 1
        if probe_calls[0] == 1:
            raise sqlite3.OperationalError("database is locked")
        return real_has_due_item(self)

    monkeypatch.setattr(SqliteQueue, "has_due_item", flaky_has_due_item)
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk07-has-due",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # First poll claimed empty without probing; the second poll's probe was
    # lock-contended and counted as due, so the item was claimed that poll.
    assert probe_calls[0] == 1
    assert summary.processed == summary.completed == 1
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-07"])
def test_WRK_07_nonbuiltin_probe_transient_lock_propagates(_wrk_id) -> None:
    boom = sqlite3.OperationalError("database is locked")

    class LockingDueQueue(FakeRemoteQueue):
        def next_due_at(self):
            raise boom

    queue = LockingDueQueue()
    queue.add(QueueItem(reference="due-now", payload={}))
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(sqlite3.OperationalError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk07-nonbuiltin",
            on_finish=finishes.append,
            poll_interval=1.0,
        )

    assert excinfo.value is boom
    assert queue.call_count("next_item") == 0
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-08"])
def test_WRK_08_claim_contention_logs_warning_keeps_running_then_processes(_wrk_id,
    tmp_path, caplog
) -> None:
    # connect_sqlite uses timeout=1 (a 1s busy timeout), so each of the
    # built-in claim's 3 attempts blocks about a second under the held
    # BEGIN IMMEDIATE lock: one contended poll takes roughly 3s.
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="contended", payload={})
    queue.add(item)
    lock_conn = sqlite3.connect(queue.db_path, timeout=1)
    lock_conn.execute("BEGIN IMMEDIATE")

    stop_event = threading.Event()
    result: dict[str, object] = {}
    logger = logging.getLogger("test.worker.claim-contended")

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    def run_worker() -> None:
        try:
            result["summary"] = run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda queued: Transaction(
                    reference=queued.reference, steps=[_NoopStep("step", 1)]
                ),
                config={},
                credentials=_CREDS,
                worker_id="wrk08",
                logger=logger,
                stop_event=stop_event,
                after_item=after_item,
                poll_interval=0.1,
                max_poll_interval=0.5,
            )
        except BaseException as exc:  # surfaced by the asserts below
            result["error"] = exc

    thread = threading.Thread(target=run_worker, daemon=True)
    started = time.monotonic()
    try:
        with caplog.at_level(logging.WARNING, logger=logger.name):
            thread.start()
            contended: list[logging.LogRecord] = []
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                contended = [
                    record
                    for record in list(caplog.records)
                    if getattr(record, "event", None) == "queue_claim_contended"
                ]
                if contended or not thread.is_alive():
                    break
                time.sleep(0.05)
            # The worker is still running while the lock is held: the
            # contended claim became an empty poll, not a worker exit.
            assert thread.is_alive(), result
            assert contended
            record = contended[0]
            assert record.levelno == logging.WARNING
            assert getattr(record, "worker_id", None) == "wrk08"
            assert "database is locked" in record.getMessage()
            assert getattr(record, "error", None) == "database is locked"
            assert record.exc_info is not None
            lock_conn.rollback()
            thread.join(timeout=15)
    finally:
        lock_conn.rollback()
        lock_conn.close()
        stop_event.set()
        thread.join(timeout=15)
    elapsed = time.monotonic() - started

    assert not thread.is_alive()
    assert "error" not in result
    summary = result["summary"]
    assert isinstance(summary, QueueWorkerSummary)
    assert summary.processed == summary.completed == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL
    assert elapsed < 20


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-15"])
def test_WRK_15_stop_event_during_long_idle_wait_returns_promptly_without_another_claim(_wrk_id,
    tmp_path,
) -> None:
    class CountingQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.next_item_calls = 0

        def next_item(self, worker_id: str = ""):
            self.next_item_calls += 1
            return super().next_item(worker_id)

    queue = CountingQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0}
    )
    stop_event = threading.Event()
    calls_at_stop: list[int] = []

    def set_stop() -> None:
        calls_at_stop.append(queue.next_item_calls)
        stop_event.set()

    timer = threading.Timer(0.2, set_stop)
    timer.start()
    started = time.monotonic()
    try:
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk15",
            stop_event=stop_event,
            poll_interval=30.0,
            max_poll_interval=30.0,
        )
    finally:
        elapsed = time.monotonic() - started
        timer.join(timeout=2)

    # The 30s idle wait (in slices of at most 1s) ends with the stop request
    # instead of running its course, and no claim follows the stop.
    assert 0.1 <= elapsed < 1.5
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert summary.processed == 0
    assert calls_at_stop == [0]
    assert queue.next_item_calls == calls_at_stop[0]


# ---------------------------------------------------------------------------
# S6 fix-pass pins: error classification matrix, reclaim defaults/boundary,
# repeated contention, multi-slice waits
# ---------------------------------------------------------------------------

def _contended_records(caplog) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_claim_contended"
    ]


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-08"])
def test_WRK_08_nonbuiltin_claim_transient_lock_propagates(_wrk_id, caplog) -> None:
    sentinel = sqlite3.OperationalError("database is locked")

    class LockedClaimQueue(FakeRemoteQueue):
        # No wake probe either: selection must reach the claim directly.
        next_due_at = None
        has_due_item = None

        def next_item(self, worker_id: str = ""):
            raise sentinel

    queue = LockedClaimQueue()
    queue._clock = _FakeClock()
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.nonbuiltin-claim-lock")

    with caplog.at_level(logging.WARNING, logger=logger.name):
        with pytest.raises(sqlite3.OperationalError) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk08-nonbuiltin",
                logger=logger,
                on_finish=finishes.append,
                poll_interval=1.0,
            )

    assert excinfo.value is sentinel
    assert _contended_records(caplog) == []
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-08"])
def test_WRK_08_builtin_claim_nontransient_error_propagates(_wrk_id,
    tmp_path, monkeypatch, caplog
) -> None:
    sentinel = sqlite3.OperationalError("disk I/O error")

    def flaky_next_item(self, worker_id: str = ""):
        raise sentinel

    monkeypatch.setattr(SqliteQueue, "next_item", flaky_next_item)
    clock = _FakeClock()
    # Plain SqliteQueue (no next_item override) so the class-level patch
    # above is exactly what _uses_builtin_claim compares against.
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    queue._clock = clock
    queue.add(QueueItem(reference="due", payload={}, created_at=_T0))
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.builtin-claim-nontransient")

    with caplog.at_level(logging.WARNING, logger=logger.name):
        with pytest.raises(sqlite3.OperationalError) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk08-builtin-nontransient",
                logger=logger,
                on_finish=finishes.append,
                poll_interval=1.0,
            )

    assert excinfo.value is sentinel
    assert _contended_records(caplog) == []
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-07"])
def test_WRK_07_builtin_probe_nontransient_error_propagates(_wrk_id, tmp_path, monkeypatch) -> None:
    sentinel = sqlite3.OperationalError("disk I/O error")

    def flaky_next_due_at(self):
        raise sentinel

    monkeypatch.setattr(SqliteQueue, "next_due_at", flaky_next_due_at)
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    queue.add(QueueItem(reference="due", payload={}, created_at=_T0))
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(sqlite3.OperationalError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk07-builtin-nontransient",
            on_finish=finishes.append,
            poll_interval=1.0,
        )

    assert excinfo.value is sentinel
    assert queue.next_item_calls == []
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-07"])
def test_WRK_07_builtin_has_due_nontransient_error_propagates(_wrk_id, tmp_path, monkeypatch) -> None:
    sentinel = sqlite3.OperationalError("disk I/O error")

    def flaky_has_due_item(self):
        raise sentinel

    class HasDueOnlyQueue(SqliteQueue):
        next_due_at = None

    monkeypatch.setattr(SqliteQueue, "has_due_item", flaky_has_due_item)
    clock = _FakeClock()
    queue = HasDueOnlyQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    queue._clock = clock
    item = QueueItem(reference="claimed-first", payload={}, created_at=_T0)
    queue.add(item)
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(sqlite3.OperationalError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk07-hasdue-nontransient",
            on_finish=finishes.append,
            poll_interval=1.0,
        )

    assert excinfo.value is sentinel
    # The first poll claimed and completed the item without probing; the
    # probe error on the next poll propagated instead of claiming again.
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL
    assert len(finishes) == 1
    assert finishes[0].processed == finishes[0].completed == 1
    assert finishes[0].stop_reason is None


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-07"])
def test_WRK_07_nonbuiltin_has_due_transient_lock_propagates(_wrk_id) -> None:
    sentinel = sqlite3.OperationalError("database is locked")

    class LockedHasDueQueue(FakeRemoteQueue):
        next_due_at = None
        probe_calls = 0

        def has_due_item(self):
            self.probe_calls += 1
            raise sentinel

    queue = LockedHasDueQueue()
    queue._clock = _FakeClock()
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(sqlite3.OperationalError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk07-nonbuiltin-hasdue",
            on_finish=finishes.append,
            poll_interval=1.0,
        )

    assert excinfo.value is sentinel
    assert queue.probe_calls == 1
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None


_LEASE_MISSING = object()


class _StubHasDueProvider:
    """Probe-always-False stub recording claim times on the fake clock."""

    def __init__(self, clock: _FakeClock, lease_timeout=_LEASE_MISSING) -> None:
        self._clock = clock
        self.claim_times: list[float] = []
        self.probe_calls = 0
        if lease_timeout is not _LEASE_MISSING:
            self.lease_timeout = lease_timeout

    def has_due_item(self) -> bool:
        self.probe_calls += 1
        return False

    def next_item(self, worker_id: str = ""):
        self.claim_times.append(self._clock.monotonic())
        return None


@pytest.mark.parametrize(
    "lease_value",
    [
        pytest.param(_LEASE_MISSING, id="missing"),
        pytest.param(None, id="none"),
        pytest.param(True, id="bool-true"),
        pytest.param(0, id="zero"),
        pytest.param(-5, id="negative"),
        pytest.param("30", id="string"),
    ],
)
@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-05"])
def test_WRK_05_reclaim_interval_defaults_to_30_for_invalid_lease_timeout(_wrk_id,
    lease_value, monkeypatch
) -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 7
    stub = _StubHasDueProvider(clock, lease_value)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)

    run_queue_worker(
        queue=stub,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk05-defaults",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # Every invalid lease_timeout falls back to the 30s reclaim interval:
    # the second claim happens only once 30s of monotonic time has passed
    # since the first (a bool True misread as 1 would claim at ~1s).
    assert stub.claim_times[0] == 0.0
    assert len(stub.claim_times) >= 2
    assert 30.0 <= stub.claim_times[1] < 61.0


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-05"])
def test_WRK_05_reclaim_interval_honors_positive_float_lease_timeout(_wrk_id, monkeypatch) -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 4
    stub = _StubHasDueProvider(clock, 2.5)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)

    run_queue_worker(
        queue=stub,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk05-float",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    assert stub.claim_times[0] == 0.0
    assert len(stub.claim_times) >= 2
    assert 2.5 <= stub.claim_times[1] < 10.0


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-05"])
def test_WRK_05_reclaim_boundary_exact_interval_claims_without_probing(_wrk_id, monkeypatch) -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 2
    stub = _StubHasDueProvider(clock, 5)
    scripted = iter([0.0, 5.0, 5.0])
    monkeypatch.setattr(worker_module, "_monotonic", lambda: next(scripted))

    run_queue_worker(
        queue=stub,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk05-boundary-exact",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # At exactly last-claim + interval the reclaim pass claims without
    # consulting the probe.
    assert len(stub.claim_times) == 2
    assert stub.probe_calls == 0


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-05"])
def test_WRK_05_reclaim_boundary_just_before_interval_still_probes(_wrk_id, monkeypatch) -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 2
    stub = _StubHasDueProvider(clock, 5)
    scripted = iter([0.0, 4.999])
    monkeypatch.setattr(worker_module, "_monotonic", lambda: next(scripted))

    run_queue_worker(
        queue=stub,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk05-boundary-before",
        stop_event=stop_event,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    assert len(stub.claim_times) == 1
    assert stub.probe_calls == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-08"])
def test_WRK_08_repeated_claim_contention_warns_twice_then_processes(_wrk_id,
    tmp_path, monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    # Plain SqliteQueue so the patched class-level next_item is the very
    # function _uses_builtin_claim compares against.
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    queue._clock = clock
    item = QueueItem(reference="contended-twice", payload={}, created_at=_T0)
    queue.add(item)
    real_next_item = SqliteQueue.next_item
    calls: list[int] = []

    def flaky_next_item(self, worker_id: str = ""):
        calls.append(1)
        if len(calls) <= 6:
            raise sqlite3.OperationalError("database is locked")
        return real_next_item(self, worker_id)

    monkeypatch.setattr(SqliteQueue, "next_item", flaky_next_item)
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    logger = logging.getLogger("test.worker.claim-contended-twice")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk08-twice",
            logger=logger,
            stop_event=stop_event,
            after_item=after_item,
            poll_interval=1.0,
            max_poll_interval=30.0,
        )

    contended = _contended_records(caplog)
    assert len(contended) == 2
    assert all(record.exc_info is not None for record in contended)
    assert summary.processed == summary.completed == 1
    # Two contended polls of 3 attempts each, then the successful claim.
    assert len(calls) == 7


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-15"])
def test_WRK_15_stop_just_after_first_slice_ends_long_wait(_wrk_id, tmp_path) -> None:
    queue = _CountingSqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0}
    )
    stop_event = threading.Event()
    timer = threading.Timer(1.2, stop_event.set)
    started = time.monotonic()
    timer.start()
    try:
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk15-slices",
            stop_event=stop_event,
            poll_interval=2.5,
            max_poll_interval=2.5,
        )
    finally:
        elapsed = time.monotonic() - started
        timer.join(timeout=2)

    # The wait (1.875-2.5s of backoff) is sliced at 1s; the stop lands in
    # the second slice and ends the wait instead of running its course.
    # The 1.1 lower bound sits midway between the 1s slice boundary and
    # the 1.2s timer firing, absorbing timer granularity.
    assert 1.1 <= elapsed < 2.0
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert queue.next_item_calls == []


# ---------------------------------------------------------------------------
# S7: max_items / max_duration limits, option validation, full lease loss
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-16"])
def test_WRK_16_max_items_stops_after_limit_without_another_claim(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    items = [
        QueueItem(reference=f"item-{index}", payload={}, created_at=_T0 + timedelta(seconds=index))
        for index in range(3)
    ]
    for item in items:
        queue.add(item)
    finishes: list[QueueWorkerSummary] = []

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk16",
        on_finish=finishes.append,
        poll_interval=0.05,
        max_items=2,
    )

    assert summary.stop_reason is QueueWorkerStopReason.MAX_ITEMS
    assert summary.stop_reason == "max_items"
    assert summary.processed == summary.completed == 2
    assert summary.failed == 0
    assert len(finishes) == 1
    assert finishes[0] is summary
    statuses = []
    for item in items:
        stored = queue.get_item(item.id)
        assert stored is not None
        statuses.append(stored.status)
    assert statuses == [QueueStatus.SUCCESSFUL, QueueStatus.SUCCESSFUL, QueueStatus.PENDING]


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_max_duration_stops_idle_worker_at_the_deadline(_wrk_id,
    tmp_path, monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk17-idle-finish")

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk17-idle",
            logger=logger,
            on_finish=finishes.append,
            poll_interval=1.0,
            max_poll_interval=30.0,
            max_duration=5.0,
        )

    assert summary.stop_reason is QueueWorkerStopReason.MAX_DURATION
    assert summary.stop_reason == "max_duration"
    assert summary.processed == summary.completed == summary.failed == 0
    assert len(finishes) == 1
    assert finishes[0] is summary
    completed_records = [
        record for record in caplog.records
        if getattr(record, "event", None) == "queue_run_completed"
    ]
    assert len(completed_records) == 1
    assert getattr(completed_records[0], "stop_reason", None) == "max_duration"
    # Empty queue: next_due_at is None, so no claim is ever attempted and the
    # duration cap makes the final idle wait land exactly on the deadline.
    assert queue.next_item_calls == []
    assert clock.monotonic() == pytest.approx(5.0, abs=1e-6)
    assert sum(clock.sleeps) == pytest.approx(5.0, abs=1e-6)


def _wrk17_two_item_queue(tmp_path, clock: _FakeClock):
    queue = _fake_sqlite_queue(tmp_path, clock)
    first = QueueItem(reference="first", payload={}, created_at=_T0)
    second = QueueItem(reference="second", payload={}, created_at=_T0 + timedelta(seconds=1))
    queue.add(first)
    queue.add(second)

    class AdvanceClockStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            clock.now += timedelta(seconds=10)

    return queue, first, second, AdvanceClockStep


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_max_duration_finishes_in_flight_item_and_claims_no_more(_wrk_id,
    tmp_path, monkeypatch
) -> None:
    clock = _FakeClock()
    queue, first, second, step_type = _wrk17_two_item_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=lambda queued: Transaction(
            reference=queued.reference, steps=[step_type("step", 1)]
        ),
        config={},
        credentials=_CREDS,
        worker_id="wrk17-inflight",
        poll_interval=1.0,
        max_duration=5.0,
    )

    assert summary.stop_reason is QueueWorkerStopReason.MAX_DURATION
    assert summary.processed == summary.completed == 1
    assert summary.failed == 0
    stored_first = queue.get_item(first.id)
    stored_second = queue.get_item(second.id)
    assert stored_first is not None and stored_first.status is QueueStatus.SUCCESSFUL
    assert stored_second is not None and stored_second.status is QueueStatus.PENDING


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_stop_event_beats_max_items_and_max_duration_at_loop_top(_wrk_id,
    tmp_path, monkeypatch
) -> None:
    clock = _FakeClock()
    queue, _first, second, step_type = _wrk17_two_item_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=lambda queued: Transaction(
            reference=queued.reference, steps=[step_type("step", 1)]
        ),
        config={},
        credentials=_CREDS,
        worker_id="wrk17-stop-first",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_items=1,
        max_duration=5.0,
    )

    # At the loop top all three stop conditions hold (the step pushed the
    # clock past the duration and after_item set the event on the
    # max_items-th item); stop_event wins by precedence.
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert summary.processed == summary.completed == 1
    stored_second = queue.get_item(second.id)
    assert stored_second is not None and stored_second.status is QueueStatus.PENDING


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_max_items_beats_max_duration_at_loop_top(_wrk_id, tmp_path, monkeypatch) -> None:
    clock = _FakeClock()
    queue, _first, second, step_type = _wrk17_two_item_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=lambda queued: Transaction(
            reference=queued.reference, steps=[step_type("step", 1)]
        ),
        config={},
        credentials=_CREDS,
        worker_id="wrk17-items-before-duration",
        poll_interval=1.0,
        max_items=1,
        max_duration=5.0,
    )

    # The step pushed the clock past the duration during the max_items-th
    # item; max_items is recorded before max_duration is consulted.
    assert summary.stop_reason is QueueWorkerStopReason.MAX_ITEMS
    assert summary.processed == summary.completed == 1
    stored_second = queue.get_item(second.id)
    assert stored_second is not None and stored_second.status is QueueStatus.PENDING


class _CountingProbeQueue(SqliteQueue):
    """SqliteQueue counting probe and claim calls."""

    def __init__(self, config) -> None:
        super().__init__(config)
        self.probe_calls = 0
        self.next_item_calls = 0

    def next_due_at(self):
        self.probe_calls += 1
        return super().next_due_at()

    def has_due_item(self):
        self.probe_calls += 1
        return super().has_due_item()

    def next_item(self, worker_id: str = ""):
        self.next_item_calls += 1
        return super().next_item(worker_id)


@pytest.mark.parametrize(
    "expected_arg,overrides",
    [
        pytest.param("poll_interval", {"poll_interval": True}, id="poll_interval-bool"),
        pytest.param("poll_interval", {"poll_interval": "1"}, id="poll_interval-str"),
        pytest.param("poll_interval", {"poll_interval": 0}, id="poll_interval-zero"),
        pytest.param("poll_interval", {"poll_interval": -1.0}, id="poll_interval-negative"),
        pytest.param("poll_interval", {"poll_interval": float("inf")}, id="poll_interval-inf"),
        pytest.param("poll_interval", {"poll_interval": float("nan")}, id="poll_interval-nan"),
        pytest.param("poll_interval", {"poll_interval": 10**400}, id="poll_interval-huge-int"),
        pytest.param("poll_interval", {"poll_interval": Fraction(1, 2)}, id="poll_interval-fraction"),
        pytest.param("poll_interval", {"poll_interval": Decimal("1.0")}, id="poll_interval-decimal"),
        pytest.param("max_poll_interval", {"max_poll_interval": True}, id="max_poll_interval-bool"),
        pytest.param("max_poll_interval", {"max_poll_interval": 0}, id="max_poll_interval-zero"),
        pytest.param("max_poll_interval", {"max_poll_interval": -1}, id="max_poll_interval-negative"),
        pytest.param("max_poll_interval", {"max_poll_interval": float("inf")}, id="max_poll_interval-inf"),
        pytest.param("max_poll_interval", {"max_poll_interval": "30"}, id="max_poll_interval-str"),
        pytest.param("max_poll_interval", {"max_poll_interval": float("nan")}, id="max_poll_interval-nan"),
        pytest.param(
            "max_poll_interval",
            {"poll_interval": 2.0, "max_poll_interval": 1.0},
            id="max_poll_interval-below-poll_interval",
        ),
        pytest.param("max_duration", {"max_duration": True}, id="max_duration-bool"),
        pytest.param("max_duration", {"max_duration": "5"}, id="max_duration-str"),
        pytest.param("max_duration", {"max_duration": 0}, id="max_duration-zero"),
        pytest.param("max_duration", {"max_duration": -1.0}, id="max_duration-negative"),
        pytest.param("max_duration", {"max_duration": float("inf")}, id="max_duration-inf"),
        pytest.param("max_duration", {"max_duration": float("nan")}, id="max_duration-nan"),
        pytest.param("max_items", {"max_items": True}, id="max_items-bool"),
        pytest.param("max_items", {"max_items": 1.5}, id="max_items-float"),
        pytest.param("max_items", {"max_items": "2"}, id="max_items-str"),
        pytest.param("max_items", {"max_items": 0}, id="max_items-zero"),
        pytest.param("max_items", {"max_items": -3}, id="max_items-negative"),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": True},
            id="release-scope-bool",
        ),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": "1"},
            id="release-scope-str",
        ),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": Fraction(1, 2)},
            id="release-scope-fraction",
        ),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": -1.0},
            id="release-scope-negative",
        ),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": float("inf")},
            id="release-scope-inf",
        ),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": float("nan")},
            id="release-scope-nan",
        ),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": 10**400},
            id="release-scope-huge-int",
        ),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": None},
            id="release-scope-none-without-factory",
        ),
        pytest.param(
            "release_scope_after_idle",
            {"release_scope_after_idle": 2.5},
            id="release-scope-positive-without-factory",
        ),
        pytest.param("recycle_after_items", {"recycle_after_items": True}, id="recycle-items-bool"),
        pytest.param("recycle_after_items", {"recycle_after_items": 1.5}, id="recycle-items-float"),
        pytest.param("recycle_after_items", {"recycle_after_items": "2"}, id="recycle-items-str"),
        pytest.param("recycle_after_items", {"recycle_after_items": 0}, id="recycle-items-zero"),
        pytest.param("recycle_after_items", {"recycle_after_items": -1}, id="recycle-items-negative"),
        pytest.param("recycle_after_failures", {"recycle_after_failures": True}, id="recycle-failures-bool"),
        pytest.param("recycle_after_failures", {"recycle_after_failures": 0}, id="recycle-failures-zero"),
        pytest.param("recycle_after_failures", {"recycle_after_failures": -1}, id="recycle-failures-negative"),
        pytest.param("recycle_after_failures", {"recycle_after_failures": 2.0}, id="recycle-failures-float"),
        pytest.param("recycle_after_seconds", {"recycle_after_seconds": True}, id="recycle-seconds-bool"),
        pytest.param("recycle_after_seconds", {"recycle_after_seconds": "5"}, id="recycle-seconds-str"),
        pytest.param("recycle_after_seconds", {"recycle_after_seconds": 0}, id="recycle-seconds-zero"),
        pytest.param("recycle_after_seconds", {"recycle_after_seconds": -1.0}, id="recycle-seconds-negative"),
        pytest.param("recycle_after_seconds", {"recycle_after_seconds": float("inf")}, id="recycle-seconds-inf"),
        pytest.param("recycle_after_seconds", {"recycle_after_seconds": float("nan")}, id="recycle-seconds-nan"),
        pytest.param("recycle_after_items", {"recycle_after_items": 2}, id="recycle-items-without-factory"),
        pytest.param("recycle_after_seconds", {"recycle_after_seconds": 5.0}, id="recycle-seconds-without-factory"),
        pytest.param("recycle_after_failures", {"recycle_after_failures": 2}, id="recycle-failures-without-factory"),
        pytest.param("scope_check", {"scope_check": lambda resources: True}, id="scope-check-without-factory"),
    ],
)
@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-19"])
def test_WRK_19_invalid_options_raise_before_any_probe_or_claim(_wrk_id,
    tmp_path, caplog, expected_arg, overrides
) -> None:
    queue = _CountingProbeQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0}
    )
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk19-invalid")

    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises((TypeError, ValueError)) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk19-invalid",
                logger=logger,
                on_finish=finishes.append,
                **overrides,
            )

    assert f"run_queue_worker.{expected_arg}" in str(excinfo.value)
    if expected_arg == "max_poll_interval" and "poll_interval" in overrides:
        # The cross-check message names both arguments.
        assert "at least poll_interval" in str(excinfo.value)
    assert queue.probe_calls == 0
    assert queue.next_item_calls == 0
    assert len(finishes) == 1
    assert finishes[0] == QueueWorkerSummary()
    assert finishes[0].stop_reason is None
    aborted_records = [
        record for record in caplog.records
        if record.__dict__.get("event") == "queue_run_aborted"
    ]
    assert len(aborted_records) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-19"])
def test_WRK_19_valid_edge_options_are_accepted(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="only", payload={})
    queue.add(item)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk19-valid",
        poll_interval=2,  # an int is a real number
        max_poll_interval=2,  # equality with poll_interval is accepted
        max_items=1,
        max_duration=30,
    )

    assert summary.stop_reason is QueueWorkerStopReason.MAX_ITEMS
    assert summary.processed == summary.completed == 1
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-20"])
def test_WRK_20_worker_continues_after_step_force_completes_in_flight_item(_wrk_id,
    tmp_path, caplog
) -> None:
    class RecordingQueue(SqliteQueue):
        """SqliteQueue recording every complete/fail attempt by item id."""

        def __init__(self, config) -> None:
            super().__init__(config)
            self.transitions: list[tuple[str, str]] = []

        def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.transitions.append((item_id, "complete"))
            return super().complete(
                item_id, claimed_by=claimed_by, claim_token=claim_token
            )

        def fail(
            self,
            item_id: str,
            *,
            retry: bool = True,
            claimed_by: str,
            claim_token: str,
        ) -> QueueAttemptOutcome:
            self.transitions.append((item_id, "fail"))
            return super().fail(
                item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
            )

    queue = RecordingQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    first = QueueItem(reference="first", payload={}, created_at=_T0)
    second = QueueItem(reference="second", payload={}, created_at=_T0 + timedelta(seconds=1))
    queue.add(first)
    queue.add(second)
    stop_event = threading.Event()
    after_calls: list[str] = []

    def build_transaction(queued: QueueItem) -> Transaction:
        if queued.id == first.id:
            captured = queued

            class ForceCompleteStep(Step):
                def execute(self, ctx: ProcessContext) -> None:
                    queue.complete(
                        captured.id,
                        claimed_by=captured.claimed_by,
                        claim_token=captured.claim_token,
                    )

            steps: list[Step] = [ForceCompleteStep("step", 1)]
        else:
            steps = [_NoopStep("step", 1)]
        return Transaction(reference=queued.reference, steps=steps)

    def after_item(queued, transaction, error) -> None:
        after_calls.append(queued.id)
        if queued.id == second.id:
            stop_event.set()

    logger = logging.getLogger("test.worker.wrk20-full")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=build_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk20-full",
            logger=logger,
            stop_event=stop_event,
            after_item=after_item,
            transaction_db_path=str(tmp_path / "transactions.db"),
            poll_interval=0.05,
        )

    assert summary.processed == 2
    assert summary.completed == 1
    assert summary.failed == 1
    assert summary.lease_lost == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    # The only complete attempt for the lost item is the step's own forced
    # completion; the worker made no complete/fail call for it (the fenced
    # checkpoint after the step recorded the lease loss instead).
    assert [t for t in queue.transitions if t[0] == first.id] == [(first.id, "complete")]
    assert [t for t in queue.transitions if t[0] == second.id] == [(second.id, "complete")]
    # Lease loss skips after_item for the lost item.
    assert after_calls == [second.id]
    stored_second = queue.get_item(second.id)
    assert stored_second is not None and stored_second.status is QueueStatus.SUCCESSFUL
    stored_first = queue.get_item(first.id)
    assert stored_first is not None and stored_first.status is QueueStatus.SUCCESSFUL
    lost_records = [
        record for record in caplog.records
        if record.__dict__.get("event") == "queue_item_lease_lost"
    ]
    assert len(lost_records) == 1
    assert "continuing with the next claim" in lost_records[0].getMessage()
    assert "stopping worker" not in lost_records[0].getMessage()


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_duration_cap_before_far_due_time_never_claims(_wrk_id, tmp_path, monkeypatch) -> None:
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    item = QueueItem(
        reference="far",
        payload={},
        created_at=_T0,
        available_at=_T0 + timedelta(hours=1),
    )
    queue.add(item)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk17-wake-cap",
        poll_interval=1.0,
        max_poll_interval=30.0,
        max_duration=5.0,
    )

    assert summary.stop_reason is QueueWorkerStopReason.MAX_DURATION
    assert queue.next_item_calls == []
    assert clock.monotonic() == pytest.approx(5.0, abs=1e-6)
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_duration_cap_passes_shorter_wake_wait_through(_wrk_id, tmp_path, monkeypatch) -> None:
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    due = _T0 + timedelta(seconds=2)
    item = QueueItem(reference="near", payload={}, created_at=_T0, available_at=due)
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
        worker_id="wrk17-wake-under",
        stop_event=stop_event,
        after_item=after_item,
        poll_interval=1.0,
        max_poll_interval=30.0,
        max_duration=30.0,
    )

    assert summary.completed == 1
    assert queue.next_item_calls
    assert all(at >= due for at in queue.next_item_calls)
    assert (queue.next_item_calls[0] - due).total_seconds() <= 0.25 + 1e-6


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_duration_caps_empty_claim_backoff_waits(_wrk_id, monkeypatch) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    queue = NoProbeQueue(FakeRemoteQueue(), clock=clock)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk17-empty-cap",
        poll_interval=1.0,
        max_poll_interval=30.0,
        max_duration=5.0,
    )

    assert summary.stop_reason is QueueWorkerStopReason.MAX_DURATION
    assert summary.processed == 0
    assert clock.monotonic() == pytest.approx(5.0, abs=1e-6)
    assert sum(clock.sleeps) == pytest.approx(5.0, abs=1e-6)
    assert queue.call_count("next_item") >= 3


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_duration_caps_contended_claim_wait(_wrk_id, tmp_path, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    queue._clock = clock
    item = QueueItem(reference="contended-cap", payload={}, created_at=_T0)
    queue.add(item)

    def always_locked(self, worker_id: str = ""):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(SqliteQueue, "next_item", always_locked)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    logger = logging.getLogger("test.worker.wrk17-contended-cap")

    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk17-contended-cap",
            logger=logger,
            poll_interval=1.0,
            max_poll_interval=30.0,
            max_duration=5.0,
        )

    assert summary.stop_reason is QueueWorkerStopReason.MAX_DURATION
    assert _contended_records(caplog)
    assert clock.monotonic() == pytest.approx(5.0, abs=1e-3)
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_already_expired_at_idle_tail_sleeps_nothing(_wrk_id, monkeypatch) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)

    class AdvancingEmptyQueue(NoProbeQueue):
        def next_item(self, worker_id: str = ""):
            clock.now += timedelta(seconds=100)
            return super().next_item(worker_id)

    queue = AdvancingEmptyQueue(FakeRemoteQueue(), clock=clock)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=_success_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk17-expired-tail",
        poll_interval=1.0,
        max_poll_interval=30.0,
        max_duration=5.0,
    )

    # The claim itself pushed monotonic time past the deadline; the idle
    # tail must not sleep (not even negatively) before the loop-top stop.
    assert summary.stop_reason is QueueWorkerStopReason.MAX_DURATION
    assert clock.sleeps == []
    assert queue.call_count("next_item") == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-20"])
def test_WRK_20_worker_continues_after_force_complete_without_transaction_db(_wrk_id,
    tmp_path, caplog
) -> None:
    class RecordingQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.transitions: list[tuple[str, str]] = []

        def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.transitions.append((item_id, "complete"))
            return super().complete(
                item_id, claimed_by=claimed_by, claim_token=claim_token
            )

        def fail(
            self,
            item_id: str,
            *,
            retry: bool = True,
            claimed_by: str,
            claim_token: str,
        ) -> QueueAttemptOutcome:
            self.transitions.append((item_id, "fail"))
            return super().fail(
                item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
            )

    queue = RecordingQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    first = QueueItem(reference="first", payload={}, created_at=_T0)
    second = QueueItem(reference="second", payload={}, created_at=_T0 + timedelta(seconds=1))
    queue.add(first)
    queue.add(second)
    stop_event = threading.Event()

    def build_transaction(queued: QueueItem) -> Transaction:
        if queued.id == first.id:
            captured = queued

            class ForceCompleteStep(Step):
                def execute(self, ctx: ProcessContext) -> None:
                    queue.complete(
                        captured.id,
                        claimed_by=captured.claimed_by,
                        claim_token=captured.claim_token,
                    )

            steps: list[Step] = [ForceCompleteStep("step", 1)]
        else:
            steps = [_NoopStep("step", 1)]
        return Transaction(reference=queued.reference, steps=steps)

    def after_item(queued, transaction, error) -> None:
        if queued.id == second.id:
            stop_event.set()

    logger = logging.getLogger("test.worker.wrk20-no-txdb")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=build_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk20-no-txdb",
            logger=logger,
            stop_event=stop_event,
            after_item=after_item,
            poll_interval=0.05,
        )

    # Without a transaction database the loss is confirmed at the worker's
    # final fencing complete, which the already-completed row refuses: two
    # recorded complete attempts for the lost item (the step's forced one
    # and the refused fencing attempt), no fail, and the worker continues.
    assert summary.processed == 2
    assert summary.completed == 1
    assert summary.failed == 1
    assert summary.lease_lost == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert [t for t in queue.transitions if t[0] == first.id] == [
        (first.id, "complete"),
        (first.id, "complete"),
    ]
    assert [t for t in queue.transitions if t[0] == second.id] == [(second.id, "complete")]
    stored_first = queue.get_item(first.id)
    assert stored_first is not None and stored_first.status is QueueStatus.SUCCESSFUL
    stored_second = queue.get_item(second.id)
    assert stored_second is not None and stored_second.status is QueueStatus.SUCCESSFUL
    lost_records = [
        record for record in caplog.records
        if getattr(record, "event", None) == "queue_item_lease_lost"
    ]
    assert len(lost_records) == 1
    assert "continuing with the next claim" in lost_records[0].getMessage()


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-17"])
def test_WRK_17_max_duration_exact_deadline_after_item_stops_claiming(_wrk_id,
    tmp_path, monkeypatch
) -> None:
    clock = _FakeClock()
    queue, first, second, _step_type = _wrk17_two_item_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)

    class AdvanceExactlyStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            clock.now += timedelta(seconds=5)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=lambda queued: Transaction(
            reference=queued.reference, steps=[AdvanceExactlyStep("step", 1)]
        ),
        config={},
        credentials=_CREDS,
        worker_id="wrk17-exact",
        poll_interval=1.0,
        max_duration=5.0,
    )

    # Elapsed == max_duration exactly: the >= loop-top check still stops.
    assert summary.stop_reason is QueueWorkerStopReason.MAX_DURATION
    assert summary.processed == summary.completed == 1
    stored_second = queue.get_item(second.id)
    assert stored_second is not None and stored_second.status is QueueStatus.PENDING


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-16"])
def test_WRK_16_max_items_counts_failed_claims(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    items = [
        QueueItem(reference=f"item-{index}", payload={}, created_at=_T0 + timedelta(seconds=index))
        for index in range(3)
    ]
    for item in items:
        queue.add(item)

    def build_transaction(queued: QueueItem) -> Transaction:
        steps: list[Step] = [
            _BusinessFailStep("step", 1) if queued.id == items[1].id else _NoopStep("step", 1)
        ]
        return Transaction(reference=queued.reference, steps=steps)

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=build_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk16-failed-claims",
        poll_interval=0.05,
        max_items=2,
    )

    # max_items counts claims handed to the runner, not completions: the
    # failed second claim still spends the budget.
    assert summary.stop_reason is QueueWorkerStopReason.MAX_ITEMS
    assert summary.processed == 2
    assert summary.completed == 1
    assert summary.failed == summary.terminal_failed == 1
    stored_third = queue.get_item(items[2].id)
    assert stored_third is not None and stored_third.status is QueueStatus.PENDING


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-19"])
def test_WRK_19_option_validation_precedes_transition_arg_validation(_wrk_id, tmp_path) -> None:
    queue = _CountingProbeQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0}
    )
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises((TypeError, ValueError)) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk19-order",
            on_finish=finishes.append,
            poll_interval="bad",
            transition_state_fields=("state",),
        )

    assert "run_queue_worker.poll_interval" in str(excinfo.value)
    assert queue.probe_calls == 0
    assert queue.next_item_calls == 0
    assert len(finishes) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-19"])
def test_WRK_19_no_monotonic_read_when_validation_fails(_wrk_id, tmp_path, monkeypatch) -> None:
    reads: list[int] = []

    def counting_monotonic() -> float:
        reads.append(1)
        return 0.0

    monkeypatch.setattr(worker_module, "_monotonic", counting_monotonic)
    queue = _sqlite_queue(tmp_path)

    with pytest.raises(ValueError, match="max_items"):
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk19-noread",
            max_duration=5.0,
            max_items=0,
        )

    assert reads == []


# ---------------------------------------------------------------------------
# S8: resource scope opened on a claim, idle release, error exit
# ---------------------------------------------------------------------------


class _RecordingScopeManager:
    def __init__(self, factory: "_RecordingScopeFactory", index: int) -> None:
        self._factory = factory
        self.index = index
        self.session = object()
        self.exits: list[tuple[Any, Any, Any]] = []

    def __enter__(self) -> dict[str, object]:
        self._factory.enters.append(self)
        if self._factory.monotonic is not None:
            self._factory.enter_times.append(self._factory.monotonic())
        return {"session": self.session, "scope_index": self.index}

    def __exit__(self, exc_type, exc, tb) -> bool:
        record = (exc_type, exc, tb)
        self.exits.append(record)
        self._factory.exits.append(record)
        if self._factory.monotonic is not None:
            self._factory.exit_times.append(self._factory.monotonic())
        return self._factory.exit_returns_true


class _RecordingScopeFactory:
    def __init__(self, *, monotonic=None, exit_returns_true: bool = False) -> None:
        self.monotonic = monotonic
        self.exit_returns_true = exit_returns_true
        self.calls = 0
        self.enters: list[_RecordingScopeManager] = []
        self.exits: list[tuple[Any, Any, Any]] = []
        self.enter_times: list[float] = []
        self.exit_times: list[float] = []

    def __call__(self) -> _RecordingScopeManager:
        self.calls += 1
        return _RecordingScopeManager(self, self.calls)


def _scope_records(caplog, event: str) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if getattr(record, "event", None) == event
    ]


def _released_records(caplog, reason: str) -> list[logging.LogRecord]:
    return [
        record
        for record in _scope_records(caplog, "resource_scope_released")
        if getattr(record, "reason", None) == reason
    ]


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-22"])
def test_WRK_22_scope_opened_on_first_claim_and_shared_shallow_copy(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    items = [
        QueueItem(reference="one", payload={}),
        QueueItem(reference="two", payload={}),
    ]
    calls_at_arrival: list[int] = []
    seen: list[dict[str, object]] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            seen.append(ctx.resources)
            if len(seen) == 1:
                ctx.resources["leaked"] = "x"

    def add_items(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 2:
            calls_at_arrival.append(factory.calls)
            for item in items:
                queue.add(item)

    clock.on_sleep = add_items
    logger = logging.getLogger("test.worker.wrk22")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk22",
            logger=logger,
            resource_scope_factory=factory,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=2,
        )

    # No scope was opened for the two empty polls before the items arrived.
    assert calls_at_arrival == [0]
    assert factory.calls == 1
    assert summary.scopes_entered == 1
    assert summary.processed == summary.completed == 2
    assert len(factory.enters) == 1
    session = factory.enters[0].session
    assert seen[0]["session"] is session
    assert seen[1]["session"] is session
    assert seen[0]["scope_index"] == seen[1]["scope_index"] == 1
    # Each item got its own shallow copy: the top-level key added by the
    # first step does not reach the second item, but the session is shared.
    assert seen[0] is not seen[1]
    assert "leaked" in seen[0]
    assert "leaked" not in seen[1]
    assert len(_scope_records(caplog, "resource_scope_acquired")) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_default_release_on_first_empty_poll_then_fresh_scope(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    first = QueueItem(reference="first", payload={})
    second = QueueItem(reference="second", payload={})
    queue.add(first)
    sessions: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            sessions.append(ctx.resources["session"])

    def add_second(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            queue.add(second)

    clock.on_sleep = add_second
    logger = logging.getLogger("test.worker.wrk23-default")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk23-default",
            logger=logger,
            resource_scope_factory=factory,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=2,
        )

    assert factory.calls == 2
    assert summary.scopes_entered == 2
    assert sessions[0] is factory.enters[0].session
    assert sessions[1] is factory.enters[1].session
    assert sessions[1] is not sessions[0]
    # The first scope was released on the first empty poll (default 0.0),
    # before any idle sleep advanced the clock.
    assert factory.enters[0].exits == [(None, None, None)]
    assert factory.exit_times[0] == 0.0
    assert len(_released_records(caplog, "idle")) == 1
    assert len(_released_records(caplog, "stop")) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_grace_period_keeps_scope_then_releases_after_idle_grace(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    first = QueueItem(reference="first", payload={})
    second = QueueItem(reference="second", payload={})
    third = QueueItem(reference="third", payload={})
    queue.add(first)
    added: set[str] = set()
    step_times: list[float] = []
    step_sessions: list[object] = []
    exits_at_step: list[int] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            step_times.append(clock.monotonic())
            step_sessions.append(ctx.resources["session"])
            exits_at_step.append(len(factory.exits))

    def on_sleep(fake_clock: _FakeClock) -> None:
        if "second" not in added and fake_clock.monotonic() >= 9.0:
            added.add("second")
            queue.add(second)
        if "third" not in added and factory.exits:
            added.add("third")
            queue.add(third)

    clock.on_sleep = on_sleep
    logger = logging.getLogger("test.worker.wrk23-grace")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk23-grace",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=10.0,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=3,
        )

    assert summary.processed == summary.completed == 3
    # The second item arrived at t >= 9, still inside the 10s grace period:
    # no exit had happened and it reused the first scope.
    assert 9.0 <= step_times[1] < 10.0
    assert exits_at_step[1] == 0
    assert step_sessions[0] is step_sessions[1]
    # After the second item, idle polls kept the scope until 10s had passed
    # since the first empty poll after it; the third item got a fresh scope.
    assert factory.calls == 2
    assert summary.scopes_entered == 2
    assert step_sessions[2] is not step_sessions[0]
    assert step_sessions[2] is factory.enters[1].session
    assert factory.enters[0].exits == [(None, None, None)]
    exit_elapsed = factory.exit_times[0] - step_times[1]
    assert 10.0 - 1e-6 <= exit_elapsed < 10.6
    assert len(_released_records(caplog, "idle")) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_idle_release_time_caps_the_wait(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 2
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    queue.add(QueueItem(reference="only", payload={}))
    logger = logging.getLogger("test.worker.wrk23-capped-wait")

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk23-capped",
            logger=logger,
            stop_event=stop_event,
            resource_scope_factory=factory,
            release_scope_after_idle=3.0,
            poll_interval=30.0,
            max_poll_interval=30.0,
        )

    # The first idle wait is capped at the 3s release moment, not the
    # ~22.5-30s backoff wait; the scope is released then, at t=3.
    assert clock.sleeps[0] == 3.0
    assert len(clock.sleeps) == 2
    assert clock.sleeps[1] > 3.0
    assert factory.calls == 1
    assert summary.scopes_entered == 1
    assert summary.processed == summary.completed == 1
    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert factory.enters[0].exits == [(None, None, None)]
    assert factory.exit_times[0] == pytest.approx(3.0, abs=1e-6)
    assert len(_released_records(caplog, "idle")) == 1
    assert _released_records(caplog, "stop") == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-29"])
def test_WRK_29_none_release_keeps_one_scope_for_the_run(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    items = [
        QueueItem(reference="one", payload={}),
        QueueItem(reference="two", payload={}),
    ]
    third = QueueItem(reference="three", payload={})
    for item in items:
        queue.add(item)
    sessions: list[object] = []
    stop_event = threading.Event()

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            sessions.append(ctx.resources["session"])

    def add_third(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 2:
            queue.add(third)

    clock.on_sleep = add_third

    def after_item(queued, transaction, error) -> None:
        if queued.id == third.id:
            stop_event.set()

    logger = logging.getLogger("test.worker.wrk29")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk29",
            logger=logger,
            stop_event=stop_event,
            after_item=after_item,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            poll_interval=0.5,
            max_poll_interval=0.5,
        )

    assert summary.processed == summary.completed == 3
    assert factory.calls == 1
    assert summary.scopes_entered == 1
    assert all(session is factory.enters[0].session for session in sessions)
    # The only exit is the stop release at the end of the run.
    assert factory.enters[0].exits == [(None, None, None)]
    assert len(_released_records(caplog, "stop")) == 1
    assert _released_records(caplog, "idle") == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-29"])
def test_WRK_29_stop_event_releases_open_scope_once(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    queue.add(QueueItem(reference="only", payload={}))
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    logger = logging.getLogger("test.worker.wrk29-stop")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk29-stop",
            logger=logger,
            stop_event=stop_event,
            after_item=after_item,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            poll_interval=0.5,
            max_poll_interval=0.5,
        )

    assert summary.stop_reason is QueueWorkerStopReason.STOP_EVENT
    assert factory.calls == 1
    assert factory.enters[0].exits == [(None, None, None)]
    assert len(_released_records(caplog, "stop")) == 1
    assert _released_records(caplog, "idle") == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_ordinary_error_exits_scope_once_with_error(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue_inner_item = QueueItem(reference="first", payload={})
    inner.add(queue_inner_item)
    sentinel = RuntimeError("claim boom")

    class RaisingSecondClaimQueue(NoProbeQueue):
        def __init__(self) -> None:
            super().__init__(inner, clock=clock)
            self.claims = 0

        def next_item(self, worker_id: str = ""):
            self.claims += 1
            if self.claims == 2:
                raise sentinel
            return super().next_item(worker_id)

    queue = RaisingSecondClaimQueue()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk32-ordinary")

    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk32-ordinary",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=factory,
                poll_interval=0.5,
                max_poll_interval=0.5,
            )

    assert excinfo.value is sentinel
    assert factory.calls == 1
    assert len(factory.enters[0].exits) == 1
    exc_type, exc, tb = factory.enters[0].exits[0]
    assert exc_type is RuntimeError
    assert exc is sentinel
    assert isinstance(exc, RuntimeError)
    assert tb is not None
    assert len(_released_records(caplog, "error")) == 1
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None
    assert finishes[0].scopes_entered == 1
    assert finishes[0].processed == finishes[0].completed == 1


def _run_scope_sink_scenario(tmp_path, factory: _RecordingScopeFactory):
    queue = _sqlite_queue(tmp_path)
    first = QueueItem(reference="sink-first", payload={})
    second = QueueItem(reference="sink-second", payload={})
    queue.add(first)
    queue.add(second)
    boom = RuntimeError("sink failed")
    finishes: list[QueueWorkerSummary] = []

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
            worker_id="wrk32-sink",
            logger=logging.getLogger("test.worker.wrk32-sink"),
            on_finish=finishes.append,
            transition_sink=sink,
            resource_scope_factory=factory,
            poll_interval=0.05,
        )
    return excinfo, finishes, boom, queue, first


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_sink_error_exits_scope_with_original_and_unwraps(_wrk_id,
    tmp_path, caplog
) -> None:
    factory = _RecordingScopeFactory()
    logger = logging.getLogger("test.worker.wrk32-sink")
    with caplog.at_level(logging.INFO, logger=logger.name):
        excinfo, finishes, boom, queue, first = _run_scope_sink_scenario(
            tmp_path, factory
        )

    assert excinfo.value is boom
    assert_no_sink_wrapper(excinfo.value)
    assert factory.calls == 1
    assert len(factory.enters[0].exits) == 1
    exc_type, exc, tb = factory.enters[0].exits[0]
    assert exc_type is RuntimeError
    assert exc is boom
    assert tb is not None
    assert len(_released_records(caplog, "error")) == 1
    assert len(finishes) == 1
    summary = finishes[0]
    assert summary.stop_reason is None
    assert summary.scopes_entered == 1
    assert (summary.processed, summary.completed, summary.failed) == (1, 0, 1)
    assert summary.retry_scheduled == 1
    stored = queue.get_item(first.id)
    assert stored is not None and stored.status is QueueStatus.PENDING


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_suppressing_exit_does_not_suppress_sink_error(_wrk_id,
    tmp_path, caplog
) -> None:
    factory = _RecordingScopeFactory(exit_returns_true=True)
    logger = logging.getLogger("test.worker.wrk32-sink")
    with caplog.at_level(logging.INFO, logger=logger.name):
        excinfo, finishes, boom, queue, first = _run_scope_sink_scenario(
            tmp_path, factory
        )

    assert excinfo.value is boom
    assert_no_sink_wrapper(excinfo.value)
    assert factory.calls == 1
    assert len(factory.enters[0].exits) == 1
    exc_type, exc, tb = factory.enters[0].exits[0]
    assert exc_type is RuntimeError
    assert exc is boom
    assert tb is not None
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None


# ---------------------------------------------------------------------------
# S8 fix-pass pins: yield variants, idle tails, raising exit, fatal, grace
# origin, build ordering, log shape
# ---------------------------------------------------------------------------

class _BadYieldManager:
    def __init__(self) -> None:
        self.exits: list[tuple[Any, Any, Any]] = []

    def __enter__(self):
        return "not-a-dict"

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.exits.append((exc_type, exc, tb))
        return False


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-22"])
def test_WRK_22_bad_scope_yield_exits_once_with_type_error(_wrk_id, tmp_path, caplog) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="bad-yield", payload={})
    queue.add(item)
    manager = _BadYieldManager()
    builds: list[str] = []

    def build_transaction(queued: QueueItem) -> Transaction:
        builds.append(queued.reference)
        return Transaction(reference=queued.reference, steps=[_NoopStep("step", 1)])

    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk22-bad-yield")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(TypeError):
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=build_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk22-bad-yield",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=lambda: manager,
                poll_interval=0.05,
            )

    # The scope was entered (counted) but no transaction was built; the
    # single exit carries the TypeError and is logged as an error release.
    assert builds == []
    assert len(manager.exits) == 1
    exc_type, exc, _tb = manager.exits[0]
    assert exc_type is TypeError
    assert isinstance(exc, TypeError)
    assert len(finishes) == 1
    assert finishes[0].scopes_entered == 1
    assert _scope_records(caplog, "resource_scope_acquired") == []
    error_releases = _released_records(caplog, "error")
    assert len(error_releases) == 1
    # WRK-30: the entry failure failed the item for retry before the
    # TypeError propagated to the caller.
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING
    assert stored.retry_count == 1
    assert finishes[0].failed == 1
    assert finishes[0].retry_scheduled == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-22"])
def test_WRK_22_none_scope_yield_runs_items_with_empty_resources(_wrk_id, tmp_path, caplog) -> None:
    class NoneYieldManager:
        def __init__(self) -> None:
            self.exits = 0

        def __enter__(self):
            return None

        def __exit__(self, exc_type, exc, tb) -> bool:
            self.exits += 1
            return False

    manager = NoneYieldManager()
    calls: list[int] = []

    def factory():
        calls.append(1)
        return manager

    queue = _sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="one", payload={}, created_at=_T0))
    queue.add(QueueItem(reference="two", payload={}, created_at=_T0 + timedelta(seconds=1)))
    seen: list[dict[str, object]] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            seen.append(ctx.resources)

    logger = logging.getLogger("test.worker.wrk22-none-yield")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk22-none-yield",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            poll_interval=0.05,
            max_items=2,
        )

    assert summary.processed == summary.completed == 2
    assert summary.scopes_entered == 1
    assert calls == [1]
    assert seen == [{}, {}]
    assert manager.exits == 1
    acquired = _scope_records(caplog, "resource_scope_acquired")
    assert len(acquired) == 1
    assert getattr(acquired[0], "resource_count", None) == 0
    assert getattr(acquired[0], "resource_names", None) == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_idle_release_on_probe_wait_tail(_wrk_id, tmp_path, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    queue.add(QueueItem(reference="one", payload={}, created_at=_T0))
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 4
    logger = logging.getLogger("test.worker.wrk23-probe-tail")

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk23-probe-tail",
            logger=logger,
            stop_event=stop_event,
            resource_scope_factory=factory,
            release_scope_after_idle=2.0,
            poll_interval=1.0,
            max_poll_interval=30.0,
        )

    # One real claim (the item), then probe-only idle polls released the
    # scope at the grace moment on the poller-wait tail.
    assert summary.processed == summary.completed == 1
    assert len(queue.next_item_calls) == 1
    assert factory.calls == 1
    assert len(factory.enters[0].exits) == 1
    assert factory.enters[0].exits[0] == (None, None, None)
    assert len(_released_records(caplog, "idle")) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_idle_release_on_contended_claim_tail(_wrk_id, tmp_path, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    queue._clock = clock
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    queue.add(QueueItem(reference="one", payload={}, created_at=_T0))
    queue.add(QueueItem(reference="two", payload={}, created_at=_T0 + timedelta(seconds=1)))
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    real_next_item = SqliteQueue.next_item
    armed = {"on": False}
    calls: list[int] = []

    def flaky_next_item(self, worker_id: str = ""):
        calls.append(1)
        if armed["on"] and len(calls) <= 4:
            # first item consumed call 1; calls 2-4 are the contended poll
            raise sqlite3.OperationalError("database is locked")
        return real_next_item(self, worker_id)

    monkeypatch.setattr(SqliteQueue, "next_item", flaky_next_item)
    stop_event = threading.Event()
    exits_at_second: list[int] = []

    def after_item(queued, transaction, error) -> None:
        if queued.reference == "one":
            armed["on"] = True
        else:
            exits_at_second.append(len(factory.exits))
            stop_event.set()

    logger = logging.getLogger("test.worker.wrk23-contended-tail")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk23-contended-tail",
            logger=logger,
            stop_event=stop_event,
            after_item=after_item,
            resource_scope_factory=factory,
            release_scope_after_idle=0.0,
            poll_interval=1.0,
            max_poll_interval=30.0,
        )

    assert summary.processed == summary.completed == 2
    # The contended poll released the first scope before the second item
    # was claimed into a fresh scope.
    assert exits_at_second == [1]
    assert factory.calls == 2
    assert len(_released_records(caplog, "idle")) == 1
    assert _contended_records(caplog)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_raising_exit_during_error_exit_notes_cleanup_and_reraises_primary(_wrk_id) -> None:
    clock = _FakeClock()
    sentinel = RuntimeError("second claim boom")
    cleanup = RuntimeError("scope exit boom")

    class RaisingExitManager:
        def __init__(self) -> None:
            self.exits: list[tuple[Any, Any, Any]] = []

        def __enter__(self) -> dict[str, object]:
            return {"session": object()}

        def __exit__(self, exc_type, exc, tb) -> bool:
            self.exits.append((exc_type, exc, tb))
            if exc_type is not None:
                raise cleanup
            return False

    manager = RaisingExitManager()
    inner = FakeRemoteQueue()
    inner.add(QueueItem(reference="one", payload={}))
    queue = NoProbeQueue(inner, clock=clock)
    claim_calls: list[int] = []
    real_next_item = queue.next_item

    def flaky_next_item(worker_id: str = ""):
        claim_calls.append(1)
        if len(claim_calls) == 2:
            raise sentinel
        return real_next_item(worker_id)

    queue.next_item = flaky_next_item
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(RuntimeError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk32-raising-exit",
            on_finish=finishes.append,
            resource_scope_factory=lambda: manager,
            release_scope_after_idle=None,
            poll_interval=0.05,
        )

    assert excinfo.value is sentinel
    assert any("resource_scope cleanup also raised" in note for note in sentinel.__notes__)
    assert manager.exits and manager.exits[0][1] is sentinel
    assert len(finishes) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_fatal_signal_in_step_exits_scope_once_and_propagates(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="fatal", payload={}, created_at=_T0)
    queue.add(item)
    factory = _RecordingScopeFactory(exit_returns_true=True)
    fatal = KeyboardInterrupt()

    class FatalStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            raise fatal

    finishes: list[QueueWorkerSummary] = []
    with pytest.raises(KeyboardInterrupt) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[FatalStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk32-fatal",
            on_finish=finishes.append,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            poll_interval=0.05,
        )

    assert excinfo.value is fatal
    assert len(factory.enters) == 1
    assert len(factory.enters[0].exits) == 1
    exc_type, exc, _tb = factory.enters[0].exits[0]
    assert exc_type is KeyboardInterrupt
    assert exc is fatal
    assert len(finishes) == 1
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.IN_PROGRESS


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_grace_measured_from_first_empty_poll_after_long_item(_wrk_id, monkeypatch) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    inner = FakeRemoteQueue()
    first = QueueItem(reference="long", payload={})
    second = QueueItem(reference="second", payload={})
    inner.add(first)
    queue = NoProbeQueue(inner, clock=clock)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    factory_calls_at_steps: list[int] = []

    class LongStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            factory_calls_at_steps.append(factory.calls)
            clock.now += timedelta(seconds=100)

    def add_second(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            inner.add(second)

    clock.on_sleep = add_second
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 8

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=lambda queued: Transaction(
            reference=queued.reference,
            steps=[LongStep("step", 1)] if queued.id == first.id else [_NoopStep("step", 1)],
        ),
        config={},
        credentials=_CREDS,
        worker_id="wrk23-grace-origin",
        stop_event=stop_event,
        resource_scope_factory=factory,
        release_scope_after_idle=10.0,
        poll_interval=1.0,
        max_poll_interval=30.0,
    )

    # The first item's step advanced monotonic time by 100s, far beyond the
    # 10s grace — but the grace runs from the first empty poll after it, so
    # the second item still joins the same scope.
    assert factory_calls_at_steps == [1]
    assert factory.calls == 1
    assert summary.processed == summary.completed == 2
    assert len(factory.enters[0].exits) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-22"])
def test_WRK_22_scope_entered_before_build_transaction(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="one", payload={}, created_at=_T0))
    factory = _RecordingScopeFactory()
    entered_at_build: list[bool] = []

    def build_transaction(queued: QueueItem) -> Transaction:
        entered_at_build.append(len(factory.enters) == 1)
        return Transaction(reference=queued.reference, steps=[_NoopStep("step", 1)])

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=build_transaction,
        config={},
        credentials=_CREDS,
        worker_id="wrk22-build-order",
        resource_scope_factory=factory,
        release_scope_after_idle=None,
        poll_interval=0.05,
        max_items=1,
    )

    assert entered_at_build == [True]
    assert summary.completed == 1


# ---------------------------------------------------------------------------
# S9: recycling by items / age / failures in a row / health, no scope leak
# ---------------------------------------------------------------------------


def _released_reasons(caplog) -> list[str]:
    return [
        str(getattr(record, "reason", ""))
        for record in _scope_records(caplog, "resource_scope_released")
    ]


def _unhealthy_records(caplog) -> list[logging.LogRecord]:
    return _scope_records(caplog, "resource_scope_unhealthy")


class _NestedScopeManager:
    def __init__(self) -> None:
        self.exits: list[tuple[Any, Any, Any]] = []

    def __enter__(self) -> dict[str, object]:
        return {"session": {"mutated": False}}

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.exits.append((exc_type, exc, tb))
        return False


class _NestedScopeFactory:
    def __init__(self) -> None:
        self.calls = 0
        self.managers: list[_NestedScopeManager] = []

    def __call__(self) -> _NestedScopeManager:
        self.calls += 1
        manager = _NestedScopeManager()
        self.managers.append(manager)
        return manager


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-24"])
def test_WRK_24_recycle_after_items_recycles_every_n_items(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    for index in range(5):
        queue.add(QueueItem(reference=f"item-{index}", payload={}))
    indices: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    logger = logging.getLogger("test.worker.wrk24")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk24",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_items=2,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=5,
        )

    assert factory.calls == 3
    assert indices == [1, 1, 2, 2, 3]
    assert _released_reasons(caplog) == ["items", "items", "stop"]
    assert summary.scopes_entered == 3
    assert summary.processed == summary.completed == 5


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-25"])
def test_WRK_25_recycle_after_seconds_recycles_on_age_at_settle(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    for index in range(3):
        queue.add(QueueItem(reference=f"item-{index}", payload={}))
    indices: list[object] = []

    class AdvanceStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])
            clock.now += timedelta(seconds=6)

    logger = logging.getLogger("test.worker.wrk25")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[AdvanceStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk25",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_seconds=10.0,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=3,
        )

    # Item 1 settles at +6s (kept), item 2 at +12s (recycled for age),
    # item 3 opens the second scope.
    assert indices == [1, 1, 2]
    assert factory.calls == 2
    assert _released_reasons(caplog) == ["age", "stop"]
    assert summary.scopes_entered == 2
    assert summary.processed == summary.completed == 3


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-26"])
def test_WRK_26_recycle_after_failures_in_a_row_mixing_fail_and_lease_loss(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    items = [
        QueueItem(reference="fail-1", payload={}),
        QueueItem(reference="success-1", payload={}),
        QueueItem(reference="fail-2", payload={}),
        QueueItem(reference="lease-lost", payload={}),
        QueueItem(reference="success-2", payload={}),
    ]
    for item in items:
        queue.add(item)
    fail_ids = {items[0].id, items[2].id}
    indices: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    class RecordingFailStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])
            raise BusinessException("bad data", action=self.name)

    class RecordingLeaseLostStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])
            # Arm the one-shot lease loss for this item's own completion,
            # which the worker attempts right after this step succeeds.
            inner.fail_next(
                "complete", QueueLeaseLostError("lost during complete")
            )

    def build_transaction(queued: QueueItem) -> Transaction:
        if queued.id in fail_ids:
            step: Step = RecordingFailStep("step", 1)
        elif queued.id == items[3].id:
            step = RecordingLeaseLostStep("step", 1)
        else:
            step = RecordingStep("step", 1)
        return Transaction(reference=queued.reference, steps=[step])

    logger = logging.getLogger("test.worker.wrk26")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=build_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk26",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_failures=2,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=5,
        )

    # Fail(1), success(reset), fail(1), lease-lost(2 -> recycle), success.
    assert indices == [1, 1, 1, 1, 2]
    assert factory.calls == 2
    assert _released_reasons(caplog) == ["failures", "stop"]
    assert summary.processed == 5
    assert summary.completed == 2
    assert summary.failed == 3
    assert summary.lease_lost == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-27"])
def test_WRK_27_scope_check_false_recycles_unhealthy_and_gets_copy(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    for index in range(3):
        queue.add(QueueItem(reference=f"item-{index}", payload={}))
    seen: list[dict[str, object]] = []
    checks: list[int] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            seen.append(ctx.resources)

    def scope_check(resources: dict[str, object]) -> bool:
        checks.append(1)
        resources["check_key"] = "mutated-by-check"
        return len(checks) != 2

    logger = logging.getLogger("test.worker.wrk27-false")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk27-false",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            scope_check=scope_check,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=3,
        )

    assert [resources["scope_index"] for resources in seen] == [1, 1, 2]
    assert factory.calls == 2
    assert summary.processed == summary.completed == 3
    assert len(checks) == 3
    # The check received a copy: its mutation never reached the stored
    # resources, so the second item in the same scope lacks the key.
    assert "check_key" not in seen[0]
    assert "check_key" not in seen[1]
    unhealthy = _unhealthy_records(caplog)
    assert len(unhealthy) == 1
    assert unhealthy[0].levelno == logging.WARNING
    assert getattr(unhealthy[0], "worker_id", None) == "wrk27-false"
    assert "unhealthy" in unhealthy[0].getMessage().lower()
    assert _released_reasons(caplog) == ["unhealthy", "stop"]


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-27"])
def test_WRK_27_scope_check_raising_recycles_unhealthy_outcome_unchanged(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    for index in range(2):
        queue.add(QueueItem(reference=f"item-{index}", payload={}))
    indices: list[object] = []
    checks: list[int] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    def scope_check(resources: dict[str, object]) -> bool:
        checks.append(1)
        if len(checks) == 1:
            raise RuntimeError("scope is broken")
        return True

    logger = logging.getLogger("test.worker.wrk27-raises")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk27-raises",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            scope_check=scope_check,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=2,
        )

    assert indices == [1, 2]
    assert factory.calls == 2
    assert summary.processed == summary.completed == 2
    assert len(checks) == 2
    unhealthy = _unhealthy_records(caplog)
    assert len(unhealthy) == 1
    assert unhealthy[0].levelno == logging.WARNING
    assert getattr(unhealthy[0], "worker_id", None) == "wrk27-raises"
    assert "scope is broken" in unhealthy[0].getMessage()
    assert getattr(unhealthy[0], "error", None) == "scope is broken"
    assert unhealthy[0].exc_info is not None
    assert unhealthy[0].exc_info[0] is RuntimeError
    assert _released_reasons(caplog) == ["unhealthy", "stop"]


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-27"])
def test_WRK_27_scope_check_fatal_signal_propagates_and_exits_scope_once(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    queue.add(QueueItem(reference="only", payload={}))
    sentinel = KeyboardInterrupt()

    def scope_check(resources: dict[str, object]) -> bool:
        raise sentinel

    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk27-fatal")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(KeyboardInterrupt) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk27-fatal",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=factory,
                release_scope_after_idle=None,
                scope_check=scope_check,
                poll_interval=0.5,
                max_poll_interval=0.5,
                max_items=1,
            )

    assert excinfo.value is sentinel
    assert factory.calls == 1
    assert len(factory.enters[0].exits) == 1
    exc_type, exc, _tb = factory.enters[0].exits[0]
    assert exc_type is KeyboardInterrupt
    assert exc is sentinel
    assert _unhealthy_records(caplog) == []
    assert len(finishes) == 1
    assert finishes[0].processed == finishes[0].completed == 1


def _nested_mutation_step(
    sessions: list[Any], mutated_at_entry: list[object], has_new_key: list[bool]
) -> Step:
    class MutatingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            session = ctx.resources["session"]
            assert isinstance(session, dict)
            sessions.append(session)
            mutated_at_entry.append(session["mutated"])
            has_new_key.append("new_key" in ctx.resources)
            if len(sessions) == 1:
                session["mutated"] = True
                ctx.resources["new_key"] = 1

    return MutatingStep("step", 1)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-28"])
def test_WRK_28_recycled_scope_objects_never_reach_later_item(_wrk_id, monkeypatch) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _NestedScopeFactory()
    for index in range(2):
        queue.add(QueueItem(reference=f"item-{index}", payload={}))
    sessions: list[Any] = []
    mutated_at_entry: list[object] = []
    has_new_key: list[bool] = []

    summary = run_queue_worker(
        queue=queue,
        engine=Engine(),
        build_transaction=lambda queued: Transaction(
            reference=queued.reference,
            steps=[
                _nested_mutation_step(sessions, mutated_at_entry, has_new_key)
            ],
        ),
        config={},
        credentials=_CREDS,
        worker_id="wrk28-recycle",
        resource_scope_factory=factory,
        release_scope_after_idle=None,
        recycle_after_items=1,
        poll_interval=0.5,
        max_poll_interval=0.5,
        max_items=2,
    )

    assert summary.processed == summary.completed == 2
    assert factory.calls == 2
    assert sessions[0]["mutated"] is True
    assert sessions[1] is not sessions[0]
    assert sessions[1]["mutated"] is False
    assert mutated_at_entry == [False, False]
    assert has_new_key == [False, False]


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-28"])
def test_WRK_28_idle_released_scope_objects_never_reach_later_item(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _NestedScopeFactory()
    first = QueueItem(reference="first", payload={})
    second = QueueItem(reference="second", payload={})
    queue.add(first)
    sessions: list[Any] = []
    mutated_at_entry: list[object] = []
    has_new_key: list[bool] = []

    def add_second(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            queue.add(second)

    clock.on_sleep = add_second
    logger = logging.getLogger("test.worker.wrk28-idle")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference,
                steps=[
                    _nested_mutation_step(
                        sessions, mutated_at_entry, has_new_key
                    )
                ],
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk28-idle",
            logger=logger,
            resource_scope_factory=factory,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=2,
        )

    assert summary.processed == summary.completed == 2
    assert factory.calls == 2
    assert sessions[0]["mutated"] is True
    assert sessions[1] is not sessions[0]
    assert sessions[1]["mutated"] is False
    assert mutated_at_entry == [False, False]
    assert has_new_key == [False, False]
    assert _released_reasons(caplog) == ["idle", "stop"]


# ---------------------------------------------------------------------------
# S9 fix-pass pins: precedence collisions, failed-settle health, exact age
# boundary, streak lifecycle, final-item recycle, non-bool check results
# ---------------------------------------------------------------------------

def _precedence_queue(clock, items):
    inner = FakeRemoteQueue()
    for item in items:
        inner.add(item)
    return inner, NoProbeQueue(inner, clock=clock)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-27"])
def test_WRK_27_unhealthy_beats_items_failures_and_age_on_failed_settle(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [
        QueueItem(reference="bad-first", payload={}),
        QueueItem(reference="next", payload={}),
    ]
    inner, queue = _precedence_queue(clock, items)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    indices: list[object] = []

    class AdvanceAndFailStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])
            clock.now += timedelta(seconds=100)
            raise BusinessException("bad data", action=self.name)

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    def build_transaction(queued: QueueItem) -> Transaction:
        step: Step = (
            AdvanceAndFailStep("step", 1) if queued.id == items[0].id else RecordingStep("step", 1)
        )
        return Transaction(reference=queued.reference, steps=[step])

    logger = logging.getLogger("test.worker.wrk27-precedence-unhealthy")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=build_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk27-prec-unhealthy",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_items=1,
            recycle_after_seconds=10.0,
            recycle_after_failures=1,
            scope_check=lambda resources: False,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=2,
        )

    # The failed first item qualifies for every recycle reason; unhealthy
    # wins, its failure outcome is unchanged, and the next item gets a
    # fresh scope (whose own settle is unhealthy again under the same
    # always-False check, leaving no scope for a stop release).
    assert _released_reasons(caplog) == ["unhealthy", "unhealthy"]
    assert indices == [1, 2]
    assert summary.processed == 2
    assert summary.completed == 1
    assert summary.failed == summary.terminal_failed == 1
    assert summary.lease_lost == 0
    unhealthy = [
        r for r in caplog.records
        if getattr(r, "event", None) == "resource_scope_unhealthy"
    ]
    assert len(unhealthy) == 2


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-24"])
def test_WRK_24_items_beats_failures_and_age_on_failed_settle(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [
        QueueItem(reference="bad-first", payload={}),
        QueueItem(reference="next", payload={}),
    ]
    inner, queue = _precedence_queue(clock, items)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)

    class AdvanceAndFailStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            clock.now += timedelta(seconds=100)
            raise BusinessException("bad data", action=self.name)

    def build_transaction(queued: QueueItem) -> Transaction:
        step: Step = (
            AdvanceAndFailStep("step", 1) if queued.id == items[0].id else _NoopStep("step", 1)
        )
        return Transaction(reference=queued.reference, steps=[step])

    logger = logging.getLogger("test.worker.wrk24-precedence-items")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=build_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk24-prec-items",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_items=1,
            recycle_after_seconds=10.0,
            recycle_after_failures=1,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=2,
        )

    # Healthy failed item qualifying for items+failures+age: items wins,
    # and the failed claim counted toward the items limit. The second
    # item's settle recycles by items again, leaving no scope for a stop
    # release.
    assert _released_reasons(caplog) == ["items", "items"]
    assert factory.calls == 2
    assert summary.failed == summary.terminal_failed == 1
    assert summary.completed == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-26"])
def test_WRK_26_failures_beats_age_on_failed_settle(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [
        QueueItem(reference="bad-first", payload={}),
        QueueItem(reference="next", payload={}),
    ]
    inner, queue = _precedence_queue(clock, items)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)

    class AdvanceAndFailStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            clock.now += timedelta(seconds=100)
            raise BusinessException("bad data", action=self.name)

    def build_transaction(queued: QueueItem) -> Transaction:
        step: Step = (
            AdvanceAndFailStep("step", 1) if queued.id == items[0].id else _NoopStep("step", 1)
        )
        return Transaction(reference=queued.reference, steps=[step])

    logger = logging.getLogger("test.worker.wrk26-precedence-failures")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=build_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk26-prec-failures",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_items=99,
            recycle_after_seconds=10.0,
            recycle_after_failures=1,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=2,
        )

    assert _released_reasons(caplog) == ["failures", "stop"]
    assert factory.calls == 2
    assert summary.failed == 1
    assert summary.completed == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-25"])
def test_WRK_25_age_recycles_at_exact_boundary_but_not_before(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [
        QueueItem(reference="first", payload={}),
        QueueItem(reference="second", payload={}),
        QueueItem(reference="third", payload={}),
    ]
    inner, queue = _precedence_queue(clock, items)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    advances = {items[0].id: 9, items[1].id: 1, items[2].id: 0}
    indices: list[object] = []

    def build_transaction(queued: QueueItem) -> Transaction:
        advance = advances[queued.id]

        class AdvanceStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                indices.append(ctx.resources["scope_index"])
                clock.now += timedelta(seconds=advance)

        return Transaction(reference=queued.reference, steps=[AdvanceStep("step", 1)])

    logger = logging.getLogger("test.worker.wrk25-boundary")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=build_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk25-boundary",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_seconds=10,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=3,
        )

    # Settles at +9 (kept), +10 exactly (recycled), then a fresh scope.
    assert indices == [1, 1, 2]
    assert _released_reasons(caplog) == ["age", "stop"]
    assert summary.completed == 3


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-26"])
def test_WRK_26_failure_streak_forgotten_after_recycle(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [QueueItem(reference=f"item-{index}", payload={}) for index in range(4)]
    inner, queue = _precedence_queue(clock, items)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    fail_ids = {items[0].id, items[1].id, items[2].id}
    indices: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    class RecordingFailStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])
            raise BusinessException("bad data", action=self.name)

    def build_transaction(queued: QueueItem) -> Transaction:
        step: Step = (
            RecordingFailStep("step", 1) if queued.id in fail_ids else RecordingStep("step", 1)
        )
        return Transaction(reference=queued.reference, steps=[step])

    logger = logging.getLogger("test.worker.wrk26-streak-reset")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=build_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk26-streak-reset",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_failures=2,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=4,
        )

    # fail, fail (recycle), fail (streak one in the new scope — no recycle),
    # success still in the second scope.
    assert indices == [1, 1, 2, 2]
    assert factory.calls == 2
    assert _released_reasons(caplog) == ["failures", "stop"]
    assert summary.failed == 3
    assert summary.completed == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-24"])
def test_WRK_24_recycle_on_final_item_has_no_trailing_stop_release(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [QueueItem(reference=f"item-{index}", payload={}) for index in range(4)]
    inner, queue = _precedence_queue(clock, items)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    logger = logging.getLogger("test.worker.wrk24-final-item")

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk24-final",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            recycle_after_items=2,
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=4,
        )

    # The recycle on the last item is the final release: no trailing
    # "stop" release for a scope that was never re-entered.
    assert _released_reasons(caplog) == ["items", "items"]
    assert factory.calls == 2
    assert all(len(manager.exits) == 1 for manager in factory.enters)
    assert summary.completed == 4
    assert summary.stop_reason is QueueWorkerStopReason.MAX_ITEMS


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-27"])
def test_WRK_27_scope_check_truthiness_contract(_wrk_id, monkeypatch, caplog) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [QueueItem(reference=f"item-{index}", payload={}) for index in range(3)]
    inner, queue = _precedence_queue(clock, items)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    results = iter([1, 0, 1])
    indices: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    logger = logging.getLogger("test.worker.wrk27-truthiness")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk27-truthiness",
            logger=logger,
            resource_scope_factory=factory,
            release_scope_after_idle=None,
            scope_check=lambda resources: next(results),
            poll_interval=0.5,
            max_poll_interval=0.5,
            max_items=3,
        )

    # Truthy non-bool (1) is healthy; falsy non-bool (0) is unhealthy.
    assert indices == [1, 1, 2]
    assert _released_reasons(caplog) == ["unhealthy", "stop"]
    assert summary.completed == 3


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-19"])
def test_WRK_19_noncallable_scope_check_rejected_with_factory(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(TypeError, match="scope_check"):
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk19-check-callable",
            on_finish=finishes.append,
            resource_scope_factory=_RecordingScopeFactory(),
            scope_check=42,
            poll_interval=0.05,
        )

    assert len(finishes) == 1
    assert finishes[0] == QueueWorkerSummary()


# ---------------------------------------------------------------------------
# S10: scope-entry failures, raising releases, late lease renewals
# ---------------------------------------------------------------------------


class _EnterRaisingManager:
    def __init__(self, sentinel: BaseException) -> None:
        self._sentinel = sentinel
        self.exits: list[tuple[Any, Any, Any]] = []

    def __enter__(self):
        raise self._sentinel

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.exits.append((exc_type, exc, tb))
        return False


class _RaisingReleaseManager:
    """Manager whose ``__exit__`` raises only on a clean release/recycle."""

    def __init__(self, sentinel: BaseException) -> None:
        self._sentinel = sentinel
        self.exits: list[tuple[Any, Any, Any]] = []

    def __enter__(self) -> dict[str, object]:
        return {"session": object()}

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.exits.append((exc_type, exc, tb))
        if exc_type is None:
            raise self._sentinel
        return False


def _recording_build(builds: list[str]):
    def build_transaction(queued: QueueItem) -> Transaction:
        builds.append(queued.reference)
        return Transaction(reference=queued.reference, steps=[_NoopStep("step", 1)])

    return build_transaction


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_factory_raises_fails_item_for_retry_and_propagates(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="factory-raises", payload={})
    queue.add(item)
    sentinel = RuntimeError("factory boom")
    builds: list[str] = []
    after_calls: list[str] = []
    finishes: list[QueueWorkerSummary] = []

    def factory():
        raise sentinel

    def after_item(queued, transaction, error) -> None:
        after_calls.append(queued.reference)

    with pytest.raises(RuntimeError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_recording_build(builds),
            config={},
            credentials=_CREDS,
            worker_id="wrk30-factory",
            after_item=after_item,
            on_finish=finishes.append,
            resource_scope_factory=factory,
            poll_interval=0.05,
        )

    assert excinfo.value is sentinel
    assert builds == []
    assert after_calls == []
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None
    assert finishes[0].scopes_entered == 0
    assert finishes[0].failed == 1
    assert finishes[0].retry_scheduled == 1
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING
    assert stored.retry_count == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_enter_raises_fails_item_for_retry_without_exit(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="enter-raises", payload={})
    queue.add(item)
    sentinel = RuntimeError("enter boom")
    manager = _EnterRaisingManager(sentinel)
    builds: list[str] = []
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(RuntimeError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_recording_build(builds),
            config={},
            credentials=_CREDS,
            worker_id="wrk30-enter",
            on_finish=finishes.append,
            resource_scope_factory=lambda: manager,
            poll_interval=0.05,
        )

    assert excinfo.value is sentinel
    assert manager.exits == []
    assert builds == []
    assert len(finishes) == 1
    assert finishes[0].stop_reason is None
    assert finishes[0].scopes_entered == 0
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING
    assert stored.retry_count == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_entry_failure_with_lease_lost_during_fail_makes_no_transition(_wrk_id,
    tmp_path, caplog
) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="entry-lease-lost", payload={})
    queue.add(item)
    sentinel = RuntimeError("factory boom after external completion")
    builds: list[str] = []
    finishes: list[QueueWorkerSummary] = []

    def factory():
        # Complete the in-flight item for real, through a second queue
        # instance using the claim identity stored at claim time.
        conn = sqlite3.connect(queue.db_path)
        try:
            row = conn.execute(
                "SELECT claimed_by, claim_token FROM queue_items "
                "WHERE id = ? AND status = 'in_progress'",
                (item.id,),
            ).fetchone()
        finally:
            conn.close()
        assert row is not None
        SqliteQueue({"db_path": queue.db_path, "retry_delay": 0}).complete(
            item.id, claimed_by=row[0], claim_token=row[1]
        )
        raise sentinel

    logger = logging.getLogger("test.worker.wrk30-lease-lost")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_recording_build(builds),
                config={},
                credentials=_CREDS,
                worker_id="wrk30-lease-lost",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=factory,
                poll_interval=0.05,
            )

    assert excinfo.value is sentinel
    assert builds == []
    assert len(finishes) == 1
    assert finishes[0].processed == 1
    assert finishes[0].lease_lost == 1
    assert finishes[0].failed == 1
    assert finishes[0].scopes_entered == 0
    assert finishes[0].stop_reason is None
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL
    lost_records = [
        record for record in caplog.records
        if getattr(record, "event", None) == "queue_item_lease_lost"
    ]
    assert len(lost_records) == 1
    assert "continuing with the next claim" in lost_records[0].getMessage()


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-31"])
def test_WRK_31_idle_release_raises_propagates_once_without_further_claim(_wrk_id,
    tmp_path, monkeypatch, caplog
) -> None:
    clock = _FakeClock()
    queue = _fake_sqlite_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    first = QueueItem(reference="idle-first", payload={}, created_at=_T0)
    second = QueueItem(
        reference="idle-second",
        payload={},
        created_at=_T0,
        available_at=_T0 + timedelta(hours=1),
    )
    queue.add(first)
    queue.add(second)
    sentinel = RuntimeError("idle release boom")
    manager = _RaisingReleaseManager(sentinel)
    factory_calls: list[int] = []
    finishes: list[QueueWorkerSummary] = []

    def factory():
        factory_calls.append(1)
        return manager

    logger = logging.getLogger("test.worker.wrk31-idle")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk31-idle",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=factory,
                poll_interval=0.5,
                max_poll_interval=0.5,
            )

    assert excinfo.value is sentinel
    assert factory_calls == [1]
    assert len(manager.exits) == 1
    assert manager.exits[0] == (None, None, None)
    assert len(finishes) == 1
    assert finishes[0].processed == finishes[0].completed == 1
    assert finishes[0].stop_reason is None
    assert finishes[0].scopes_entered == 1
    stored_first = queue.get_item(first.id)
    assert stored_first is not None and stored_first.status is QueueStatus.SUCCESSFUL
    stored_second = queue.get_item(second.id)
    assert stored_second is not None and stored_second.status is QueueStatus.PENDING
    assert stored_second.retry_count == 0
    # The failed release logs nothing, and the error-path exit_with no-ops on
    # the already-detached holder, so no stop/error release is logged either.
    assert _released_records(caplog, "idle") == []
    assert _released_records(caplog, "stop") == []
    assert _released_records(caplog, "error") == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-31"])
def test_WRK_31_recycle_release_raises_propagates_once_and_settles_unchanged(_wrk_id,
    tmp_path, caplog
) -> None:
    queue = _sqlite_queue(tmp_path)
    first = QueueItem(reference="recycle-first", payload={}, created_at=_T0)
    second = QueueItem(
        reference="recycle-second", payload={}, created_at=_T0 + timedelta(seconds=1)
    )
    queue.add(first)
    queue.add(second)
    sentinel = RuntimeError("recycle release boom")
    manager = _RaisingReleaseManager(sentinel)
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk31-recycle")

    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk31-recycle",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=lambda: manager,
                release_scope_after_idle=None,
                recycle_after_items=1,
                poll_interval=0.05,
            )

    assert excinfo.value is sentinel
    assert len(manager.exits) == 1
    assert manager.exits[0] == (None, None, None)
    assert len(finishes) == 1
    assert finishes[0].processed == finishes[0].completed == 1
    assert finishes[0].stop_reason is None
    stored_first = queue.get_item(first.id)
    assert stored_first is not None and stored_first.status is QueueStatus.SUCCESSFUL
    stored_second = queue.get_item(second.id)
    assert stored_second is not None and stored_second.status is QueueStatus.PENDING
    assert stored_second.retry_count == 0
    assert _released_records(caplog, "items") == []
    assert _released_records(caplog, "stop") == []
    assert _released_records(caplog, "error") == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_loop_logs_late_renewal_at_capped_threshold(_wrk_id, tmp_path, monkeypatch, caplog) -> None:
    # lease_timeout=3 gives a real 1s renewal interval; the capped
    # threshold is min(2*1.0, 3/2) = 1.5. Scripted per-renewal gaps (exact
    # binary quarters so cumulative float sums stay exact):
    # 1.25 (no warn: above one interval, below cap), 1.75 (warn: above
    # cap), 1.5 (no warn: exactly at cap, strictly-greater rule), 1.75
    # (warn: anchor reset after the previous renewal).
    counter = [0.0]
    scripted_gaps = [1.25, 1.75, 1.5, 1.75]

    class LateRenewalQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.renew_calls = 0

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += scripted_gaps[min(self.renew_calls, len(scripted_gaps)) - 1]
            super().renew_lease(
                item_id, claimed_by=claimed_by, claim_token=claim_token
            )

    queue = LateRenewalQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "retry_delay": 0,
            "lease_timeout": 3,
        }
    )
    item = QueueItem(reference="late-loop", payload={}, created_at=_T0)
    queue.add(item)
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))

    class WaitForRenewalsStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 20
            while queue.renew_calls < len(scripted_gaps):
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.05)

    logger = logging.getLogger("test.worker.wrk33-loop")
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[WaitForRenewalsStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk33-loop",
            logger=logger,
        )
    elapsed = time.monotonic() - started

    late = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_lease_renewal_late"
    ]
    assert summary.completed == 1
    assert queue.renew_calls >= len(scripted_gaps)
    assert [getattr(record, "gap_seconds", None) for record in late] == [
        pytest.approx(1.75, abs=1e-9),
        pytest.approx(1.75, abs=1e-9),
    ]
    assert all(record.levelno == logging.WARNING for record in late)
    assert all(getattr(record, "lease_timeout", None) == 3 for record in late)
    assert all(getattr(record, "queue_item_id", None) == item.id for record in late)
    assert all(getattr(record, "worker_id", None) == "wrk33-loop" for record in late)
    assert "late" in late[0].getMessage().lower()
    # Four renewals at the real 1s interval pace the scenario.
    assert 3.5 <= elapsed < 20


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_worker_logs_late_renewal_and_skips_on_time_renewal(_wrk_id,
    tmp_path, monkeypatch, caplog
) -> None:
    counter = [0.0]

    class ScriptedRenewalQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.renew_calls = 0

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += 0.05 if self.renew_calls == 1 else 0.15
            super().renew_lease(
                item_id, claimed_by=claimed_by, claim_token=claim_token
            )

    queue = ScriptedRenewalQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "retry_delay": 0,
            "lease_timeout": 300,
        }
    )
    item = QueueItem(reference="late-worker", payload={})
    queue.add(item)
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

    class SleepStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 10
            while queue.renew_calls < 3:
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.01)

    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    logger = logging.getLogger("test.worker.wrk33-worker")
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[SleepStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk33-worker",
            logger=logger,
            stop_event=stop_event,
            after_item=after_item,
            poll_interval=0.05,
        )
    elapsed = time.monotonic() - started

    late = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_lease_renewal_late"
    ]
    assert summary.completed == 1
    assert queue.renew_calls >= 2
    assert late
    gaps = [getattr(record, "gap_seconds", None) for record in late]
    assert all(gap == pytest.approx(0.15, abs=0.01) for gap in gaps)
    assert all(record.levelno == logging.WARNING for record in late)
    assert all(getattr(record, "lease_timeout", None) == 300 for record in late)
    assert all(getattr(record, "queue_item_id", None) == item.id for record in late)
    assert all(getattr(record, "worker_id", None) == "wrk33-worker" for record in late)
    assert 0.1 <= elapsed < 5


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_fatal_factory_failure_leaves_item_claimed(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="fatal-entry", payload={})
    queue.add(item)
    sentinel = KeyboardInterrupt()
    builds: list[str] = []
    finishes: list[QueueWorkerSummary] = []

    def factory():
        raise sentinel

    with pytest.raises(KeyboardInterrupt) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_recording_build(builds),
            config={},
            credentials=_CREDS,
            worker_id="wrk30-fatal-factory",
            on_finish=finishes.append,
            resource_scope_factory=factory,
            poll_interval=0.05,
        )

    assert excinfo.value is sentinel
    assert builds == []
    assert len(finishes) == 1
    assert finishes[0].scopes_entered == 0
    assert finishes[0].failed == finishes[0].lease_lost == 0
    assert finishes[0].stop_reason is None
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.IN_PROGRESS
    assert stored.retry_count == 0


class _FatalMemoryError(MemoryError):
    pass


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_fatal_enter_failure_leaves_item_claimed_without_exit(_wrk_id, tmp_path) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="fatal-enter", payload={})
    queue.add(item)
    sentinel = _FatalMemoryError("enter boom")
    exits: list[tuple[Any, Any, Any]] = []

    class FatalEnterManager:
        def __enter__(self):
            raise sentinel

        def __exit__(self, exc_type, exc, tb) -> bool:
            exits.append((exc_type, exc, tb))
            return False

    finishes: list[QueueWorkerSummary] = []
    with pytest.raises(_FatalMemoryError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk30-fatal-enter",
            on_finish=finishes.append,
            resource_scope_factory=lambda: FatalEnterManager(),
            poll_interval=0.05,
        )

    assert excinfo.value is sentinel
    assert exits == []
    assert len(finishes) == 1
    assert finishes[0].scopes_entered == 0
    assert finishes[0].failed == finishes[0].lease_lost == 0
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.IN_PROGRESS
    assert stored.retry_count == 0


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_entry_validation_error_still_fails_for_retry(_wrk_id, tmp_path) -> None:
    from rpacore.exceptions import ExecutionValidationError

    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="entry-validation", payload={})
    queue.add(item)
    sentinel = ExecutionValidationError("factory invalid")

    def factory():
        raise sentinel

    finishes: list[QueueWorkerSummary] = []
    with pytest.raises(ExecutionValidationError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk30-entry-validation",
            on_finish=finishes.append,
            resource_scope_factory=factory,
            poll_interval=0.05,
        )

    # WRK-30 mandates retry=True unconditionally, even for error types the
    # ordinary settle pipeline would terminally fail.
    assert excinfo.value is sentinel
    assert len(finishes) == 1
    assert finishes[0].failed == finishes[0].retry_scheduled == 1
    assert finishes[0].terminal_failed == 0
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING
    assert stored.retry_count == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_entry_fail_transition_error_is_noted_not_masking(_wrk_id, tmp_path) -> None:
    entry_sentinel = RuntimeError("factory boom")
    transition_sentinel = sqlite3.OperationalError("db fail boom")

    class FailBoomQueue(SqliteQueue):
        def fail(self, item_id: str, *, retry: bool = True, claimed_by: str, claim_token: str):
            raise transition_sentinel

    queue = FailBoomQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    item = QueueItem(reference="entry-masking", payload={})
    queue.add(item)

    def factory():
        raise entry_sentinel

    finishes: list[QueueWorkerSummary] = []
    with pytest.raises(RuntimeError) as excinfo:
        run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=_success_transaction,
            config={},
            credentials=_CREDS,
            worker_id="wrk30-masking",
            on_finish=finishes.append,
            resource_scope_factory=factory,
            poll_interval=0.05,
        )

    assert excinfo.value is entry_sentinel
    notes = getattr(entry_sentinel, "__notes__", [])
    assert any("db fail boom" in note for note in notes)
    assert len(finishes) == 1
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.IN_PROGRESS


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-31"])
def test_WRK_31_stop_release_raises_propagates_once_and_keeps_outcome(_wrk_id, tmp_path, caplog) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="stop-release", payload={}, created_at=_T0)
    queue.add(item)
    sentinel = RuntimeError("stop release boom")

    class RaisingStopManager:
        def __init__(self) -> None:
            self.exits: list[tuple[Any, Any, Any]] = []

        def __enter__(self) -> dict[str, object]:
            return {"session": object()}

        def __exit__(self, exc_type, exc, tb) -> bool:
            self.exits.append((exc_type, exc, tb))
            if exc_type is None:
                raise sentinel
            return False

    manager = RaisingStopManager()
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk31-stop-release")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk31-stop-release",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=lambda: manager,
                release_scope_after_idle=None,
                poll_interval=0.05,
                max_items=1,
            )

    assert excinfo.value is sentinel
    assert manager.exits == [(None, None, None)]
    assert len(finishes) == 1
    assert finishes[0].stop_reason is QueueWorkerStopReason.MAX_ITEMS
    assert finishes[0].completed == 1
    assert _scope_records(caplog, "resource_scope_released") == []
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_bad_yield_with_raising_exit_notes_cleanup_on_type_error(_wrk_id,
    tmp_path, caplog
) -> None:
    queue = _sqlite_queue(tmp_path)
    item = QueueItem(reference="bad-yield-exit", payload={})
    queue.add(item)
    cleanup = RuntimeError("exit cleanup boom")

    class BadYieldRaisingExitManager:
        def __init__(self) -> None:
            self.exits: list[tuple[Any, Any, Any]] = []

        def __enter__(self):
            return "not-a-dict"

        def __exit__(self, exc_type, exc, tb) -> bool:
            self.exits.append((exc_type, exc, tb))
            raise cleanup

    manager = BadYieldRaisingExitManager()
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk30-bad-yield-exit")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(TypeError) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk30-bad-yield-exit",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=lambda: manager,
                poll_interval=0.05,
            )

    assert len(manager.exits) == 1
    assert excinfo.value is manager.exits[0][1]
    assert isinstance(excinfo.value, TypeError)
    notes = getattr(excinfo.value, "__notes__", [])
    assert any("exit cleanup boom" in note for note in notes)
    assert _scope_records(caplog, "resource_scope_acquired") == []
    assert _scope_records(caplog, "resource_scope_released") == []
    assert len(finishes) == 1
    assert finishes[0].scopes_entered == 1
    assert finishes[0].failed == finishes[0].retry_scheduled == 1
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING
    assert stored.retry_count == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_no_lease_timeout_provider_warns_with_null_lease(_wrk_id, monkeypatch, caplog) -> None:
    counter = [0.0]

    class NoLeaseQueue(FakeRemoteQueue):
        def __init__(self) -> None:
            super().__init__()
            del self.lease_timeout
            self.renew_calls = 0

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += 0.05 if self.renew_calls == 1 else 0.15
            super().renew_lease(item_id, claimed_by=claimed_by, claim_token=claim_token)

    queue = NoLeaseQueue()
    item = QueueItem(reference="no-lease", payload={})
    queue.add(item)
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

    class WaitForRenewalsStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 10
            while queue.renew_calls < 2:
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.01)

    logger = logging.getLogger("test.worker.wrk33-no-lease")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[WaitForRenewalsStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk33-no-lease",
            logger=logger,
        )

    late = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_lease_renewal_late"
    ]
    assert summary.completed == 1
    assert len(late) == 1
    assert getattr(late[0], "gap_seconds", None) == pytest.approx(0.15, abs=0.01)
    assert hasattr(late[0], "lease_timeout")
    assert getattr(late[0], "lease_timeout") is None
    assert getattr(late[0], "queue_item_id", None) == item.id
    assert getattr(late[0], "worker_id", None) == "wrk33-no-lease"


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_failing_renewal_produces_no_late_warning(_wrk_id, monkeypatch, caplog) -> None:
    counter = [0.0]

    class FailingRenewalQueue(FakeRemoteQueue):
        def __init__(self) -> None:
            super().__init__()
            self.renew_calls = 0

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += 0.15
            if self.renew_calls == 2:
                raise QueueLeaseLostError("lost on second renewal")
            super().renew_lease(item_id, claimed_by=claimed_by, claim_token=claim_token)

    queue = FailingRenewalQueue()
    queue.add(QueueItem(reference="failing-renewal", payload={}))
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

    class WaitForRenewalsStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 10
            while queue.renew_calls < 2:
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.01)

    logger = logging.getLogger("test.worker.wrk33-failing-renewal")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[WaitForRenewalsStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk33-failing-renewal",
            logger=logger,
            transaction_db_path=None,
        )

    late = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_lease_renewal_late"
    ]
    # First (successful) late renewal warns; the failing renewal — also
    # past the threshold — must not add another warning.
    assert len(late) == 1
    assert getattr(late[0], "gap_seconds", None) == pytest.approx(0.15, abs=0.01)
    assert summary.lease_lost == 1
    assert summary.completed == 0


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_anchor_is_heartbeat_start_not_claim_time(_wrk_id, tmp_path, monkeypatch, caplog) -> None:
    counter = [0.0]

    class AnchorQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.renew_calls = 0

        def next_item(self, worker_id: str = ""):
            claimed = super().next_item(worker_id)
            counter[0] += 100.0
            return claimed

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += 0.05
            super().renew_lease(item_id, claimed_by=claimed_by, claim_token=claim_token)

    queue = AnchorQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0, "lease_timeout": 300}
    )
    queue.add(QueueItem(reference="anchor", payload={}))
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

    class WaitForRenewalStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 10
            while queue.renew_calls < 2:
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.01)

    logger = logging.getLogger("test.worker.wrk33-anchor")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[WaitForRenewalStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk33-anchor",
            logger=logger,
        )

    # The 100s advance inside next_item happened before the heartbeat
    # thread recorded its start, so no renewal gap includes it.
    late = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_lease_renewal_late"
    ]
    assert late == []
    assert summary.completed == 1
    assert queue.renew_calls >= 2


# ---------------------------------------------------------------------------
# Final fix pass: fatal scope_check, idle expiry at claim, fatal entry,
# force-retry entry, transition masking, stop-release raising, bad yield
# with raising exit, no-lease warning, failing renewal, heartbeat anchor
# ---------------------------------------------------------------------------

class _FatalMemoryError2(MemoryError):
    pass


def test_WRK_27_scope_check_memory_error_propagates_fatally(monkeypatch, caplog) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    inner = FakeRemoteQueue()
    inner.add(QueueItem(reference="only", payload={}))
    queue = NoProbeQueue(inner, clock=clock)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    sentinel = _FatalMemoryError2("health boom")

    def scope_check(resources) -> bool:
        raise sentinel

    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk27-memory")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(_FatalMemoryError2) as excinfo:
            run_queue_worker(
                queue=queue,
                engine=Engine(),
                build_transaction=_success_transaction,
                config={},
                credentials=_CREDS,
                worker_id="wrk27-memory",
                logger=logger,
                on_finish=finishes.append,
                resource_scope_factory=factory,
                release_scope_after_idle=None,
                scope_check=scope_check,
                poll_interval=0.5,
                max_poll_interval=0.5,
            )

    # MemoryError is a fatal signal: it propagates identical after the
    # scope is exited once with it, instead of recycling as unhealthy.
    assert excinfo.value is sentinel
    assert len(finishes) == 1
    assert finishes[0].completed == 1
    assert factory.calls == 1
    assert len(factory.enters[0].exits) == 1
    exc_type, exc, _tb = factory.enters[0].exits[0]
    assert exc_type is _FatalMemoryError2
    assert exc is sentinel
    assert _unhealthy_records(caplog) == []


def test_WRK_23_idle_scope_released_before_claim_at_grace_instant(monkeypatch, caplog) -> None:
    clock = _FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    inner = FakeRemoteQueue()
    first = QueueItem(reference="first", payload={})
    second = QueueItem(reference="second", payload={})
    inner.add(first)
    queue = NoProbeQueue(inner, clock=clock)
    factory = _RecordingScopeFactory(monotonic=clock.monotonic)
    indices: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    def add_second(fake_clock: _FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            inner.add(second)

    clock.on_sleep = add_second
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 2
    logger = logging.getLogger("test.worker.wrk23-claim-expiry")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_queue_worker(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queued: Transaction(
                reference=queued.reference, steps=[RecordingStep("step", 1)]
            ),
            config={},
            credentials=_CREDS,
            worker_id="wrk23-claim-expiry",
            logger=logger,
            stop_event=stop_event,
            resource_scope_factory=factory,
            release_scope_after_idle=2.0,
            poll_interval=30.0,
            max_poll_interval=30.0,
        )

    # The single capped idle sleep lands exactly on the grace instant and
    # the item added during it is claimed into a FRESH scope: the expired
    # scope is released before the claim, not reused.
    assert clock.sleeps[0] == 2.0
    assert indices == [1, 2]
    assert factory.calls == 2
    assert _released_reasons(caplog) == ["idle", "stop"]
    assert summary.processed == summary.completed == 2
