"""Tests for rpacore.run_queue_worker (WRK-01, WRK-14, WRK-18, WRK-21)."""

from __future__ import annotations

import logging
import sqlite3
import threading
import time
from datetime import datetime, timezone
from typing import Any

import pytest

import rpacore.runner as runner_module
from tests.sink_helpers import assert_no_sink_wrapper

from rpacore import (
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
