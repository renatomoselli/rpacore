"""Tests for run_queue_worker's resource scope lifecycle and recycling."""

from __future__ import annotations

import logging
import sqlite3
import threading
from datetime import timedelta
from typing import Any

import pytest

import rpacore._worker as worker_module
from rpacore import (
    BusinessException,
    QueueLeaseLostError,
    QueueWorkerStopReason,
    QueueWorkerSummary,
)
from rpacore.context import ProcessContext
from rpacore.queue import QueueItem, QueueStatus, SqliteQueue
from rpacore.step import Step
from tests.cleanup_helpers import (
    TEXT_ERROR_TYPES,
    NotFatalText,
    UnreadableCleanup,
    cleanup_notes,
)
from tests.fake_remote_queue import FakeRemoteQueue, NoProbeQueue
from tests.sink_helpers import assert_no_sink_wrapper
from tests.worker_helpers import (
    T0,
    FakeClock,
    NoopStep,
    RecordingScopeFactory,
    Transaction,
    contended_records,
    event_records,
    fake_sqlite_queue,
    one_step,
    run_worker,
    sqlite_queue,
)


def _released_records(caplog, reason: str) -> list[logging.LogRecord]:
    return [
        record
        for record in event_records(caplog, "resource_scope_released")
        if getattr(record, "reason", None) == reason
    ]


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-22"])
def test_WRK_22_scope_opened_on_first_claim_and_shared_shallow_copy(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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

    def add_items(fake_clock: FakeClock) -> None:
        if len(fake_clock.sleeps) == 2:
            calls_at_arrival.append(factory.calls)
            for item in items:
                queue.add(item)

    clock.on_sleep = add_items
    logger = logging.getLogger("test.worker.wrk22")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
    assert len(event_records(caplog, "resource_scope_acquired")) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_default_release_on_first_empty_poll_then_fresh_scope(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    first = QueueItem(reference="first", payload={})
    second = QueueItem(reference="second", payload={})
    queue.add(first)
    sessions: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            sessions.append(ctx.resources["session"])

    def add_second(fake_clock: FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            queue.add(second)

    clock.on_sleep = add_second
    logger = logging.getLogger("test.worker.wrk23-default")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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

    def on_sleep(fake_clock: FakeClock) -> None:
        if "second" not in added and fake_clock.monotonic() >= 9.0:
            added.add("second")
            queue.add(second)
        if "third" not in added and factory.exits:
            added.add("third")
            queue.add(third)

    clock.on_sleep = on_sleep
    logger = logging.getLogger("test.worker.wrk23-grace")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
    clock = FakeClock()
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 2
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    queue.add(QueueItem(reference="only", payload={}))
    logger = logging.getLogger("test.worker.wrk23-capped-wait")

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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

    def add_third(fake_clock: FakeClock) -> None:
        if len(fake_clock.sleeps) == 2:
            queue.add(third)

    clock.on_sleep = add_third

    def after_item(queued, transaction, error) -> None:
        if queued.id == third.id:
            stop_event.set()

    logger = logging.getLogger("test.worker.wrk29")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    queue.add(QueueItem(reference="only", payload={}))
    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    logger = logging.getLogger("test.worker.wrk29-stop")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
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
    clock = FakeClock()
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
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk32-ordinary")

    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_worker(
                queue,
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


def _run_scope_sink_scenario(tmp_path, factory: RecordingScopeFactory):
    queue = sqlite_queue(tmp_path)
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
        run_worker(
            queue,
            one_step(SuccessStep),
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
    factory = RecordingScopeFactory()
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
    factory = RecordingScopeFactory(exit_returns_true=True)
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
    queue = sqlite_queue(tmp_path)
    item = QueueItem(reference="bad-yield", payload={})
    queue.add(item)
    manager = _BadYieldManager()
    builds: list[str] = []

    def build_transaction(queued: QueueItem) -> Transaction:
        builds.append(queued.reference)
        return Transaction(reference=queued.reference, steps=[NoopStep("step", 1)])

    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk22-bad-yield")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(TypeError):
            run_worker(
                queue,
                build_transaction,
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
    assert event_records(caplog, "resource_scope_acquired") == []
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

    queue = sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="one", payload={}, created_at=T0))
    queue.add(QueueItem(reference="two", payload={}, created_at=T0 + timedelta(seconds=1)))
    seen: list[dict[str, object]] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            seen.append(ctx.resources)

    logger = logging.getLogger("test.worker.wrk22-none-yield")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
    acquired = event_records(caplog, "resource_scope_acquired")
    assert len(acquired) == 1
    assert getattr(acquired[0], "resource_count", None) == 0
    assert getattr(acquired[0], "resource_names", None) == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_idle_release_on_probe_wait_tail(_wrk_id, tmp_path, monkeypatch, caplog) -> None:
    clock = FakeClock()
    queue = fake_sqlite_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    queue.add(QueueItem(reference="one", payload={}, created_at=T0))
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 4
    logger = logging.getLogger("test.worker.wrk23-probe-tail")

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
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
    clock = FakeClock()
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
    queue._clock = clock
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    queue.add(QueueItem(reference="one", payload={}, created_at=T0))
    queue.add(QueueItem(reference="two", payload={}, created_at=T0 + timedelta(seconds=1)))
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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
        summary = run_worker(
            queue,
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
    assert contended_records(caplog)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_raising_exit_during_error_exit_notes_cleanup_and_reraises_primary(_wrk_id) -> None:
    clock = FakeClock()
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
        run_worker(
            queue,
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


class _ReraisingScope:
    """Scope whose error exit raises ``cleanup``, or the error it was given."""

    def __init__(self, cleanup: BaseException | None = None) -> None:
        self._cleanup = cleanup

    def __enter__(self) -> None:
        return None

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc is not None:
            raise self._cleanup or exc


@pytest.mark.parametrize("cleanup_type", [KeyboardInterrupt, MemoryError, SystemExit])
@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_fatal_signal_in_exit_outranks_an_ordinary_error(_wrk_id, cleanup_type) -> None:
    queue = FakeRemoteQueue()
    queue.add(QueueItem(reference="one", payload={}))
    failure = RuntimeError("complete boom")
    queue.fail_next("complete", failure)
    cleanup = cleanup_type("fatal in exit")
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(cleanup_type) as raised:
        run_worker(
            queue,
            resource_scope_factory=lambda: _ReraisingScope(cleanup),
            on_finish=finishes.append,
        )

    assert raised.value is cleanup
    assert cleanup.__cause__ is failure
    assert len(finishes) == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_scope_reraising_sink_error_never_exposes_the_wrapper(_wrk_id) -> None:
    queue = FakeRemoteQueue()
    queue.add(QueueItem(reference="one", payload={}))
    failure = ValueError("sink boom")

    def sink(fact) -> None:
        raise failure

    with pytest.raises(ValueError) as raised:
        run_worker(queue, resource_scope_factory=_ReraisingScope, transition_sink=sink)

    assert raised.value is failure
    assert_no_sink_wrapper(failure)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-32"])
def test_WRK_32_fatal_signal_in_step_exits_scope_once_and_propagates(_wrk_id, tmp_path) -> None:
    queue = sqlite_queue(tmp_path)
    item = QueueItem(reference="fatal", payload={}, created_at=T0)
    queue.add(item)
    factory = RecordingScopeFactory(exit_returns_true=True)
    fatal = KeyboardInterrupt()

    class FatalStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            raise fatal

    finishes: list[QueueWorkerSummary] = []
    with pytest.raises(KeyboardInterrupt) as excinfo:
        run_worker(
            queue,
            one_step(FatalStep),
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


@pytest.mark.parametrize(
    ("signal_type", "text_error_type"),
    [
        pytest.param(
            signal_type,
            t,
            id=f"FSIG-06-run_queue_worker-{signal_type.__name__}-{t.__name__}",
        )
        for signal_type in (KeyboardInterrupt, SystemExit)
        for t in TEXT_ERROR_TYPES
    ],
)
def test_unreadable_cleanup_text_keeps_fatal_signal(
    signal_type, text_error_type, tmp_path
) -> None:
    queue = sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="fatal", payload={}, created_at=T0))
    signal = signal_type("fatal")
    cleanup = UnreadableCleanup(text_error_type("text error"))

    class FatalStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            raise signal

    with pytest.raises(signal_type) as excinfo:
        run_worker(
            queue,
            one_step(FatalStep),
            resource_scope_factory=lambda: _ReraisingScope(cleanup),
            release_scope_after_idle=None,
            poll_interval=0.05,
        )

    assert excinfo.value is signal
    notes = cleanup_notes(signal)
    assert len(notes) == 1
    assert notes[0] == (
        "resource_scope cleanup also raised "
        "UnreadableCleanup: <exception str() failed>"
    )


@pytest.mark.parametrize(
    "text_error_type",
    [
        pytest.param(t, id=f"FSIG-11-run_queue_worker-{t.__name__}")
        for t in (MemoryError, KeyboardInterrupt, SystemExit)
    ],
)
def test_fatal_text_error_outranks_sink_exception(text_error_type, tmp_path) -> None:
    queue = sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="sink", payload={}, created_at=T0))
    sink_error = ValueError("sink boom")
    text_error = text_error_type("text error")

    def sink(fact) -> None:
        raise sink_error

    with pytest.raises(text_error_type) as excinfo:
        run_worker(
            queue,
            resource_scope_factory=lambda: _ReraisingScope(
                UnreadableCleanup(text_error)
            ),
            transition_sink=sink,
        )

    assert excinfo.value is text_error


@pytest.mark.parametrize(
    "text_error_type",
    [
        pytest.param(t, id=f"FSIG-12-run_queue_worker-{t.__name__}")
        for t in (RuntimeError, NotFatalText)
    ],
)
def test_unreadable_non_fatal_text_keeps_sink_exception(
    text_error_type, tmp_path
) -> None:
    queue = sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="sink", payload={}, created_at=T0))
    sink_error = ValueError("sink boom")

    def sink(fact) -> None:
        raise sink_error

    with pytest.raises(ValueError) as excinfo:
        run_worker(
            queue,
            resource_scope_factory=lambda: _ReraisingScope(
                UnreadableCleanup(text_error_type("text error"))
            ),
            transition_sink=sink,
        )

    assert excinfo.value is sink_error
    notes = cleanup_notes(sink_error)
    assert len(notes) == 1
    assert notes[0] == (
        "resource_scope cleanup also raised "
        "UnreadableCleanup: <exception str() failed>"
    )


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_grace_measured_from_first_empty_poll_after_long_item(_wrk_id, monkeypatch) -> None:
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    inner = FakeRemoteQueue()
    first = QueueItem(reference="long", payload={})
    second = QueueItem(reference="second", payload={})
    inner.add(first)
    queue = NoProbeQueue(inner, clock=clock)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    factory_calls_at_steps: list[int] = []

    class LongStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            factory_calls_at_steps.append(factory.calls)
            clock.now += timedelta(seconds=100)

    def add_second(fake_clock: FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            inner.add(second)

    clock.on_sleep = add_second
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 8

    summary = run_worker(
        queue,
        lambda queued: Transaction(
            reference=queued.reference,
            steps=[LongStep("step", 1)] if queued.id == first.id else [NoopStep("step", 1)],
        ),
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
    queue = sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="one", payload={}, created_at=T0))
    factory = RecordingScopeFactory()
    entered_at_build: list[bool] = []

    def build_transaction(queued: QueueItem) -> Transaction:
        entered_at_build.append(len(factory.enters) == 1)
        return Transaction(reference=queued.reference, steps=[NoopStep("step", 1)])

    summary = run_worker(
        queue,
        build_transaction,
        worker_id="wrk22-build-order",
        resource_scope_factory=factory,
        release_scope_after_idle=None,
        poll_interval=0.05,
        max_items=1,
    )

    assert entered_at_build == [True]
    assert summary.completed == 1


def _released_reasons(caplog) -> list[str]:
    return [
        str(getattr(record, "reason", ""))
        for record in event_records(caplog, "resource_scope_released")
    ]


def _unhealthy_records(caplog) -> list[logging.LogRecord]:
    return event_records(caplog, "resource_scope_unhealthy")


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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    for index in range(5):
        queue.add(QueueItem(reference=f"item-{index}", payload={}))
    indices: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    logger = logging.getLogger("test.worker.wrk24")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    for index in range(3):
        queue.add(QueueItem(reference=f"item-{index}", payload={}))
    indices: list[object] = []

    class AdvanceStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])
            clock.now += timedelta(seconds=6)

    logger = logging.getLogger("test.worker.wrk25")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(AdvanceStep),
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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
        summary = run_worker(
            queue,
            build_transaction,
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    queue.add(QueueItem(reference="only", payload={}))
    sentinel = KeyboardInterrupt()

    def scope_check(resources: dict[str, object]) -> bool:
        raise sentinel

    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk27-fatal")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(KeyboardInterrupt) as excinfo:
            run_worker(
                queue,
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
    clock = FakeClock()
    inner = FakeRemoteQueue()
    queue = NoProbeQueue(inner, clock=clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    factory = _NestedScopeFactory()
    for index in range(2):
        queue.add(QueueItem(reference=f"item-{index}", payload={}))
    sessions: list[Any] = []
    mutated_at_entry: list[object] = []
    has_new_key: list[bool] = []

    summary = run_worker(
        queue,
        lambda queued: Transaction(
            reference=queued.reference,
            steps=[
                _nested_mutation_step(sessions, mutated_at_entry, has_new_key)
            ],
        ),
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
    clock = FakeClock()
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

    def add_second(fake_clock: FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            queue.add(second)

    clock.on_sleep = add_second
    logger = logging.getLogger("test.worker.wrk28-idle")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            lambda queued: Transaction(
                reference=queued.reference,
                steps=[
                    _nested_mutation_step(
                        sessions, mutated_at_entry, has_new_key
                    )
                ],
            ),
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


def _precedence_queue(clock, items):
    inner = FakeRemoteQueue()
    for item in items:
        inner.add(item)
    return inner, NoProbeQueue(inner, clock=clock)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-27"])
def test_WRK_27_unhealthy_beats_items_failures_and_age_on_failed_settle(_wrk_id,
    monkeypatch, caplog
) -> None:
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [
        QueueItem(reference="bad-first", payload={}),
        QueueItem(reference="next", payload={}),
    ]
    inner, queue = _precedence_queue(clock, items)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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
        summary = run_worker(
            queue,
            build_transaction,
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
    unhealthy = event_records(caplog, "resource_scope_unhealthy")
    assert len(unhealthy) == 2


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-24"])
def test_WRK_24_items_beats_failures_and_age_on_failed_settle(_wrk_id, monkeypatch, caplog) -> None:
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [
        QueueItem(reference="bad-first", payload={}),
        QueueItem(reference="next", payload={}),
    ]
    inner, queue = _precedence_queue(clock, items)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)

    class AdvanceAndFailStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            clock.now += timedelta(seconds=100)
            raise BusinessException("bad data", action=self.name)

    def build_transaction(queued: QueueItem) -> Transaction:
        step: Step = (
            AdvanceAndFailStep("step", 1) if queued.id == items[0].id else NoopStep("step", 1)
        )
        return Transaction(reference=queued.reference, steps=[step])

    logger = logging.getLogger("test.worker.wrk24-precedence-items")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            build_transaction,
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
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [
        QueueItem(reference="bad-first", payload={}),
        QueueItem(reference="next", payload={}),
    ]
    inner, queue = _precedence_queue(clock, items)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)

    class AdvanceAndFailStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            clock.now += timedelta(seconds=100)
            raise BusinessException("bad data", action=self.name)

    def build_transaction(queued: QueueItem) -> Transaction:
        step: Step = (
            AdvanceAndFailStep("step", 1) if queued.id == items[0].id else NoopStep("step", 1)
        )
        return Transaction(reference=queued.reference, steps=[step])

    logger = logging.getLogger("test.worker.wrk26-precedence-failures")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            build_transaction,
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
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [
        QueueItem(reference="first", payload={}),
        QueueItem(reference="second", payload={}),
        QueueItem(reference="third", payload={}),
    ]
    inner, queue = _precedence_queue(clock, items)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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
        summary = run_worker(
            queue,
            build_transaction,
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
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [QueueItem(reference=f"item-{index}", payload={}) for index in range(4)]
    inner, queue = _precedence_queue(clock, items)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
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
        summary = run_worker(
            queue,
            build_transaction,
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
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [QueueItem(reference=f"item-{index}", payload={}) for index in range(4)]
    inner, queue = _precedence_queue(clock, items)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    logger = logging.getLogger("test.worker.wrk24-final-item")

    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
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
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    items = [QueueItem(reference=f"item-{index}", payload={}) for index in range(3)]
    inner, queue = _precedence_queue(clock, items)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    results = iter([1, 0, 1])
    indices: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    logger = logging.getLogger("test.worker.wrk27-truthiness")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
        return Transaction(reference=queued.reference, steps=[NoopStep("step", 1)])

    return build_transaction


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_factory_raises_fails_item_for_retry_and_propagates(_wrk_id, tmp_path) -> None:
    queue = sqlite_queue(tmp_path)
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
        run_worker(
            queue,
            _recording_build(builds),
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
    queue = sqlite_queue(tmp_path)
    item = QueueItem(reference="enter-raises", payload={})
    queue.add(item)
    sentinel = RuntimeError("enter boom")
    manager = _EnterRaisingManager(sentinel)
    builds: list[str] = []
    finishes: list[QueueWorkerSummary] = []

    with pytest.raises(RuntimeError) as excinfo:
        run_worker(
            queue,
            _recording_build(builds),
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
    queue = sqlite_queue(tmp_path)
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
            run_worker(
                queue,
                _recording_build(builds),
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
    lost_records = event_records(caplog, "queue_item_lease_lost")
    assert len(lost_records) == 1
    assert "continuing with the next claim" in lost_records[0].getMessage()


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-31"])
def test_WRK_31_idle_release_raises_propagates_once_without_further_claim(_wrk_id,
    tmp_path, monkeypatch, caplog
) -> None:
    clock = FakeClock()
    queue = fake_sqlite_queue(tmp_path, clock)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    first = QueueItem(reference="idle-first", payload={}, created_at=T0)
    second = QueueItem(
        reference="idle-second",
        payload={},
        created_at=T0,
        available_at=T0 + timedelta(hours=1),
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
            run_worker(
                queue,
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
    queue = sqlite_queue(tmp_path)
    first = QueueItem(reference="recycle-first", payload={}, created_at=T0)
    second = QueueItem(
        reference="recycle-second", payload={}, created_at=T0 + timedelta(seconds=1)
    )
    queue.add(first)
    queue.add(second)
    sentinel = RuntimeError("recycle release boom")
    manager = _RaisingReleaseManager(sentinel)
    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk31-recycle")

    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_worker(
                queue,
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


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_fatal_factory_failure_leaves_item_claimed(_wrk_id, tmp_path) -> None:
    queue = sqlite_queue(tmp_path)
    item = QueueItem(reference="fatal-entry", payload={})
    queue.add(item)
    sentinel = KeyboardInterrupt()
    builds: list[str] = []
    finishes: list[QueueWorkerSummary] = []

    def factory():
        raise sentinel

    with pytest.raises(KeyboardInterrupt) as excinfo:
        run_worker(
            queue,
            _recording_build(builds),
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
    queue = sqlite_queue(tmp_path)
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
        run_worker(
            queue,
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

    queue = sqlite_queue(tmp_path)
    item = QueueItem(reference="entry-validation", payload={})
    queue.add(item)
    sentinel = ExecutionValidationError("factory invalid")

    def factory():
        raise sentinel

    finishes: list[QueueWorkerSummary] = []
    with pytest.raises(ExecutionValidationError) as excinfo:
        run_worker(
            queue,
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
        run_worker(
            queue,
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
    queue = sqlite_queue(tmp_path)
    item = QueueItem(reference="stop-release", payload={}, created_at=T0)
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
            run_worker(
                queue,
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
    assert event_records(caplog, "resource_scope_released") == []
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.SUCCESSFUL


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-30"])
def test_WRK_30_bad_yield_with_raising_exit_notes_cleanup_on_type_error(_wrk_id,
    tmp_path, caplog
) -> None:
    queue = sqlite_queue(tmp_path)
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
            run_worker(
                queue,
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
    assert event_records(caplog, "resource_scope_acquired") == []
    assert event_records(caplog, "resource_scope_released") == []
    assert len(finishes) == 1
    assert finishes[0].scopes_entered == 1
    assert finishes[0].failed == finishes[0].retry_scheduled == 1
    stored = queue.get_item(item.id)
    assert stored is not None and stored.status is QueueStatus.PENDING
    assert stored.retry_count == 1


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-27"])
def test_WRK_27_scope_check_memory_error_propagates_fatally(_wrk_id, monkeypatch, caplog) -> None:
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    inner = FakeRemoteQueue()
    inner.add(QueueItem(reference="only", payload={}))
    queue = NoProbeQueue(inner, clock=clock)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    sentinel = _FatalMemoryError("health boom")

    def scope_check(resources) -> bool:
        raise sentinel

    finishes: list[QueueWorkerSummary] = []
    logger = logging.getLogger("test.worker.wrk27-memory")
    with caplog.at_level(logging.INFO, logger=logger.name):
        with pytest.raises(_FatalMemoryError) as excinfo:
            run_worker(
                queue,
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
    assert exc_type is _FatalMemoryError
    assert exc is sentinel
    assert _unhealthy_records(caplog) == []


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-23"])
def test_WRK_23_idle_scope_released_before_claim_at_grace_instant(_wrk_id, monkeypatch, caplog) -> None:
    clock = FakeClock()
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    inner = FakeRemoteQueue()
    first = QueueItem(reference="first", payload={})
    second = QueueItem(reference="second", payload={})
    inner.add(first)
    queue = NoProbeQueue(inner, clock=clock)
    factory = RecordingScopeFactory(monotonic=clock.monotonic)
    indices: list[object] = []

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            indices.append(ctx.resources["scope_index"])

    def add_second(fake_clock: FakeClock) -> None:
        if len(fake_clock.sleeps) == 1:
            inner.add(second)

    clock.on_sleep = add_second
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 2
    logger = logging.getLogger("test.worker.wrk23-claim-expiry")
    with caplog.at_level(logging.INFO, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(RecordingStep),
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
