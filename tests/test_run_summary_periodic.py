"""Periodic run-summary schedules, windows, and worker idle wakes."""

from __future__ import annotations

import logging
import threading
from datetime import timedelta
from pathlib import Path

import pytest

import rpacore._run_notifications as run_notifications_module
import rpacore._worker as worker_module
from rpacore import (
    NotificationPolicy,
    QueueRunSummary,
    RunSummaryReport,
    run_queue_loop,
    run_queue_worker,
)
from rpacore._run_notifications import _ItemDisposition, _RunNotifications
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.queue import QueueItem
from rpacore.step import Step
from tests.test_run_summary import _CREDS, _SummaryNotifier, _WORKER_ID
from tests.test_runner_notifications import _SuccessStep, _build
from tests.worker_helpers import (
    T0,
    CountingSqliteQueue,
    FakeClock,
    fake_sqlite_queue,
)


def _notifier(
    *,
    interval: float | None = None,
    every_items: int | None = None,
    events: list[str] | None = None,
) -> _SummaryNotifier:
    notifier = _SummaryNotifier(events)
    notifier.policy = NotificationPolicy(
        notify_on="never",
        summary=True,
        summary_interval=interval,
        summary_every_items=every_items,
    )
    return notifier


def _item(reference: str) -> QueueItem:
    return QueueItem(
        id=reference,
        reference=reference,
        payload={},
        created_at=T0,
    )


def _add_items(queue, *references: str) -> None:
    for reference in references:
        queue.add(_item(reference))


def _patch_clocks(monkeypatch: pytest.MonkeyPatch, clock: FakeClock) -> None:
    monkeypatch.setattr(run_notifications_module, "_monotonic", clock.monotonic)
    monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)


def _run(runner_name: str, queue, build, notifiers, **options):
    options.setdefault("worker_id", _WORKER_ID)
    if runner_name == "loop":
        return run_queue_loop(
            queue, Engine(), build, {}, _CREDS, notifiers=notifiers, **options
        )
    options.setdefault("poll_interval", 3600.0)
    options.setdefault("max_poll_interval", 3600.0)
    return run_queue_worker(
        queue, Engine(), build, {}, _CREDS, notifiers=notifiers, **options
    )


class _AdvanceClockStep(Step):
    def __init__(self, clock: FakeClock, seconds: float) -> None:
        super().__init__("step", 1)
        self.clock = clock
        self.seconds = seconds

    def execute(self, ctx: ProcessContext) -> None:
        self.clock.now += timedelta(seconds=self.seconds)


class _AdvanceOnceSummaryNotifier(_SummaryNotifier):
    def __init__(self, clock: FakeClock) -> None:
        super().__init__()
        self.policy = NotificationPolicy(
            notify_on="never", summary=True, summary_interval=10
        )
        self.clock = clock
        self.advance_once = True

    def send_summary(self, summary: RunSummaryReport) -> None:
        super().send_summary(summary)
        if self.advance_once:
            self.advance_once = False
            self.clock.now += timedelta(seconds=20)


class _ClaimEventQueue(CountingSqliteQueue):
    def __init__(
        self, tmp_path: Path, clock: FakeClock, events: list[str]
    ) -> None:
        super().__init__({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0})
        self._clock = clock
        self.events = events

    def next_item(self, worker_id: str = ""):
        self.events.append("claim")
        return super().next_item(worker_id)


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-15-loop"),
        pytest.param("worker", id="NPL-15-worker"),
    ],
)
def test_interval_elapsed_at_settlement_sends_before_next_claim(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner_name: str,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    events: list[str] = []
    queue = _ClaimEventQueue(tmp_path, clock, events)
    _add_items(queue, "first", "second", "third")
    notifier = _notifier(interval=60, events=events)
    advances = {"first": 30, "second": 40, "third": 10}

    def build(item: QueueItem):
        return _build(
            lambda: _AdvanceClockStep(clock, advances[item.reference])
        )(item)

    options = {"max_items": 3} if runner_name == "worker" else {}
    result = _run(runner_name, queue, build, [notifier], **options)

    periodic, final = notifier.summaries
    assert events[:4] == ["claim", "claim", "summary", "claim"]
    assert result.processed == result.completed == 3
    assert periodic.final is False
    assert periodic.stop_reason is None
    assert periodic.run_error == ""
    assert periodic.processed == periodic.completed == 2
    assert periodic.window_started_at == T0
    assert periodic.window_ended_at == T0 + timedelta(seconds=70)
    assert final.final is True
    assert final.processed == final.completed == 1
    assert final.window_started_at == periodic.window_ended_at
    assert final.window_ended_at == T0 + timedelta(seconds=80)
    assert final.stop_reason == ("max_items" if runner_name == "worker" else None)


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-16-count-loop"),
        pytest.param("worker", id="NPL-16-count-worker"),
    ],
)
def test_every_nth_settled_item_sends_a_nonfinal_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner_name: str,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    queue = fake_sqlite_queue(tmp_path, clock)
    _add_items(queue, "first", "second")
    notifier = _notifier(every_items=1)

    options = {"max_items": 2} if runner_name == "worker" else {}
    result = _run(runner_name, queue, _build(_SuccessStep), [notifier], **options)

    assert result.processed == 2
    assert [report.processed for report in notifier.summaries] == [1, 1, 0]
    assert [report.final for report in notifier.summaries] == [False, False, True]
    first, second, final = notifier.summaries
    assert first.stop_reason == second.stop_reason is None
    assert first.run_error == second.run_error == final.run_error == ""
    assert second.window_started_at == first.window_ended_at
    assert final.window_started_at == second.window_ended_at


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-16-count-and-interval-loop"),
        pytest.param("worker", id="NPL-16-count-and-interval-worker"),
    ],
)
def test_count_and_interval_due_together_send_only_one_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner_name: str,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    queue = fake_sqlite_queue(tmp_path, clock)
    _add_items(queue, "first", "second")
    notifier = _notifier(interval=60, every_items=2)

    def build(item: QueueItem):
        step = (
            _SuccessStep
            if item.reference == "first"
            else lambda: _AdvanceClockStep(clock, 60)
        )
        return _build(step)(item)

    options = {"max_items": 2} if runner_name == "worker" else {}
    _run(runner_name, queue, build, [notifier], **options)

    periodic, final = notifier.summaries
    assert periodic.final is False
    assert periodic.processed == periodic.completed == 2
    assert periodic.window_started_at == T0
    assert periodic.window_ended_at == T0 + timedelta(seconds=60)
    assert final.final is True
    assert final.processed == 0
    assert final.window_started_at == periodic.window_ended_at


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-07-exactly-10-loop"),
        pytest.param("worker", id="NPL-07-exactly-10-worker"),
    ],
)
def test_exact_count_window_still_produces_empty_final_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner_name: str,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    queue = fake_sqlite_queue(tmp_path, clock)
    _add_items(queue, *(f"item-{index}" for index in range(10)))
    notifier = _notifier(every_items=10)

    options = {"max_items": 10} if runner_name == "worker" else {}
    result = _run(runner_name, queue, _build(_SuccessStep), [notifier], **options)

    periodic, final = notifier.summaries
    assert result.processed == 10
    assert periodic.final is False
    assert periodic.processed == periodic.completed == 10
    assert periodic.stop_reason is None
    assert final.final is True
    assert final.processed == 0
    assert final.completed == 0
    assert final.window_started_at == periodic.window_ended_at
    assert final.stop_reason == ("max_items" if runner_name == "worker" else None)


@pytest.mark.parametrize("case", [0], ids=["NPL-17-idle-wake"])
def test_worker_idle_wakes_at_due_time_sends_and_keeps_running(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 2
    queue = fake_sqlite_queue(tmp_path, clock)
    _add_items(queue, "only")
    notifier = _notifier(interval=60)

    result = _run(
        "worker",
        queue,
        _build(_SuccessStep),
        [notifier],
        stop_event=stop_event,
    )

    periodic, final = notifier.summaries
    assert len(clock.sleeps) == 2
    assert clock.sleeps[0] == pytest.approx(60)
    assert periodic.final is False
    assert periodic.processed == periodic.completed == 1
    assert periodic.window_started_at == T0
    assert periodic.window_ended_at == T0 + timedelta(seconds=60)
    assert periodic.stop_reason is None
    assert final.final is True
    assert final.processed == 0
    assert final.stop_reason == "stop_event"
    assert result.processed == 1
    assert result.stop_reason.value == "stop_event"


@pytest.mark.parametrize("case", [0], ids=["NPL-11-elapsed-empty-interval"])
def test_elapsed_idle_interval_on_empty_window_sends_nothing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    stop_event = threading.Event()
    clock.stop_event = stop_event
    clock.stop_after_sleeps = 1
    queue = fake_sqlite_queue(tmp_path, clock)
    notifier = _notifier(interval=3600)

    result = _run(
        "worker",
        queue,
        _build(_SuccessStep),
        [notifier],
        stop_event=stop_event,
        poll_interval=5000.0,
        max_poll_interval=5000.0,
    )

    assert clock.monotonic() > 3600
    assert len(clock.sleeps) == 1
    assert result.processed == 0
    assert notifier.summaries == []


@pytest.mark.parametrize("case", [0], ids=["NPL-18-empty-window-roll"])
def test_empty_overdue_window_rolls_by_whole_intervals_before_first_item(
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    notifier = _notifier(interval=60)
    notifications = _RunNotifications(
        [notifier],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.periodic-roll"),
        run_summary=QueueRunSummary(),
        now_utc=clock.now_utc,
    )

    clock.sleep(250)
    assert notifications.seconds_until_due() is None
    notifications.item_settled(
        _item("first"), _ItemDisposition.COMPLETED, None, None, None
    )
    assert notifications.seconds_until_due() == pytest.approx(50)
    clock.sleep(50)
    notifications.send_due()
    notifications.finish(run_error=None, stop_reason=None)

    periodic, final = notifier.summaries
    assert periodic.final is False
    assert periodic.processed == periodic.completed == 1
    assert periodic.window_started_at == T0 + timedelta(seconds=240)
    assert periodic.window_ended_at == T0 + timedelta(seconds=300)
    assert final.final is True
    assert final.processed == 0
    assert final.window_started_at == periodic.window_ended_at


@pytest.mark.parametrize("case", [0], ids=["NPL-19-hourly-fake-clock"])
def test_worker_hourly_interval_over_three_hours_then_final(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    queue = fake_sqlite_queue(tmp_path, clock)
    _add_items(queue, *(f"item-{index}" for index in range(18)))
    notifier = _notifier(interval=3600)

    result = _run(
        "worker",
        queue,
        _build(lambda: _AdvanceClockStep(clock, 600)),
        [notifier],
        max_items=18,
    )

    assert result.processed == result.completed == 18
    assert [report.processed for report in notifier.summaries] == [6, 6, 6, 0]
    assert [report.final for report in notifier.summaries] == [
        False,
        False,
        False,
        True,
    ]
    for hour, report in enumerate(notifier.summaries[:3]):
        assert report.window_started_at == T0 + timedelta(hours=hour)
        assert report.window_ended_at == T0 + timedelta(hours=hour + 1)
        assert report.completed == 6
        assert report.stop_reason is None
        assert report.run_error == ""
    final = notifier.summaries[-1]
    assert final.window_started_at == notifier.summaries[-2].window_ended_at
    assert final.window_ended_at == T0 + timedelta(hours=3)
    assert final.stop_reason == "max_items"


@pytest.mark.parametrize("case", [0], ids=["NPL-19-count-25-items"])
def test_worker_count_windows_over_25_items_end_with_remainder(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    queue = fake_sqlite_queue(tmp_path, clock)
    _add_items(queue, *(f"item-{index}" for index in range(25)))
    notifier = _notifier(every_items=10)

    result = _run(
        "worker",
        queue,
        _build(_SuccessStep),
        [notifier],
        max_items=25,
    )

    assert result.processed == result.completed == 25
    assert [report.processed for report in notifier.summaries] == [10, 10, 5]
    assert [report.final for report in notifier.summaries] == [False, False, True]
    first, second, final = notifier.summaries
    assert first.completed == second.completed == 10
    assert final.completed == 5
    assert second.window_started_at == first.window_ended_at
    assert final.window_started_at == second.window_ended_at
    assert first.stop_reason == second.stop_reason is None
    assert final.stop_reason == "max_items"


@pytest.mark.parametrize("case", [0], ids=["NPL-16-independent-notifiers"])
def test_notifiers_keep_independent_periodic_windows_and_ownership(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    queue = fake_sqlite_queue(tmp_path, clock)
    _add_items(queue, "first", "second")
    every_item = _notifier(every_items=1)
    every_two = _notifier(every_items=2)

    _run("loop", queue, _build(_SuccessStep), [every_item, every_two])

    assert [report.processed for report in every_item.summaries] == [1, 1, 0]
    assert [report.final for report in every_item.summaries] == [False, False, True]
    assert [report.processed for report in every_two.summaries] == [2, 0]
    assert [report.final for report in every_two.summaries] == [False, True]
    assert every_item.summaries[-1].window_started_at == (
        every_item.summaries[-2].window_ended_at
    )
    assert every_two.summaries[-1].window_started_at == (
        every_two.summaries[-2].window_ended_at
    )


@pytest.mark.parametrize("case", [0], ids=["NPL-18-per-send-clock-baselines"])
def test_slow_notifier_cannot_unpair_next_notifier_window_baselines(
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    slow = _AdvanceOnceSummaryNotifier(clock)
    second = _notifier(interval=10)
    notifications = _RunNotifications(
        [slow, second],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.per-send-clock-baselines"),
        run_summary=QueueRunSummary(),
        now_utc=clock.now_utc,
    )

    clock.sleep(5)
    notifications.item_settled(
        _item("first"), _ItemDisposition.COMPLETED, None, None, None
    )
    clock.sleep(10)
    notifications.item_settled(
        _item("second"), _ItemDisposition.COMPLETED, None, None, None
    )

    second_window = notifications._windows[1]
    assert second_window.started_mono == pytest.approx(35)
    assert second_window.started_utc == T0 + timedelta(seconds=35)

    clock.sleep(5)
    notifications.item_settled(
        _item("third"), _ItemDisposition.COMPLETED, None, None, None
    )
    clock.sleep(10)
    notifications.send_due()

    first, rollover = second.summaries
    assert first.window_started_at == T0
    assert first.window_ended_at == T0 + timedelta(seconds=35)
    assert first.processed == 2
    assert rollover.window_started_at == T0 + timedelta(seconds=35)
    assert rollover.window_ended_at == T0 + timedelta(seconds=50)
    assert rollover.processed == 1
    assert rollover.window_started_at <= rollover.window_ended_at


@pytest.mark.parametrize("case", [0], ids=["NPL-18-subnormal-empty-roll"])
def test_subnormal_interval_rolls_empty_window_without_overflow(
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    notifier = _notifier(interval=5e-324)
    notifications = _RunNotifications(
        [notifier],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.subnormal-empty-roll"),
        run_summary=QueueRunSummary(),
        now_utc=clock.now_utc,
    )

    clock.sleep(1)
    notifications.item_settled(
        _item("first"), _ItemDisposition.COMPLETED, None, None, None
    )
    notifications.finish(run_error=None, stop_reason=None)

    (report,) = notifier.summaries
    assert report.final is True
    assert report.processed == report.completed == 1
    assert report.window_started_at == T0 + timedelta(seconds=1)
    assert report.window_ended_at == T0 + timedelta(seconds=1)
    assert report.window_started_at <= report.window_ended_at
