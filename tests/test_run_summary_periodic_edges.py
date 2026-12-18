"""Edge coverage for periodic run-summary schedules and window resets."""

from __future__ import annotations

import logging
import threading
from datetime import timedelta
from pathlib import Path

import pytest

from rpacore import QueueRunSummary
from rpacore._run_notifications import _ItemDisposition, _RunNotifications
from rpacore.queue import QueueItem
from tests.test_run_summary import _WORKER_ID
from tests.test_run_summary_periodic import (
    _AdvanceClockStep,
    _ClaimEventQueue,
    _add_items,
    _item,
    _notifier,
    _patch_clocks,
    _run,
)
from tests.test_runner_notifications import _build, _SuccessStep
from tests.worker_helpers import T0, FakeClock, fake_sqlite_queue


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-16-interval-then-count-loop"),
        pytest.param("worker", id="NPL-16-interval-then-count-worker"),
    ],
)
def test_interval_then_count_preserve_both_schedules_across_resets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner_name: str,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    events: list[str] = []
    queue = _ClaimEventQueue(tmp_path, clock, events)
    _add_items(queue, *(f"item-{index}" for index in range(6)))
    notifier = _notifier(interval=60, every_items=3, events=events)
    advances = {"item-1": 70, "item-5": 70}

    def build(item: QueueItem):
        return _build(
            lambda: _AdvanceClockStep(clock, advances.get(item.reference, 0))
        )(item)

    options = {"max_items": 6} if runner_name == "worker" else {}
    result = _run(runner_name, queue, build, [notifier], **options)

    assert result.processed == result.completed == 6
    interval_first, count_first, final = notifier.summaries
    assert [report.final for report in notifier.summaries] == [False, False, True]
    assert interval_first.processed == interval_first.completed == 2
    assert interval_first.window_started_at == T0
    assert interval_first.window_ended_at == T0 + timedelta(seconds=70)
    assert count_first.processed == count_first.completed == 3
    assert count_first.window_started_at == interval_first.window_ended_at
    assert count_first.window_ended_at == interval_first.window_ended_at
    assert final.processed == final.completed == 1
    assert final.window_started_at == T0 + timedelta(seconds=130)
    assert final.window_ended_at == T0 + timedelta(seconds=140)
    assert events[:8] == [
        "claim",
        "claim",
        "summary",
        "claim",
        "claim",
        "claim",
        "summary",
        "claim",
    ]


@pytest.mark.parametrize("case", [0], ids=["NPL-17-selective-idle-notifiers"])
def test_worker_idle_wakes_earliest_and_retains_non_due_windows(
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
    fast = _notifier(interval=10)
    slow = _notifier(interval=30)
    count_only = _notifier(every_items=2)

    result = _run(
        "worker",
        queue,
        _build(_SuccessStep),
        [fast, slow, count_only],
        stop_event=stop_event,
    )

    assert clock.sleeps == [10, 20]
    assert result.processed == result.completed == 1
    fast_periodic, fast_final = fast.summaries
    slow_periodic, slow_final = slow.summaries
    (count_final,) = count_only.summaries
    assert fast_periodic.processed == 1
    assert fast_periodic.window_started_at == T0
    assert fast_periodic.window_ended_at == T0 + timedelta(seconds=10)
    assert fast_final.processed == 0
    assert fast_final.window_started_at == fast_periodic.window_ended_at
    assert fast_final.window_ended_at == T0 + timedelta(seconds=30)
    assert slow_periodic.processed == 1
    assert slow_periodic.window_started_at == T0
    assert slow_periodic.window_ended_at == T0 + timedelta(seconds=30)
    assert slow_final.processed == 0
    assert slow_final.window_started_at == slow_periodic.window_ended_at
    assert slow_final.window_ended_at == slow_periodic.window_ended_at
    assert count_final.processed == count_final.completed == 1
    assert count_final.window_started_at == T0
    assert count_final.window_ended_at == T0 + timedelta(seconds=30)
    assert fast_periodic.stop_reason is slow_periodic.stop_reason is None
    assert fast_final.stop_reason == slow_final.stop_reason == "stop_event"
    assert count_final.stop_reason == "stop_event"


@pytest.mark.parametrize("case", [0], ids=["NPL-10-consecutive-periodic-caps"])
def test_consecutive_periodic_windows_keep_independent_failure_caps(
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    notifier = _notifier(every_items=60)
    notifications = _RunNotifications(
        [notifier],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.consecutive-periodic-caps"),
        run_summary=QueueRunSummary(),
        now_utc=clock.now_utc,
    )
    held: list[int] = []

    for index in range(127):
        disposition = (
            _ItemDisposition.UNKNOWN if index % 10 == 0 else _ItemDisposition.FAILED
        )
        notifications.item_settled(
            _item(f"failed-{index:03}"), disposition, None, None, None
        )
        held.append(len(notifications._windows[0].failures))
    notifications.finish(run_error=None, stop_reason=None)

    cycle = list(range(1, 51)) + [50] * 9 + [0]
    assert held == cycle * 2 + list(range(1, 8))
    first, second, final = notifier.summaries
    assert [report.processed for report in notifier.summaries] == [60, 60, 7]
    assert [report.failures_omitted for report in notifier.summaries] == [10, 10, 0]
    assert first.terminal_failed == second.terminal_failed == 54
    assert first.transition_unknown == second.transition_unknown == 6
    assert final.terminal_failed == 6
    assert final.transition_unknown == 1
    expected_starts = [0, 60, 120]
    for report, start in zip(notifier.summaries, expected_starts, strict=True):
        expected_count = 7 if report.final else 50
        assert [failure.reference for failure in report.failures] == [
            f"failed-{index:03}"
            for index in range(start, start + expected_count)
        ]
        assert [failure.disposition for failure in report.failures] == [
            "unknown" if index % 10 == 0 else "failed"
            for index in range(start, start + expected_count)
        ]
    assert first.final is second.final is False
    assert final.final is True


class _StopAtClock(FakeClock):
    """End an injected idle wait when the stop event is observed."""

    def __init__(self, stop_at: float) -> None:
        super().__init__()
        self.stop_at = stop_at

    def sleep(self, seconds: float) -> None:
        remaining = max(0.0, self.stop_at - self.monotonic())
        super().sleep(min(seconds, remaining))
        if self.stop_event is not None:
            self.stop_event.set()


@pytest.mark.parametrize(
    ("stop_mode", "deadline"),
    [
        pytest.param("stop_event", 59, id="NPL-17-stop-before-summary-deadline"),
        pytest.param("stop_event", 60, id="NPL-17-stop-at-summary-deadline"),
        pytest.param("max_duration", 59, id="NPL-17-duration-before-summary-deadline"),
        pytest.param("max_duration", 60, id="NPL-17-duration-at-summary-deadline"),
    ],
)
def test_idle_stop_before_or_at_summary_deadline_orders_periodic_and_final(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stop_mode: str,
    deadline: float,
) -> None:
    stop_event = threading.Event() if stop_mode == "stop_event" else None
    clock = _StopAtClock(deadline) if stop_event is not None else FakeClock()
    _patch_clocks(monkeypatch, clock)
    if stop_event is not None:
        clock.stop_event = stop_event
    queue = fake_sqlite_queue(tmp_path, clock)
    _add_items(queue, "only")
    notifier = _notifier(interval=60)
    finished: list[object] = []
    summary_counts_at_finish: list[int] = []

    def on_finish(summary: object) -> None:
        finished.append(summary)
        summary_counts_at_finish.append(len(notifier.summaries))

    options = (
        {"stop_event": stop_event}
        if stop_event is not None
        else {"max_duration": deadline}
    )
    result = _run(
        "worker",
        queue,
        _build(_SuccessStep),
        [notifier],
        on_finish=on_finish,
        **options,
    )

    assert clock.sleeps == [deadline]
    assert result.stop_reason.value == stop_mode
    assert finished == [result]
    assert summary_counts_at_finish == [1 if deadline < 60 else 2]
    final = notifier.summaries[-1]
    assert final.final is True
    assert final.stop_reason == stop_mode
    assert final.window_ended_at == T0 + timedelta(seconds=deadline)
    if deadline < 60:
        assert final.processed == final.completed == 1
        assert final.window_started_at == T0
    else:
        periodic = notifier.summaries[0]
        assert periodic.final is False
        assert periodic.stop_reason is None
        assert periodic.processed == periodic.completed == 1
        assert periodic.window_started_at == T0
        assert periodic.window_ended_at == T0 + timedelta(seconds=60)
        assert final.processed == 0
        assert final.window_started_at == periodic.window_ended_at


@pytest.mark.parametrize("case", [0], ids=["NPL-18-empty-roll-after-periodic"])
def test_empty_rollover_aligns_to_earlier_periodic_end_without_heartbeats(
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    clock = FakeClock()
    _patch_clocks(monkeypatch, clock)
    notifier = _notifier(interval=60, every_items=2)
    notifications = _RunNotifications(
        [notifier],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.empty-roll-after-periodic"),
        run_summary=QueueRunSummary(),
        now_utc=clock.now_utc,
    )

    notifications.item_settled(
        _item("first"), _ItemDisposition.COMPLETED, None, None, None
    )
    clock.sleep(10)
    notifications.item_settled(
        _item("second"), _ItemDisposition.COMPLETED, None, None, None
    )
    assert len(notifier.summaries) == 1

    clock.sleep(250)
    assert notifications.seconds_until_due() is None
    notifications.send_due()
    assert len(notifier.summaries) == 1
    notifications.item_settled(
        _item("third"), _ItemDisposition.COMPLETED, None, None, None
    )
    assert notifications.seconds_until_due() == pytest.approx(50)
    assert len(notifier.summaries) == 1

    clock.sleep(50)
    notifications.send_due()
    clock.sleep(5)
    notifications.finish(run_error=None, stop_reason=None)

    count_periodic, residual_periodic, final = notifier.summaries
    assert count_periodic.processed == 2
    assert count_periodic.window_started_at == T0
    assert count_periodic.window_ended_at == T0 + timedelta(seconds=10)
    assert residual_periodic.final is False
    assert residual_periodic.processed == residual_periodic.completed == 1
    assert residual_periodic.window_started_at == T0 + timedelta(seconds=250)
    assert residual_periodic.window_ended_at == T0 + timedelta(seconds=310)
    assert final.final is True
    assert final.processed == 0
    assert final.window_started_at == residual_periodic.window_ended_at
    assert final.window_ended_at == T0 + timedelta(seconds=315)


@pytest.mark.parametrize("case", [0], ids=["NPL-17-zero-wait-means-due"])
def test_idle_wait_is_zero_only_when_the_interval_summary_is_due(
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    # 0.1 + 4.0 rounds to 4.1, yet 4.1 - 0.1 is just below 4.0. The idle wait
    # and the due check must agree there: a zero wait for a summary that is not
    # yet due makes an idle worker poll without waiting.
    now = {"mono": 0.1}
    monkeypatch.setattr(
        "rpacore._run_notifications._monotonic", lambda: now["mono"]
    )
    notifier = _notifier(interval=4.0)
    notifications = _RunNotifications(
        [notifier],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.zero-wait-means-due"),
        run_summary=QueueRunSummary(),
        now_utc=lambda: T0,
    )
    now["mono"] = 0.2
    notifications.item_settled(
        _item("first"), _ItemDisposition.COMPLETED, None, None, None
    )

    now["mono"] = 0.1 + 4.0
    wait = notifications.seconds_until_due()
    notifications.send_due()
    assert wait is not None
    assert (wait == 0) is bool(notifier.summaries)

    now["mono"] = 4.2
    assert notifications.seconds_until_due() == 0
    notifications.send_due()
    (report,) = notifier.summaries
    assert report.final is False
    assert report.processed == 1
    assert notifications.seconds_until_due() is None
