"""Final run-summary routing, counts, and lifecycle ordering."""

from __future__ import annotations

import json
import threading
from datetime import timedelta, timezone
from pathlib import Path

import pytest

import rpacore._worker as worker_module
from rpacore import (
    NotificationPolicy,
    QueueWorkerStopReason,
    RunSummaryReport,
    run_queue_loop,
    run_queue_worker,
)
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.queue import QueueItem, QueueLeaseLostError
from rpacore.notify import WebhookNotifier
from rpacore.report import TransactionReport
from rpacore.step import Step
from rpacore.transaction import Transaction
from tests.fake_remote_queue import FakeRemoteQueue
from tests.notify_helpers import webhook_config
from tests.notify_servers import HttpRecorder
from tests.test_runner_notifications import (
    _build,
    _BusinessFailStep,
    _FlakySystemStep,
    _item,
    _SuccessStep,
)
from tests.worker_helpers import FakeClock, fake_sqlite_queue, sqlite_queue


_CREDS = EnvCredentialProvider()
_WORKER_ID = "summary-test"


class _SummaryNotifier:
    def __init__(self, events: list[str] | None = None) -> None:
        self.policy = NotificationPolicy(notify_on="never", summary=True)
        self.events = events
        self.reports: list[TransactionReport] = []
        self.summaries: list[RunSummaryReport] = []

    def send(self, report: TransactionReport) -> None:
        self.reports.append(report)

    def send_summary(self, summary: RunSummaryReport) -> None:
        self.summaries.append(summary)
        if self.events is not None:
            self.events.append("summary")


class BrokenStrError(Exception):
    def __str__(self) -> str:
        raise RuntimeError("broken exception __str__")


class _AdvanceClockStep(Step):
    def __init__(self, clock: FakeClock) -> None:
        super().__init__("step", 1)
        self.clock = clock

    def execute(self, ctx: ProcessContext) -> None:
        self.clock.now += timedelta(seconds=10)


@pytest.mark.parametrize(
    "stop_mode",
    [
        pytest.param("loop", id="NPL-07-loop"),
        pytest.param("stop_event", id="NPL-07-worker-stop-event"),
        pytest.param("max_items", id="NPL-07-worker-max-items"),
        pytest.param("max_duration", id="NPL-07-worker-max-duration"),
    ],
)
def test_final_summary_precedes_on_finish_for_every_return_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stop_mode: str,
) -> None:
    events: list[str] = []
    notifier = _SummaryNotifier(events)
    stop_event = threading.Event() if stop_mode == "stop_event" else None
    clock = FakeClock() if stop_mode == "max_duration" else None

    if clock is None:
        queue = sqlite_queue(tmp_path)
        build = _build(_SuccessStep)
    else:
        queue = fake_sqlite_queue(tmp_path, clock)
        monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
        build = lambda item: Transaction(
            reference=item.reference,
            steps=[_AdvanceClockStep(clock)],
            definition_identity="tests.run-summary/v1",
        )
    queue.add(_item("settled"))

    def after_item(item, transaction, error) -> None:
        if stop_event is not None:
            stop_event.set()

    summaries_at_finish: list[int] = []
    finished: list[object] = []

    def on_finish(summary) -> None:
        finished.append(summary)
        summaries_at_finish.append(len(notifier.summaries))
        events.append("on_finish")

    common = {
        "worker_id": _WORKER_ID,
        "notifiers": [notifier],
        "after_item": after_item,
        "on_finish": on_finish,
    }
    if stop_mode == "loop":
        result = run_queue_loop(
            queue, Engine(), build, {}, _CREDS, **common
        )
        expected_stop_reason = None
    else:
        result = run_queue_worker(
            queue,
            Engine(),
            build,
            {},
            _CREDS,
            stop_event=stop_event,
            max_items=1 if stop_mode == "max_items" else None,
            max_duration=5.0 if stop_mode == "max_duration" else None,
            poll_interval=0.01,
            max_poll_interval=0.02,
            **common,
        )
        expected_stop_reason = stop_mode

    (report,) = notifier.summaries
    assert notifier.reports == []
    assert events == ["summary", "on_finish"]
    assert summaries_at_finish == [1]
    assert len(finished) == 1
    assert result.processed == result.completed == 1
    assert report.worker_id == _WORKER_ID
    assert report.final is True
    assert report.stop_reason == expected_stop_reason
    assert report.run_error == ""
    assert report.processed == report.completed == 1
    assert report.retry_scheduled == 0
    assert report.terminal_failed == 0
    assert report.transition_unknown == 0
    assert report.lease_lost == 0
    assert report.window_started_at.tzinfo is not None
    assert report.window_ended_at.tzinfo is not None
    assert report.window_started_at.utcoffset() == timedelta(0)
    assert report.window_ended_at.utcoffset() == timedelta(0)
    assert report.window_started_at <= report.window_ended_at
    if stop_mode != "loop":
        assert result.stop_reason is QueueWorkerStopReason(stop_mode)


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-07-ordinary-error-loop"),
        pytest.param("worker", id="NPL-07-ordinary-error-worker"),
    ],
)
def test_ordinary_run_error_still_sends_final_summary_before_on_finish(
    runner_name: str,
) -> None:
    events: list[str] = []
    notifier = _SummaryNotifier(events)
    queue = FakeRemoteQueue([_item("not-claimed")])
    error = RuntimeError("claim broke")
    queue.fail_next("next_item", error)
    summaries_at_finish: list[int] = []
    finished: list[object] = []

    def on_finish(summary) -> None:
        finished.append(summary)
        summaries_at_finish.append(len(notifier.summaries))
        events.append("on_finish")

    options = {
        "worker_id": _WORKER_ID,
        "notifiers": [notifier],
        "on_finish": on_finish,
    }
    runner = run_queue_loop if runner_name == "loop" else run_queue_worker
    with pytest.raises(RuntimeError) as caught:
        runner(queue, Engine(), _build(_SuccessStep), {}, _CREDS, **options)

    assert caught.value is error
    (report,) = notifier.summaries
    assert report.final is True
    assert report.stop_reason is None
    assert report.run_error == "RuntimeError: claim broke"
    assert report.processed == 0
    assert events == ["summary", "on_finish"]
    assert summaries_at_finish == [1]
    assert len(finished) == 1


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-07-settled-error-loop"),
        pytest.param("worker", id="NPL-07-settled-error-worker"),
    ],
)
def test_settled_item_survives_in_final_summary_when_later_claim_raises(
    runner_name: str,
) -> None:
    events: list[str] = []
    notifier = _SummaryNotifier(events)
    queue = FakeRemoteQueue([_item("done"), _item("not-claimed")])
    error = RuntimeError("later claim broke")
    finished: list[object] = []

    def after_item(item, transaction, callback_error) -> None:
        queue.fail_next("next_item", error)

    def on_finish(summary) -> None:
        finished.append(summary)
        events.append("on_finish")

    options = {
        "worker_id": _WORKER_ID,
        "notifiers": [notifier],
        "after_item": after_item,
        "on_finish": on_finish,
    }
    with pytest.raises(RuntimeError) as caught:
        if runner_name == "worker":
            run_queue_worker(
                queue,
                Engine(),
                _build(_SuccessStep),
                {},
                _CREDS,
                poll_interval=0.01,
                max_poll_interval=0.02,
                **options,
            )
        else:
            run_queue_loop(
                queue, Engine(), _build(_SuccessStep), {}, _CREDS, **options
            )

    assert caught.value is error
    (report,) = notifier.summaries
    assert report.final is True
    assert report.run_error == "RuntimeError: later claim broke"
    assert report.processed == report.completed == 1
    assert events == ["summary", "on_finish"]
    assert len(finished) == 1


@pytest.mark.parametrize("case", [0], ids=["NPL-07-loop-local-webhook"])
def test_loop_sends_only_final_summary_to_local_webhook(
    tmp_path: Path, case: int
) -> None:
    queue = sqlite_queue(tmp_path)
    queue.add(_item("done"))
    with HttpRecorder() as server:
        notifier = WebhookNotifier(
            webhook_config(
                server.url("/hook"), notify_on="never", summary=True
            ),
            _CREDS,
        )
        result = run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
        )
        (request,) = server.requests

    body = json.loads(request.body)
    assert result.processed == result.completed == 1
    assert body["type"] == "run_summary"
    assert body["summary"]["final"] is True
    assert body["summary"]["processed"] == 1
    assert body["summary"]["completed"] == 1
    assert body["summary"]["terminal_failed"] == 0


class _DispositionQueue(FakeRemoteQueue):
    def fail(
        self,
        item_id: str,
        *,
        retry: bool = True,
        claimed_by: str,
        claim_token: str,
    ):
        if item_id == "lease":
            raise QueueLeaseLostError("lease lost at final transition")
        outcome = super().fail(
            item_id,
            retry=retry,
            claimed_by=claimed_by,
            claim_token=claim_token,
        )
        return None if item_id == "unknown" else outcome


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-08-loop"),
        pytest.param("worker", id="NPL-08-worker"),
    ],
)
def test_final_summary_carries_every_disposition_and_window_field(
    tmp_path: Path,
    runner_name: str,
) -> None:
    queue = _DispositionQueue(
        [
            _item("done"),
            _item("retry"),
            _item("terminal"),
            _item("unknown"),
            _item("lease"),
        ],
        max_retries=1,
    )
    notifier = _SummaryNotifier()
    attempts: dict[str, int] = {}

    def build(item: QueueItem) -> Transaction:
        if item.reference == "retry":
            return _build(lambda: _FlakySystemStep(attempts, failures=1))(item)
        if item.reference in {"terminal", "unknown", "lease"}:
            return _build(_BusinessFailStep)(item)
        return _build(_SuccessStep)(item)

    options = {
        "worker_id": _WORKER_ID,
        "notifiers": [notifier],
    }
    if runner_name == "worker":
        result = run_queue_worker(
            queue,
            Engine(),
            build,
            {},
            _CREDS,
            max_items=6,
            poll_interval=0.01,
            max_poll_interval=0.02,
            **options,
        )
        expected_stop_reason = "max_items"
    else:
        result = run_queue_loop(queue, Engine(), build, {}, _CREDS, **options)
        expected_stop_reason = None

    (report,) = notifier.summaries
    assert report.worker_id == _WORKER_ID
    assert report.window_started_at <= report.window_ended_at
    assert report.window_started_at.tzinfo is timezone.utc
    assert report.window_ended_at.tzinfo is timezone.utc
    assert report.final is True
    assert report.stop_reason == expected_stop_reason
    assert report.run_error == ""
    assert report.completed == 2
    assert report.retry_scheduled == 1
    assert report.terminal_failed == 1
    assert report.transition_unknown == 1
    assert report.lease_lost == 1
    assert report.processed == 6
    assert report.processed == (
        report.completed
        + report.retry_scheduled
        + report.terminal_failed
        + report.transition_unknown
        + report.lease_lost
    )
    assert isinstance(report.failures, tuple)
    assert report.failures_omitted == 0
    assert result.processed == 6
    assert result.completed == 2
    assert result.retry_scheduled == 1
    assert result.terminal_failed == 1
    assert result.transition_unknown == 1
    assert result.lease_lost == 1


@pytest.mark.parametrize("case", [0], ids=["NPL-08-summary-window-ownership"])
def test_each_summary_notifier_receives_its_own_window(case: int) -> None:
    queue = FakeRemoteQueue(
        [_item("done"), _item("terminal")], max_retries=0
    )
    first = _SummaryNotifier()
    second = _SummaryNotifier()

    def build(item: QueueItem) -> Transaction:
        step = _BusinessFailStep if item.reference == "terminal" else _SuccessStep
        return _build(step)(item)

    run_queue_loop(
        queue,
        Engine(),
        build,
        {},
        _CREDS,
        worker_id=_WORKER_ID,
        notifiers=[first, second],
    )

    (first_report,) = first.summaries
    (second_report,) = second.summaries
    assert first.reports == second.reports == []
    assert first_report is not second_report
    for report in (first_report, second_report):
        assert report.final is True
        assert report.processed == 2
        assert report.completed == 1
        assert report.terminal_failed == 1
        assert report.retry_scheduled == 0
        assert report.transition_unknown == 0
        assert report.lease_lost == 0


@pytest.mark.parametrize(
    "empty_case",
    [
        pytest.param("loop", id="NPL-11-empty-loop"),
        pytest.param("stop_event", id="NPL-11-stop-before-first-claim"),
        pytest.param("idle", id="NPL-11-worker-idle-whole-run"),
    ],
)
def test_empty_successful_run_sends_no_final_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    empty_case: str,
) -> None:
    notifier = _SummaryNotifier()
    stop_event = threading.Event() if empty_case != "loop" else None

    if empty_case == "idle":
        clock = FakeClock()
        clock.stop_event = stop_event
        clock.stop_after_sleeps = 2
        queue = fake_sqlite_queue(tmp_path, clock)
        monkeypatch.setattr(worker_module, "_monotonic", clock.monotonic)
    else:
        queue = sqlite_queue(tmp_path)
    if empty_case == "stop_event":
        assert stop_event is not None
        stop_event.set()

    options = {
        "worker_id": _WORKER_ID,
        "notifiers": [notifier],
        "stop_event": stop_event,
    }
    if empty_case == "loop":
        result = run_queue_loop(
            queue, Engine(), _build(_SuccessStep), {}, _CREDS, **options
        )
    else:
        result = run_queue_worker(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            poll_interval=0.01,
            max_poll_interval=0.02,
            **options,
        )

    assert result.processed == 0
    assert notifier.summaries == []
    assert notifier.reports == []
