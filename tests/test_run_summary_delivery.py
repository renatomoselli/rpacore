"""Summary-delivery failure containment and notifier isolation."""

from __future__ import annotations

import json
from io import StringIO
from pathlib import Path

import pytest

from rpacore import QueueRunSummary, RunSummaryReport, run_queue_loop
from rpacore.engine import Engine
from rpacore.logger import configure_logger
from rpacore.queue import QueueItem, QueueStatus
from tests.fake_remote_queue import FakeRemoteQueue
from tests.test_run_summary import _CREDS, _SummaryNotifier, _WORKER_ID
from tests.test_runner_notifications import _build, _item, _SuccessStep
from tests.worker_helpers import sqlite_queue


class _FailingSummaryNotifier(_SummaryNotifier):
    def __init__(self, error: BaseException) -> None:
        super().__init__()
        self.error = error

    def send_summary(self, summary: RunSummaryReport) -> None:
        self.summaries.append(summary)
        raise self.error


@pytest.mark.parametrize(
    "run_mode",
    [
        pytest.param("return", id="NPL-13-nonretryable-return"),
        pytest.param("raise", id="NPL-13-nonretryable-raised-run"),
    ],
)
def test_nonretryable_summary_failure_is_contained_and_logged_once(
    monkeypatch: pytest.MonkeyPatch,
    run_mode: str,
) -> None:
    run_error = LookupError("later claim broke")
    summary_error = RuntimeError("summary send broke")
    queue = FakeRemoteQueue([_item("done")])
    notifier = _FailingSummaryNotifier(summary_error)
    sleeps: list[float] = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    stream = StringIO()
    logger = configure_logger(
        name=f"rpacore.test.npl-13.{run_mode}", fmt="json", stream=stream
    )
    finished: list[QueueRunSummary] = []

    def after_item(item: QueueItem, transaction, error) -> None:
        if run_mode == "raise":
            queue.fail_next("next_item", run_error)

    result = None
    caught = None
    if run_mode == "raise":
        with pytest.raises(LookupError) as exc_info:
            run_queue_loop(
                queue,
                Engine(),
                _build(_SuccessStep),
                {},
                _CREDS,
                worker_id=_WORKER_ID,
                notifiers=[notifier],
                logger=logger,
                after_item=after_item,
                on_finish=finished.append,
            )
        caught = exc_info.value
    else:
        result = run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
            logger=logger,
            after_item=after_item,
            on_finish=finished.append,
        )

    if caught is not None:
        assert caught is run_error
    else:
        assert result is not None
        assert result.processed == result.completed == 1
        assert result.notification_errors == 1
    assert len(finished) == 1
    assert finished[0].processed == finished[0].completed == 1
    assert finished[0].terminal_failed == 0
    assert finished[0].notification_errors == 1
    assert sleeps == []
    (report,) = notifier.summaries
    assert report.processed == report.completed == 1
    assert report.run_error == (
        "LookupError: later claim broke" if run_mode == "raise" else ""
    )
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    errors = [
        record for record in records
        if record["event"] == "rpacore.notifier.error"
    ]
    assert len(errors) == 1
    assert errors[0]["attributes"] == {
        "notifier": "_FailingSummaryNotifier",
        "notification_kind": "summary",
        "attempt": 1,
        "max_attempts": 3,
    }


@pytest.mark.parametrize("case", [0], ids=["NPL-13-second-notifier-isolated"])
def test_one_summary_notifier_failure_does_not_block_the_next(
    monkeypatch: pytest.MonkeyPatch,
    case: int,
) -> None:
    queue = FakeRemoteQueue([_item("done")])
    first = _FailingSummaryNotifier(RuntimeError("first summary broke"))
    second = _SummaryNotifier()
    sleeps: list[float] = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    stream = StringIO()
    logger = configure_logger(
        name="rpacore.test.npl-13.notifier-isolation", fmt="json", stream=stream
    )
    finished: list[QueueRunSummary] = []

    result = run_queue_loop(
        queue,
        Engine(),
        _build(_SuccessStep),
        {},
        _CREDS,
        worker_id=_WORKER_ID,
        notifiers=[first, second],
        logger=logger,
        on_finish=finished.append,
    )

    assert result.processed == result.completed == 1
    assert result.terminal_failed == 0
    assert result.notification_errors == 1
    assert finished == [result]
    assert sleeps == []
    (first_report,) = first.summaries
    (second_report,) = second.summaries
    assert first_report.processed == first_report.completed == 1
    assert second_report.processed == second_report.completed == 1
    assert second_report.terminal_failed == 0
    assert second_report.run_error == ""
    assert second_report.failures == ()
    assert second.reports == []
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    retries = [
        record for record in records
        if record["event"] == "rpacore.notifier.retry"
    ]
    assert retries == []
    errors = [
        record for record in records
        if record["event"] == "rpacore.notifier.error"
    ]
    assert len(errors) == 1
    assert errors[0]["attributes"] == {
        "notifier": "_FailingSummaryNotifier",
        "notification_kind": "summary",
        "attempt": 1,
        "max_attempts": 3,
    }


@pytest.mark.parametrize(
    "fatal_type",
    [
        pytest.param(MemoryError, id="NPL-13-summary-memory-error"),
        pytest.param(KeyboardInterrupt, id="NPL-13-summary-keyboard-interrupt"),
        pytest.param(SystemExit, id="NPL-13-summary-system-exit"),
    ],
)
def test_fatal_summary_send_preserves_item_outcome_and_calls_on_finish_once(
    tmp_path: Path,
    fatal_type: type[BaseException],
) -> None:
    error = fatal_type("summary fatal")
    queue = sqlite_queue(tmp_path)
    queue.add(_item("done"))
    notifier = _FailingSummaryNotifier(error)
    finished: list[QueueRunSummary] = []

    with pytest.raises(fatal_type) as caught:
        run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
            on_finish=finished.append,
        )

    assert caught.value is error
    assert queue.get_item("done").status is QueueStatus.SUCCESSFUL
    assert len(finished) == 1
    assert finished[0].processed == finished[0].completed == 1
    assert finished[0].notification_errors == 0
