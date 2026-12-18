"""Aborted-run summary behavior and fatal-signal exclusions."""

from __future__ import annotations

from pathlib import Path

import pytest

import rpacore.runner as runner_module
from rpacore import QueueRunSummary, run_queue_loop, run_queue_worker
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.queue import QueueItem, QueueLeaseLostError
from rpacore.step import Step
from rpacore.transaction import Transaction
from tests.fake_remote_queue import FakeRemoteQueue
from tests.test_run_summary import (
    BrokenStrError,
    _CREDS,
    _SummaryNotifier,
    _WORKER_ID,
)
from tests.test_runner_notifications import (
    _build,
    _item,
    _RecordingNotifier,
    _SuccessStep,
)


@pytest.mark.parametrize("case", [0], ids=["NPL-12-build-abort"])
def test_build_transaction_abort_preserves_error_and_sends_empty_summary(
    case: int,
) -> None:
    error = RuntimeError("build aborted")
    queue = FakeRemoteQueue([_item("build-abort")], max_retries=0)
    queue.fail_next("fail", error)
    notifier = _SummaryNotifier()
    finished: list[QueueRunSummary] = []

    def build(item: QueueItem) -> Transaction:
        raise error

    with pytest.raises(RuntimeError) as caught:
        run_queue_loop(
            queue,
            Engine(),
            build,
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
            on_finish=finished.append,
        )

    assert caught.value is error
    assert len(finished) == 1
    (report,) = notifier.summaries
    assert report.run_error == "RuntimeError: build aborted"
    assert report.processed == 0
    assert report.failures == ()


@pytest.mark.parametrize(
    "message",
    [
        pytest.param("", id="NPL-12-storage-empty-message"),
        pytest.param("s" * 600, id="NPL-12-storage-clipped"),
    ],
)
def test_storage_preparation_abort_sends_summary_even_with_empty_window(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    message: str,
) -> None:
    error = RuntimeError(message)
    queue = FakeRemoteQueue([_item("not-claimed")])
    notifier = _SummaryNotifier()
    finished: list[QueueRunSummary] = []

    def prepare(path: str) -> None:
        raise error

    monkeypatch.setattr(runner_module, "_prepare_transaction_database", prepare)
    with pytest.raises(RuntimeError) as caught:
        run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
            transaction_db_path=str(tmp_path / "transactions.db"),
            on_finish=finished.append,
        )

    assert caught.value is error
    assert queue.call_count("next_item") == 0
    assert len(finished) == 1
    (report,) = notifier.summaries
    expected = f"RuntimeError: {message}"
    assert report.run_error == (
        expected if len(expected) <= 500 else expected[:499] + "…"
    )
    assert len(report.run_error) <= 500
    assert report.processed == 0


@pytest.mark.parametrize("case", [0], ids=["NPL-12-sink-error"])
def test_sink_error_sends_final_summary_without_replacing_exception(
    case: int,
) -> None:
    error = ValueError("sink broke")
    queue = FakeRemoteQueue([_item("sink")], max_retries=0)
    notifier = _SummaryNotifier()
    finished: list[QueueRunSummary] = []

    def sink(fact) -> None:
        raise error

    with pytest.raises(ValueError) as caught:
        run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
            transition_sink=sink,
            on_finish=finished.append,
        )

    assert caught.value is error
    assert len(finished) == 1
    (report,) = notifier.summaries
    assert report.run_error == "ValueError: sink broke"
    assert report.processed == report.terminal_failed == 1
    assert report.failures[0].error == "ValueError: sink broke"


class _FatalStep(Step):
    def __init__(self, error: BaseException) -> None:
        super().__init__("fatal", 1)
        self.error = error

    def execute(self, ctx: ProcessContext) -> None:
        raise self.error


@pytest.mark.parametrize(
    ("fatal_type", "source"),
    [
        pytest.param(KeyboardInterrupt, "step", id="NPL-12-keyboard-interrupt-step"),
        pytest.param(MemoryError, "after_item", id="NPL-12-memory-error-after-item"),
        pytest.param(SystemExit, "build", id="NPL-12-system-exit-build"),
    ],
)
def test_fatal_run_signal_sends_no_summary_even_after_an_item_settled(
    fatal_type: type[BaseException],
    source: str,
) -> None:
    error = fatal_type("fatal run")
    queue = FakeRemoteQueue([_item("done"), _item("fatal")], max_retries=0)
    notifier = _SummaryNotifier()
    finished: list[QueueRunSummary] = []

    def build(item: QueueItem) -> Transaction:
        if item.reference == "fatal":
            if source == "build":
                raise error
            if source == "step":
                return _build(lambda: _FatalStep(error))(item)
        return _build(_SuccessStep)(item)

    def after_item(item: QueueItem, transaction, callback_error) -> None:
        if source == "after_item" and item.reference == "fatal":
            raise error

    with pytest.raises(fatal_type) as caught:
        run_queue_loop(
            queue,
            Engine(),
            build,
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
            after_item=after_item,
            on_finish=finished.append,
        )

    assert caught.value is error
    assert notifier.summaries == []
    assert len(finished) == 1
    assert finished[0].completed == 1


@pytest.mark.parametrize(
    "runner_name",
    [
        pytest.param("loop", id="NPL-12-policy-error-loop"),
        pytest.param("worker", id="NPL-12-policy-error-worker"),
    ],
)
def test_invalid_policy_beside_valid_summary_notifier_sends_no_summary(
    runner_name: str,
) -> None:
    valid = _SummaryNotifier()
    invalid = _RecordingNotifier()
    invalid.policy = "failure"
    queue = FakeRemoteQueue([_item("not-claimed")])
    finished: list[QueueRunSummary] = []
    runner = run_queue_loop if runner_name == "loop" else run_queue_worker

    with pytest.raises(TypeError, match="_RecordingNotifier.policy") as caught:
        runner(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[valid, invalid],
            on_finish=finished.append,
        )

    assert isinstance(caught.value, TypeError)
    assert valid.summaries == []
    assert valid.reports == []
    assert queue.call_count("next_item") == 0
    assert len(finished) == 1


@pytest.mark.parametrize("case", [0], ids=["NPL-12-broken-run-error-str"])
def test_later_claim_broken_str_preserves_exception_and_safe_run_error(
    case: int,
) -> None:
    error = BrokenStrError()
    queue = FakeRemoteQueue([_item("done")])
    notifier = _SummaryNotifier()
    finished: list[QueueRunSummary] = []

    def after_item(item: QueueItem, transaction, callback_error) -> None:
        queue.fail_next("next_item", error)

    with pytest.raises(BrokenStrError) as caught:
        run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
            after_item=after_item,
            on_finish=finished.append,
        )

    assert caught.value is error
    assert len(finished) == 1
    (report,) = notifier.summaries
    assert report.run_error == "BrokenStrError: <exception str() failed>"
    assert report.processed == report.completed == 1
    assert report.terminal_failed == 0


@pytest.mark.parametrize(
    "disposition",
    [
        pytest.param("failed", id="NPL-09-scope-entry-terminal"),
        pytest.param("retry_scheduled", id="NPL-08-scope-entry-retry"),
        pytest.param("lease_lost", id="NPL-08-scope-entry-lease-loss"),
    ],
)
def test_scope_entry_failure_records_attested_settlement(
    disposition: str,
) -> None:
    error = RuntimeError("scope entry exploded")
    queue = FakeRemoteQueue(
        [_item("scope-entry")],
        max_retries=0 if disposition == "failed" else 1,
    )
    if disposition == "lease_lost":
        queue.fail_next("fail", QueueLeaseLostError("lease lost during fail"))
    notifier = _SummaryNotifier()
    finished: list[QueueRunSummary] = []
    builds: list[str] = []

    def build(item: QueueItem) -> Transaction:
        builds.append(item.reference)
        raise AssertionError("build_transaction must not run")

    def factory():
        raise error

    with pytest.raises(RuntimeError) as caught:
        run_queue_worker(
            queue,
            Engine(),
            build,
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
            resource_scope_factory=factory,
            on_finish=finished.append,
        )

    assert caught.value is error
    assert builds == []
    assert len(finished) == 1
    assert finished[0].processed == 1
    assert notifier.reports == []
    (report,) = notifier.summaries
    assert report.final is True
    assert report.run_error == "RuntimeError: scope entry exploded"
    assert report.processed == 1
    assert report.completed == 0
    assert report.retry_scheduled == int(disposition == "retry_scheduled")
    assert report.terminal_failed == int(disposition == "failed")
    assert report.transition_unknown == 0
    assert report.lease_lost == int(disposition == "lease_lost")
    if disposition == "failed":
        (failure,) = report.failures
        assert failure.transaction_id == ""
        assert failure.outcome_category == "unknown"
        assert failure.disposition == "failed"
        assert failure.error == "RuntimeError: scope entry exploded"
    else:
        assert report.failures == ()
