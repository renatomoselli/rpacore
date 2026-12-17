"""Failure entries, precedence, and caps for final run summaries."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path

import pytest

from rpacore import OutcomeCategory, QueueRunSummary, run_queue_loop
from rpacore._run_notifications import _ItemDisposition, _RunNotifications
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.exceptions import BusinessException, SystemException
from rpacore.queue import QueueItem, QueueStatus, SqliteQueue
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import Transaction
from tests.fake_remote_queue import FakeRemoteQueue
from tests.test_run_summary import (
    BrokenStrError,
    _CREDS,
    _DispositionQueue,
    _SummaryNotifier,
    _WORKER_ID,
)
from tests.test_runner_notifications import (
    _build,
    _BusinessFailStep,
    _item,
    _RecordingNotifier,
    _SuccessStep,
)


class _EmptyFailureEngine(Engine):
    def run(self, ctx: ProcessContext, **kwargs) -> None:
        if ctx.transaction.reference != "empty":
            super().run(ctx, **kwargs)
            return
        transaction = ctx.transaction
        transaction.status = Status.FAILED
        transaction.outcome_category = OutcomeCategory.SYSTEM_FAILED
        transaction.failure_code = "test.empty"
        transaction.finished_at = datetime.now(timezone.utc)
        transaction.steps[0].status = Status.FAILED


@pytest.mark.parametrize("case", [0], ids=["NPL-09-settle-order-and-fields"])
def test_summary_failures_carry_settle_order_ids_outcomes_and_clipped_errors(
    case: int,
) -> None:
    transition_error = RuntimeError("fail transition aborted the run")

    class FailQueue(_DispositionQueue):
        def fail(
            self,
            item_id: str,
            *,
            retry: bool = True,
            claimed_by: str,
            claim_token: str,
        ):
            if item_id == "fail-raises":
                raise transition_error
            return super().fail(
                item_id,
                retry=retry,
                claimed_by=claimed_by,
                claim_token=claim_token,
            )

    queue = FailQueue(
        [
            _item("done"),
            _item("build"),
            _item("step"),
            _item("unknown"),
            _item("empty"),
            _item("fail-raises"),
        ],
        max_retries=0,
    )
    notifier = _SummaryNotifier()
    built: dict[str, Transaction] = {}

    def build(item: QueueItem) -> Transaction:
        if item.reference == "build":
            raise RuntimeError("b" * 501)
        transaction = _build(_BusinessFailStep)(item)
        if item.reference == "done":
            transaction = _build(_SuccessStep)(item)
        built[item.reference] = transaction
        return transaction

    with pytest.raises(RuntimeError) as caught:
        run_queue_loop(
            queue,
            _EmptyFailureEngine(),
            build,
            {},
            _CREDS,
            worker_id=_WORKER_ID,
            notifiers=[notifier],
        )

    assert caught.value is transition_error
    (report,) = notifier.summaries
    assert report.processed == 5
    assert report.completed == 1
    assert report.terminal_failed == 3
    assert report.transition_unknown == 1
    assert [failure.reference for failure in report.failures] == [
        "build",
        "step",
        "unknown",
        "empty",
    ]
    build_failure, step_failure, unknown_failure, empty_failure = report.failures
    assert build_failure.queue_item_id == "build"
    assert build_failure.transaction_id == ""
    assert build_failure.disposition == "failed"
    assert build_failure.outcome_category == "unknown"
    assert build_failure.failure_code == ""
    assert build_failure.error == ("RuntimeError: " + "b" * 501)[:499] + "…"
    assert len(build_failure.error) == 500

    assert step_failure.queue_item_id == "step"
    assert step_failure.transaction_id == built["step"].id
    assert step_failure.disposition == "failed"
    assert step_failure.outcome_category == "business_failed"
    assert step_failure.failure_code == "test.business"
    assert step_failure.error == "BusinessException: rejected"

    assert unknown_failure.queue_item_id == "unknown"
    assert unknown_failure.transaction_id == built["unknown"].id
    assert unknown_failure.disposition == "unknown"
    assert unknown_failure.outcome_category == "business_failed"
    assert unknown_failure.failure_code == "test.business"
    assert unknown_failure.error == "BusinessException: rejected"

    assert empty_failure.queue_item_id == "empty"
    assert empty_failure.transaction_id == built["empty"].id
    assert empty_failure.disposition == "failed"
    assert empty_failure.outcome_category == "system_failed"
    assert empty_failure.failure_code == "test.empty"
    assert empty_failure.error == ""
    assert all(failure.queue_item_id != "fail-raises" for failure in report.failures)


@pytest.mark.parametrize("case", [0], ids=["NPL-09-last-exception-last-failed-step"])
def test_summary_failure_falls_back_to_last_exception_of_last_failed_step(
    case: int,
) -> None:
    notifier = _SummaryNotifier()
    notifications = _RunNotifications(
        [notifier],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.last-failed-step"),
        run_summary=QueueRunSummary(),
        now_utc=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    item = _item("manual")
    transaction = _build(_SuccessStep)(item)
    first = transaction.steps[0]
    second = Step("second", 2)
    transaction.steps.insert(0, second)
    first.status = second.status = Status.FAILED
    first.exceptions.append(BusinessException("first"))
    second.exceptions.extend(
        [
            BusinessException("older"),
            SystemException("last", code="test.second"),
        ]
    )
    transaction.outcome_category = OutcomeCategory.SYSTEM_FAILED
    transaction.failure_code = "test.second"

    notifications.item_settled(
        item, _ItemDisposition.FAILED, None, transaction, None
    )
    notifications.finish(run_error=None, stop_reason=None)

    (failure,) = notifier.summaries[0].failures
    assert failure.transaction_id == transaction.id
    assert failure.outcome_category == "system_failed"
    assert failure.failure_code == "test.second"
    assert failure.error == "SystemException: last"


@pytest.mark.parametrize("case", [0], ids=["NPL-09-runner-error-precedence"])
def test_summary_failure_prefers_runner_error_over_step_exception(case: int) -> None:
    notifier = _SummaryNotifier()
    notifications = _RunNotifications(
        [notifier],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.runner-error-precedence"),
        run_summary=QueueRunSummary(),
        now_utc=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    item = _item("precedence")
    transaction = _build(_BusinessFailStep)(item)
    step = transaction.steps[0]
    step.status = Status.FAILED
    step.exceptions.append(BusinessException("step error"))
    transaction.outcome_category = OutcomeCategory.BUSINESS_FAILED
    transaction.failure_code = "test.business"

    notifications.item_settled(
        item,
        _ItemDisposition.FAILED,
        None,
        transaction,
        RuntimeError("runner error"),
    )
    notifications.finish(run_error=None, stop_reason=None)

    (failure,) = notifier.summaries[0].failures
    assert failure.error == "RuntimeError: runner error"


@pytest.mark.parametrize("case", [0], ids=["NPL-09-broken-exception-str"])
def test_build_error_with_broken_str_still_settles_and_enters_summary(
    case: int,
) -> None:
    error = BrokenStrError()
    queue = FakeRemoteQueue([_item("broken-str")], max_retries=0)
    notifier = _SummaryNotifier()

    def build(item: QueueItem) -> Transaction:
        raise error

    result = run_queue_loop(
        queue,
        Engine(),
        build,
        {},
        _CREDS,
        worker_id=_WORKER_ID,
        notifiers=[notifier],
    )

    assert result.processed == result.terminal_failed == 1
    assert result.completed == 0
    assert result.notification_errors == 0
    assert queue.get_item("broken-str").status is QueueStatus.FAILED
    (report,) = notifier.summaries
    assert report.run_error == ""
    (failure,) = report.failures
    assert failure.reference == "broken-str"
    assert failure.transaction_id == ""
    assert failure.error == "BrokenStrError: <exception str() failed>"


@pytest.mark.parametrize("case", [0], ids=["NPL-10-120-failures-cap"])
def test_summary_window_caps_failure_memory_at_fifty(case: int) -> None:
    notifier = _SummaryNotifier()
    notifications = _RunNotifications(
        [notifier],
        worker_id=_WORKER_ID,
        log=logging.getLogger("test.run-summary.failure-cap"),
        run_summary=QueueRunSummary(),
        now_utc=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    held: list[int] = []

    for index in range(120):
        item = _item(f"failed-{index:03}")
        transaction = _build(_BusinessFailStep)(item)
        notifications.item_settled(
            item,
            _ItemDisposition.FAILED,
            None,
            transaction,
            RuntimeError("terminal"),
        )
        held.append(len(notifications._windows[0].failures))

    notifications.finish(run_error=None, stop_reason=None)

    assert held == list(range(1, 51)) + [50] * 70
    (report,) = notifier.summaries
    assert report.processed == report.terminal_failed == 120
    assert len(report.failures) == 50
    assert [failure.reference for failure in report.failures] == [
        f"failed-{index:03}" for index in range(50)
    ]
    assert report.failures_omitted == 70


@pytest.mark.parametrize("case", [0], ids=["NPL-14-sqlite-100-items"])
def test_real_sqlite_run_routes_three_item_failures_and_one_owned_summary(
    tmp_path: Path,
    case: int,
) -> None:
    queue = SqliteQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "max_retries": 0,
            "retry_delay": 0,
        }
    )
    failed_references = ["item-009", "item-049", "item-089"]
    for index in range(100):
        reference = f"item-{index:03}"
        queue.add(_item(reference))
    failure_notifier = _RecordingNotifier(notify_on="failure")
    summary_notifier = _SummaryNotifier()
    built: dict[str, Transaction] = {}

    def build(item: QueueItem) -> Transaction:
        step = _BusinessFailStep if item.reference in failed_references else _SuccessStep
        transaction = _build(step)(item)
        built[item.reference] = transaction
        return transaction

    result = run_queue_loop(
        queue,
        Engine(),
        build,
        {},
        _CREDS,
        worker_id=_WORKER_ID,
        notifiers=[failure_notifier, summary_notifier],
    )

    assert result.processed == 100
    assert result.completed == 97
    assert result.terminal_failed == 3
    assert result.retry_scheduled == 0
    assert result.notification_errors == 0
    assert [report.reference for report in failure_notifier.reports] == failed_references
    assert summary_notifier.reports == []
    (report,) = summary_notifier.summaries
    assert report.processed == 100
    assert report.completed == 97
    assert report.terminal_failed == 3
    assert report.retry_scheduled == 0
    assert report.transition_unknown == 0
    assert report.lease_lost == 0
    assert report.failures_omitted == 0
    assert [failure.reference for failure in report.failures] == failed_references
    for failure in report.failures:
        assert failure.queue_item_id == failure.reference
        assert failure.transaction_id == built[failure.reference].id
        assert failure.disposition == "failed"
        assert failure.outcome_category == "business_failed"
        assert failure.failure_code == "test.business"
        assert failure.error == "BusinessException: rejected"
