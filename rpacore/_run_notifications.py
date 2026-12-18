"""Run-scoped notification routing for queue item reports."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import TYPE_CHECKING

from rpacore._run_summary import RunSummaryFailure, RunSummaryReport
from rpacore.exceptions import _exception_text
from rpacore.notify import Notifier, _dispatch_item, _notifier_policy, _send_summary
from rpacore.queue import QueueItem
from rpacore.report import TransactionReport
from rpacore.transaction import Transaction

if TYPE_CHECKING:
    from rpacore.runner import QueueRunSummary


_monotonic = time.monotonic


class _ItemDisposition(StrEnum):
    COMPLETED = "completed"
    RETRY_SCHEDULED = "retry_scheduled"
    FAILED = "failed"
    UNKNOWN = "unknown"
    LEASE_LOST = "lease_lost"


@dataclass
class _Window:
    """Settlement counts owned by one summary notifier."""

    notifier: Notifier
    started_utc: datetime
    started_mono: float
    summary_interval: float | None = None
    summary_every_items: int | None = None
    completed: int = 0
    retry_scheduled: int = 0
    terminal_failed: int = 0
    transition_unknown: int = 0
    lease_lost: int = 0
    failures: list[RunSummaryFailure] = field(default_factory=list)
    failures_omitted: int = 0

    def record(
        self,
        disposition: _ItemDisposition,
        failure: RunSummaryFailure | None = None,
    ) -> None:
        if disposition is _ItemDisposition.COMPLETED:
            self.completed += 1
        elif disposition is _ItemDisposition.RETRY_SCHEDULED:
            self.retry_scheduled += 1
        elif disposition is _ItemDisposition.FAILED:
            self.terminal_failed += 1
        elif disposition is _ItemDisposition.UNKNOWN:
            self.transition_unknown += 1
        elif disposition is _ItemDisposition.LEASE_LOST:
            self.lease_lost += 1
        if failure is not None:
            if len(self.failures) < 50:
                self.failures.append(failure)
            else:
                self.failures_omitted += 1

    @property
    def processed(self) -> int:
        return (
            self.completed
            + self.retry_scheduled
            + self.terminal_failed
            + self.transition_unknown
            + self.lease_lost
        )

    def report(
        self,
        *,
        worker_id: str,
        ended_utc: datetime,
        final: bool,
        stop_reason: str | None,
        run_error: str,
    ) -> RunSummaryReport:
        return RunSummaryReport(
            worker_id=worker_id,
            window_started_at=self.started_utc,
            window_ended_at=ended_utc,
            final=final,
            stop_reason=stop_reason,
            run_error=run_error,
            processed=self.processed,
            completed=self.completed,
            retry_scheduled=self.retry_scheduled,
            terminal_failed=self.terminal_failed,
            transition_unknown=self.transition_unknown,
            lease_lost=self.lease_lost,
            failures=tuple(self.failures),
            failures_omitted=self.failures_omitted,
        )


def _clip(text: str) -> str:
    return text if len(text) <= 500 else text[:499] + "…"


def _failure_entry(
    item: QueueItem,
    disposition: _ItemDisposition,
    transaction: Transaction | None,
    error: Exception | None,
) -> RunSummaryFailure:
    cause = error
    if cause is None and transaction is not None:
        failed_steps = transaction.failed_steps()
        failed_steps.sort(key=lambda step: step.execution_order)
        if failed_steps and failed_steps[-1].exceptions:
            cause = failed_steps[-1].exceptions[-1]
    error_text = (
        "" if cause is None else f"{type(cause).__name__}: {_exception_text(cause)}"
    )
    return RunSummaryFailure(
        queue_item_id=item.id,
        reference=item.reference,
        transaction_id="" if transaction is None else transaction.id,
        disposition=disposition.value,
        outcome_category=(
            "unknown" if transaction is None else transaction.outcome_category.value
        ),
        failure_code="" if transaction is None else transaction.failure_code,
        error=_clip(error_text),
    )


class _RunNotifications:
    """Route item reports and own each notifier's summary window."""

    def __init__(
        self,
        notifiers: list[Notifier],
        *,
        worker_id: str,
        log: logging.Logger,
        run_summary: QueueRunSummary,
        now_utc: Callable[[], datetime],
    ) -> None:
        policies = [(notifier, _notifier_policy(notifier)) for notifier in notifiers]
        self._always: list[Notifier] = []
        self._failure: list[Notifier] = []
        self._windows: list[_Window] = []
        self._worker_id = worker_id
        self._now_utc = now_utc
        self._log = log
        self._run_summary = run_summary
        self.settled_any = False
        for notifier, policy in policies:
            if policy.notify_on == "always":
                self._always.append(notifier)
            elif policy.notify_on == "failure":
                self._failure.append(notifier)
            if policy.summary:
                started_utc = now_utc().astimezone(timezone.utc)
                self._windows.append(
                    _Window(
                        notifier,
                        started_utc,
                        _monotonic(),
                        policy.summary_interval,
                        policy.summary_every_items,
                    )
                )

    def _notification_failed(self, notifier: str) -> None:
        self._run_summary.notification_errors += 1

    def item_reported(self, report: TransactionReport) -> None:
        """Send the legacy pre-callback report to ``always`` notifiers."""
        _dispatch_item(
            self._always,
            report,
            log=self._log,
            on_failure=self._notification_failed,
        )

    def item_settled(
        self,
        item: QueueItem,
        disposition: _ItemDisposition,
        report: TransactionReport | None,
        transaction: Transaction | None,
        error: Exception | None,
    ) -> None:
        """Send failure reports, then count the settled item in every window."""
        if report is not None and disposition in {
            _ItemDisposition.FAILED,
            _ItemDisposition.UNKNOWN,
        }:
            _dispatch_item(
                self._failure,
                report,
                log=self._log,
                on_failure=self._notification_failed,
            )
        self.settled_any = True
        failure = (
            _failure_entry(item, disposition, transaction, error)
            if self._windows
            and disposition in {_ItemDisposition.FAILED, _ItemDisposition.UNKNOWN}
            else None
        )
        settled_mono = _monotonic()
        for index, window in enumerate(self._windows):
            interval = window.summary_interval
            if window.processed == 0 and interval is not None:
                elapsed = settled_mono - window.started_mono
                if elapsed >= interval:
                    advance = elapsed - (elapsed % interval)
                    window.started_mono += advance
                    window.started_utc += timedelta(seconds=advance)
            window.record(disposition, failure)
            count_due = (
                window.summary_every_items is not None
                and window.processed >= window.summary_every_items
            )
            interval_due = (
                interval is not None
                and settled_mono - window.started_mono >= interval
            )
            if count_due or interval_due:
                self._send_periodic(index)

    def seconds_until_due(self) -> float | None:
        """Return the earliest interval wake needed by a nonempty window."""
        due = [
            window.started_mono + window.summary_interval
            for window in self._windows
            if window.processed and window.summary_interval is not None
        ]
        if not due:
            return None
        return max(0.0, min(due) - _monotonic())

    def send_due(self) -> None:
        """Send interval summaries that fell due while the worker waited."""
        now = _monotonic()
        for index, window in enumerate(self._windows):
            interval = window.summary_interval
            if (
                window.processed
                and interval is not None
                and now - window.started_mono >= interval
            ):
                self._send_periodic(index)

    def _send_periodic(self, index: int) -> None:
        window = self._windows[index]
        ended_mono = _monotonic()
        ended_utc = self._now_utc().astimezone(timezone.utc)
        report = window.report(
            worker_id=self._worker_id,
            ended_utc=ended_utc,
            final=False,
            stop_reason=None,
            run_error="",
        )
        _send_summary(
            window.notifier,
            report,
            log=self._log,
            on_failure=self._notification_failed,
        )
        self._windows[index] = _Window(
            window.notifier,
            ended_utc,
            ended_mono,
            window.summary_interval,
            window.summary_every_items,
        )

    def finish(
        self,
        *,
        run_error: BaseException | None,
        stop_reason: str | None,
    ) -> None:
        """Send each summary notifier its one final run summary."""
        if isinstance(run_error, (MemoryError, KeyboardInterrupt, SystemExit)):
            return
        if not self.settled_any and run_error is None:
            return
        error_text = _clip(
            ""
            if run_error is None
            else f"{type(run_error).__name__}: {_exception_text(run_error)}"
        )
        for window in self._windows:
            ended_utc = self._now_utc().astimezone(timezone.utc)
            report = window.report(
                worker_id=self._worker_id,
                ended_utc=ended_utc,
                final=True,
                stop_reason=stop_reason,
                run_error=error_text,
            )
            _send_summary(
                window.notifier,
                report,
                log=self._log,
                on_failure=self._notification_failed,
            )
