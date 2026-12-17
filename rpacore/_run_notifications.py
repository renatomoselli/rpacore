"""Run-scoped notification routing for queue item reports."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
from typing import TYPE_CHECKING

from rpacore._run_summary import RunSummaryReport
from rpacore.notify import Notifier, _dispatch_item, _notifier_policy, _send_summary
from rpacore.queue import QueueItem
from rpacore.report import TransactionReport
from rpacore.transaction import Transaction

if TYPE_CHECKING:
    from rpacore.runner import QueueRunSummary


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
    completed: int = 0
    retry_scheduled: int = 0
    terminal_failed: int = 0
    transition_unknown: int = 0
    lease_lost: int = 0

    def record(self, disposition: _ItemDisposition) -> None:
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

    def final_report(
        self,
        *,
        worker_id: str,
        ended_utc: datetime,
        stop_reason: str | None,
        run_error: str,
    ) -> RunSummaryReport:
        processed = (
            self.completed
            + self.retry_scheduled
            + self.terminal_failed
            + self.transition_unknown
            + self.lease_lost
        )
        return RunSummaryReport(
            worker_id=worker_id,
            window_started_at=self.started_utc,
            window_ended_at=ended_utc,
            final=True,
            stop_reason=stop_reason,
            run_error=run_error,
            processed=processed,
            completed=self.completed,
            retry_scheduled=self.retry_scheduled,
            terminal_failed=self.terminal_failed,
            transition_unknown=self.transition_unknown,
            lease_lost=self.lease_lost,
            failures=(),
            failures_omitted=0,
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
                self._windows.append(_Window(notifier, started_utc))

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
        for window in self._windows:
            window.record(disposition)

    def finish(
        self,
        *,
        run_error: BaseException | None,
        stop_reason: str | None,
    ) -> None:
        """Send each summary notifier its one final run summary."""
        if not self.settled_any and run_error is None:
            return
        error_text = (
            "" if run_error is None else f"{type(run_error).__name__}: {run_error}"
        )
        for window in self._windows:
            ended_utc = self._now_utc().astimezone(timezone.utc)
            report = window.final_report(
                worker_id=self._worker_id,
                ended_utc=ended_utc,
                stop_reason=stop_reason,
                run_error=error_text,
            )
            _send_summary(
                window.notifier,
                report,
                log=self._log,
                on_failure=self._notification_failed,
            )
