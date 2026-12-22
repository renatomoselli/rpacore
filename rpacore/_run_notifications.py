"""Run-scoped notification routing for queue item reports and run summaries."""

from __future__ import annotations

import logging
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import TYPE_CHECKING

from rpacore._cleanup import _FATAL_SIGNALS
from rpacore._run_summary import RunSummaryFailure, RunSummaryReport
from rpacore.exceptions import _exception_text
from rpacore.notify import (
    NotificationPolicy,
    Notifier,
    _dispatch_item,
    _notifier_policy,
    _send_summary,
)
from rpacore.queue import QueueItem
from rpacore.report import TransactionReport
from rpacore.transaction import Transaction

if TYPE_CHECKING:
    from rpacore.runner import QueueRunSummary


_monotonic = time.monotonic

# Failure entries one window keeps in memory; later failures are only counted.
_FAILURE_LIMIT = 50
# Longest error or run_error text a summary carries.
_TEXT_LIMIT = 500


class _ItemDisposition(StrEnum):
    COMPLETED = "completed"
    RETRY_SCHEDULED = "retry_scheduled"
    FAILED = "failed"
    UNKNOWN = "unknown"
    LEASE_LOST = "lease_lost"


# Terminal or unattested outcomes: nothing shows the item will run again.
_FAILED_DISPOSITIONS = frozenset({_ItemDisposition.FAILED, _ItemDisposition.UNKNOWN})


@dataclass
class _Window:
    """Items settled since one summary notifier's last summary."""

    notifier: Notifier
    policy: NotificationPolicy
    started_utc: datetime
    started_mono: float
    counts: Counter[_ItemDisposition] = field(default_factory=Counter)
    failures: list[RunSummaryFailure] = field(default_factory=list)
    failures_omitted: int = 0

    @property
    def processed(self) -> int:
        return sum(self.counts.values())

    def record(
        self, disposition: _ItemDisposition, failure: RunSummaryFailure | None
    ) -> None:
        self.counts[disposition] += 1
        if failure is None:
            return
        if len(self.failures) < _FAILURE_LIMIT:
            self.failures.append(failure)
        else:
            self.failures_omitted += 1

    def skip_empty_intervals(self, now: float) -> None:
        """Advance an empty window's start by the whole intervals that elapsed."""
        interval = self.policy.summary_interval
        if interval is None or self.processed:
            return
        elapsed = now - self.started_mono
        if elapsed >= interval:
            # Modulo, not division: a subnormal interval must not overflow.
            advance = elapsed - elapsed % interval
            self.started_mono += advance
            self.started_utc += timedelta(seconds=advance)

    def interval_remaining(self, now: float) -> float | None:
        """Seconds until a nonempty window's interval is due; <= 0 when due."""
        interval = self.policy.summary_interval
        if interval is None or not self.processed:
            return None
        return interval - (now - self.started_mono)

    def periodic_due(self, now: float) -> bool:
        every = self.policy.summary_every_items
        if every is not None and self.processed >= every:
            return True
        remaining = self.interval_remaining(now)
        return remaining is not None and remaining <= 0

    def reopen(self, started_utc: datetime, started_mono: float) -> None:
        self.started_utc = started_utc
        self.started_mono = started_mono
        self.counts = Counter()
        self.failures = []
        self.failures_omitted = 0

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
            completed=self.counts[_ItemDisposition.COMPLETED],
            retry_scheduled=self.counts[_ItemDisposition.RETRY_SCHEDULED],
            terminal_failed=self.counts[_ItemDisposition.FAILED],
            transition_unknown=self.counts[_ItemDisposition.UNKNOWN],
            lease_lost=self.counts[_ItemDisposition.LEASE_LOST],
            failures=tuple(self.failures),
            failures_omitted=self.failures_omitted,
        )


def _clip(text: str) -> str:
    if len(text) <= _TEXT_LIMIT:
        return text
    return text[: _TEXT_LIMIT - 1] + "…"


def _error_text(error: BaseException) -> str:
    return _clip(f"{type(error).__name__}: {_exception_text(error)}")


def _failure_entry(
    item: QueueItem,
    disposition: _ItemDisposition,
    transaction: Transaction | None,
    error: Exception | None,
) -> RunSummaryFailure:
    cause: BaseException | None = error
    if cause is None and transaction is not None:
        failed_steps = transaction.failed_steps()
        if failed_steps:
            last_failed = max(failed_steps, key=lambda step: step.execution_order)
            if last_failed.exceptions:
                cause = last_failed.exceptions[-1]
    return RunSummaryFailure(
        queue_item_id=item.id,
        reference=item.reference,
        transaction_id="" if transaction is None else transaction.id,
        disposition=disposition.value,
        outcome_category=(
            "unknown" if transaction is None else transaction.outcome_category.value
        ),
        failure_code="" if transaction is None else transaction.failure_code,
        error="" if cause is None else _error_text(cause),
    )


class _RunNotifications:
    """Route item reports and own each summary notifier's window for one run."""

    def __init__(
        self,
        notifiers: list[Notifier],
        *,
        worker_id: str,
        log: logging.Logger,
        run_summary: QueueRunSummary,
        now_utc: Callable[[], datetime],
    ) -> None:
        # Every policy is checked before anything is stored (NPL-23).
        policies = [(notifier, _notifier_policy(notifier)) for notifier in notifiers]
        self._worker_id = worker_id
        self._log = log
        self._run_summary = run_summary
        self._now_utc = now_utc
        self._settled_any = False
        self._always = [n for n, policy in policies if policy.notify_on == "always"]
        self._failure = [n for n, policy in policies if policy.notify_on == "failure"]
        self._windows = [
            _Window(notifier, policy, self._utc_now(), _monotonic())
            for notifier, policy in policies
            if policy.summary
        ]

    def item_reported(self, report: TransactionReport) -> None:
        """Send the report to ``always`` notifiers, before ``after_item``."""
        self._dispatch(self._always, report)

    def item_settled(
        self,
        item: QueueItem,
        disposition: _ItemDisposition,
        report: TransactionReport | None,
        transaction: Transaction | None,
        error: Exception | None,
    ) -> None:
        """Send failure reports, count the item in every window, send due summaries."""
        failed = disposition in _FAILED_DISPOSITIONS
        if failed and report is not None:
            self._dispatch(self._failure, report)
        self._settled_any = True
        if not self._windows:
            return
        failure = _failure_entry(item, disposition, transaction, error) if failed else None
        now = _monotonic()
        for window in self._windows:
            window.skip_empty_intervals(now)
            window.record(disposition, failure)
            if window.periodic_due(now):
                self._send_periodic(window)

    def seconds_until_due(self) -> float | None:
        """Return how long an idle worker may wait before an interval summary."""
        now = _monotonic()
        remaining = [
            seconds
            for window in self._windows
            if (seconds := window.interval_remaining(now)) is not None
        ]
        return max(0.0, min(remaining)) if remaining else None

    def send_due(self) -> None:
        """Send interval summaries that fell due while the worker waited."""
        now = _monotonic()
        for window in self._windows:
            remaining = window.interval_remaining(now)
            if remaining is not None and remaining <= 0:
                self._send_periodic(window)

    def finish(
        self,
        *,
        run_error: BaseException | None,
        stop_reason: str | None,
    ) -> None:
        """Send each summary notifier its one final run summary."""
        if isinstance(run_error, _FATAL_SIGNALS):
            return
        if run_error is None and not self._settled_any:
            return
        error_text = "" if run_error is None else _error_text(run_error)
        for window in self._windows:
            self._send(window, final=True, stop_reason=stop_reason, run_error=error_text)

    def _send_periodic(self, window: _Window) -> None:
        ended_mono = _monotonic()
        ended_utc = self._send(window, final=False, stop_reason=None, run_error="")
        window.reopen(ended_utc, ended_mono)

    def _send(
        self,
        window: _Window,
        *,
        final: bool,
        stop_reason: str | None,
        run_error: str,
    ) -> datetime:
        """Send the window's summary to its own notifier; return its end time."""
        ended_utc = self._utc_now()
        report = window.report(
            worker_id=self._worker_id,
            ended_utc=ended_utc,
            final=final,
            stop_reason=stop_reason,
            run_error=run_error,
        )
        _send_summary(
            window.notifier,
            report,
            log=self._log,
            on_failure=self._count_notification_error,
        )
        return ended_utc

    def _dispatch(self, targets: list[Notifier], report: TransactionReport) -> None:
        _dispatch_item(
            targets, report, log=self._log, on_failure=self._count_notification_error
        )

    def _count_notification_error(self, notifier: str) -> None:
        self._run_summary.notification_errors += 1

    def _utc_now(self) -> datetime:
        return self._now_utc().astimezone(timezone.utc)
