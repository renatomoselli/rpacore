"""Run-scoped notification routing for queue item reports."""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from rpacore.notify import Notifier, _dispatch_item, _notifier_policy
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


class _RunNotifications:
    """Route item reports by policy at their two specified send points."""

    def __init__(
        self,
        notifiers: list[Notifier],
        *,
        worker_id: str,
        log: logging.Logger,
        run_summary: QueueRunSummary,
        now_utc: Callable[[], datetime],
    ) -> None:
        self._always: list[Notifier] = []
        self._failure: list[Notifier] = []
        self._log = log
        self._run_summary = run_summary
        for notifier in notifiers:
            policy = _notifier_policy(notifier)
            if policy.notify_on == "always":
                self._always.append(notifier)
            elif policy.notify_on == "failure":
                self._failure.append(notifier)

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
        """Send a report only for a terminal or unattested queue failure."""
        if report is None or disposition not in {
            _ItemDisposition.FAILED,
            _ItemDisposition.UNKNOWN,
        }:
            return
        _dispatch_item(
            self._failure,
            report,
            log=self._log,
            on_failure=self._notification_failed,
        )
