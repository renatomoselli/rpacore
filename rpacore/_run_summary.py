"""Immutable run-summary reports and their wire renderers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from html import escape


@dataclass(frozen=True)
class RunSummaryFailure:
    """One terminal or unattested item failure in a run-summary window."""

    queue_item_id: str
    reference: str
    transaction_id: str
    disposition: str
    outcome_category: str
    failure_code: str
    error: str


@dataclass(frozen=True)
class RunSummaryReport:
    """Counts and failures settled by one runner in one summary window."""

    worker_id: str
    window_started_at: datetime
    window_ended_at: datetime
    final: bool
    stop_reason: str | None
    run_error: str
    processed: int
    completed: int
    retry_scheduled: int
    terminal_failed: int
    transition_unknown: int
    lease_lost: int
    failures: tuple[RunSummaryFailure, ...]
    failures_omitted: int


def _summary_payload(report: RunSummaryReport) -> dict[str, object]:
    """Return the JSON-safe, versioned summary object."""
    return {
        "format_version": 1,
        "worker_id": report.worker_id,
        "window_started_at": report.window_started_at.isoformat(),
        "window_ended_at": report.window_ended_at.isoformat(),
        "final": report.final,
        "stop_reason": report.stop_reason,
        "run_error": report.run_error,
        "processed": report.processed,
        "completed": report.completed,
        "retry_scheduled": report.retry_scheduled,
        "terminal_failed": report.terminal_failed,
        "transition_unknown": report.transition_unknown,
        "lease_lost": report.lease_lost,
        "failures": [
            {
                "queue_item_id": failure.queue_item_id,
                "reference": failure.reference,
                "transaction_id": failure.transaction_id,
                "disposition": failure.disposition,
                "outcome_category": failure.outcome_category,
                "failure_code": failure.failure_code,
                "error": failure.error,
            }
            for failure in report.failures
        ],
        "failures_omitted": report.failures_omitted,
    }


def _one_line(text: str) -> str:
    return text.replace("\r", "\\r").replace("\n", "\\n")


def _render_summary_text(report: RunSummaryReport) -> str:
    """Render the plain-text form carried by summary notifications."""
    lines = [
        "rpacore run summary",
        f"Worker: {report.worker_id}",
        f"Window started at: {report.window_started_at.isoformat()}",
        f"Window ended at: {report.window_ended_at.isoformat()}",
        f"Final: {report.final}",
    ]
    if report.stop_reason is not None:
        lines.append(f"Stop reason: {report.stop_reason}")
    if report.run_error:
        lines.append(f"Run error: {report.run_error}")
    lines.extend(
        [
            f"Processed: {report.processed}",
            f"Completed: {report.completed}",
            f"Retry scheduled: {report.retry_scheduled}",
            f"Terminal failed: {report.terminal_failed}",
            f"Transition unknown: {report.transition_unknown}",
            f"Lease lost: {report.lease_lost}",
        ]
    )
    for failure in report.failures:
        lines.append(
            "Failure: "
            f"reference={failure.reference} "
            f"queue_item_id={failure.queue_item_id} "
            f"transaction_id={failure.transaction_id} "
            f"disposition={failure.disposition} "
            f"outcome_category={failure.outcome_category} "
            f"failure_code={failure.failure_code} "
            f"error={failure.error}"
        )
    if report.failures_omitted:
        lines.append(f"Failures omitted: {report.failures_omitted}")
    return "\n".join(_one_line(line) for line in lines)


def _render_summary_html(report: RunSummaryReport) -> str:
    """Render the same summary lines as escaped HTML."""
    text = escape(_render_summary_text(report), quote=True)
    return f"<!DOCTYPE html><html><body><pre>{text}</pre></body></html>"


def _summary_subject(report: RunSummaryReport) -> str:
    """Return the concise operator-facing summary subject."""
    failed = report.terminal_failed + report.transition_unknown
    aborted = "ABORTED, " if report.run_error else ""
    return (
        f"rpacore summary [{aborted}{failed} failed / "
        f"{report.processed} processed] {report.worker_id}"
    )
