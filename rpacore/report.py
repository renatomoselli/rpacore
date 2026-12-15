"""Exception reporting for rpacore transactions."""

from __future__ import annotations

import json
import string
from copy import copy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from rpacore._report_links import screenshot_html
from rpacore.exceptions import (
    BusinessException,
    SystemException,
    _invalid_exception_class_field,
)
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.serialization import serialize_transaction
from rpacore.status import Status

if TYPE_CHECKING:
    from collections.abc import Sequence

    from rpacore.transaction import Artifact, HistoryEntry, Transaction


_ICONS: dict[Status, str] = {
    Status.SUCCESSFUL: "✓",
    Status.FAILED: "✗",
    Status.SKIPPED: "⊘",
    Status.PENDING: "⏸",
    Status.IN_PROGRESS: "⏸",
}
REPORT_FORMAT_VERSION = 4


@dataclass
class StepReport:
    """Reporting view of a single step's execution outcome."""

    name: str
    execution_order: int
    status: Status
    icon: str
    exceptions: list[BusinessException | SystemException]


@dataclass
class ArtifactReport:
    """Reporting view of a transaction artifact."""

    id: str
    name: str
    path: str
    kind: str
    created_at: datetime
    metadata: dict[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class OutcomeReport:
    """Terminal transaction truth captured by the owning execution boundary.

    This is a direct projection of durable transaction fields. It does not
    infer an outcome or retry decision from lifecycle status, exception prose,
    history, or queue attempts.
    """

    category: OutcomeCategory = OutcomeCategory.UNKNOWN
    retry_disposition: RetryDisposition = RetryDisposition.UNKNOWN
    failure_code: str = ""


@dataclass(frozen=True)
class ReportRecord:
    """Immutable JSON-safe report record.

    ``payload_json`` is the canonical v4 representation. ``to_dict()`` returns
    a fresh mutable view for consumers that need to inspect it.
    """

    format_version: int
    payload_json: str

    def to_dict(self) -> dict[str, object]:
        """Return an isolated decoded view of the record."""
        return json.loads(self.payload_json)


@dataclass
class TransactionReport:
    """Reporting view of a completed transaction."""

    transaction_id: str
    reference: str
    status: Status
    retry_count: int
    steps: list[StepReport]
    outcome: OutcomeReport = field(default_factory=OutcomeReport)
    created_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    metadata: dict[str, object] = field(default_factory=dict)
    artifacts: list[ArtifactReport] = field(default_factory=list)
    history: list[HistoryEntry] = field(default_factory=list)
    transaction_record: dict[str, object] = field(default_factory=dict)
    generated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    record: ReportRecord | None = None


def _exception_class_fields_valid(exc: object) -> bool:
    return _invalid_exception_class_field(exc) is None


def _exception_class_lines(exc: dict[str, object]) -> tuple[str, str | None]:
    """Return (class label, causes text) for one report exception entry."""
    label = str(exc.get("original_exception_class") or "(not recorded)")
    causes = exc.get("cause_exception_classes")
    causes_text = (
        ", ".join(str(cause) for cause in causes)
        if isinstance(causes, list) and causes
        else None
    )
    return label, causes_text


def generate_report(transaction: Transaction) -> TransactionReport:
    """Build a TransactionReport from a completed transaction.

    Reports preserve every diagnostic attempt recorded on each step. Operator
    views should not hide earlier retry failures by default.
    """
    step_reports: list[StepReport] = []
    for step in transaction.ordered_steps():
        step_reports.append(
            StepReport(
                name=step.name,
                execution_order=step.execution_order,
                status=step.status,
                icon=_ICONS.get(step.status, "?"),
                exceptions=[copy(exc) for exc in step.exceptions],
            )
        )
    metadata, metadata_failure = _guarded_snapshot_mapping(transaction.metadata)
    artifact_reports, artifact_failure = _snapshot_artifacts(transaction.artifacts)
    exception_failure = (
        ""
        if all(
            _exception_class_fields_valid(exc)
            for step in transaction.ordered_steps()
            for exc in step.exceptions
        )
        else "TypeError"
    )
    snapshot_failure = metadata_failure or artifact_failure or exception_failure
    try:
        transaction_record = serialize_transaction(transaction)
    except (TypeError, ValueError, RecursionError):
        transaction_record = {}

    report = TransactionReport(
        transaction_id=transaction.id,
        reference=transaction.reference,
        status=transaction.status,
        retry_count=transaction.retry_count,
        steps=step_reports,
        outcome=_project_transaction_outcome(transaction),
        created_at=transaction.created_at,
        started_at=transaction.started_at,
        finished_at=transaction.finished_at,
        metadata=metadata,
        artifacts=artifact_reports,
        history=list(transaction.history),
        transaction_record=transaction_record,
    )
    # A metadata snapshot failure takes precedence over the empty transaction
    # record it also causes, so the code is record_serialization_failed.
    report.record = (
        _record_serialization_failure(report, snapshot_failure)
        if snapshot_failure
        else _build_report_record(report)
    )
    return report


def _encode_record(payload: dict[str, object]) -> ReportRecord:
    return ReportRecord(
        REPORT_FORMAT_VERSION,
        json.dumps(payload, allow_nan=False, sort_keys=True, separators=(",", ":")),
    )


def _transaction_header(
    report: TransactionReport, metadata: dict[str, object]
) -> dict[str, object]:
    return {
        "id": report.transaction_id,
        "reference": report.reference,
        "status": str(report.status),
        "retry_count": report.retry_count,
        "created_at": _format_dt(report.created_at),
        "started_at": _format_dt(report.started_at),
        "finished_at": _format_dt(report.finished_at),
        "metadata": metadata,
        "outcome": {
            "category": str(report.outcome.category),
            "retry_disposition": str(report.outcome.retry_disposition),
            "failure_code": report.outcome.failure_code,
        },
    }


def _record_serialization_failure(report: TransactionReport, error_type: str) -> ReportRecord:
    """Build the header-only record for data that cannot be snapshotted or encoded."""
    return _encode_record({
        "report_format_version": REPORT_FORMAT_VERSION,
        "generated_at": report.generated_at.isoformat(),
        "complete": False,
        "errors": [
            {"code": "rpacore.report.record_serialization_failed", "type": error_type}
        ],
        "transaction": _transaction_header(report, {}),
        "steps": [],
        "artifacts": [],
        "history": [],
        "transaction_record": None,
    })


def _build_report_record(report: TransactionReport) -> ReportRecord:
    """Build the immutable report-v4 record without changing work truth.

    Snapshot metadata before encoding so fallback behavior does not depend on
    the JSON encoder's recursion handling.
    """
    metadata, metadata_failure = _guarded_snapshot_mapping(report.metadata)
    artifacts, artifact_failure = _snapshot_artifacts(report.artifacts)
    if metadata_failure or artifact_failure:
        return _record_serialization_failure(report, metadata_failure or artifact_failure)
    if not all(
        _exception_class_fields_valid(exc)
        for step in report.steps
        for exc in step.exceptions
    ):
        return _record_serialization_failure(report, "TypeError")

    serialization_error = ""
    transaction_record: dict[str, object] | None = report.transaction_record
    if not transaction_record:
        serialization_error = "rpacore.report.transaction_serialization_failed"
        transaction_record = None
    payload: dict[str, object] = {
        "report_format_version": REPORT_FORMAT_VERSION,
        "generated_at": report.generated_at.isoformat(),
        "complete": serialization_error == "",
        "errors": (
            []
            if not serialization_error
            else [{"code": serialization_error, "scope": "transaction_record"}]
        ),
        "transaction": _transaction_header(report, metadata),
        "steps": [
            {
                "name": step.name,
                "execution_order": step.execution_order,
                "status": str(step.status),
                "exceptions": [
                    {
                        "type": type(exc).__name__,
                        "category": (
                            "business" if isinstance(exc, BusinessException) else "system"
                        ),
                        "message": str(exc),
                        "retry_number": exc.retry_number,
                        "action": exc.action,
                        "screenshot_path": exc.screenshot_path,
                        "halts_remaining_steps": exc.halts_remaining_steps,
                        "original_exception_class": exc.original_exception_class,
                        "cause_exception_classes": list(exc.cause_exception_classes),
                    }
                    for exc in step.exceptions
                ],
            }
            for step in report.steps
        ],
        "artifacts": [
            {
                "id": artifact.id,
                "name": artifact.name,
                "path": artifact.path,
                "kind": artifact.kind,
                "created_at": artifact.created_at.isoformat(),
                "metadata": artifact.metadata,
            }
            for artifact in artifacts
        ],
        "history": [
            {
                "sequence": entry.sequence,
                "timestamp": entry.timestamp.isoformat(),
                "event": str(entry.event),
                "status": str(entry.status),
                "retry_number": entry.retry_number,
                "step_name": entry.step_name,
                "step_execution_order": entry.step_execution_order,
            }
            for entry in report.history
        ],
        "transaction_record": transaction_record,
    }
    try:
        return _encode_record(payload)
    except (TypeError, ValueError, RecursionError) as exc:
        return _record_serialization_failure(report, type(exc).__name__)


def render_json(report: TransactionReport) -> str:
    """Render the immutable report-v4 record as canonical JSON."""
    if report.record is None:
        return _build_report_record(report).payload_json
    return report.record.payload_json


def _record_payload(report: TransactionReport) -> dict[str, object]:
    """Return the immutable report-v4 payload used by renderers."""
    return json.loads(render_json(report))


def _project_transaction_outcome(transaction: Transaction) -> OutcomeReport:
    """Project captured transaction truth without reconstructing absent evidence."""
    return OutcomeReport(
        category=transaction.outcome_category,
        retry_disposition=transaction.retry_disposition,
        failure_code=transaction.failure_code,
    )


def _snapshot_report(report: TransactionReport) -> TransactionReport:
    """Return an observer-local copy of a report's mutable diagnostic data."""
    metadata, metadata_failure = _guarded_snapshot_mapping(report.metadata)
    artifacts, artifact_failure = _snapshot_artifacts(report.artifacts)
    transaction_record, record_failure = _guarded_snapshot_mapping(report.transaction_record)
    record = report.record
    if record is None and (metadata_failure or artifact_failure or record_failure):
        # The copy holds ``{}`` where a snapshot failed, so build the record
        # from the original, whose encoding reports the failure.
        record = _build_report_record(report)
    return TransactionReport(
        transaction_id=report.transaction_id,
        reference=report.reference,
        status=report.status,
        retry_count=report.retry_count,
        steps=[
            StepReport(
                name=step.name,
                execution_order=step.execution_order,
                status=step.status,
                icon=step.icon,
                exceptions=[copy(exc) for exc in step.exceptions],
            )
            for step in report.steps
        ],
        outcome=report.outcome,
        created_at=report.created_at,
        started_at=report.started_at,
        finished_at=report.finished_at,
        metadata=metadata,
        artifacts=artifacts,
        history=list(report.history),
        transaction_record=transaction_record,
        generated_at=report.generated_at,
        record=record,
    )


def _snapshot_artifacts(
    artifacts: Sequence[Artifact] | Sequence[ArtifactReport],
) -> tuple[list[ArtifactReport], str]:
    """Copy artifacts into reports, returning the first metadata failure class name."""
    reports: list[ArtifactReport] = []
    first_failure = ""
    for artifact in artifacts:
        metadata, failure = _guarded_snapshot_mapping(artifact.metadata)
        first_failure = first_failure or failure
        reports.append(
            ArtifactReport(
                id=artifact.id,
                name=artifact.name,
                path=artifact.path,
                kind=artifact.kind,
                created_at=artifact.created_at,
                metadata=metadata,
            )
        )
    return reports, first_failure


def _guarded_snapshot_mapping(value: dict[str, object]) -> tuple[dict[str, object], str]:
    """Copy a mapping; on a cycle or too-deep value return ``{}`` and the error class name."""
    try:
        return _snapshot_json_mapping(value), ""
    except (ValueError, RecursionError) as exc:
        return {}, type(exc).__name__


def _snapshot_json_mapping(value: dict[str, object]) -> dict[str, object]:
    """Copy nested JSON containers while leaving unsupported objects opaque."""
    active = {id(value)}
    return {key: _snapshot_json_value(item, active) for key, item in value.items()}


def _snapshot_json_value(value: object, active: set[int]) -> object:
    """Copy one value; ``active`` holds the ids of containers on the current path."""
    if not isinstance(value, (list, dict)):
        return value
    marker = id(value)
    if marker in active:
        # Same class json.dumps raises for a circular reference.
        raise ValueError("Circular reference detected")
    active.add(marker)
    try:
        if isinstance(value, list):
            return [_snapshot_json_value(item, active) for item in value]
        return {key: _snapshot_json_value(item, active) for key, item in value.items()}
    finally:
        active.remove(marker)


def _format_dt(value: datetime | None) -> str:
    return "unknown" if value is None else value.isoformat()


def _format_json_value(value: object) -> str:
    return json.dumps(value, sort_keys=True)


def render_text(report: TransactionReport) -> str:
    """Render a TransactionReport as a plain-text string."""
    payload = _record_payload(report)
    transaction = payload["transaction"]
    assert isinstance(transaction, dict)
    outcome = transaction["outcome"]
    assert isinstance(outcome, dict)
    lines = [
        f"Transaction: {transaction['reference']} ({transaction['id']})",
        f"Status:      {transaction['status']}  Retries: {transaction['retry_count']}",
        "Outcome:     "
        f"{outcome['category']}  Retry disposition: {outcome['retry_disposition']}",
    ]
    if outcome["failure_code"]:
        lines.append(f"Failure code: {outcome['failure_code']}")
    if not payload["complete"]:
        errors = payload["errors"]
        assert isinstance(errors, list)
        error_codes = [
            str(error["code"])
            for error in errors
            if isinstance(error, dict) and error.get("code")
        ]
        lines.append(
            "Report record incomplete: " + ", ".join(error_codes or ["unknown"])
        )
    lines.extend([
        f"Created:     {transaction['created_at']}",
        f"Started:     {transaction['started_at']}",
        f"Finished:    {transaction['finished_at']}",
        f"Generated:   {payload['generated_at']}",
        "",
    ])
    steps = payload["steps"]
    assert isinstance(steps, list)
    for step in steps:
        assert isinstance(step, dict)
        status = str(step["status"])
        try:
            icon = _ICONS.get(Status(status), "?")
        except ValueError:
            icon = "?"
        lines.append(
            f"  [{icon}] {step['name']} (order {step['execution_order']}) — {status}"
        )
        exceptions = step["exceptions"]
        assert isinstance(exceptions, list)
        for exc in exceptions:
            assert isinstance(exc, dict)
            kind = "BIZ" if exc.get("category") == "business" else "SYS"
            halt_text = (
                " halts_remaining_steps=true"
                if exc["halts_remaining_steps"]
                else ""
            )
            lines.append(
                f"      [{kind}] retry={exc['retry_number']}{halt_text}: {exc['message']}"
            )
            if exc["action"]:
                lines.append(f"             action: {exc['action']}")
            class_label, causes_text = _exception_class_lines(exc)
            lines.append(f"             class: {class_label}")
            if causes_text is not None:
                lines.append(f"             causes: {causes_text}")
            screenshot_path = exc.get("screenshot_path")
            if isinstance(screenshot_path, str) and screenshot_path:
                lines.append(f"             screenshot: {screenshot_path}")
    metadata = transaction["metadata"]
    assert isinstance(metadata, dict)
    if metadata:
        lines.extend(["", "Metadata:"])
        for key in sorted(metadata):
            lines.append(f"  {key}: {_format_json_value(metadata[key])}")
    artifacts = payload["artifacts"]
    assert isinstance(artifacts, list)
    if artifacts:
        lines.extend(["", "Artifacts:"])
        for artifact in artifacts:
            assert isinstance(artifact, dict)
            kind = f" kind={artifact['kind']}" if artifact["kind"] else ""
            lines.append(
                f"  {artifact['name']}{kind} path={artifact['path']} "
                f"created={artifact['created_at']}"
            )
            artifact_metadata = artifact["metadata"]
            assert isinstance(artifact_metadata, dict)
            for key in sorted(artifact_metadata):
                lines.append(f"    {key}: {_format_json_value(artifact_metadata[key])}")
    history = payload["history"]
    assert isinstance(history, list)
    if history:
        lines.extend(["", "History:"])
        for entry in history:
            assert isinstance(entry, dict)
            step = ""
            if entry["step_name"]:
                step = f" step={entry['step_name']} order={entry['step_execution_order']}"
            lines.append(
                f"  #{entry['sequence']} {entry['timestamp']} "
                f"{entry['event']} status={entry['status']} retry={entry['retry_number']}{step}"
            )
    return "\n".join(lines)


_HTML_TEMPLATE = string.Template(
    """\
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>rpacore Report &mdash; $reference</title>
<style>
body{font-family:monospace;padding:1rem;max-width:900px;margin:auto}
h2{margin-bottom:.25rem}
.step{margin:.5rem 0;padding:.5rem;border:1px solid #ccc;border-radius:4px}
.successful{border-color:#4caf50}.failed{border-color:#f44336}
.skipped{border-color:#9e9e9e}.pending{border-color:#ff9800}
.in-progress{border-color:#2196f3}
.exc{margin:.25rem 0 .25rem 1.5rem;font-size:.9em}
.biz{color:#e65100}.sys{color:#b71c1c}
.metadata{margin-top:1rem}.metadata li{margin:.25rem 0}
.artifacts{margin-top:1rem}.artifacts li{margin:.25rem 0}
.history{margin-top:1rem}.history li{margin:.25rem 0}
</style>
</head>
<body>
<h2>$reference</h2>
<p>Status: <strong>$status</strong> &nbsp; Retries: $retry_count &nbsp; Generated: $generated_at</p>
<p>Outcome: <strong>$outcome_category</strong> &nbsp; Retry disposition: $retry_disposition</p>$failure_code_html$report_error_html
<p>Created: $created_at &nbsp; Started: $started_at &nbsp; Finished: $finished_at</p>
<p>ID: <code>$transaction_id</code></p>
$steps_html
$metadata_html
$artifacts_html
$history_html
</body>
</html>"""
)

_STEP_TEMPLATE = string.Template(
    """\
<div class="step $css_class">
  <strong>$icon $name</strong> (order $execution_order) &mdash; $status
  $exceptions_html
</div>"""
)

_EXC_TEMPLATE = string.Template(
    """\
<div class="exc $exc_class"><strong>[$kind]</strong> retry=$retry_number: $message$action_html$class_html$causes_html$screenshot_html</div>"""
)


_HISTORY_TEMPLATE = string.Template(
    """\
<section class="history">
  <h3>History</h3>
  <ol>
$history_items
  </ol>
</section>"""
)

_HISTORY_ITEM_TEMPLATE = string.Template(
    """\
    <li><code>#$sequence</code> $timestamp $event status=$status retry=$retry_number$step</li>"""
)


_METADATA_TEMPLATE = string.Template(
    """\
<section class="metadata">
  <h3>Metadata</h3>
  <ul>
$metadata_items
  </ul>
</section>"""
)


_METADATA_ITEM_TEMPLATE = string.Template(
    """\
    <li><code>$key</code>: $value</li>"""
)


_ARTIFACTS_TEMPLATE = string.Template(
    """\
<section class="artifacts">
  <h3>Artifacts</h3>
  <ul>
$artifact_items
  </ul>
</section>"""
)


_ARTIFACT_ITEM_TEMPLATE = string.Template(
    """\
    <li><strong>$name</strong>$kind path=<code>$path</code> created=$created_at$metadata</li>"""
)


def _esc(text: str) -> str:
    """Minimal HTML entity escaping."""
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def render_html(report: TransactionReport) -> str:
    """Render a TransactionReport as an HTML string."""
    payload = _record_payload(report)
    transaction = payload["transaction"]
    assert isinstance(transaction, dict)
    outcome = transaction["outcome"]
    assert isinstance(outcome, dict)
    errors = payload["errors"]
    assert isinstance(errors, list)
    error_codes = [
        str(error["code"])
        for error in errors
        if isinstance(error, dict) and error.get("code")
    ]
    steps_parts: list[str] = []
    steps = payload["steps"]
    assert isinstance(steps, list)
    for step in steps:
        assert isinstance(step, dict)
        exc_parts: list[str] = []
        exceptions = step["exceptions"]
        assert isinstance(exceptions, list)
        for exc in exceptions:
            assert isinstance(exc, dict)
            kind = "BIZ" if exc.get("category") == "business" else "SYS"
            exc_class = "biz" if kind == "BIZ" else "sys"
            halt_html = (
                " halts_remaining_steps=true"
                if exc["halts_remaining_steps"]
                else ""
            )
            action_html = (
                f" &mdash; action: {_esc(str(exc['action']))}" if exc["action"] else ""
            )
            class_label, causes_text = _exception_class_lines(exc)
            class_html = " &mdash; class: " + _esc(class_label)
            causes_html = (
                " &mdash; causes: " + _esc(causes_text) if causes_text is not None else ""
            )
            exc_parts.append(
                _EXC_TEMPLATE.substitute(
                    exc_class=exc_class,
                    kind=kind,
                    retry_number=f"{exc['retry_number']}{halt_html}",
                    message=_esc(str(exc["message"])),
                    action_html=action_html,
                    class_html=class_html,
                    causes_html=causes_html,
                    screenshot_html=screenshot_html(exc.get("screenshot_path")),
                )
            )
        status = str(step["status"])
        try:
            icon = _ICONS.get(Status(status), "?")
        except ValueError:
            icon = "?"
        css_class = status.replace("_", "-")
        steps_parts.append(
            _STEP_TEMPLATE.substitute(
                css_class=css_class,
                icon=icon,
                name=_esc(str(step["name"])),
                execution_order=step["execution_order"],
                status=status,
                exceptions_html="\n  ".join(exc_parts),
            )
        )
    history_html = ""
    history = payload["history"]
    assert isinstance(history, list)
    if history:
        items: list[str] = []
        for entry in history:
            assert isinstance(entry, dict)
            step = ""
            if entry["step_name"]:
                step = (
                    f" step={_esc(str(entry['step_name']))}"
                    f" order={entry['step_execution_order']}"
                )
            items.append(
                _HISTORY_ITEM_TEMPLATE.substitute(
                    sequence=entry["sequence"],
                    timestamp=_esc(str(entry["timestamp"])),
                    event=_esc(str(entry["event"])),
                    status=_esc(str(entry["status"])),
                    retry_number=entry["retry_number"],
                    step=step,
                )
            )
        history_html = _HISTORY_TEMPLATE.substitute(history_items="\n".join(items))
    metadata_html = ""
    metadata = transaction["metadata"]
    assert isinstance(metadata, dict)
    if metadata:
        items = [
            _METADATA_ITEM_TEMPLATE.substitute(
                key=_esc(key),
                value=_esc(_format_json_value(metadata[key])),
            )
            for key in sorted(metadata)
        ]
        metadata_html = _METADATA_TEMPLATE.substitute(metadata_items="\n".join(items))
    artifacts_html = ""
    artifacts = payload["artifacts"]
    assert isinstance(artifacts, list)
    if artifacts:
        items = []
        for artifact in artifacts:
            assert isinstance(artifact, dict)
            kind = f" kind={_esc(str(artifact['kind']))}" if artifact["kind"] else ""
            metadata = ""
            artifact_metadata = artifact["metadata"]
            assert isinstance(artifact_metadata, dict)
            if artifact_metadata:
                metadata_items = [
                    f"{_esc(key)}={_esc(_format_json_value(artifact_metadata[key]))}"
                    for key in sorted(artifact_metadata)
                ]
                metadata = f" metadata={'; '.join(metadata_items)}"
            items.append(
                _ARTIFACT_ITEM_TEMPLATE.substitute(
                    name=_esc(str(artifact["name"])),
                    kind=kind,
                    path=_esc(str(artifact["path"])),
                    created_at=_esc(str(artifact["created_at"])),
                    metadata=metadata,
                )
            )
        artifacts_html = _ARTIFACTS_TEMPLATE.substitute(artifact_items="\n".join(items))
    return _HTML_TEMPLATE.substitute(
        reference=_esc(str(transaction["reference"])),
        status=transaction["status"],
        retry_count=transaction["retry_count"],
        outcome_category=_esc(str(outcome["category"])),
        retry_disposition=_esc(str(outcome["retry_disposition"])),
        failure_code_html=(
            f"\n<p>Failure code: <code>{_esc(str(outcome['failure_code']))}</code></p>"
            if outcome["failure_code"]
            else ""
        ),
        report_error_html=(
            "\n<p>Report record incomplete: <code>"
            + _esc(", ".join(error_codes or ["unknown"]))
            + "</code></p>"
            if not payload["complete"]
            else ""
        ),
        generated_at=_esc(str(payload["generated_at"])),
        created_at=_esc(str(transaction["created_at"])),
        started_at=_esc(str(transaction["started_at"])),
        finished_at=_esc(str(transaction["finished_at"])),
        transaction_id=_esc(str(transaction["id"])),
        steps_html="\n".join(steps_parts),
        metadata_html=metadata_html,
        artifacts_html=artifacts_html,
        history_html=history_html,
    )
