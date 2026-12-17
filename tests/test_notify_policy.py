"""Tests for notification item-report policies."""

from __future__ import annotations

from pathlib import Path

import pytest

from rpacore import NotificationPolicy, RunSummaryReport
from rpacore.credentials import EnvCredentialProvider
from rpacore.notify import build_notifiers, dispatch
from rpacore.report import TransactionReport
from rpacore.status import Status
from tests.test_notify import _make_report
from tests.test_runner_notifications import (
    _build,
    _BusinessFailStep,
    _run,
    _sqlite_queue,
    _SuccessStep,
)


class _RecordingNotifier:
    def __init__(self, notify_on: str, *, summary: bool = False) -> None:
        self.policy = NotificationPolicy(notify_on=notify_on, summary=summary)
        self.reports: list[TransactionReport] = []
        self.summaries: list[RunSummaryReport] = []

    def send(self, report: TransactionReport) -> None:
        self.reports.append(report)

    def send_summary(self, summary: RunSummaryReport) -> None:
        self.summaries.append(summary)


@pytest.mark.parametrize(
    "route",
    [
        pytest.param("dispatch", id="NPL-04-dispatch"),
        pytest.param("loop", id="NPL-04-loop"),
        pytest.param("worker", id="NPL-04-worker"),
    ],
)
def test_never_policy_sends_no_item_reports(tmp_path: Path, route: str) -> None:
    notifier = _RecordingNotifier("never", summary=True)

    if route == "dispatch":
        dispatch([notifier], _make_report(status=Status.FAILED))
    else:
        queue = _sqlite_queue(tmp_path, ["done", "failed"], max_retries=0)

        def build(item):
            step = _BusinessFailStep if item.reference == "failed" else _SuccessStep
            return _build(step)(item)

        run_summary = _run(
            route,
            queue,
            build,
            expected_claims=2,
            notifiers=[notifier],
        )
        assert (run_summary.completed, run_summary.terminal_failed) == (1, 1)

    assert notifier.reports == []
    if route == "dispatch":
        assert notifier.summaries == []
    else:
        (report,) = notifier.summaries
        assert report.final is True
        assert report.stop_reason == ("max_items" if route == "worker" else None)
        assert report.run_error == ""
        assert report.processed == 2
        assert report.completed == 1
        assert report.terminal_failed == 1


@pytest.mark.parametrize(
    "status",
    [pytest.param(status, id=f"NPL-05-{status.value}") for status in Status],
)
def test_dispatch_filters_a_mixed_policy_list_by_report_status(
    status: Status,
) -> None:
    always = _RecordingNotifier("always")
    failure = _RecordingNotifier("failure")
    never = _RecordingNotifier("never")

    dispatch([always, failure, never], _make_report(status=status))

    assert len(always.reports) == 1
    assert len(failure.reports) == int(status is Status.FAILED)
    assert never.reports == []


@pytest.mark.parametrize(
    ("section", "notify_on"),
    [
        pytest.param(section, notify_on, id=f"NPL-05-built-{section}-{notify_on}")
        for section in ("email", "webhook")
        for notify_on in ("failure", "never")
    ],
)
def test_dispatch_uses_policy_from_real_notifier_config(
    section: str,
    notify_on: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings: dict[str, object] = {"notify_on": notify_on}
    if section == "email":
        settings.update(
            {
                "host": "smtp.invalid",
                "from_addr": "from@invalid",
                "to_addrs": ["to@invalid"],
            }
        )
    else:
        settings["url"] = "https://hooks.invalid/notify"
    notifier, = build_notifiers(
        {"notification": {section: settings}}, EnvCredentialProvider()
    )
    reports: list[TransactionReport] = []
    monkeypatch.setattr(notifier, "send", reports.append)

    dispatch([notifier], _make_report(status=Status.FAILED))
    dispatch([notifier], _make_report(status=Status.SUCCESSFUL))

    assert [report.status for report in reports] == (
        [Status.FAILED] if notify_on == "failure" else []
    )


_INVALID_NOTIFY_ON = [
    ("Failure", "capitalized"),
    ("failures", "plural"),
    ("", "empty"),
    (1, "integer"),
    (None, "none"),
]


@pytest.mark.parametrize(
    ("section", "value", "error_type"),
    [
        pytest.param(
            section,
            value,
            TypeError if not isinstance(value, str) else ValueError,
            id=f"NPL-20-{section}-{label}",
        )
        for section in ("email", "webhook")
        for value, label in _INVALID_NOTIFY_ON
    ],
)
def test_build_notifiers_rejects_invalid_notify_on(
    section: str,
    value: object,
    error_type: type[Exception],
) -> None:
    settings: dict[str, object] = {"notify_on": value}
    if section == "email":
        settings.update(
            {
                "host": "smtp.invalid",
                "from_addr": "from@invalid",
                "to_addrs": ["to@invalid"],
            }
        )
    else:
        settings["url"] = "https://hooks.invalid/notify"
    config = {"notification": {section: settings}}

    with pytest.raises(error_type) as caught:
        build_notifiers(config, EnvCredentialProvider())

    assert str(caught.value).startswith(f"notification.{section}.notify_on ")


@pytest.mark.parametrize(
    ("value", "error_type"),
    [
        pytest.param(
            value,
            TypeError if not isinstance(value, str) else ValueError,
            id=f"NPL-20-direct-{label}",
        )
        for value, label in _INVALID_NOTIFY_ON
    ],
)
def test_notification_policy_rejects_invalid_notify_on(
    value: object,
    error_type: type[Exception],
) -> None:
    with pytest.raises(error_type) as caught:
        NotificationPolicy(notify_on=value)

    assert str(caught.value).startswith("notify_on ")
