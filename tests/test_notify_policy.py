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
    never = _RecordingNotifier("never", summary=True)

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
    if notify_on == "never":
        settings["summary"] = True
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
    if section == "email" and notify_on == "never":
        monkeypatch.setattr(
            notifier, "send_summary", lambda summary: None, raising=False
        )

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


def _policy_config(
    section: str, settings: dict[str, object]
) -> dict[str, object]:
    values = dict(settings)
    if section == "email":
        values.setdefault("host", "smtp.invalid")
        values.setdefault("from_addr", "from@invalid")
        values.setdefault("to_addrs", ["to@invalid"])
    else:
        values.setdefault("url", "https://hooks.invalid/notify")
    return {"notification": {section: values}}


_INVALID_SUMMARY_VALUES = [
    ("summary", "true", TypeError, "string"),
    ("summary", 1, TypeError, "integer"),
    ("summary_interval", 0, ValueError, "zero"),
    ("summary_interval", -1, ValueError, "negative"),
    ("summary_interval", float("inf"), ValueError, "infinite"),
    ("summary_interval", float("nan"), ValueError, "nan"),
    ("summary_interval", True, TypeError, "bool"),
    ("summary_interval", "60", TypeError, "string"),
    ("summary_interval", 10**400, ValueError, "oversized-integer"),
    ("summary_every_items", 0, ValueError, "zero"),
    ("summary_every_items", 1.5, TypeError, "float"),
    ("summary_every_items", True, TypeError, "bool"),
]


@pytest.mark.parametrize(
    ("section", "field", "value", "error_type"),
    [
        pytest.param(
            section,
            field,
            value,
            error_type,
            id=f"NPL-21-{section}-{field}-{label}",
        )
        for section in ("email", "webhook")
        for field, value, error_type, label in _INVALID_SUMMARY_VALUES
    ],
)
def test_build_notifiers_rejects_invalid_summary_values(
    section: str,
    field: str,
    value: object,
    error_type: type[Exception],
) -> None:
    settings = {field: value}
    if field != "summary":
        settings["summary"] = True

    with pytest.raises(error_type) as caught:
        build_notifiers(
            _policy_config(section, settings), EnvCredentialProvider()
        )

    assert str(caught.value).startswith(f"notification.{section}.{field} ")


@pytest.mark.parametrize(
    ("field", "value", "error_type"),
    [
        pytest.param(
            field,
            value,
            error_type,
            id=f"NPL-22-direct-{field}-{label}",
        )
        for field, value, error_type, label in _INVALID_SUMMARY_VALUES
    ],
)
def test_notification_policy_rejects_invalid_summary_values(
    field: str,
    value: object,
    error_type: type[Exception],
) -> None:
    settings = {field: value}
    if field != "summary":
        settings["summary"] = True

    with pytest.raises(error_type) as caught:
        NotificationPolicy(**settings)

    assert str(caught.value).startswith(f"{field} ")


_INVALID_POLICY_COMBINATIONS = [
    ({"summary_interval": 60}, "summary_interval", "interval-without-summary"),
    (
        {"summary_every_items": 5},
        "summary_every_items",
        "count-without-summary",
    ),
    ({"notify_on": "never"}, "notify_on", "never-without-summary"),
]


@pytest.mark.parametrize(
    ("section", "settings", "key"),
    [
        pytest.param(
            section,
            settings,
            key,
            id=f"NPL-21-{section}-{label}",
        )
        for section in ("email", "webhook")
        for settings, key, label in _INVALID_POLICY_COMBINATIONS
    ],
)
def test_build_notifiers_rejects_invalid_policy_combinations(
    section: str, settings: dict[str, object], key: str
) -> None:
    with pytest.raises(ValueError) as caught:
        build_notifiers(
            _policy_config(section, settings), EnvCredentialProvider()
        )

    assert str(caught.value).startswith(f"notification.{section}.{key} ")


@pytest.mark.parametrize(
    ("settings", "key"),
    [
        pytest.param(settings, key, id=f"NPL-22-direct-{label}")
        for settings, key, label in _INVALID_POLICY_COMBINATIONS
    ],
)
def test_notification_policy_rejects_invalid_combinations(
    settings: dict[str, object], key: str
) -> None:
    with pytest.raises(ValueError) as caught:
        NotificationPolicy(**settings)

    assert str(caught.value).startswith(f"{key} ")


@pytest.mark.parametrize(
    "section",
    [
        pytest.param("email", id="NPL-21-email-never-with-summary"),
        pytest.param("webhook", id="NPL-21-webhook-never-with-summary"),
    ],
)
def test_build_notifiers_accepts_never_with_summary(section: str) -> None:
    notifier, = build_notifiers(
        _policy_config(section, {"notify_on": "never", "summary": True}),
        EnvCredentialProvider(),
    )

    assert notifier.policy.notify_on == "never"
    assert notifier.policy.summary is True


@pytest.mark.parametrize(
    ("section", "full"),
    [
        pytest.param(section, full, id=f"NPL-22-{section}-{label}")
        for section in ("email", "webhook")
        for full, label in ((False, "defaults"), (True, "full"))
    ],
)
def test_build_notifiers_carries_every_policy_field_and_default(
    section: str, full: bool
) -> None:
    settings: dict[str, object] = {}
    expected = NotificationPolicy()
    if full:
        settings = {
            "notify_on": "never",
            "summary": True,
            "summary_interval": 12.5,
            "summary_every_items": 4,
        }
        expected = NotificationPolicy(**settings)

    notifier, = build_notifiers(
        _policy_config(section, settings), EnvCredentialProvider()
    )

    assert isinstance(notifier.policy, NotificationPolicy)
    assert notifier.policy == expected


@pytest.mark.parametrize(
    "full",
    [
        pytest.param(False, id="NPL-22-direct-defaults"),
        pytest.param(True, id="NPL-22-direct-full"),
    ],
)
def test_notification_policy_carries_valid_fields_and_defaults(full: bool) -> None:
    policy = (
        NotificationPolicy(
            notify_on="never",
            summary=True,
            summary_interval=0.25,
            summary_every_items=1,
        )
        if full
        else NotificationPolicy()
    )
    expected = (
        ("never", True, 0.25, 1)
        if full
        else ("always", False, None, None)
    )

    assert (
        policy.notify_on,
        policy.summary,
        policy.summary_interval,
        policy.summary_every_items,
    ) == expected


class _DefaultNotifier:
    def __init__(self) -> None:
        self.reports: list[TransactionReport] = []

    def send(self, report: TransactionReport) -> None:
        self.reports.append(report)


@pytest.mark.parametrize(
    "status",
    [
        pytest.param(Status.SUCCESSFUL, id="NPL-23-default-successful"),
        pytest.param(Status.FAILED, id="NPL-23-default-failed"),
    ],
)
def test_dispatch_defaults_a_custom_notifier_without_policy(status: Status) -> None:
    notifier = _DefaultNotifier()

    dispatch([notifier], _make_report(status=status))

    assert [report.status for report in notifier.reports] == [status]


class _NoSummaryNotifier:
    def __init__(self, policy: object) -> None:
        self.policy = policy
        self.reports: list[TransactionReport] = []

    def send(self, report: TransactionReport) -> None:
        self.reports.append(report)


@pytest.mark.parametrize(
    "invalid_kind",
    [
        pytest.param("wrong-policy", id="NPL-23-dispatch-wrong-policy"),
        pytest.param("missing-summary", id="NPL-23-dispatch-missing-send-summary"),
        pytest.param("noncallable-summary", id="NPL-23-dispatch-noncallable-send-summary"),
    ],
)
def test_dispatch_validates_every_policy_before_any_send(
    invalid_kind: str,
) -> None:
    valid = _RecordingNotifier("always")
    policy: object = (
        "failure"
        if invalid_kind == "wrong-policy"
        else NotificationPolicy(summary=True)
    )
    invalid = _NoSummaryNotifier(policy)
    if invalid_kind == "noncallable-summary":
        invalid.send_summary = None

    with pytest.raises(TypeError) as caught:
        dispatch(
            [valid, invalid],
            _make_report(status=Status.FAILED),
        )

    assert type(invalid).__name__ in str(caught.value)
    expected = "policy must be" if invalid_kind == "wrong-policy" else "send_summary"
    assert expected in str(caught.value)
    assert valid.reports == []
    assert invalid.reports == []
