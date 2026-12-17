"""Run summaries through the protected local webhook transport."""

from __future__ import annotations

import json
import urllib.error
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from rpacore import RunSummaryFailure, RunSummaryReport
from rpacore._notify_transport import open_without_redirects
from rpacore.notify import WebhookNotifier
from tests.notify_helpers import (
    CLIENT_TIMEOUT_SECONDS,
    CREDENTIAL,
    SIGNING,
    TOKEN,
    FakeProvider,
    clear_proxy_environment,
    credential_reference,
    exception_texts,
    signed_webhook_config,
    signing_secret_text,
    trust_test_ca,
    webhook_config,
)
from tests.notify_servers import CannedResponse, HttpRecorder
from tests.test_notify_signing import _assert_signed_correctly


@pytest.fixture(autouse=True)
def _no_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    clear_proxy_environment(monkeypatch)


def _summary() -> RunSummaryReport:
    started = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    failure = RunSummaryFailure(
        queue_item_id="queue-1",
        reference="ref-<1>",
        transaction_id="txn-1",
        disposition="failed",
        outcome_category="business",
        failure_code="test.failed",
        error="a & b",
    )
    return RunSummaryReport(
        worker_id="worker-summary",
        window_started_at=started,
        window_ended_at=started + timedelta(hours=1),
        final=True,
        stop_reason="stop_event",
        run_error="RuntimeError: boom",
        processed=6,
        completed=2,
        retry_scheduled=1,
        terminal_failed=1,
        transition_unknown=1,
        lease_lost=1,
        failures=(failure,),
        failures_omitted=2,
    )


def _expected_summary_payload() -> dict[str, object]:
    return {
        "format_version": 1,
        "worker_id": "worker-summary",
        "window_started_at": "2026-01-02T03:04:05+00:00",
        "window_ended_at": "2026-01-02T04:04:05+00:00",
        "final": True,
        "stop_reason": "stop_event",
        "run_error": "RuntimeError: boom",
        "processed": 6,
        "completed": 2,
        "retry_scheduled": 1,
        "terminal_failed": 1,
        "transition_unknown": 1,
        "lease_lost": 1,
        "failures": [
            {
                "queue_item_id": "queue-1",
                "reference": "ref-<1>",
                "transaction_id": "txn-1",
                "disposition": "failed",
                "outcome_category": "business",
                "failure_code": "test.failed",
                "error": "a & b",
            }
        ],
        "failures_omitted": 2,
    }


@pytest.mark.parametrize("_case", [0], ids=["NPL-24-signed-tls-payload"])
def test_summary_posts_every_field_with_credentials_signature_and_timeout(
    _case: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _summary()
    secret = signing_secret_text()
    provider = FakeProvider({CREDENTIAL: TOKEN, SIGNING: secret})
    opened: list[dict[str, Any]] = []

    def spy_open(request, **kwargs: Any):
        opened.append(kwargs)
        return open_without_redirects(request, **kwargs)

    monkeypatch.setattr("rpacore.notify.open_without_redirects", spy_open)
    trust_test_ca(monkeypatch)
    with HttpRecorder(tls=True) as server:
        config = signed_webhook_config(
            server.url("/hook"),
            headers={"Authorization": credential_reference(prefix="Bearer ")},
            summary=True,
        )
        notifier = WebhookNotifier(config, provider)
        notifier.send_summary(report)
        (request,) = server.requests

    assert notifier.policy.summary is True
    assert request.method == "POST"
    assert request.path == "/hook"
    assert request.header_values("Content-Type") == ["application/json"]
    assert request.header_values("Authorization") == [f"Bearer {TOKEN}"]
    assert opened == [
        {"timeout": CLIENT_TIMEOUT_SECONDS, "bypass_proxy": False}
    ]
    assert provider.reads == [CREDENTIAL, SIGNING]
    _assert_signed_correctly(request, secret)

    body = json.loads(request.body)
    assert set(body) == {"type", "summary", "text"}
    assert body["type"] == "run_summary"
    assert body["summary"] == _expected_summary_payload()
    assert request.body == json.dumps(
        body, separators=(",", ":")
    ).encode("utf-8")
    text = body["text"]
    assert isinstance(text, str)
    for fragment in (
        "Worker: worker-summary",
        "Window started at: 2026-01-02T03:04:05+00:00",
        "Window ended at: 2026-01-02T04:04:05+00:00",
        "Final: True",
        "Stop reason: stop_event",
        "Run error: RuntimeError: boom",
        "Processed: 6",
        "Completed: 2",
        "Retry scheduled: 1",
        "Terminal failed: 1",
        "Transition unknown: 1",
        "Lease lost: 1",
        "reference=ref-<1>",
        "queue_item_id=queue-1",
        "transaction_id=txn-1",
        "disposition=failed",
        "outcome_category=business",
        "failure_code=test.failed",
        "error=a & b",
        "Failures omitted: 2",
    ):
        assert fragment in text

    assert isinstance(report.failures, tuple)
    with pytest.raises(FrozenInstanceError):
        setattr(report, "worker_id", "changed")
    with pytest.raises(FrozenInstanceError):
        setattr(report.failures[0], "reference", "changed")


@pytest.mark.parametrize("_case", [0], ids=["NPL-24-redirect-redaction"])
def test_summary_redirect_is_one_failure_with_no_target_or_credential_leak(
    _case: int,
) -> None:
    provider = FakeProvider({CREDENTIAL: TOKEN})
    with HttpRecorder() as target:
        location = target.url(f"/landing?token={TOKEN}")
        answer = CannedResponse(
            status=302,
            headers=(("Location", location),),
            reason=f"redirect with {TOKEN}",
        )
        with HttpRecorder({"/hook": answer}) as endpoint:
            config = webhook_config(
                endpoint.url("/hook"),
                headers={"Authorization": credential_reference(prefix="Bearer ")},
                summary=True,
            )
            notifier = WebhookNotifier(config, provider)
            with pytest.raises(urllib.error.HTTPError) as caught:
                notifier.send_summary(_summary())
            error_texts = exception_texts(caught.value)
            caught.value.close()
            endpoint_requests = endpoint.requests
        target_requests = target.requests

    assert caught.value.code == 302
    assert [request.method for request in endpoint_requests] == ["POST"]
    assert target_requests == []
    assert all(TOKEN not in text for text in error_texts)


@pytest.mark.parametrize("_case", [0], ids=["NPL-24-signed-proxy"])
def test_signed_summary_keeps_the_configured_proxy(
    _case: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = signing_secret_text()
    provider = FakeProvider({SIGNING: secret})
    with HttpRecorder() as proxy, HttpRecorder() as target:
        monkeypatch.setenv("http_proxy", proxy.url(""))
        url = target.url("/hook")
        notifier = WebhookNotifier(
            signed_webhook_config(url, summary=True), provider
        )
        notifier.send_summary(_summary())
        (request,) = proxy.requests
        target_requests = target.requests

    assert request.method == "POST"
    assert request.path == url
    assert json.loads(request.body)["type"] == "run_summary"
    _assert_signed_correctly(request, secret)
    assert target_requests == []
