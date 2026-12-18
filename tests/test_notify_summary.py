"""Run summaries through protected local webhook and SMTP transports."""

from __future__ import annotations

import json
import urllib.error
from dataclasses import FrozenInstanceError, replace
from datetime import datetime, timedelta, timezone
from email import message_from_bytes
from html import escape
from pathlib import Path
from typing import Any

import pytest

from rpacore import RunSummaryFailure, RunSummaryReport, run_queue_loop
from rpacore._notify_transport import open_without_redirects
from rpacore._run_summary import _render_summary_html, _render_summary_text
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.notify import EmailNotifier, WebhookNotifier
from rpacore.queue import QueueStatus
from tests.notify_helpers import (
    CLIENT_TIMEOUT_SECONDS,
    CREDENTIAL,
    FROM_ADDR,
    PASSWORD,
    SIGNING,
    TO_ADDR,
    TOKEN,
    FakeProvider,
    clear_proxy_environment,
    credential_reference,
    email_config,
    exception_texts,
    log_output,
    signed_webhook_config,
    signing_secret_text,
    smtp_provider,
    trust_test_ca,
    webhook_config,
)
from tests.notify_servers import CannedResponse, HttpRecorder, SmtpRecorder
from tests.test_notify_signing import _assert_signed_correctly
from tests.test_runner_notifications import _build, _item, _SuccessStep
from tests.worker_helpers import sqlite_queue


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


@pytest.mark.parametrize(
    ("security", "run_error"),
    [
        pytest.param(
            "starttls",
            "RuntimeError: <boom> & stop",
            id="NPL-25-starttls-login-aborted-NPL-26",
        ),
        pytest.param("ssl", "", id="NPL-25-ssl-login-no-error-NPL-26"),
    ],
)
def test_email_summary_uses_the_item_session_and_escapes_both_body_forms(
    security: str,
    run_error: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    trust_test_ca(monkeypatch)
    provider = smtp_provider()
    base = _summary()
    failure = replace(
        base.failures[0],
        queue_item_id="queue-<1>",
        reference="<b>x</b>",
        transaction_id='txn-"1"&',
        outcome_category="business & critical",
        failure_code='code <&> "test"',
        error="boom\nProcessed: 999\r\nx & y",
    )
    second = RunSummaryFailure(
        queue_item_id="queue-2",
        reference="second & <ref>",
        transaction_id="txn-2",
        disposition="failed",
        outcome_category="system <failed>",
        failure_code="code.2",
        error="second <error>",
    )
    report = replace(
        base,
        worker_id="worker-<summary>&",
        run_error=run_error,
        completed=1,
        terminal_failed=2,
        transition_unknown=1,
        failures=(failure, second),
    )
    recorder = SmtpRecorder(
        implicit_tls=security == "ssl",
        auth_mechanisms=("LOGIN",),
        require_auth=True,
    )
    with recorder as server:
        notifier = EmailNotifier(
            email_config(
                server.port,
                security=security,
                username="summary-login",
                attach_screenshots=True,
                summary=True,
            ),
            provider,
        )
        notifier.send_summary(report)
        (session,) = server.sessions

    expected_verbs = ["EHLO", "AUTH", "MAIL", "RCPT", "DATA", "QUIT"]
    if security == "starttls":
        expected_verbs = [
            "EHLO", "STARTTLS", "EHLO", "AUTH", "MAIL", "RCPT", "DATA", "QUIT"
        ]
    assert session.verbs == expected_verbs
    assert session.tls is True
    assert session.decoded_auth() == ["summary-login", PASSWORD]
    assert server.connections == 1
    assert provider.reads == ["smtp_password"]

    message = message_from_bytes(session.message)
    assert message.get_content_type() == "multipart/alternative"
    assert message["From"] == FROM_ADDR
    assert message["To"] == TO_ADDR
    aborted = "ABORTED, " if run_error else ""
    assert message["Subject"] == (
        f"rpacore summary [{aborted}3 failed / 6 processed] worker-<summary>&"
    )
    payload = message.get_payload()
    assert isinstance(payload, list)
    assert len(payload) == 2
    plain, html = payload
    assert [plain.get_content_type(), html.get_content_type()] == [
        "text/plain",
        "text/html",
    ]
    assert not any(
        part.get_content_disposition() == "attachment" for part in message.walk()
    )
    text_body = plain.get_payload(decode=True).decode("utf-8")
    html_body = html.get_payload(decode=True).decode("utf-8")

    expected_lines = [
        "Worker: worker-<summary>&",
        "Window started at: 2026-01-02T03:04:05+00:00",
        "Window ended at: 2026-01-02T04:04:05+00:00",
        "Final: True",
        "Stop reason: stop_event",
        "Processed: 6",
        "Completed: 1",
        "Retry scheduled: 1",
        "Terminal failed: 2",
        "Transition unknown: 1",
        "Lease lost: 1",
        "Failures omitted: 2",
    ]
    if run_error:
        expected_lines.append(f"Run error: {run_error}")
    for line in expected_lines:
        assert line in text_body.splitlines()
    assert ("Run error:" in text_body) is bool(run_error)
    failure_lines = [
        line for line in text_body.splitlines() if line.startswith("Failure: ")
    ]
    assert len(failure_lines) == 2
    for fragment in (
        "reference=<b>x</b>",
        "queue_item_id=queue-<1>",
        'transaction_id=txn-"1"&',
        "disposition=failed",
        "outcome_category=business & critical",
        'failure_code=code <&> "test"',
        "error=boom\\nProcessed: 999\\r\\nx & y",
    ):
        assert fragment in failure_lines[0]
    assert "reference=second & <ref>" in failure_lines[1]
    assert "error=second <error>" in failure_lines[1]
    assert "Processed: 999" not in text_body.splitlines()

    assert html_body == (
        "<!DOCTYPE html><html><body><pre>"
        f"{escape(text_body, quote=True)}"
        "</pre></body></html>"
    )
    assert "<b>x</b>" not in html_body
    assert "x & y" not in html_body
    assert "second <error>" not in html_body


@pytest.mark.parametrize("case", [0], ids=["NPL-26-empty-optional-fields"])
def test_summary_renderers_omit_empty_optional_rows(case: int) -> None:
    report = replace(
        _summary(),
        stop_reason=None,
        run_error="",
        failures=(),
        failures_omitted=0,
    )

    text = _render_summary_text(report)
    html = _render_summary_html(report)

    for line in (
        "Window started at: 2026-01-02T03:04:05+00:00",
        "Window ended at: 2026-01-02T04:04:05+00:00",
        "Processed: 6",
        "Completed: 2",
        "Retry scheduled: 1",
        "Terminal failed: 1",
        "Transition unknown: 1",
        "Lease lost: 1",
    ):
        assert line in text.splitlines()
    for absent in ("Stop reason:", "Run error:", "Failure:", "Failures omitted:"):
        assert absent not in text
        assert absent not in html
    assert html == (
        "<!DOCTYPE html><html><body><pre>"
        f"{escape(text, quote=True)}"
        "</pre></body></html>"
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


@pytest.mark.parametrize("case", [0], ids=["NPL-13-summary-503-503-200"])
def test_summary_retries_two_503_responses_without_changing_run_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    case: int,
) -> None:
    queue = sqlite_queue(tmp_path)
    queue.add(_item("done"))
    sleeps: list[float] = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    stream, logger = log_output("json", request)
    finished: list[object] = []
    credentials = EnvCredentialProvider()

    with HttpRecorder() as server:
        answers = iter(
            [CannedResponse(status=503), CannedResponse(status=503), CannedResponse(status=200)]
        )
        monkeypatch.setattr(server, "_answer_for", lambda path: next(answers))
        notifier = WebhookNotifier(
            webhook_config(
                server.url("/hook"), notify_on="never", summary=True
            ),
            credentials,
        )
        result = run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            credentials,
            worker_id="summary-retry-test",
            notifiers=[notifier],
            logger=logger,
            on_finish=finished.append,
        )
        requests = server.requests

    assert len(requests) == 3
    assert len({recorded.body for recorded in requests}) == 1
    assert all(
        json.loads(recorded.body)["type"] == "run_summary"
        for recorded in requests
    )
    assert sleeps == [1, 2]
    assert finished == [result]
    assert result.processed == result.completed == 1
    assert result.terminal_failed == 0
    assert result.notification_errors == 0
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    retries = [
        record for record in records
        if record["event"] == "rpacore.notifier.retry"
    ]
    assert [record["attributes"]["attempt"] for record in retries] == [1, 2]
    assert [record["attributes"]["wait_seconds"] for record in retries] == [1, 2]
    assert [record["attributes"]["notification_kind"] for record in retries] == [
        "summary",
        "summary",
    ]
    assert not any(
        record["event"] == "rpacore.notifier.error" for record in records
    )


@pytest.mark.parametrize("case", [0], ids=["NPL-13-summary-503-503-503"])
def test_summary_retry_exhaustion_is_contained_without_changing_run_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    case: int,
) -> None:
    queue = sqlite_queue(tmp_path)
    queue.add(_item("done"))
    sleeps: list[float] = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    stream, logger = log_output("json", request)
    finished: list[object] = []
    credentials = EnvCredentialProvider()

    with HttpRecorder() as server:
        answers = iter([CannedResponse(status=503) for _ in range(3)])
        monkeypatch.setattr(server, "_answer_for", lambda path: next(answers))
        notifier = WebhookNotifier(
            webhook_config(
                server.url("/hook"), notify_on="never", summary=True
            ),
            credentials,
        )
        result = run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            credentials,
            worker_id="summary-retry-exhaustion-test",
            notifiers=[notifier],
            logger=logger,
            on_finish=finished.append,
        )
        requests = server.requests

    assert len(requests) == 3
    assert len({recorded.body for recorded in requests}) == 1
    assert all(
        json.loads(recorded.body)["type"] == "run_summary"
        for recorded in requests
    )
    assert sleeps == [1, 2]
    assert finished == [result]
    assert queue.get_item("done").status is QueueStatus.SUCCESSFUL
    assert result.processed == result.completed == 1
    assert result.terminal_failed == 0
    assert result.retry_scheduled == 0
    assert result.notification_errors == 1
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    notification_records = [
        record for record in records
        if record["event"] in {"rpacore.notifier.retry", "rpacore.notifier.error"}
    ]
    assert [record["event"] for record in notification_records] == [
        "rpacore.notifier.retry",
        "rpacore.notifier.retry",
        "rpacore.notifier.error",
    ]
    assert [record["attributes"]["attempt"] for record in notification_records] == [
        1,
        2,
        3,
    ]
    assert [
        record["attributes"]["notification_kind"]
        for record in notification_records
    ] == ["summary", "summary", "summary"]
    retries = notification_records[:2]
    assert [record["attributes"]["wait_seconds"] for record in retries] == [1, 2]
