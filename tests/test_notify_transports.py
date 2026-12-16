"""Transport-level proofs for webhook notifications, on real local sockets.

Each case is named after the P10-175 requirement it proves, with the hyphen,
so the requirement ID appears in the pytest parameter id.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from io import StringIO
from unittest.mock import MagicMock

import pytest

from rpacore.logger import configure_logger
from rpacore.notify import WebhookNotifier, dispatch
from rpacore.report import TransactionReport, render_json, render_text
from tests.notify_servers import CannedResponse, HttpRecorder
from tests.test_notify import _make_report

CLIENT_TIMEOUT_SECONDS = 5
TOKEN = "tok-7c1e5d93a4b84f2e"


@pytest.fixture(autouse=True)
def _no_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every request on the local sockets the test started."""
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)


def _report() -> TransactionReport:
    return _make_report(reference="ref-transport")


def _config(url: str, **webhook: object) -> dict[str, object]:
    return {
        "notification": {
            "webhook": {"url": url, "timeout": CLIENT_TIMEOUT_SECONDS, **webhook},
        }
    }


# ---------------------------------------------------------------------------
# NTF-15: an unchanged configuration sends the v0.4.1 request
# ---------------------------------------------------------------------------

_BASE_MEMBERS = [
    "transaction_id",
    "reference",
    "status",
    "retry_count",
    "generated_at",
    "metadata",
    "artifacts",
    "text",
]


@pytest.mark.parametrize(
    ("options", "extra_members"),
    [
        pytest.param({}, [], id="NTF-15"),
        pytest.param(
            {"include_transaction": True}, ["transaction"],
            id="NTF-15-include-transaction",
        ),
        pytest.param(
            {"include_report": True}, ["report"], id="NTF-15-include-report",
        ),
    ],
)
def test_unchanged_webhook_request_matches_v0_4_1(
    options: dict[str, object], extra_members: list[str],
) -> None:
    report = _report()
    with HttpRecorder() as server:
        WebhookNotifier(_config(server.url("/notify"), **options)).send(report)
        (request,) = server.requests

    assert request.method == "POST"
    assert request.path == "/notify"
    names = request.header_names
    assert sorted(names) == sorted(
        [
            "Accept-Encoding",
            "Connection",
            "Content-Length",
            "Content-Type",
            "Host",
            "User-Agent",
        ]
    )
    assert len(names) == len(set(names))
    assert request.header_values("Content-Type") == ["application/json"]
    assert request.header_values("Content-Length") == [str(len(request.body))]
    assert request.header_values("Host") == [f"127.0.0.1:{server.port}"]
    assert request.header_values("Accept-Encoding") == ["identity"]
    assert request.header_values("Connection") == ["close"]
    assert request.header_values("User-Agent") == [
        f"Python-urllib/{sys.version_info.major}.{sys.version_info.minor}"
    ]

    payload = json.loads(request.body)
    assert list(payload) == _BASE_MEMBERS + extra_members
    assert payload["transaction_id"] == "tx-001"
    assert payload["reference"] == "ref-transport"
    assert payload["status"] == "successful"
    assert payload["retry_count"] == 0
    assert payload["generated_at"] == "2026-04-21T12:00:00+00:00"
    assert payload["metadata"] == {"customer": "acme"}
    assert [artifact["id"] for artifact in payload["artifacts"]] == ["artifact-001"]
    assert payload["text"] == render_text(report)
    if "transaction" in extra_members:
        assert payload["transaction"] == report.transaction_record
    if "report" in extra_members:
        assert payload["report"] == json.loads(render_json(report))


# ---------------------------------------------------------------------------
# NTF-17: a redirect is a failure and its target receives nothing
# ---------------------------------------------------------------------------

_REDIRECT_STATUSES = [300, 301, 302, 303, 304, 305, 307, 308]


@pytest.mark.parametrize(
    "status",
    [pytest.param(code, id=f"NTF-17-{code}") for code in _REDIRECT_STATUSES],
)
def test_redirect_raises_and_target_receives_nothing(status: int) -> None:
    with HttpRecorder() as target:
        answer = CannedResponse(
            status=status, headers=(("Location", target.url("/landing")),),
        )
        with HttpRecorder({"/hook": answer}) as endpoint:
            notifier = WebhookNotifier(_config(endpoint.url("/hook")))
            with pytest.raises(urllib.error.HTTPError) as caught:
                notifier.send(_report())
            caught.value.close()
            endpoint_requests = endpoint.requests

        assert caught.value.code == status
        assert [request.method for request in endpoint_requests] == ["POST"]
        assert target.requests == []


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-17-no-global-opener"])
def test_redirect_rule_does_not_change_other_urllib_users(_ntf_id: int) -> None:
    # The webhook opener is private: after a webhook send, a plain urlopen call in the
    # same process still follows a redirect.
    with HttpRecorder({"/landing": CannedResponse(status=200)}) as target:
        redirect = CannedResponse(status=302, headers=(("Location", target.url("/landing")),))
        with HttpRecorder({"/hook": redirect}) as endpoint:
            with pytest.raises(urllib.error.HTTPError):
                WebhookNotifier(_config(endpoint.url("/hook"))).send(_report())
            with urllib.request.urlopen(endpoint.url("/hook"), timeout=5) as response:
                assert response.status == 200
        assert [request.method for request in target.requests] == ["GET"]


# ---------------------------------------------------------------------------
# NTF-18: dispatch reports a redirect once, without the Location value
# ---------------------------------------------------------------------------


def _location(kind: str, target: HttpRecorder) -> str:
    if kind == "token":
        return target.url(f"/landing?token={TOKEN}")
    # Not a URL urllib could follow, and it still holds the token.
    return f"http://exa mple.invalid:not-a-port/landing?token={TOKEN}"


@pytest.mark.parametrize(
    ("status", "fmt", "location_kind"),
    [
        pytest.param(status, fmt, kind, id=f"NTF-18-{status}-{fmt}-{kind}")
        for status in (302, 307)
        for fmt in ("text", "json")
        for kind in ("token", "malformed")
    ],
)
def test_dispatch_reports_redirect_once_without_location(
    status: int, fmt: str, location_kind: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    failures: list[str] = []
    stream = StringIO()
    logger = configure_logger(
        name=f"rpacore.test.ntf18.{status}.{fmt}.{location_kind}",
        fmt=fmt,
        stream=stream,
    )

    with HttpRecorder() as target:
        location = _location(location_kind, target)
        answer = CannedResponse(status=status, headers=(("Location", location),))
        with HttpRecorder({"/hook": answer}) as endpoint:
            notifier = WebhookNotifier(_config(endpoint.url("/hook")))
            dispatch([notifier], _report(), logger=logger, on_failure=failures.append)
            endpoint_requests = endpoint.requests
        target_requests = target.requests

    assert [request.method for request in endpoint_requests] == ["POST"]
    assert target_requests == []
    sleep.assert_not_called()
    assert failures == ["WebhookNotifier"]

    output = stream.getvalue()
    assert f"HTTP Error {status}" in output
    assert location not in output
    assert TOKEN not in output
    if fmt == "json":
        records = [json.loads(line) for line in output.splitlines()]
        assert [record["event"] for record in records] == ["rpacore.notifier.error"]
        assert f"HTTP Error {status}" in records[0]["exception"]["message"]
        assert records[0]["attributes"]["attempt"] == 1
    else:
        assert output.count("notifier_error") == 1
        assert "notifier_retry" not in output
