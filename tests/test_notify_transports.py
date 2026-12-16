"""Transport-level proofs for webhook notifications, on real local sockets.

Each case is named after the P10-175 requirement it proves, with the hyphen,
so the requirement ID appears in the pytest parameter id.
"""

from __future__ import annotations

import json
import sys
import traceback
import urllib.error
import urllib.request
from io import StringIO
from typing import Any
from unittest.mock import MagicMock

import pytest

from rpacore._notify_transport import CredentialReference, resolve_headers
from rpacore.credentials import CredentialNotFoundError, EnvCredentialProvider
from rpacore.logger import configure_logger
from rpacore.notify import WebhookNotifier, build_notifiers, dispatch
from rpacore.report import TransactionReport, render_json, render_text
from rpacore._notify_transport import open_without_redirects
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


# ---------------------------------------------------------------------------
# Credential providers and helpers for the header cases
# ---------------------------------------------------------------------------

CREDENTIAL = "webhook_token"


class _Provider:
    """In-test provider: answers from a table and records every read."""

    def __init__(self, values: dict[str, Any] | None = None) -> None:
        self.values: dict[str, Any] = dict(values or {})
        self.reads: list[str] = []

    def get(self, name: str) -> str:
        self.reads.append(name)
        if name not in self.values:
            raise CredentialNotFoundError(f"Credential {name!r} not found")
        value: str = self.values[name]
        return value


class _EnvProvider:
    """The real environment provider, wrapped so reads can be counted."""

    def __init__(self) -> None:
        self.reads: list[str] = []
        self._inner = EnvCredentialProvider()

    def get(self, name: str) -> str:
        self.reads.append(name)
        return self._inner.get(name)


class _MustNotRead:
    def get(self, name: str) -> str:
        raise AssertionError("construction must not read a credential")


def _reference(name: str = CREDENTIAL, **extra: object) -> dict[str, object]:
    return {"credential": name, **extra}


# ---------------------------------------------------------------------------
# NTF-09: plain headers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-09"])
def test_plain_headers_reach_the_wire_and_override_user_agent(_ntf_id: int) -> None:
    headers = {"X-Api-Key": "key-4471", "User-Agent": "rpacore-test/1.0"}
    with HttpRecorder() as server:
        WebhookNotifier(_config(server.url("/hook"), headers=headers)).send(_report())
        (request,) = server.requests

    assert request.method == "POST"
    assert request.header_values("X-Api-Key") == ["key-4471"]
    # The override replaces the default; the request never carries both.
    assert request.header_values("User-Agent") == ["rpacore-test/1.0"]
    assert sorted(name.lower() for name in request.header_names) == sorted(
        [
            "accept-encoding",
            "connection",
            "content-length",
            "content-type",
            "host",
            "user-agent",
            "x-api-key",
        ]
    )
    assert request.header_values("Content-Type") == ["application/json"]
    assert json.loads(request.body)["reference"] == "ref-transport"


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-09-no-headers-key-no-provider"])
def test_plain_headers_need_no_credential_provider(_ntf_id: int) -> None:
    with HttpRecorder() as server:
        WebhookNotifier(_config(server.url(), headers={})).send(_report())
        assert len(server.requests) == 1


# ---------------------------------------------------------------------------
# NTF-10: credential-backed headers, read again on every send
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        pytest.param(_reference(prefix="Bearer "), f"Bearer {TOKEN}", id="NTF-10-prefix"),
        pytest.param(_reference(), TOKEN, id="NTF-10-no-prefix"),
        pytest.param(_reference(prefix=""), TOKEN, id="NTF-10-empty-prefix"),
    ],
)
def test_credential_header_carries_prefix_and_value(
    entry: dict[str, object], expected: str,
) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    with HttpRecorder() as server:
        config = _config(server.url("/hook"), headers={"Authorization": entry})
        WebhookNotifier(config, provider).send(_report())
        (request,) = server.requests

    assert request.header_values("Authorization") == [expected]
    assert provider.reads == [CREDENTIAL]


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-10-rotation"])
def test_credential_is_read_again_on_each_send(_ntf_id: int) -> None:
    provider = _Provider({CREDENTIAL: "old-value-1111"})
    with HttpRecorder() as server:
        config = _config(
            server.url("/hook"),
            headers={"Authorization": _reference(prefix="Bearer ")},
        )
        notifier = WebhookNotifier(config, provider)
        assert provider.reads == []
        notifier.send(_report())
        provider.values[CREDENTIAL] = "new-value-2222"
        notifier.send(_report())
        first, second = server.requests

    assert first.header_values("Authorization") == ["Bearer old-value-1111"]
    assert second.header_values("Authorization") == ["Bearer new-value-2222"]
    assert provider.reads == [CREDENTIAL, CREDENTIAL]


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-10-plain-and-credential"])
def test_plain_and_credential_headers_travel_together(_ntf_id: int) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    headers = {"X-Team": "ops", "X-Token": _reference()}
    with HttpRecorder() as server:
        WebhookNotifier(_config(server.url(), headers=headers), provider).send(_report())
        (request,) = server.requests

    assert request.header_values("X-Team") == ["ops"]
    assert request.header_values("X-Token") == [TOKEN]


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-10-interior-space"])
def test_credential_with_interior_space_is_accepted(_ntf_id: int) -> None:
    provider = _Provider({CREDENTIAL: "part one part two"})
    with HttpRecorder() as server:
        config = _config(server.url(), headers={"X-Token": _reference()})
        WebhookNotifier(config, provider).send(_report())
        (request,) = server.requests

    assert request.header_values("X-Token") == ["part one part two"]


_LEAKY = "sk-leaky-5521"


@pytest.mark.parametrize(
    ("headers", "expected_error"),
    [
        pytest.param(_LEAKY, TypeError, id="NTF-10-structure-headers-string"),
        pytest.param([_LEAKY], TypeError, id="NTF-10-structure-headers-list"),
        pytest.param({"X-A": [_LEAKY]}, TypeError, id="NTF-10-structure-entry-list"),
        pytest.param({"X-A": 5521}, TypeError, id="NTF-10-structure-entry-int"),
        pytest.param({"X-A": {}}, ValueError, id="NTF-10-structure-no-credential"),
        pytest.param(
            {"X-A": {"prefix": _LEAKY}}, ValueError, id="NTF-10-structure-prefix-only",
        ),
        pytest.param(
            {"X-A": {"credential": CREDENTIAL, _LEAKY: "v"}},
            ValueError,
            id="NTF-10-structure-unknown-key",
        ),
        pytest.param(
            {"X-A": {"credential": 5521}}, TypeError, id="NTF-10-structure-credential-int",
        ),
        pytest.param(
            {"X-A": {"credential": ""}}, ValueError, id="NTF-10-structure-credential-empty",
        ),
        pytest.param(
            {"X-A": {"credential": CREDENTIAL, "prefix": 5521}},
            TypeError,
            id="NTF-10-structure-prefix-int",
        ),
        pytest.param(
            {"X-A": {"credential": [_LEAKY]}},
            TypeError,
            id="NTF-10-structure-credential-list",
        ),
    ],
)
def test_malformed_headers_name_the_setting_and_not_the_value(
    headers: object, expected_error: type[Exception],
) -> None:
    config = _config("http://127.0.0.1:9/hook", headers=headers)
    with pytest.raises(expected_error) as caught:
        WebhookNotifier(config, _MustNotRead())

    text = str(caught.value)
    assert "notification.webhook.headers" in text
    assert _LEAKY not in text
    assert _LEAKY not in repr(caught.value)
    assert "5521" not in text


# ---------------------------------------------------------------------------
# NTF-12: the provider is an argument, and construction reads nothing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-missing-argument"])
def test_reference_without_provider_names_the_credentials_argument(_ntf_id: int) -> None:
    config = _config(
        "http://127.0.0.1:9/hook",
        headers={"Authorization": _reference(prefix="Bearer ")},
    )
    with pytest.raises(ValueError) as caught:
        WebhookNotifier(config)
    assert "credentials argument" in str(caught.value)
    assert "Bearer" not in str(caught.value)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-explicit-none"])
def test_reference_with_none_provider_is_refused(_ntf_id: int) -> None:
    config = _config("http://127.0.0.1:9/hook", headers={"X-Token": _reference()})
    with pytest.raises(ValueError, match="credentials argument"):
        WebhookNotifier(config, None)


@pytest.mark.parametrize(
    ("webhook", "expected_error", "must_mention"),
    [
        pytest.param(
            {"timeout": "soon"}, TypeError, "notification.webhook.timeout",
            id="NTF-12-order-timeout",
        ),
        pytest.param(
            {"url": ""}, ValueError, "notification.webhook.url", id="NTF-12-order-url",
        ),
        pytest.param(
            {"headers": {"X-Token": _reference(), "X-Bad": 5}},
            TypeError,
            "notification.webhook.headers",
            id="NTF-12-order-headers",
        ),
    ],
)
def test_configuration_error_is_reported_before_missing_provider(
    webhook: dict[str, object], expected_error: type[Exception], must_mention: str,
) -> None:
    section: dict[str, object] = {
        "url": "http://127.0.0.1:9/hook",
        "headers": {"X-Token": _reference()},
    }
    section.update(webhook)
    with pytest.raises(expected_error) as caught:
        WebhookNotifier({"notification": {"webhook": section}})
    assert must_mention in str(caught.value)
    assert "credentials argument" not in str(caught.value)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-plain-headers-without-provider"])
def test_plain_headers_work_without_provider(_ntf_id: int) -> None:
    with HttpRecorder() as server:
        config = _config(server.url(), headers={"X-Team": "ops"})
        WebhookNotifier(config).send(_report())
        (request,) = server.requests
    assert request.header_values("X-Team") == ["ops"]


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-construction-reads-nothing"])
def test_construction_with_a_failing_provider_succeeds(_ntf_id: int) -> None:
    config = _config(
        "https://127.0.0.1:9/hook",
        headers={"Authorization": _reference(prefix="Bearer ")},
    )
    notifier = WebhookNotifier(config, _MustNotRead())
    assert isinstance(notifier, WebhookNotifier)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-build-notifiers"])
def test_build_notifiers_passes_its_provider(_ntf_id: int) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    with HttpRecorder() as server:
        config = _config(
            server.url("/hook"),
            headers={"Authorization": _reference(prefix="Bearer ")},
        )
        (notifier,) = build_notifiers(config, provider)
        assert provider.reads == []
        notifier.send(_report())
        (request,) = server.requests

    assert request.header_values("Authorization") == [f"Bearer {TOKEN}"]
    assert provider.reads == [CREDENTIAL]


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-no-resolved-value-kept"])
def test_notifier_holds_no_resolved_credential(_ntf_id: int) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    with HttpRecorder() as server:
        config = _config(
            server.url(), headers={"Authorization": _reference(prefix="Bearer ")},
        )
        notifier = WebhookNotifier(config, provider)
        notifier.send(_report())

    held = {name: value for name, value in vars(notifier).items() if value is not provider}
    assert TOKEN not in repr(held)


# ---------------------------------------------------------------------------
# NTF-16: an unusable credential stops the send before a connection
# ---------------------------------------------------------------------------

_SECOND_PART = "second-part-5d1f"

_CREDENTIAL_CASES = [
    # id, value the provider returns (None means "absent"), exception, fragments
    pytest.param(
        "missing", None, CredentialNotFoundError, [TOKEN], id="NTF-16-missing",
    ),
    pytest.param("none", None, TypeError, [TOKEN], id="NTF-16-none"),
    pytest.param("empty", "", ValueError, [TOKEN], id="NTF-16-empty"),
    pytest.param(
        "trailing-newline", f"{TOKEN}\n", ValueError, [TOKEN], id="NTF-16-newline",
    ),
    pytest.param(
        "embedded-newline",
        f"{TOKEN}\n{_SECOND_PART}",
        ValueError,
        [TOKEN, _SECOND_PART],
        id="NTF-16-embedded-newline",
    ),
    pytest.param("euro", f"{TOKEN}\u20ac", ValueError, [TOKEN], id="NTF-16-euro"),
    pytest.param("leading-space", f" {TOKEN}", ValueError, [TOKEN], id="NTF-16-leading-space"),
    pytest.param("tab", f"{TOKEN}\t", ValueError, [TOKEN], id="NTF-16-tab"),
    pytest.param(
        "embedded-cr",
        f"{TOKEN}\r{_SECOND_PART}",
        ValueError,
        [TOKEN, _SECOND_PART],
        id="NTF-16-embedded-cr",
    ),
    pytest.param(
        "embedded-nul", f"{TOKEN}\x00{_SECOND_PART}", ValueError,
        [TOKEN, _SECOND_PART], id="NTF-16-embedded-nul",
    ),
    pytest.param("del", f"{TOKEN}\x7f", ValueError, [TOKEN], id="NTF-16-del"),
    pytest.param("integer", 5521, TypeError, ["5521"], id="NTF-16-integer"),
    pytest.param(
        "bytes", TOKEN.encode("ascii"), TypeError, [TOKEN], id="NTF-16-bytes",
    ),
]


def _provider_for(case: str, value: object, monkeypatch: pytest.MonkeyPatch):
    if case == "missing":
        monkeypatch.delenv("RPACORE_CRED_WEBHOOK_TOKEN", raising=False)
        return _EnvProvider()
    return _Provider({CREDENTIAL: value})


def _credential_config(url: str) -> dict[str, object]:
    return _config(url, headers={"Authorization": _reference(prefix="Bearer ")})


@pytest.mark.parametrize(("case", "value", "expected", "fragments"), _CREDENTIAL_CASES)
def test_unusable_credential_raises_before_any_connection(
    case: str,
    value: object,
    expected: type[Exception],
    fragments: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = _provider_for(case, value, monkeypatch)
    opened: list[object] = []
    real_open = open_without_redirects

    def spy_open(request: urllib.request.Request, **kwargs: Any):
        opened.append(request)
        return real_open(request, **kwargs)

    monkeypatch.setattr("rpacore.notify.open_without_redirects", spy_open)
    with HttpRecorder() as server:
        notifier = WebhookNotifier(_credential_config(server.url("/hook")), provider)
        with pytest.raises(expected) as caught:
            notifier.send(_report())
        requests = server.requests

    assert opened == []
    assert requests == []
    exc = caught.value
    assert CREDENTIAL in str(exc)
    texts = [str(exc), repr(exc), "".join(traceback.format_exception(exc))]
    for fragment in fragments:
        for text in texts:
            assert fragment not in text
    assert "\u20ac" not in "".join(texts)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-16-printable-range-edges"])
def test_printable_ascii_range_edges_are_accepted(_ntf_id: int) -> None:
    value = f"!{TOKEN} ~"
    with HttpRecorder() as server:
        WebhookNotifier(
            _credential_config(server.url("/hook")), _Provider({CREDENTIAL: value}),
        ).send(_report())
        (request,) = server.requests

    assert request.header_values("Authorization") == [f"Bearer {value}"]


@pytest.mark.parametrize(("case", "value", "expected", "fragments"), _CREDENTIAL_CASES)
@pytest.mark.parametrize("fmt", ["text", "json"])
def test_dispatch_makes_one_attempt_for_an_unusable_credential(
    case: str,
    value: object,
    expected: type[Exception],
    fragments: list[str],
    fmt: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    provider = _provider_for(case, value, monkeypatch)
    failures: list[str] = []
    stream = StringIO()
    logger = configure_logger(
        name=f"rpacore.test.ntf16.{case}.{fmt}", fmt=fmt, stream=stream,
    )

    with HttpRecorder() as server:
        notifier = WebhookNotifier(_credential_config(server.url("/hook")), provider)
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)
        requests = server.requests

    assert requests == []
    assert provider.reads == [CREDENTIAL]
    sleep.assert_not_called()
    assert failures == ["WebhookNotifier"]
    output = stream.getvalue()
    for fragment in fragments:
        assert fragment not in output
    assert CREDENTIAL in output
    if fmt == "json":
        records = [json.loads(line) for line in output.splitlines()]
        assert [record["event"] for record in records] == ["rpacore.notifier.error"]
        assert records[0]["attributes"]["attempt"] == 1
    else:
        assert output.count("notifier_error") == 1
        assert "notifier_retry" not in output


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-16-every-credential-checked-first"])
def test_second_bad_credential_stops_the_send_before_connecting(_ntf_id: int) -> None:
    provider = _Provider({"good_one": TOKEN, "bad_one": f"{TOKEN}\n"})
    headers = {"X-One": _reference("good_one"), "X-Two": _reference("bad_one")}
    with HttpRecorder() as server:
        notifier = WebhookNotifier(_config(server.url(), headers=headers), provider)
        with pytest.raises(ValueError, match="bad_one"):
            notifier.send(_report())
        assert server.requests == []


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-16-resolve-headers-secrets"])
def test_resolve_headers_returns_values_to_send_and_to_redact(_ntf_id: int) -> None:
    provider = _Provider({"one": "alpha-1", "two": "beta-2"})
    headers: dict[str, str | CredentialReference] = {
        "X-Plain": "fixed",
        "X-One": CredentialReference("one", "Bearer "),
        "X-Two": CredentialReference("two"),
    }

    sent, secrets = resolve_headers(headers, provider)

    assert sent == {"X-Plain": "fixed", "X-One": "Bearer alpha-1", "X-Two": "beta-2"}
    assert secrets == ("alpha-1", "beta-2")
    with pytest.raises(ValueError, match="credentials provider"):
        resolve_headers(headers, None)
