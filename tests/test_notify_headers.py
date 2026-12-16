"""Header rules and the no-credential-without-verified-TLS rules for webhooks.

Covers NTF-11, NTF-13, NTF-14 and NTF-30 of P10-175. Each case carries its
requirement ID, with the hyphen, in the pytest parameter id. Shared helpers come
from ``tests.test_notify_transports`` so they are not copied.
"""

from __future__ import annotations

import json
import socket
import ssl
import traceback
import urllib.error
from io import StringIO
from typing import Any
from unittest.mock import MagicMock

import pytest

import rpacore._notify_transport as transport
from rpacore._notify_transport import CredentialReference, resolve_headers
from rpacore.logger import configure_logger
from rpacore.notify import WebhookNotifier, dispatch
from tests.notify_servers import (
    TLS_CA_FILE,
    CannedResponse,
    HttpRecorder,
)
from tests.test_notify_transports import (
    CREDENTIAL,
    TOKEN,
    _config,
    _MustNotRead,
    _Provider,
    _reference,
    _report,
)

LOOPBACK_URL = "http://127.0.0.1:9/hook"
LEAK = "s3cr3t-4471"


@pytest.fixture(autouse=True)
def _no_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every request on the local sockets the test started."""
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)


def _texts(exc: BaseException) -> list[str]:
    return [str(exc), repr(exc), "".join(traceback.format_exception(exc))]


def _construct(headers: object, url: str = LOOPBACK_URL) -> WebhookNotifier:
    """Build a notifier whose provider must never be read."""
    return WebhookNotifier(_config(url, headers=headers), _MustNotRead())


def _alternating_case(name: str) -> str:
    return "".join(
        char.upper() if index % 2 == 0 else char for index, char in enumerate(name)
    )


# ---------------------------------------------------------------------------
# NTF-11: every header rule, one case each, with no value in the message
# ---------------------------------------------------------------------------

_RESERVED_NAMES = [
    "connection",
    "content-length",
    "content-type",
    "host",
    "proxy-authorization",
    "transfer-encoding",
    "webhook-id",
    "webhook-timestamp",
    "webhook-signature",
]

# id, headers, exception, header name the message must contain (or None)
_REFUSED_HEADERS: list[Any] = [
    pytest.param(5521, TypeError, None, id="NTF-11-not-a-table-int"),
    pytest.param([LEAK], TypeError, None, id="NTF-11-not-a-table-list"),
    pytest.param(LEAK, TypeError, None, id="NTF-11-not-a-table-string"),
    pytest.param({5521: "x"}, TypeError, None, id="NTF-11-name-not-a-string"),
    pytest.param({"X Y": LEAK}, ValueError, "X Y", id="NTF-11-name-with-space"),
    pytest.param({"X:Y": LEAK}, ValueError, "X:Y", id="NTF-11-name-with-colon"),
    pytest.param({"X(Y)": LEAK}, ValueError, "X(Y)", id="NTF-11-name-with-paren"),
    pytest.param({"X-é": LEAK}, ValueError, None, id="NTF-11-name-non-ascii"),
    pytest.param({"X-A\nX-B": LEAK}, ValueError, None, id="NTF-11-name-with-newline"),
    pytest.param({"": LEAK}, ValueError, None, id="NTF-11-name-empty"),
    pytest.param(
        {"X-Token": "a", "x-token": "b"}, ValueError, "x-token",
        id="NTF-11-names-differ-only-by-case",
    ),
    pytest.param(
        {"X-Token": _reference(), "X-TOKEN": f"{LEAK}"}, ValueError, "X-TOKEN",
        id="NTF-11-case-duplicate-with-reference",
    ),
    pytest.param(
        {"Authorization": f"Bearer {LEAK}"}, ValueError, "Authorization",
        id="NTF-11-plain-authorization",
    ),
    pytest.param(
        {"authorization": LEAK}, ValueError, "authorization",
        id="NTF-11-plain-authorization-lower",
    ),
    pytest.param(
        {"COOKIE": f"session={LEAK}"}, ValueError, "COOKIE",
        id="NTF-11-plain-cookie",
    ),
    pytest.param(
        {"X-A": f"{LEAK}\n"}, ValueError, "X-A", id="NTF-11-plain-trailing-newline",
    ),
    pytest.param(
        {"X-A": f"{LEAK}\r\nX-B: 1"}, ValueError, "X-A", id="NTF-11-plain-crlf",
    ),
    pytest.param({"X-A": 5521}, TypeError, "X-A", id="NTF-11-plain-int"),
    pytest.param({"X-A": True}, TypeError, "X-A", id="NTF-11-plain-bool"),
    pytest.param({"X-A": f"{LEAK}\t"}, ValueError, "X-A", id="NTF-11-plain-tab"),
    pytest.param({"X-A": f"a\x00{LEAK}"}, ValueError, "X-A", id="NTF-11-plain-nul"),
    pytest.param({"X-A": f"{LEAK}\x7f"}, ValueError, "X-A", id="NTF-11-plain-del"),
    pytest.param({"X-A": f"{LEAK}€"}, ValueError, "X-A", id="NTF-11-plain-euro"),
    pytest.param({"X-A": f" {LEAK}"}, ValueError, "X-A", id="NTF-11-plain-leading-space"),
    pytest.param(
        {"X-A": f"{LEAK} "}, ValueError, "X-A", id="NTF-11-plain-trailing-space",
    ),
    pytest.param(
        {"X-A": {"credential": CREDENTIAL, f"Bearer {LEAK}": "x"}},
        ValueError,
        "X-A",
        id="NTF-11-reference-unknown-key-is-a-secret",
    ),
    pytest.param(
        {"Authorization": {f"Bearer {LEAK}": "x"}},
        ValueError,
        "Authorization",
        id="NTF-11-secret-pasted-as-reference-key",
    ),
    pytest.param(
        {"Authorization": {LEAK: LEAK}},
        ValueError,
        "Authorization",
        id="NTF-11-secret-pasted-as-key-and-value",
    ),
    pytest.param(
        {"X-A": {"prefix": "Bearer "}}, ValueError, "X-A",
        id="NTF-11-reference-missing-credential",
    ),
    pytest.param(
        {"X-A": {"credential": 5521}}, TypeError, "X-A",
        id="NTF-11-reference-credential-not-a-string",
    ),
    pytest.param(
        {"X-A": {"credential": CREDENTIAL, "prefix": 5521}}, TypeError, "X-A",
        id="NTF-11-reference-prefix-not-a-string",
    ),
    pytest.param(
        {"X-A": {"credential": ""}}, ValueError, "X-A",
        id="NTF-11-reference-empty-credential",
    ),
]


@pytest.mark.parametrize(("headers", "expected", "header_name"), _REFUSED_HEADERS)
def test_refused_headers_name_the_setting_and_never_the_value(
    headers: object, expected: type[Exception], header_name: str | None,
) -> None:
    with pytest.raises(expected) as caught:
        _construct(headers)

    for text in _texts(caught.value):
        assert LEAK not in text
        assert "5521" not in text
    message = str(caught.value)
    assert "notification.webhook.headers" in message
    if header_name is not None:
        assert header_name in message


@pytest.mark.parametrize(
    "entry_kind", [pytest.param(kind, id=kind) for kind in ("plain", "reference")],
)
@pytest.mark.parametrize(
    "reserved", [pytest.param(name, id=f"NTF-11-reserved-{name}") for name in _RESERVED_NAMES],
)
def test_reserved_names_are_refused_in_any_case(reserved: str, entry_kind: str) -> None:
    entry: object = LEAK if entry_kind == "plain" else _reference()
    for name in (reserved, reserved.upper(), _alternating_case(reserved)):
        with pytest.raises(ValueError) as caught:
            _construct({name: entry})
        message = str(caught.value)
        assert "notification.webhook.headers" in message
        assert name in message
        assert "reserved" in message
        assert LEAK not in "".join(_texts(caught.value))


@pytest.mark.parametrize(
    "reserved",
    [pytest.param(name, id=f"NTF-11-reserved-no-secret-{name}") for name in _RESERVED_NAMES],
)
def test_reserved_names_are_refused_without_a_signing_secret(reserved: str) -> None:
    # No hmac_secret is configured: an unsigned request still cannot look signed.
    config = _config(LOOPBACK_URL, headers={_alternating_case(reserved): "x"})
    with pytest.raises(ValueError, match="reserved"):
        WebhookNotifier(config)


@pytest.mark.parametrize(
    "prefix",
    [
        pytest.param(f"Bearer\n{LEAK}", id="NTF-11-prefix-newline-inside"),
        pytest.param("Bearer\n", id="NTF-11-prefix-trailing-newline"),
        pytest.param("Bearer\r\n", id="NTF-11-prefix-crlf"),
        pytest.param("Bearer\x00 ", id="NTF-11-prefix-nul"),
        pytest.param("Bearer\x7f ", id="NTF-11-prefix-del"),
        pytest.param("Bearér ", id="NTF-11-prefix-non-ascii"),
        pytest.param("€ ", id="NTF-11-prefix-euro"),
        pytest.param("Bearer\t", id="NTF-11-prefix-trailing-tab"),
        pytest.param("\tBearer ", id="NTF-11-prefix-leading-tab"),
        pytest.param(" Bearer ", id="NTF-11-prefix-leading-space"),
        pytest.param("  ", id="NTF-11-prefix-only-spaces"),
    ],
)
def test_prefix_that_http_client_would_reject_is_refused_at_construction(
    prefix: str,
) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    headers = {"Authorization": _reference(prefix=prefix)}
    with pytest.raises(ValueError) as caught:
        WebhookNotifier(_config(LOOPBACK_URL, headers=headers), provider)

    message = str(caught.value)
    assert "notification.webhook.headers" in message
    assert "Authorization" in message
    assert "prefix" in message
    assert provider.reads == []
    for text in _texts(caught.value):
        assert TOKEN not in text
        assert LEAK not in text


@pytest.mark.parametrize(
    "headers",
    [
        pytest.param({}, id="NTF-11-accepts-empty-table"),
        pytest.param({"X-Team": "ops", "x-other": "a b c"}, id="NTF-11-accepts-plain"),
        pytest.param(
            {"X-Custom_1.a!#$%&'*+^`|~": "v"}, id="NTF-11-accepts-every-token-char",
        ),
        pytest.param({"Accept": "text/plain; q=0.5"}, id="NTF-11-accepts-punctuation"),
        pytest.param({"X-A": ""}, id="NTF-11-accepts-empty-plain-value"),
        pytest.param(
            {"Authorization": _reference(prefix="Bearer ")},
            id="NTF-11-accepts-prefix-trailing-space",
        ),
        pytest.param(
            {"Authorization": _reference(prefix="Bearer  ")},
            id="NTF-11-accepts-prefix-trailing-spaces",
        ),
        pytest.param(
            {"Authorization": _reference(prefix="Token token=")},
            id="NTF-11-accepts-prefix-interior-space",
        ),
        pytest.param(
            {"Authorization": _reference(prefix="")}, id="NTF-11-accepts-empty-prefix",
        ),
        pytest.param(
            {"Authorization": _reference(), "Cookie": _reference("cookie_value")},
            id="NTF-11-accepts-reference-for-authorization-and-cookie",
        ),
        pytest.param(
            {"X-Webhook-Id": "a", "Webhook": "b"},
            id="NTF-11-accepts-names-that-only-resemble-reserved",
        ),
    ],
)
def test_valid_headers_are_accepted(headers: dict[str, object]) -> None:
    assert isinstance(_construct(headers), WebhookNotifier)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-11-parse-headers-direct"])
def test_parse_headers_returns_plain_strings_and_references(_ntf_id: int) -> None:
    parsed = transport.parse_headers(
        {"X-Team": "ops", "Authorization": _reference(prefix="Bearer ")},
    )
    assert parsed == {
        "X-Team": "ops",
        "Authorization": CredentialReference(CREDENTIAL, "Bearer "),
    }


def _log_output(fmt: str, request: pytest.FixtureRequest) -> tuple[StringIO, Any]:
    """A logger of this format, named after the test case so none is shared."""
    stream = StringIO()
    name = f"rpacore.test.{request.node.nodeid}"
    return stream, configure_logger(name=name, fmt=fmt, stream=stream)


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize(
    "prefix",
    [
        pytest.param("Bearer\n", id="NTF-11-send-time-prefix-newline"),
        pytest.param("Bearer\r\n", id="NTF-11-send-time-prefix-crlf"),
        pytest.param("Bearer\x00", id="NTF-11-send-time-prefix-nul"),
        pytest.param("Bearer\x7f", id="NTF-11-send-time-prefix-del"),
        pytest.param("Bearér ", id="NTF-11-send-time-prefix-non-ascii"),
    ],
)
def test_bad_prefix_never_leaks_the_credential_even_when_construction_is_bypassed(
    prefix: str,
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Construction refuses these prefixes. Reaching send with one anyway (a reference
    # built by hand) must still stop before http.client prints "prefix + credential".
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    provider = _Provider({CREDENTIAL: TOKEN})
    stream, logger = _log_output(fmt, request)
    failures: list[str] = []

    with HttpRecorder() as server:
        good = {"Authorization": _reference(prefix="Bearer ")}
        notifier = WebhookNotifier(_config(server.url("/hook"), headers=good), provider)
        notifier._headers = {"Authorization": CredentialReference(CREDENTIAL, prefix)}

        with pytest.raises(ValueError) as caught:
            notifier.send(_report())
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)
        requests = server.requests
        connections = server.connections

    assert requests == []
    assert connections == 0
    assert provider.reads == []
    sleep.assert_not_called()
    assert failures == ["WebhookNotifier"]
    for text in _texts(caught.value):
        assert TOKEN not in text
    output = stream.getvalue()
    assert TOKEN not in output
    assert "Authorization" in output
    if fmt == "json":
        records = [json.loads(line) for line in output.splitlines()]
        assert [record["event"] for record in records] == ["rpacore.notifier.error"]
        assert records[0]["attributes"]["attempt"] == 1
    else:
        assert output.count("notifier_error") == 1


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-11-resolve-headers-checks-prefix"])
def test_resolve_headers_refuses_a_bad_prefix_without_the_credential(_ntf_id: int) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    headers: dict[str, str | CredentialReference] = {
        "Authorization": CredentialReference(CREDENTIAL, "Bearer\n"),
    }
    with pytest.raises(ValueError) as caught:
        resolve_headers(headers, provider)
    assert "Authorization" in str(caught.value)
    for text in _texts(caught.value):
        assert TOKEN not in text


# ---------------------------------------------------------------------------
# NTF-13: a credential header needs https unless the host is loopback
# ---------------------------------------------------------------------------

_BEARER = {"Authorization": _reference(prefix="Bearer ")}

_REFUSED_URLS = [
    pytest.param("http://10.0.0.5/hook", id="NTF-13-private-ipv4"),
    pytest.param("http://192.168.1.10:8080/hook", id="NTF-13-private-ipv4-port"),
    pytest.param("http://128.0.0.1/hook", id="NTF-13-just-outside-loopback"),
    pytest.param("http://hooks.example.com/hook", id="NTF-13-host-name"),
    pytest.param("http://localhost.example.com/hook", id="NTF-13-localhost-subdomain"),
    pytest.param("http://127.0.0.1.example.com/hook", id="NTF-13-ip-looking-host-name"),
    pytest.param("http://0.0.0.0:8080/hook", id="NTF-13-unspecified-ipv4"),
    pytest.param("http://[::]:8080/hook", id="NTF-13-unspecified-ipv6"),
    pytest.param("http://[::ffff:127.0.0.1]:8080/hook", id="NTF-13-ipv4-mapped-loopback"),
    pytest.param("http://[2001:db8::1]/hook", id="NTF-13-public-ipv6"),
    pytest.param("http://2130706433/hook", id="NTF-13-decimal-loopback"),
]

_ACCEPTED_URLS = [
    pytest.param("http://localhost:8080/hook", id="NTF-13-localhost"),
    pytest.param("http://LOCALHOST/hook", id="NTF-13-localhost-upper"),
    pytest.param("http://127.0.0.1:8080/hook", id="NTF-13-loopback-ipv4"),
    pytest.param("http://127.9.9.9/hook", id="NTF-13-loopback-range"),
    pytest.param("http://127.255.255.255/hook", id="NTF-13-loopback-range-end"),
    pytest.param("http://[::1]:8080/hook", id="NTF-13-loopback-ipv6"),
    pytest.param("https://hooks.example.com/hook", id="NTF-13-https-host-name"),
    pytest.param("https://10.0.0.5/hook", id="NTF-13-https-private-ip"),
    pytest.param("https://0.0.0.0/hook", id="NTF-13-https-unspecified"),
]


@pytest.mark.parametrize("url", _REFUSED_URLS)
def test_credential_header_over_remote_http_is_refused(url: str) -> None:
    secret_url = f"{url}?token={LEAK}"
    with pytest.raises(ValueError) as caught:
        WebhookNotifier(_config(secret_url, headers=_BEARER), _MustNotRead())

    message = str(caught.value)
    assert "notification.webhook.url" in message
    assert "https" in message
    for text in _texts(caught.value):
        assert LEAK not in text


@pytest.mark.parametrize("url", _ACCEPTED_URLS)
def test_credential_header_is_accepted_over_https_or_loopback(url: str) -> None:
    notifier = WebhookNotifier(_config(url, headers=_BEARER), _MustNotRead())
    assert notifier.url == url


@pytest.mark.parametrize(
    "headers",
    [
        pytest.param({}, id="NTF-13-remote-http-no-headers"),
        pytest.param({"X-Team": "ops"}, id="NTF-13-remote-http-plain-headers"),
    ],
)
def test_plain_headers_over_remote_http_are_accepted(headers: dict[str, object]) -> None:
    notifier = WebhookNotifier(_config("http://hooks.example.com/hook", headers=headers))
    assert notifier.url == "http://hooks.example.com/hook"


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-13-https-rule-before-missing-provider"])
def test_https_rule_is_reported_before_the_missing_credentials_argument(
    _ntf_id: int,
) -> None:
    config = _config("http://hooks.example.com/hook", headers=_BEARER)
    with pytest.raises(ValueError) as caught:
        WebhookNotifier(config)
    assert "notification.webhook.url" in str(caught.value)
    assert "credentials argument" not in str(caught.value)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-13-missing-provider-after-https-rule"])
def test_missing_credentials_argument_is_still_reported_for_an_allowed_url(
    _ntf_id: int,
) -> None:
    with pytest.raises(ValueError, match="credentials argument"):
        WebhookNotifier(_config("https://hooks.example.com/hook", headers=_BEARER))


@pytest.mark.parametrize(
    ("webhook", "expected", "must_mention"),
    [
        pytest.param(
            {"timeout": "soon"}, TypeError, "notification.webhook.timeout",
            id="NTF-13-order-timeout",
        ),
        pytest.param(
            {"include_report": "yes"}, TypeError, "notification.webhook.include_report",
            id="NTF-13-order-include-report",
        ),
        pytest.param(
            {"headers": {"X-Bad": 5, "Authorization": _reference()}},
            TypeError,
            "notification.webhook.headers",
            id="NTF-13-order-headers",
        ),
    ],
)
def test_other_configuration_errors_come_before_the_https_rule(
    webhook: dict[str, object], expected: type[Exception], must_mention: str,
) -> None:
    section: dict[str, object] = {
        "url": "http://hooks.example.com/hook",
        "headers": _BEARER,
    }
    section.update(webhook)
    with pytest.raises(expected) as caught:
        WebhookNotifier({"notification": {"webhook": section}}, _MustNotRead())
    assert must_mention in str(caught.value)
    assert "https" not in str(caught.value)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        pytest.param("http://example.com/hook", True, id="NTF-13-fn-host-name"),
        pytest.param("HTTP://example.com/hook", True, id="NTF-13-fn-scheme-upper"),
        pytest.param("http://10.0.0.5", True, id="NTF-13-fn-private"),
        pytest.param("http://128.0.0.1", True, id="NTF-13-fn-outside-range"),
        pytest.param("http://0.0.0.0", True, id="NTF-13-fn-unspecified"),
        pytest.param("http://[::2]", True, id="NTF-13-fn-not-ipv6-loopback"),
        pytest.param("http://[::ffff:127.0.0.1]", True, id="NTF-13-fn-ipv4-mapped"),
        pytest.param("http://[::ffff:7f00:1]", True, id="NTF-13-fn-ipv4-mapped-hex"),
        pytest.param("http://2130706433", True, id="NTF-13-fn-decimal-loopback"),
        pytest.param("http://localhost", False, id="NTF-13-fn-localhost"),
        pytest.param("http://LocalHost:80/x", False, id="NTF-13-fn-localhost-mixed"),
        pytest.param("http://127.0.0.1", False, id="NTF-13-fn-loopback"),
        pytest.param("http://127.9.9.9:81", False, id="NTF-13-fn-loopback-range"),
        pytest.param("http://[::1]", False, id="NTF-13-fn-ipv6-loopback"),
        pytest.param("https://example.com", False, id="NTF-13-fn-https"),
        pytest.param("ftp://example.com", False, id="NTF-13-fn-other-scheme"),
        pytest.param("http://[::1", False, id="NTF-13-fn-unparsable"),
        pytest.param("", False, id="NTF-13-fn-empty"),
        pytest.param("http://", False, id="NTF-13-fn-no-host"),
        pytest.param("not a url", False, id="NTF-13-fn-no-scheme"),
    ],
)
def test_is_cleartext_remote_url(url: str, expected: bool) -> None:
    assert transport.is_cleartext_remote_url(url) is expected


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-13-fn-no-dns-lookup"])
def test_is_cleartext_remote_url_never_resolves_a_name(
    _ntf_id: int, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("no DNS lookup is allowed")

    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    monkeypatch.setattr(socket, "gethostbyname", refuse)
    assert transport.is_cleartext_remote_url("http://hooks.example.com/hook") is True
    assert transport.is_cleartext_remote_url("http://localhost/hook") is False


# ---------------------------------------------------------------------------
# NTF-14: a credential header to a loopback http URL never goes through a proxy
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "host", [pytest.param(name, id=f"NTF-14-{name}") for name in ("127.0.0.1", "localhost")],
)
def test_credential_header_to_loopback_ignores_the_proxy(
    host: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    with HttpRecorder() as proxy, HttpRecorder() as target:
        monkeypatch.setenv("http_proxy", proxy.url(""))
        config = _config(target.url("/hook", host=host), headers=_BEARER)
        WebhookNotifier(config, provider).send(_report())
    (request,) = target.requests

    assert request.header_values("Authorization") == [f"Bearer {TOKEN}"]
    assert proxy.connections == 0
    assert proxy.request_lines == []
    assert proxy.requests == []


@pytest.mark.parametrize(
    "host",
    [pytest.param(name, id=f"NTF-14-proxy-kept-{name}") for name in ("127.0.0.1", "localhost")],
)
@pytest.mark.parametrize(
    "headers",
    [
        pytest.param({}, id="NTF-14-no-headers"),
        pytest.param({"X-Team": "ops"}, id="NTF-14-plain-headers"),
    ],
)
def test_without_a_credential_reference_the_proxy_is_still_used(
    host: str, headers: dict[str, object], monkeypatch: pytest.MonkeyPatch,
) -> None:
    with HttpRecorder() as proxy, HttpRecorder() as target:
        monkeypatch.setenv("http_proxy", proxy.url(""))
        url = target.url("/hook", host=host)
        WebhookNotifier(_config(url, headers=headers)).send(_report())
    (request,) = proxy.requests

    assert request.method == "POST"
    assert request.path == url
    assert target.connections == 0
    assert target.requests == []


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-14-https-keeps-its-proxy"])
def test_credential_header_over_https_still_uses_the_configured_proxy(
    _ntf_id: int, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Only a cleartext loopback URL bypasses the proxy; an https URL keeps the route the
    # operator configured, and it is the verified TLS session that protects the credential.
    _trust_test_ca(monkeypatch)
    provider = _Provider({CREDENTIAL: TOKEN})
    with HttpRecorder() as proxy, HttpRecorder(tls=True) as target:
        monkeypatch.setenv("https_proxy", proxy.url(""))
        config = _config(target.url("/hook"), headers=_BEARER)
        with pytest.raises(OSError):
            WebhookNotifier(config, provider).send(_report())

    assert proxy.connections == 1
    assert [line.split()[0] for line in proxy.request_lines] == ["CONNECT"]
    assert target.connections == 0
    assert target.requests == []


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-14-proxy-is-per-send"])
def test_the_proxy_choice_is_made_on_each_send(
    _ntf_id: int, monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    with HttpRecorder() as proxy, HttpRecorder() as target:
        config = _config(target.url("/hook"), headers=_BEARER)
        notifier = WebhookNotifier(config, provider)
        notifier.send(_report())
        monkeypatch.setenv("http_proxy", proxy.url(""))
        notifier.send(_report())

    assert len(target.requests) == 2
    assert proxy.requests == []


# ---------------------------------------------------------------------------
# NTF-30: an https server must verify before anything is sent
# ---------------------------------------------------------------------------


def _trust_test_ca(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SSL_CERT_FILE", str(TLS_CA_FILE))
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)


def _trust_nothing_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)


_TLS_HEADERS = [
    pytest.param({}, id="plain"),
    pytest.param(_BEARER, id="credential"),
]
_TLS_DELIVERY = [
    pytest.param({}, id="NTF-30-trusted-plain"),
    pytest.param(_BEARER, id="NTF-30-trusted-credential"),
]

_TLS_REFUSALS = [
    pytest.param(False, "127.0.0.1", id="NTF-30-untrusted-ca"),
    pytest.param(True, "localhost", id="NTF-30-wrong-host-name"),
]


@pytest.mark.parametrize("headers", _TLS_HEADERS)
@pytest.mark.parametrize(("trusted", "host"), _TLS_REFUSALS)
def test_unverified_https_server_gets_nothing(
    trusted: bool, host: str, headers: dict[str, object], monkeypatch: pytest.MonkeyPatch,
) -> None:
    if trusted:
        _trust_test_ca(monkeypatch)
    else:
        _trust_nothing_extra(monkeypatch)
    provider = _Provider({CREDENTIAL: TOKEN})

    with HttpRecorder(tls=True) as server:
        notifier = WebhookNotifier(_config(server.url("/hook", host=host), headers=headers), provider)
        with pytest.raises(urllib.error.URLError) as caught:
            notifier.send(_report())

    assert isinstance(caught.value.reason, ssl.SSLCertVerificationError)
    assert server.requests == []
    assert server.request_lines == []
    for text in _texts(caught.value):
        assert TOKEN not in text


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize("headers", _TLS_HEADERS)
@pytest.mark.parametrize(("trusted", "host"), _TLS_REFUSALS)
def test_dispatch_makes_one_attempt_for_an_unverified_server(
    trusted: bool,
    host: str,
    headers: dict[str, object],
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if trusted:
        _trust_test_ca(monkeypatch)
    else:
        _trust_nothing_extra(monkeypatch)
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    provider = _Provider({CREDENTIAL: TOKEN})
    failures: list[str] = []
    stream, logger = _log_output(fmt, request)

    with HttpRecorder(tls=True) as server:
        notifier = WebhookNotifier(_config(server.url("/hook", host=host), headers=headers), provider)
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)

    assert server.requests == []
    assert server.request_lines == []
    assert server.connections == 1
    sleep.assert_not_called()
    assert failures == ["WebhookNotifier"]
    output = stream.getvalue()
    assert TOKEN not in output
    if fmt == "json":
        records = [json.loads(line) for line in output.splitlines()]
        assert [record["event"] for record in records] == ["rpacore.notifier.error"]
        assert records[0]["attributes"]["attempt"] == 1
    else:
        assert output.count("notifier_error") == 1
        assert "notifier_retry" not in output


@pytest.mark.parametrize("headers", _TLS_DELIVERY)
def test_verified_https_server_receives_the_request(
    headers: dict[str, object], monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = _Provider({CREDENTIAL: TOKEN})
    with HttpRecorder(tls=True) as server:
        config = _config(server.url("/hook"), headers=headers)
        notifier = WebhookNotifier(config, provider)
        # From Python 3.12 urllib fixes TLS trust when it builds the opener, so the
        # variable set after construction but before send must be enough.
        _trust_test_ca(monkeypatch)
        notifier.send(_report())
    (request,) = server.requests

    assert request.method == "POST"
    assert request.path == "/hook"
    expected = [f"Bearer {TOKEN}"] if headers else []
    assert request.header_values("Authorization") == expected
    assert json.loads(request.body)["reference"] == "ref-transport"
    assert server.connections == 1


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-30-trusted-delivery-through-dispatch"])
def test_dispatch_delivers_to_a_verified_https_server(
    _ntf_id: int, request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    provider = _Provider({CREDENTIAL: TOKEN})
    failures: list[str] = []
    stream, logger = _log_output("text", request)
    with HttpRecorder(tls=True, default=CannedResponse(status=200)) as server:
        notifier = WebhookNotifier(_config(server.url("/hook"), headers=_BEARER), provider)
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)

    assert len(server.requests) == 1
    assert failures == []
    assert stream.getvalue() == ""


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-30-fixture-passes-strict-x509"])
def test_fixture_certificates_pass_strict_x509_checks(_ntf_id: int) -> None:
    def handshake(server_hostname: str) -> None:
        context = ssl.create_default_context(cafile=str(TLS_CA_FILE))
        context.verify_flags |= ssl.VERIFY_X509_STRICT
        with HttpRecorder(tls=True) as server:
            with socket.create_connection(("127.0.0.1", server.port), timeout=5) as raw:
                with context.wrap_socket(raw, server_hostname=server_hostname):
                    pass

    handshake("127.0.0.1")
    with pytest.raises(ssl.SSLCertVerificationError):
        handshake("localhost")
