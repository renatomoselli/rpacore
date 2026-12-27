"""A webhook URL can come from the credential store and stays out of errors and logs."""

from __future__ import annotations

import json
import logging
import socket
import urllib.error
from http.client import BadStatusLine
from typing import Any

import pytest

from rpacore import load_config
from rpacore.credentials import CredentialNotFoundError, EnvCredentialProvider
from rpacore.notify import WebhookNotifier, dispatch
from tests.notify_helpers import (
    CREDENTIAL,
    SIGNING,
    TOKEN,
    FakeProvider,
    MustNotReadProvider,
    clear_proxy_environment,
    credential_reference,
    exception_texts,
    log_output,
    prefer_ipv4_localhost,
    sample_report,
    signing_secret_text,
    trust_test_ca,
    webhook_config,
)
from tests.notify_servers import CannedResponse, HttpRecorder
from tests.test_notify_summary import _summary

SETTING = "notification.webhook.url"
SECRET = "XoXsecretPath91"
PATH = f"/services/T0/{SECRET}"
REDACTED = "<redacted>"


@pytest.fixture(autouse=True)
def _no_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    clear_proxy_environment(monkeypatch)


@pytest.fixture
def _no_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("a connection was opened")

    monkeypatch.setattr(socket, "create_connection", refuse)


def _referencing(provider: Any, **webhook: object) -> WebhookNotifier:
    return WebhookNotifier(
        webhook_config(credential_reference(), **webhook),  # type: ignore[arg-type]
        provider,
    )


def test_reference_reads_the_url_on_every_attempt_and_posts_the_same_body() -> None:
    with HttpRecorder() as server:
        provider = FakeProvider({CREDENTIAL: server.url("/first")})
        referenced = _referencing(provider)
        plain = WebhookNotifier(webhook_config(server.url("/plain")))
        report = sample_report()
        referenced.send(report)
        plain.send(report)
        provider.values[CREDENTIAL] = server.url("/second")
        referenced.send_summary(_summary())
        plain.send_summary(_summary())

    first, plain_item, second, plain_summary = server.requests
    assert [first.path, second.path] == ["/first", "/second"]
    assert first.body == plain_item.body
    assert second.body == plain_summary.body
    assert provider.reads == [CREDENTIAL, CREDENTIAL]
    assert referenced.url == ""
    assert plain.url == server.url("/plain")


def test_retried_attempt_reads_the_url_again(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("rpacore.notify.time.sleep", lambda seconds: None)
    with HttpRecorder(default=CannedResponse(status=503)) as server:
        provider = FakeProvider({CREDENTIAL: server.url(PATH)})
        dispatch([_referencing(provider)], sample_report())

    assert provider.reads == [CREDENTIAL] * 3
    assert len(server.requests) == 3


def test_construction_and_config_loading_read_no_credential(tmp_path, monkeypatch) -> None:
    provider = MustNotReadProvider()
    _referencing(provider)
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        f'[notification.webhook]\nurl = {{ credential = "{CREDENTIAL}" }}\n',
        encoding="utf-8",
    )
    # An override makes load_config validate the whole section.
    config = load_config(
        config_file, environ={"RPACORE__NOTIFICATION__WEBHOOK__TIMEOUT": "5"}
    )

    assert config["notification"]["webhook"]["url"] == {"credential": CREDENTIAL}
    assert provider.reads == []


def test_environment_plain_url_replaces_the_reference(tmp_path) -> None:
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        f'[notification.webhook]\nurl = {{ credential = "{CREDENTIAL}" }}\n',
        encoding="utf-8",
    )

    config = load_config(
        config_file,
        environ={"RPACORE__NOTIFICATION__WEBHOOK__URL": "https://hooks.example.com/x"},
    )

    assert config["notification"]["webhook"]["url"] == "https://hooks.example.com/x"


@pytest.mark.parametrize(
    ("url", "error_type", "message"),
    [
        ({}, ValueError, f"{SETTING} needs a 'credential' key"),
        ({"host": SECRET}, ValueError, f"{SETTING} needs a 'credential' key"),
        (
            {"credential": "name", SECRET: "x"},
            ValueError,
            f"{SETTING} allows only the key 'credential'",
        ),
        ({"credential": ""}, ValueError, f"{SETTING}.credential must not be empty"),
        ({"credential": 5}, TypeError, f"{SETTING}.credential must be a string"),
        (
            [SECRET],
            TypeError,
            f"{SETTING} must be a string or a table with a 'credential' key",
        ),
        (
            5,
            TypeError,
            f"{SETTING} must be a string or a table with a 'credential' key",
        ),
    ],
)
def test_malformed_reference_is_refused_without_configured_values(
    url, error_type, message
) -> None:
    with pytest.raises(error_type) as raised:
        WebhookNotifier({"notification": {"webhook": {"url": url}}}, FakeProvider())

    assert str(raised.value) == message


def test_reference_without_a_provider_names_the_argument() -> None:
    with pytest.raises(ValueError, match="needs the credentials argument"):
        WebhookNotifier(webhook_config(credential_reference()))  # type: ignore[arg-type]


BAD_VALUES = {
    "not-a-string": 91919191,
    "empty": "",
    "trailing-newline": f"https://hooks.example.com{PATH}\n",
    "inner-space": f"https://hooks.example.com{PATH} x",
    "control": f"https://hooks.example.com{PATH}\x01",
    "non-ascii": f"https://hooks.example.com{PATH}\u00e9",
    "no-scheme": f"hooks.example.com{PATH}",
    "other-scheme": f"ftp://hooks.example.com{PATH}",
    "no-host": f"https://:443{PATH}",
    "invalid-port": f"https://hooks.example.com:{SECRET}/x",
    "port-out-of-range": f"https://hooks.example.com:99999{PATH}",
    "user-info": f"https://{SECRET}@hooks.example.com/x",
    "malformed-bracketed-host": f"https://[{SECRET}]/x",
    "percent-encoded-host": f"https://{SECRET}%20x/x",
    "cleartext-remote": f"http://hooks.example.com{PATH}",
}


@pytest.mark.parametrize("value", BAD_VALUES.values(), ids=BAD_VALUES.keys())
def test_bad_credential_fails_before_a_connection_and_shows_no_value(
    value, _no_connection
) -> None:
    notifier = _referencing(FakeProvider({CREDENTIAL: value}))

    with pytest.raises((TypeError, ValueError)) as raised:
        notifier.send(sample_report())

    assert f"credential '{CREDENTIAL}'" in str(raised.value)
    assert raised.value.__context__ is None and raised.value.__cause__ is None
    for text in exception_texts(raised.value):
        assert SECRET not in text
        assert "91919191" not in text
        assert "hooks.example.com" not in text


def test_missing_credential_makes_one_attempt_and_names_it(_no_connection) -> None:
    provider = FakeProvider()
    with pytest.raises(CredentialNotFoundError, match=CREDENTIAL):
        _referencing(provider).send(sample_report())

    provider.reads.clear()
    dispatch([_referencing(provider)], sample_report())

    assert provider.reads == [CREDENTIAL]


def test_bad_credential_makes_one_dispatch_attempt(_no_connection) -> None:
    provider = FakeProvider({CREDENTIAL: f"ftp://hooks.example.com{PATH}"})

    dispatch([_referencing(provider)], sample_report())

    assert provider.reads == [CREDENTIAL]


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost"])
def test_loopback_http_reference_ignores_proxy_settings(monkeypatch, host) -> None:
    prefer_ipv4_localhost(monkeypatch)
    with HttpRecorder() as proxy, HttpRecorder() as server:
        monkeypatch.setenv("http_proxy", proxy.url("").rstrip("/"))
        url = server.url(PATH, host=host)
        _referencing(FakeProvider({CREDENTIAL: url})).send(sample_report())

    assert [request.path for request in server.requests] == [PATH]
    assert proxy.connections == 0


def test_https_reference_is_sent(monkeypatch) -> None:
    trust_test_ca(monkeypatch)
    with HttpRecorder(tls=True) as server:
        url = server.url(PATH)
        _referencing(FakeProvider({CREDENTIAL: url})).send(sample_report())

    assert [request.path for request in server.requests] == [PATH]


@pytest.mark.parametrize("with_header", [False, True], ids=["url", "url-and-header"])
def test_https_reference_still_goes_through_the_proxy(monkeypatch, with_header) -> None:
    provider = FakeProvider({"token": TOKEN})
    with HttpRecorder() as proxy, HttpRecorder(tls=True) as server:
        monkeypatch.setenv("https_proxy", proxy.url(""))
        provider.values[CREDENTIAL] = server.url(PATH)
        headers = {"Authorization": credential_reference("token")} if with_header else {}
        with pytest.raises(OSError):
            _referencing(provider, headers=headers).send(sample_report())

    assert proxy.connections == 1
    assert server.connections == 0


@pytest.mark.parametrize(
    ("url", "address"),
    [
        ("https://[2001:db8::1]/x", ("2001:db8::1", 443)),
        ("https://[2001:db8::1]:8443/x", ("2001:db8::1", 8443)),
        ("http://[::1]:8000/x", ("::1", 8000)),
    ],
    ids=["no-port", "port", "loopback"],
)
def test_ipv6_host_still_reaches_the_connection(monkeypatch, url, address) -> None:
    asked: list[tuple[str, int]] = []

    def connect(target: tuple[str, int], *args: Any, **kwargs: Any) -> None:
        asked.append(target)
        raise ConnectionRefusedError("refused")

    monkeypatch.setattr(socket, "create_connection", connect)
    for notifier in (
        WebhookNotifier(webhook_config(url)),
        _referencing(FakeProvider({CREDENTIAL: url})),
    ):
        with pytest.raises(urllib.error.URLError):
            notifier.send(sample_report())

    assert asked == [address, address]


def test_url_with_a_fragment_repeated_without_it_is_redacted() -> None:
    with HttpRecorder() as server:
        sent = server.url(PATH)
        server.respond(PATH, _echoing("reason", sent))
        notifier = WebhookNotifier(webhook_config(f"{sent}#tag"))
        with pytest.raises(urllib.error.HTTPError) as raised:
            notifier.send(sample_report())

    assert raised.value.reason == f"no {REDACTED} here"


def _echoing(kind: str, echo: str) -> CannedResponse:
    if kind == "reason":
        return CannedResponse(status=403, reason=f"no {echo} here", body=b"detail")
    return CannedResponse(raw=f"BROKEN {echo}\r\n\r\n".encode("ascii"))


@pytest.mark.parametrize("referenced", [False, True], ids=["plain", "reference"])
@pytest.mark.parametrize("kind", ["reason", "status-line"])
@pytest.mark.parametrize("echo", ["url", "target", "path"])
def test_receiver_repeating_the_url_is_redacted(
    referenced, kind, echo, request
) -> None:
    stream, logger = log_output("json", request)
    with HttpRecorder() as server:
        url = server.url(f"{PATH}?key=k{SECRET}")
        echoed = {"url": url, "target": f"{PATH}?key=k{SECRET}", "path": PATH}[echo]
        server.respond(PATH, _echoing(kind, echoed))
        notifier = (
            _referencing(FakeProvider({CREDENTIAL: url}))
            if referenced
            else WebhookNotifier(webhook_config(url))
        )
        with pytest.raises((urllib.error.HTTPError, BadStatusLine)) as raised:
            notifier.send(sample_report())
        dispatch([notifier], sample_report(), logger=logger)

    for text in [*exception_texts(raised.value), stream.getvalue()]:
        assert SECRET not in text
        assert REDACTED in text


def test_http_error_holds_no_url_and_keeps_its_status_and_body() -> None:
    answer = CannedResponse(status=503, reason="later", body=b"detail")
    with HttpRecorder(default=answer) as server:
        notifier = WebhookNotifier(webhook_config(server.url(PATH)))
        with pytest.raises(urllib.error.HTTPError) as raised:
            notifier.send(sample_report())

    error = raised.value
    wrapped = error.fp
    for value in (
        error.url,
        error.filename,
        error.geturl(),
        wrapped.url,
        wrapped.msg,
        wrapped.reason,
    ):
        assert SECRET not in str(value)
    assert error.url == REDACTED
    assert (error.code, error.reason, error.read()) == (503, "later", b"detail")


def test_path_of_a_slash_alone_is_not_replaced() -> None:
    answer = CannedResponse(status=403, reason="a/b refused")
    with HttpRecorder(default=answer) as server:
        notifier = WebhookNotifier(webhook_config(server.url("/")))
        with pytest.raises(urllib.error.HTTPError) as raised:
            notifier.send(sample_report())

    assert raised.value.reason == "a/b refused"


def test_header_and_signing_secrets_stay_redacted_with_a_referenced_url() -> None:
    signing = signing_secret_text()
    answer = CannedResponse(status=403, reason=f"{TOKEN} {signing} {PATH}")
    with HttpRecorder(default=answer) as server:
        provider = FakeProvider(
            {CREDENTIAL: server.url(PATH), "token": TOKEN, SIGNING: signing}
        )
        notifier = _referencing(
            provider,
            headers={"Authorization": credential_reference("token")},
            hmac_secret=credential_reference(SIGNING),
        )
        with pytest.raises(urllib.error.HTTPError) as raised:
            notifier.send(sample_report())

    assert raised.value.reason == f"{REDACTED} {REDACTED} {REDACTED}"


@pytest.mark.parametrize("surrounding", [("", " "), ("", "\n"), (" ", "")])
def test_plain_url_with_surrounding_whitespace_is_still_sent(surrounding) -> None:
    before, after = surrounding
    with HttpRecorder() as server:
        url = f"{before}{server.url(PATH)}{after}"
        notifier = WebhookNotifier(webhook_config(url))
        notifier.send(sample_report())

    assert [request.path for request in server.requests] == [PATH]
    assert notifier.url == url


def test_plain_non_ascii_host_still_reaches_name_resolution(monkeypatch) -> None:
    asked: list[str] = []

    def resolve(host: str, *args: Any, **kwargs: Any) -> None:
        asked.append(host)
        raise socket.gaierror(socket.EAI_NONAME, "unknown")

    monkeypatch.setattr(socket, "getaddrinfo", resolve)
    notifier = WebhookNotifier(webhook_config("https://h\u00f6\u00f6ks.invalid/x"))

    with pytest.raises(urllib.error.URLError):
        notifier.send(sample_report())

    assert asked == ["h\u00f6\u00f6ks.invalid"]


@pytest.mark.parametrize(
    "url",
    [
        f"https://hooks.example.com{PATH} x",
        f"https://hooks.example.com{PATH}\x01",
        f"https://hooks.example.com{PATH}\u00e9",
        f"https://hooks.exa mple.com{PATH}",
        f"https://hooks.example.com:{SECRET}/x",
        f"ht\ntps://hooks.example.com{PATH}",
    ],
    ids=["space", "control", "non-ascii-path", "host-space", "port", "scheme-newline"],
)
def test_plain_url_http_client_refuses_is_named_and_not_printed(
    url, _no_connection
) -> None:
    notifier = WebhookNotifier(webhook_config(url))

    with pytest.raises(ValueError) as raised:
        notifier.send(sample_report())

    assert SETTING in str(raised.value)
    for text in exception_texts(raised.value):
        assert SECRET not in text


@pytest.mark.parametrize(
    "url",
    [f"ftp://hooks.example.com{PATH}", f"https://[{SECRET}]{PATH}", f"https://[{SECRET}"],
    ids=["ftp", "bracketed-host", "unclosed-bracket"],
)
def test_plain_url_refused_at_construction_is_not_printed(url) -> None:
    with pytest.raises(ValueError) as raised:
        WebhookNotifier(webhook_config(url))

    assert str(raised.value).startswith(f"{SETTING} expected ")
    for text in exception_texts(raised.value):
        assert SECRET not in text


def test_doctor_reports_nothing_for_a_valid_reference(tmp_path) -> None:
    from rpacore._doctor_config import discover_config

    config_file = tmp_path / "config.toml"
    config_file.write_text(
        f'[notification.webhook]\nurl = {{ credential = "{CREDENTIAL}" }}\n',
        encoding="utf-8",
    )

    _config, checks = discover_config(config_path=str(config_file), manifest=None)

    assert [(check.status, check.details) for check in checks] == [("pass", {})]


def test_doctor_reports_a_malformed_reference_without_its_values(tmp_path) -> None:
    from rpacore._doctor_config import discover_config

    config_file = tmp_path / "config.toml"
    config_file.write_text(
        f'[notification.webhook]\nurl = {{ credential = "x", extra = "{SECRET}" }}\n',
        encoding="utf-8",
    )

    _config, checks = discover_config(config_path=str(config_file), manifest=None)

    assert checks[0].details == {
        "advisories": [
            {"code": "notification_section_invalid", "setting": "notification.webhook"}
        ]
    }
    assert SECRET not in f"{checks[0].summary} {checks[0].details}"
