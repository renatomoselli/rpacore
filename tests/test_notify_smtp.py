"""SMTP session proofs for P10-175: username, implicit TLS and verified sessions.

Covers NTF-01, NTF-02, NTF-03 and NTF-08 on real local sockets. Each case carries
its requirement ID, with the hyphen, in the pytest parameter id. The server is
``SmtpRecorder`` from ``tests.notify_servers``; shared helpers come from the
webhook test modules so they are not copied.
"""

from __future__ import annotations

import base64
import json
import smtplib
import ssl
from email import message_from_bytes
from typing import Any
from unittest.mock import MagicMock

import pytest

from rpacore.notify import EmailNotifier, dispatch
from tests.notify_servers import SmtpRecorder, SmtpSession
from tests.test_notify_headers import _log_output, _trust_nothing_extra, _trust_test_ca
from tests.test_notify_transports import _Provider, _report

FROM_ADDR = "robot@example.test"
TO_ADDR = "ops@example.test"
PASSWORD = "smtp-pw-5b1c9e07"
CLIENT_TIMEOUT_SECONDS = 5

_V041_SESSION = ["EHLO", "STARTTLS", "EHLO", "AUTH", "MAIL", "RCPT", "DATA", "QUIT"]
_IMPLICIT_TLS_SESSION = ["EHLO", "AUTH", "MAIL", "RCPT", "DATA", "QUIT"]


def _config(port: int | None = None, host: str = "127.0.0.1", **email: object) -> dict[str, object]:
    section: dict[str, object] = {
        "host": host,
        "from_addr": FROM_ADDR,
        "to_addrs": [TO_ADDR],
        "timeout": CLIENT_TIMEOUT_SECONDS,
    }
    if port is not None:
        section["port"] = port
    section.update(email)
    return {"notification": {"email": section}}


def _provider() -> _Provider:
    return _Provider({"smtp_password": PASSWORD})


def _plain(identity: str) -> str:
    return f"\0{identity}\0{PASSWORD}"


def _arguments(session: SmtpSession, verb: str) -> list[str]:
    """The text after ``verb`` in each such command; smtplib writes the verb in lower case."""
    return [
        line.split(" ", 1)[1]
        for line in session.commands
        if line.split(" ", 1)[0].upper() == verb
    ]


def _only_session(server: SmtpRecorder) -> SmtpSession:
    (session,) = server.sessions
    return session


# ---------------------------------------------------------------------------
# NTF-01: no new key means the v0.4.1 session
# ---------------------------------------------------------------------------


def test_unchanged_configuration_sends_the_v041_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    provider = _provider()
    with SmtpRecorder(require_auth=True) as server:
        notifier = EmailNotifier(_config(server.port), provider)
        notifier.send(_report())
    session = _only_session(server)

    assert session.verbs == _V041_SESSION
    assert session.tls is True
    assert session.decoded_auth() == [_plain(FROM_ADDR)]
    assert _arguments(session, "MAIL") == [f"FROM:<{FROM_ADDR}>"]
    assert _arguments(session, "RCPT") == [f"TO:<{TO_ADDR}>"]
    assert server.connections == 1
    assert provider.reads == ["smtp_password"]
    assert message_from_bytes(session.message)["From"] == FROM_ADDR


@pytest.mark.parametrize(
    ("section", "expected_port"),
    [
        pytest.param({}, 587, id="NTF-01-default-port"),
        pytest.param({"port": 2525}, 2525, id="NTF-01-configured-port"),
    ],
)
def test_unchanged_configuration_keeps_the_port(
    section: dict[str, object], expected_port: int,
) -> None:
    assert EmailNotifier(_config(**section), _provider()).port == expected_port


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-01-new-attributes-default"])
def test_new_attributes_default_to_the_v041_session(_ntf_id: int) -> None:
    notifier = EmailNotifier(_config(), _provider())

    assert notifier.username == FROM_ADDR
    assert notifier.security == "starttls"
    assert notifier.auth is True


def test_configured_port_is_the_one_connected(monkeypatch: pytest.MonkeyPatch) -> None:
    _trust_test_ca(monkeypatch)
    with SmtpRecorder() as server:
        EmailNotifier(_config(server.port), _provider()).send(_report())

    assert server.connections == 1
    assert [session.verbs for session in server.sessions] == [_V041_SESSION]


# ---------------------------------------------------------------------------
# NTF-02: the login identity is the username; the sender stays from_addr
# ---------------------------------------------------------------------------


def _server_for(security: str, **options: Any) -> SmtpRecorder:
    if security == "ssl":
        return SmtpRecorder(implicit_tls=True, **options)
    return SmtpRecorder(**options)


@pytest.mark.parametrize(
    "security",
    [
        pytest.param("starttls", id="NTF-02-starttls"),
        pytest.param("ssl", id="NTF-02-ssl"),
    ],
)
@pytest.mark.parametrize(
    "mechanisms",
    [
        pytest.param(("PLAIN",), id="plain"),
        pytest.param(("LOGIN",), id="login"),
    ],
)
def test_username_is_the_login_identity_and_from_addr_stays_the_sender(
    security: str, mechanisms: tuple[str, ...], monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    provider = _provider()
    with _server_for(security, auth_mechanisms=mechanisms) as server:
        config = _config(server.port, username="apikey", security=security)
        EmailNotifier(config, provider).send(_report())
    session = _only_session(server)

    decoded = session.decoded_auth()
    if mechanisms == ("PLAIN",):
        assert decoded == [_plain("apikey")]
    else:
        assert decoded == ["apikey", PASSWORD]
    assert _arguments(session, "MAIL") == [f"FROM:<{FROM_ADDR}>"]
    assert _arguments(session, "RCPT") == [f"TO:<{TO_ADDR}>"]
    header = message_from_bytes(session.message)
    assert header["From"] == FROM_ADDR
    assert "apikey" not in session.message.decode("utf-8")
    assert provider.reads == ["smtp_password"]


def test_username_attribute_defaults_to_from_addr_and_keeps_a_configured_value() -> None:
    assert EmailNotifier(_config(), _provider()).username == FROM_ADDR
    assert EmailNotifier(_config(username="apikey"), _provider()).username == "apikey"


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-01-non-ascii-from-addr-still-constructs"])
def test_a_non_ascii_from_addr_without_username_is_not_blamed_on_username(_ntf_id: int) -> None:
    # v0.4.1 accepted this configuration and failed at login; construction must not newly fail.
    config = _config(from_addr="rôbot@example.test")
    assert EmailNotifier(config, _provider()).username == "rôbot@example.test"


@pytest.mark.parametrize(
    ("value", "error"),
    [
        pytest.param(5, TypeError, id="NTF-02-username-int"),
        pytest.param(None, TypeError, id="NTF-02-username-none"),
        pytest.param("", ValueError, id="NTF-02-username-empty"),
        pytest.param("usér", ValueError, id="NTF-02-username-non-ascii"),
    ],
)
def test_username_must_be_a_non_empty_ascii_string(value: object, error: type[Exception]) -> None:
    with pytest.raises(error, match=r"notification\.email\.username"):
        EmailNotifier(_config(username=value), _provider())


# ---------------------------------------------------------------------------
# NTF-03: implicit TLS from the first byte, no STARTTLS, port 465 by default
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("section", "identity"),
    [
        pytest.param({}, FROM_ADDR, id="NTF-03-login-without-username"),
        pytest.param({"username": "apikey"}, "apikey", id="NTF-03-login-with-username"),
    ],
)
def test_ssl_mode_speaks_tls_first_and_never_sends_starttls(
    section: dict[str, object], identity: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    provider = _provider()
    with SmtpRecorder(implicit_tls=True, require_auth=True) as server:
        config = _config(server.port, security="ssl", **section)
        EmailNotifier(config, provider).send(_report())
    session = _only_session(server)

    # A TLS record: handshake type 0x16, then the 0x03 major version.
    assert session.first_bytes[:2] == b"\x16\x03"
    assert session.tls is True
    assert session.verbs == _IMPLICIT_TLS_SESSION
    assert "STARTTLS" not in session.verbs
    assert session.decoded_auth() == [_plain(identity)]
    assert _arguments(session, "MAIL") == [f"FROM:<{FROM_ADDR}>"]
    assert message_from_bytes(session.message)["From"] == FROM_ADDR
    assert server.connections == 1
    assert provider.reads == ["smtp_password"]


@pytest.mark.parametrize(
    ("section", "expected_port"),
    [
        pytest.param({}, 465, id="NTF-03-default-port"),
        pytest.param({"port": 2465}, 2465, id="NTF-03-configured-port"),
    ],
)
def test_ssl_mode_defaults_to_port_465(section: dict[str, object], expected_port: int) -> None:
    notifier = EmailNotifier(_config(security="ssl", **section), _provider())

    assert notifier.security == "ssl"
    assert notifier.port == expected_port


@pytest.mark.parametrize(
    ("value", "error"),
    [
        pytest.param("tls", ValueError, id="NTF-03-security-unknown"),
        pytest.param("SSL", ValueError, id="NTF-03-security-case"),
        pytest.param(1, TypeError, id="NTF-03-security-int"),
    ],
)
def test_security_other_than_a_known_mode_is_refused(value: object, error: type[Exception]) -> None:
    with pytest.raises(error, match=r"notification\.email\.security"):
        EmailNotifier(_config(security=value), _provider())


# ---------------------------------------------------------------------------
# NTF-08: a session that cannot be verified sends nothing and is not retried
# ---------------------------------------------------------------------------

_REFUSALS = [
    pytest.param("starttls", False, "127.0.0.1", ssl.SSLCertVerificationError, id="NTF-08-starttls-untrusted-ca"),
    pytest.param("starttls", True, "localhost", ssl.SSLCertVerificationError, id="NTF-08-starttls-wrong-host-name"),
    pytest.param("ssl", False, "127.0.0.1", ssl.SSLCertVerificationError, id="NTF-08-ssl-untrusted-ca"),
    pytest.param("ssl", True, "localhost", ssl.SSLCertVerificationError, id="NTF-08-ssl-wrong-host-name"),
    pytest.param("no-starttls", True, "127.0.0.1", smtplib.SMTPNotSupportedError, id="NTF-08-no-starttls"),
]


def _refusing_server(case: str) -> tuple[SmtpRecorder, str]:
    """The server and the notifier's ``security`` for one refusal case."""
    if case == "ssl":
        return SmtpRecorder(implicit_tls=True), "ssl"
    if case == "no-starttls":
        return SmtpRecorder(offer_starttls=False), "starttls"
    return SmtpRecorder(), "starttls"


def _trust(monkeypatch: pytest.MonkeyPatch, trusted: bool) -> None:
    if trusted:
        _trust_test_ca(monkeypatch)
    else:
        _trust_nothing_extra(monkeypatch)


def _assert_nothing_sensitive_was_sent(server: SmtpRecorder) -> None:
    assert server.connections == 1
    for session in server.sessions:
        assert set(session.verbs).isdisjoint({"AUTH", "MAIL", "RCPT", "DATA"})
        assert session.message == b""
        assert session.decoded_auth() == []


@pytest.mark.parametrize(("case", "trusted", "host", "error"), _REFUSALS)
def test_unverified_session_raises_before_auth_or_mail(
    case: str, trusted: bool, host: str, error: type[Exception], monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust(monkeypatch, trusted)
    server, security = _refusing_server(case)
    with server:
        notifier = EmailNotifier(_config(server.port, host=host, security=security), _provider())
        with pytest.raises(error):
            notifier.send(_report())

    _assert_nothing_sensitive_was_sent(server)
    verbs = server.sessions[0].verbs
    if case == "ssl":
        assert verbs == []
    elif case == "starttls":
        assert "STARTTLS" in verbs
    else:
        assert "STARTTLS" not in verbs


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize(("case", "trusted", "host", "error"), _REFUSALS)
def test_dispatch_makes_one_attempt_for_an_unverified_session(
    case: str,
    trusted: bool,
    host: str,
    error: type[Exception],
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust(monkeypatch, trusted)
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    failures: list[str] = []
    stream, logger = _log_output(fmt, request)
    server, security = _refusing_server(case)
    with server:
        notifier = EmailNotifier(_config(server.port, host=host, security=security), _provider())
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)

    _assert_nothing_sensitive_was_sent(server)
    sleep.assert_not_called()
    assert failures == ["EmailNotifier"]
    output = stream.getvalue()
    assert PASSWORD not in output
    assert base64.b64encode(_plain(FROM_ADDR).encode()).decode() not in output
    if fmt == "json":
        records = [json.loads(line) for line in output.splitlines()]
        assert [record["event"] for record in records] == ["rpacore.notifier.error"]
        assert records[0]["attributes"]["attempt"] == 1
    else:
        assert output.count("notifier_error") == 1
        assert "notifier_retry" not in output


@pytest.mark.parametrize(
    "security",
    [
        pytest.param("starttls", id="NTF-08-trusted-starttls-delivers"),
        pytest.param("ssl", id="NTF-08-trusted-ssl-delivers"),
    ],
)
def test_dispatch_delivers_when_the_session_verifies(
    security: str, request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    failures: list[str] = []
    stream, logger = _log_output("text", request)
    with _server_for(security) as server:
        notifier = EmailNotifier(_config(server.port, security=security), _provider())
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)

    assert server.connections == 1
    assert "MAIL" in _only_session(server).verbs
    assert failures == []
    assert stream.getvalue() == ""
