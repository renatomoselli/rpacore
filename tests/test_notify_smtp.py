"""SMTP session proofs for P10-175: username, TLS modes, relays and combination rules.

Covers NTF-01 to NTF-08 on real local sockets. Each case carries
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


# ---------------------------------------------------------------------------
# NTF-04: auth = false sends no AUTH and never reads a credential
# ---------------------------------------------------------------------------


class _ForbiddenProvider:
    """A provider that fails the test, and records the attempt, on any read."""

    def __init__(self) -> None:
        self.reads: list[str] = []

    def get(self, name: str) -> str:
        self.reads.append(name)
        raise AssertionError(f"credential {name!r} must not be read when auth is false")


_NO_LOGIN_SESSION = ["EHLO", "MAIL", "RCPT", "DATA", "QUIT"]
_STARTTLS_NO_LOGIN_SESSION = ["EHLO", "STARTTLS", "EHLO", "MAIL", "RCPT", "DATA", "QUIT"]
_IMPLICIT_TLS_NO_LOGIN_SESSION = ["EHLO", "MAIL", "RCPT", "DATA", "QUIT"]


def _assert_delivered_without_login(session: SmtpSession) -> None:
    assert "AUTH" not in session.verbs
    assert session.auth_payloads == []
    assert session.decoded_auth() == []
    assert _arguments(session, "MAIL") == [f"FROM:<{FROM_ADDR}>"]
    assert _arguments(session, "RCPT") == [f"TO:<{TO_ADDR}>"]
    assert message_from_bytes(session.message)["From"] == FROM_ADDR
    assert session.message != b""


@pytest.mark.parametrize(
    ("security", "session_verbs", "tls"),
    [
        pytest.param("starttls", _STARTTLS_NO_LOGIN_SESSION, True, id="NTF-04-starttls"),
        pytest.param("ssl", _IMPLICIT_TLS_NO_LOGIN_SESSION, True, id="NTF-04-ssl"),
        pytest.param("none", _NO_LOGIN_SESSION, False, id="NTF-04-none"),
    ],
)
def test_auth_false_sends_no_auth_command_and_reads_no_credential(
    security: str, session_verbs: list[str], tls: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    provider = _ForbiddenProvider()
    # The server offers AUTH and requires nothing, so a client that logged in could.
    with _server_for(security, offer_auth=True) as server:
        config = _config(server.port, security=security, auth=False)
        notifier = EmailNotifier(config, provider)
        notifier.send(_report())
    session = _only_session(server)

    assert notifier.auth is False
    assert session.verbs == session_verbs
    assert session.tls is tls
    _assert_delivered_without_login(session)
    assert server.connections == 1
    assert provider.reads == []


@pytest.mark.parametrize(
    "security",
    [
        pytest.param("starttls", id="NTF-04-defaulted-username-starttls"),
        pytest.param("ssl", id="NTF-04-defaulted-username-ssl"),
        pytest.param("none", id="NTF-04-defaulted-username-none"),
    ],
)
def test_auth_false_with_a_defaulted_username_constructs(security: str) -> None:
    notifier = EmailNotifier(_config(security=security, auth=False), _ForbiddenProvider())

    assert notifier.auth is False
    assert notifier.username == FROM_ADDR


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-04-require-auth-server-refuses-mail"])
def test_auth_false_does_not_log_in_even_when_the_server_demands_it(
    _ntf_id: int, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The refusal is the server's answer; rpacore does not fall back to a login."""
    _trust_test_ca(monkeypatch)
    provider = _ForbiddenProvider()
    with SmtpRecorder(require_auth=True) as server:
        notifier = EmailNotifier(_config(server.port, auth=False), provider)
        with pytest.raises(smtplib.SMTPSenderRefused):
            notifier.send(_report())
    session = _only_session(server)

    assert "AUTH" not in session.verbs
    assert session.auth_payloads == []
    assert provider.reads == []


# ---------------------------------------------------------------------------
# NTF-05: security = "none" with auth = false is a plain relay session
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "offer_starttls",
    [
        pytest.param(True, id="NTF-05-server-offers-starttls"),
        pytest.param(False, id="NTF-05-server-does-not-offer-starttls"),
    ],
)
def test_none_mode_delivers_without_tls_and_never_sends_starttls(
    offer_starttls: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    provider = _ForbiddenProvider()
    with SmtpRecorder(offer_starttls=offer_starttls) as server:
        config = _config(server.port, security="none", auth=False)
        notifier = EmailNotifier(config, provider)
        notifier.send(_report())
    session = _only_session(server)

    assert notifier.security == "none"
    assert session.verbs == _NO_LOGIN_SESSION
    assert "STARTTLS" not in session.verbs
    assert session.tls is False
    _assert_delivered_without_login(session)
    assert server.connections == 1
    assert provider.reads == []


@pytest.mark.parametrize(
    ("section", "expected_port"),
    [
        pytest.param({}, 25, id="NTF-05-default-port"),
        pytest.param({"port": 2525}, 2525, id="NTF-05-configured-port"),
    ],
)
def test_none_mode_defaults_to_port_25(section: dict[str, object], expected_port: int) -> None:
    notifier = EmailNotifier(_config(security="none", auth=False, **section), _ForbiddenProvider())

    assert notifier.security == "none"
    assert notifier.port == expected_port


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-05-default-port-is-the-one-connected"])
def test_none_mode_without_port_connects_to_port_25(
    _ntf_id: int, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The connection goes to the default port, observed on the socket the client opens."""
    connected: list[tuple[str, int]] = []

    def refuse(self: smtplib.SMTP, host: str = "", port: int = 0, *args: Any, **kwargs: Any) -> Any:
        connected.append((host, port))
        raise ConnectionRefusedError("port 25 is not served by the test")

    monkeypatch.setattr(smtplib.SMTP, "connect", refuse)
    notifier = EmailNotifier(_config(security="none", auth=False), _ForbiddenProvider())
    with pytest.raises(ConnectionRefusedError):
        notifier.send(_report())

    assert connected == [("127.0.0.1", 25)]


# ---------------------------------------------------------------------------
# NTF-04 and NTF-08: auth = false keeps the verified TLS sessions
# ---------------------------------------------------------------------------

_NO_LOGIN_REFUSALS = [
    pytest.param("starttls", False, "127.0.0.1", ssl.SSLCertVerificationError, id="NTF-08-auth-false-starttls-untrusted-ca"),
    pytest.param("ssl", False, "127.0.0.1", ssl.SSLCertVerificationError, id="NTF-08-auth-false-ssl-untrusted-ca"),
    pytest.param("starttls", True, "localhost", ssl.SSLCertVerificationError, id="NTF-08-auth-false-starttls-wrong-host-name"),
    pytest.param("no-starttls", True, "127.0.0.1", smtplib.SMTPNotSupportedError, id="NTF-08-auth-false-no-starttls"),
]


@pytest.mark.parametrize(("case", "trusted", "host", "error"), _NO_LOGIN_REFUSALS)
def test_auth_false_still_refuses_an_unverified_tls_session(
    case: str, trusted: bool, host: str, error: type[Exception], monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust(monkeypatch, trusted)
    server, security = _refusing_server(case)
    provider = _ForbiddenProvider()
    with server:
        notifier = EmailNotifier(
            _config(server.port, host=host, security=security, auth=False), provider
        )
        with pytest.raises(error):
            notifier.send(_report())

    _assert_nothing_sensitive_was_sent(server)
    assert provider.reads == []


# ---------------------------------------------------------------------------
# NTF-06: no login without TLS
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param({}, id="default-port"),
        pytest.param({"port": 25, "username": "apikey"}, id="port-and-username"),
    ],
)
@pytest.mark.parametrize(
    "auth",
    [
        pytest.param({}, id="NTF-06-auth-absent"),
        pytest.param({"auth": True}, id="NTF-06-auth-true"),
    ],
)
def test_none_mode_without_auth_false_is_refused_at_construction(
    auth: dict[str, object], extra: dict[str, object],
) -> None:
    provider = _Provider({"smtp_password": PASSWORD})
    with pytest.raises(ValueError, match=r"notification\.email\.auth") as raised:
        EmailNotifier(_config(security="none", **auth, **extra), provider)

    message = str(raised.value)
    assert "false" in message
    assert PASSWORD not in message
    assert provider.reads == []


# ---------------------------------------------------------------------------
# NTF-07: wrong types, wrong values and the combination rules name the key
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "error"),
    [
        pytest.param("tls", ValueError, id="NTF-07-security-unknown"),
        pytest.param("SSL", ValueError, id="NTF-07-security-case"),
        pytest.param("", ValueError, id="NTF-07-security-empty"),
        pytest.param(1, TypeError, id="NTF-07-security-int"),
        pytest.param(None, TypeError, id="NTF-07-security-none"),
    ],
)
def test_security_must_be_one_of_the_three_modes(value: object, error: type[Exception]) -> None:
    with pytest.raises(error, match=r"notification\.email\.security"):
        EmailNotifier(_config(security=value, auth=False), _provider())


@pytest.mark.parametrize(
    "security",
    [
        pytest.param("starttls", id="NTF-07-mode-starttls"),
        pytest.param("ssl", id="NTF-07-mode-ssl"),
        pytest.param("none", id="NTF-07-mode-none"),
    ],
)
def test_every_security_mode_is_accepted_with_auth_false(security: str) -> None:
    notifier = EmailNotifier(
        _config(security=security, auth=False), _ForbiddenProvider()
    )

    assert notifier.security == security


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("false", id="NTF-07-auth-text"),
        pytest.param(0, id="NTF-07-auth-int"),
        pytest.param(1, id="NTF-07-auth-one"),
        pytest.param(None, id="NTF-07-auth-none"),
    ],
)
def test_auth_must_be_a_bool(value: object) -> None:
    with pytest.raises(TypeError, match=r"notification\.email\.auth"):
        EmailNotifier(_config(auth=value), _provider())


@pytest.mark.parametrize(
    ("value", "error"),
    [
        pytest.param("", ValueError, id="NTF-07-username-empty"),
        pytest.param(5, TypeError, id="NTF-07-username-int"),
        pytest.param("usér", ValueError, id="NTF-07-username-non-ascii"),
    ],
)
@pytest.mark.parametrize("auth", [{}, {"auth": True}], ids=["auth-absent", "auth-true"])
def test_username_must_be_a_non_empty_ascii_string_in_every_mode(
    value: object, error: type[Exception], auth: dict[str, object],
) -> None:
    with pytest.raises(error, match=r"notification\.email\.username"):
        EmailNotifier(_config(username=value, **auth), _provider())


@pytest.mark.parametrize(
    "username",
    [
        pytest.param("apikey", id="NTF-07-username-with-auth-false"),
        pytest.param(FROM_ADDR, id="NTF-07-username-equal-to-from-addr-with-auth-false"),
    ],
)
@pytest.mark.parametrize("security", ["starttls", "ssl", "none"])
def test_username_with_auth_false_is_refused_naming_username(
    username: str, security: str,
) -> None:
    provider = _Provider({"smtp_password": PASSWORD})
    with pytest.raises(ValueError, match=r"notification\.email\.username") as raised:
        EmailNotifier(_config(username=username, security=security, auth=False), provider)

    assert "notification.email.auth" in str(raised.value)
    assert provider.reads == []


@pytest.mark.parametrize(
    ("section", "error", "key"),
    [
        pytest.param(
            {"security": "none", "auth": "false"}, TypeError, "auth",
            id="NTF-07-order-auth-type-before-combination",
        ),
        pytest.param(
            {"security": "none", "username": 5}, TypeError, "username",
            id="NTF-07-order-username-type-before-combination",
        ),
        pytest.param(
            {"security": "none", "username": ""}, ValueError, "username",
            id="NTF-07-order-username-value-before-combination",
        ),
        pytest.param(
            {"security": "none", "timeout": 0}, ValueError, "timeout",
            id="NTF-07-order-timeout-value-before-combination",
        ),
        pytest.param(
            {"security": "none", "attach_screenshots": "yes"}, TypeError, "attach_screenshots",
            id="NTF-07-order-attach-screenshots-type-before-combination",
        ),
        pytest.param(
            {"security": "none", "username": "apikey", "auth": False}, ValueError, "username",
            id="NTF-07-order-combination-names-username",
        ),
    ],
)
def test_checks_report_types_then_values_then_combinations(
    section: dict[str, object], error: type[Exception], key: str,
) -> None:
    with pytest.raises(error, match=rf"notification\.email\.{key}"):
        EmailNotifier(_config(**section), _provider())
