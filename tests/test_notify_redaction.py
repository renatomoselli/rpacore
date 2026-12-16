"""Credentials stay out of errors and logs: NTF-23 and NTF-24 of P10-175.

Each case carries its requirement ID, with the hyphen, in the pytest parameter
id. The servers are the local recorders from ``tests.notify_servers``; they
repeat a credential in an HTTP reason phrase, a malformed status line or an SMTP
reply, and the tests read what ``str(exc)``, ``repr(exc)``, the formatted
traceback and both log formats then show. Shared helpers come from the other
notification test modules so they are not copied.
"""

from __future__ import annotations

import base64
import io
import json
import smtplib
import traceback
import urllib.error
from email.message import Message
from http.client import BadStatusLine
from typing import Any
from unittest.mock import MagicMock, call

import pytest

from rpacore._notify_transport import redact_exception
from rpacore.notify import EmailNotifier, WebhookNotifier, dispatch
from tests.notify_servers import CannedResponse, HttpRecorder, SmtpRecorder
from tests.test_notify_headers import _log_output, _texts, _trust_test_ca
from tests.test_notify_signing import SIGNING, _secret, _signed_config
from tests.test_notify_smtp import FROM_ADDR, PASSWORD, TO_ADDR, _config as _email_config
from tests.test_notify_smtp import _plain, _provider as _smtp_provider
from tests.test_notify_transports import (
    CREDENTIAL,
    TOKEN,
    _config,
    _Provider,
    _reference,
    _report,
)

REDACTED = "<redacted>"
BEARER = f"Bearer {TOKEN}"


@pytest.fixture(autouse=True)
def _no_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every request on the local sockets the test started."""
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)


def _b64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def _run_dispatch(
    notifier: Any,
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[str, MagicMock, list[str]]:
    """Dispatch one report; return the log output, the patched sleep and the failures."""
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    stream, logger = _log_output(fmt, request)
    failures: list[str] = []
    dispatch([notifier], _report(), logger=logger, on_failure=failures.append)
    return stream.getvalue(), sleep, failures


def _error_record(output: str, fmt: str) -> dict[str, Any] | None:
    """The one JSON ``notifier.error`` record, or None for the text format."""
    if fmt != "json":
        return None
    records = [json.loads(line) for line in output.splitlines()]
    errors = [record for record in records if record["event"] == "rpacore.notifier.error"]
    assert len(errors) == 1
    record: dict[str, Any] = errors[0]
    return record


def _assert_clean(output: str, forbidden: list[str], expected_text: str, fmt: str) -> None:
    """The log shows the redacted text and none of the forbidden forms."""
    for form in forbidden:
        assert form not in output
    assert REDACTED in output
    assert expected_text in output
    record = _error_record(output, fmt)
    if record is not None:
        assert record["exception"]["message"] == expected_text


def _assert_retry_decision(sleep: MagicMock, retried: bool) -> None:
    """A retried failure waits 1 then 2 seconds; a terminal one never sleeps."""
    if retried:
        assert sleep.call_args_list == [call(1), call(2)]
    else:
        sleep.assert_not_called()


def _credential_notifier(url: str, **webhook: object) -> WebhookNotifier:
    headers = {"Authorization": _reference(prefix="Bearer ")}
    return WebhookNotifier(
        _config(url, headers=headers, **webhook), _Provider({CREDENTIAL: TOKEN}),
    )


# ---------------------------------------------------------------------------
# NTF-23: an HTTP reason phrase that repeats the header credential
# ---------------------------------------------------------------------------

_REASONS = [
    pytest.param(f"bad token {TOKEN}", "bad token <redacted>", id="value"),
    pytest.param(f"bad header {BEARER}", "bad header <redacted>", id="prefixed"),
]


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize("reason, shown", _REASONS)
@pytest.mark.parametrize(
    ("status", "retried"),
    [
        pytest.param(401, False, id="NTF-23-reason-401"),
        pytest.param(503, True, id="NTF-23-reason-503"),
    ],
)
def test_reason_phrase_is_redacted_and_the_retry_decision_stays(
    status: int,
    retried: bool,
    reason: str,
    shown: str,
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    answer = CannedResponse(status=status, reason=reason, body=b"detail")
    with HttpRecorder(default=answer) as server:
        notifier = _credential_notifier(server.url("/hook"))
        output, sleep, failures = _run_dispatch(notifier, fmt, request, monkeypatch)
        attempts = len(server.requests)

    assert attempts == (3 if retried else 1)
    _assert_retry_decision(sleep, retried)
    assert failures == ["WebhookNotifier"]
    _assert_clean(output, [TOKEN, BEARER], f"HTTP Error {status}: {shown}", fmt)
    record = _error_record(output, fmt)
    if record is not None:
        assert record["exception"]["type"] == "HTTPError"


@pytest.mark.parametrize("reason, shown", _REASONS)
@pytest.mark.parametrize("status", [pytest.param(401, id="NTF-23-direct-401"),
                                    pytest.param(503, id="NTF-23-direct-503")])
def test_direct_caller_gets_the_same_error_type_status_and_readable_body(
    status: int, reason: str, shown: str,
) -> None:
    body = b'{"error": "denied"}'
    answer = CannedResponse(status=status, reason=reason, body=body)
    with HttpRecorder(default=answer) as server:
        notifier = _credential_notifier(server.url("/hook"))
        with pytest.raises(urllib.error.HTTPError) as caught:
            notifier.send(_report())
        error = caught.value
        read_back = error.read()
        error.close()

    assert type(error) is urllib.error.HTTPError
    assert error.code == status
    assert read_back == body
    assert str(error) == f"HTTP Error {status}: {shown}"
    assert error.msg == shown
    for text in _texts(error):
        assert TOKEN not in text
        assert BEARER not in text
    assert REDACTED in str(error)


# ---------------------------------------------------------------------------
# NTF-23: the signing secret echoed in a reason phrase
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize(
    ("status", "retried"),
    [
        pytest.param(401, False, id="NTF-23-signing-401"),
        pytest.param(503, True, id="NTF-23-signing-503"),
    ],
)
def test_signing_secret_in_a_reason_phrase_is_redacted(
    status: int,
    retried: bool,
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = _secret()
    answer = CannedResponse(status=status, reason=f"bad signature key {secret}")
    provider = _Provider({SIGNING: secret, CREDENTIAL: TOKEN})
    with HttpRecorder(default=answer) as server:
        headers = {"Authorization": _reference(prefix="Bearer ")}
        notifier = WebhookNotifier(
            _signed_config(server.url("/hook"), headers=headers), provider,
        )
        output, sleep, failures = _run_dispatch(notifier, fmt, request, monkeypatch)
        attempts = len(server.requests)

    assert attempts == (3 if retried else 1)
    _assert_retry_decision(sleep, retried)
    assert failures == ["WebhookNotifier"]
    _assert_clean(
        output, [secret, TOKEN], f"HTTP Error {status}: bad signature key <redacted>", fmt,
    )


def test_signing_secret_error_keeps_type_status_and_body_for_a_direct_caller() -> None:
    secret = _secret()
    answer = CannedResponse(status=401, reason=f"key {secret}", body=b"unsigned")
    with HttpRecorder(default=answer) as server:
        notifier = WebhookNotifier(
            _signed_config(server.url("/hook")), _Provider({SIGNING: secret}),
        )
        with pytest.raises(urllib.error.HTTPError) as caught:
            notifier.send(_report())
        body = caught.value.read()
        caught.value.close()

    assert caught.value.code == 401
    assert body == b"unsigned"
    for text in _texts(caught.value):
        assert secret not in text
    assert str(caught.value) == f"HTTP Error 401: key {REDACTED}"


# ---------------------------------------------------------------------------
# NTF-23: a malformed status line that repeats the credential
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", ["text", "json"])
def test_malformed_status_line_is_redacted(
    fmt: str, request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = f"HTTP/1.1 4x1 bad {BEARER}\r\n\r\n".encode("ascii")
    with HttpRecorder(default=CannedResponse(raw=raw)) as server:
        notifier = _credential_notifier(server.url("/hook"))
        output, sleep, failures = _run_dispatch(notifier, fmt, request, monkeypatch)
        connections = server.connections

    assert connections == 1
    _assert_retry_decision(sleep, False)
    assert failures == ["WebhookNotifier"]
    assert TOKEN not in output
    assert BEARER not in output
    assert f"HTTP/1.1 4x1 bad {REDACTED}" in output
    record = _error_record(output, fmt)
    if record is not None:
        assert record["exception"]["type"] == "BadStatusLine"


def test_malformed_status_line_keeps_its_type_for_a_direct_caller() -> None:
    raw = f"HTTP/1.1 4x1 bad {TOKEN}\r\n\r\n".encode("ascii")
    with HttpRecorder(default=CannedResponse(raw=raw)) as server:
        notifier = _credential_notifier(server.url("/hook"))
        with pytest.raises(BadStatusLine) as caught:
            notifier.send(_report())

    assert str(caught.value).strip() == f"HTTP/1.1 4x1 bad {REDACTED}"
    assert TOKEN not in caught.value.line
    for text in _texts(caught.value):
        assert TOKEN not in text


# ---------------------------------------------------------------------------
# NTF-23: an SMTP reply that repeats the password, in each form the login sends
# ---------------------------------------------------------------------------

_AUTH_ECHOES = [
    pytest.param(("PLAIN",), "rejected {payload}", id="NTF-23-smtp-plain"),
    pytest.param(("LOGIN",), "rejected {payload}", id="NTF-23-smtp-login"),
    pytest.param(("PLAIN",), f"rejected {PASSWORD}", id="NTF-23-smtp-password"),
    pytest.param(("LOGIN",), f"rejected {PASSWORD}", id="NTF-23-smtp-login-password"),
]


def _password_forms() -> list[str]:
    return [PASSWORD, _b64(PASSWORD), _b64(_plain(FROM_ADDR))]


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize("mechanisms, template", _AUTH_ECHOES)
@pytest.mark.parametrize(
    ("code", "retried"),
    [
        pytest.param(535, False, id="535"),
        pytest.param(454, True, id="454"),
    ],
)
def test_smtp_auth_reply_is_redacted_and_the_retry_decision_stays(
    code: int,
    retried: bool,
    mechanisms: tuple[str, ...],
    template: str,
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    with SmtpRecorder(
        auth_mechanisms=mechanisms, replies={"AUTH": f"{code} 5.7.8 {template}"},
    ) as server:
        notifier = EmailNotifier(_email_config(server.port), _smtp_provider())
        output, sleep, failures = _run_dispatch(notifier, fmt, request, monkeypatch)
    expected_text = f"({code}, b'5.7.8 rejected {REDACTED}')"

    assert server.connections == (3 if retried else 1)
    _assert_retry_decision(sleep, retried)
    assert failures == ["EmailNotifier"]
    _assert_clean(output, _password_forms(), expected_text, fmt)
    record = _error_record(output, fmt)
    if record is not None:
        assert record["exception"]["type"] == "SMTPAuthenticationError"


@pytest.mark.parametrize("mechanisms", [("PLAIN",), ("LOGIN",)])
def test_smtp_auth_error_keeps_type_and_code_for_a_direct_caller(
    mechanisms: tuple[str, ...], monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    with SmtpRecorder(
        auth_mechanisms=mechanisms, replies={"AUTH": "535 5.7.8 rejected {payload}"},
    ) as server:
        notifier = EmailNotifier(_email_config(server.port), _smtp_provider())
        with pytest.raises(smtplib.SMTPAuthenticationError) as caught:
            notifier.send(_report())

    error = caught.value
    assert error.smtp_code == 535
    assert error.smtp_error == b"5.7.8 rejected " + REDACTED.encode("ascii")
    assert error.args == (535, error.smtp_error)
    for text in _texts(error):
        for form in _password_forms():
            assert form not in text
    assert REDACTED in str(error)


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize(
    "echo",
    [
        pytest.param(PASSWORD, id="NTF-23-rcpt-password"),
        pytest.param(_b64(PASSWORD), id="NTF-23-rcpt-base64"),
    ],
)
@pytest.mark.parametrize(
    ("code", "retried"),
    [
        pytest.param(550, False, id="550"),
        pytest.param(450, True, id="450"),
    ],
)
def test_rcpt_refusal_inside_the_recipients_dictionary_is_redacted(
    code: int,
    retried: bool,
    echo: str,
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    with SmtpRecorder(replies={"RCPT": f"{code} 5.1.1 no such user {echo}"}) as server:
        notifier = EmailNotifier(_email_config(server.port), _smtp_provider())
        output, sleep, failures = _run_dispatch(notifier, fmt, request, monkeypatch)
        with pytest.raises(smtplib.SMTPRecipientsRefused) as caught:
            notifier.send(_report())

    assert server.connections == (3 if retried else 1) + 1
    _assert_retry_decision(sleep, retried)
    assert failures == ["EmailNotifier"]
    expected = {TO_ADDR: (code, f"5.1.1 no such user {REDACTED}".encode("ascii"))}
    assert caught.value.recipients == expected
    assert caught.value.args == (expected,)
    for text in _texts(caught.value):
        assert echo not in text
    _assert_clean(output, _password_forms(), str(caught.value), fmt)
    record = _error_record(output, fmt)
    if record is not None:
        assert record["exception"]["type"] == "SMTPRecipientsRefused"


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-mail-refusal"])
def test_mail_refusal_is_redacted(
    _ntf_id: int,
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    with SmtpRecorder(replies={"MAIL": f"550 5.1.0 sender {PASSWORD}"}) as server:
        notifier = EmailNotifier(_email_config(server.port), _smtp_provider())
        output, sleep, failures = _run_dispatch(notifier, fmt, request, monkeypatch)
        with pytest.raises(smtplib.SMTPSenderRefused) as caught:
            notifier.send(_report())

    assert server.connections == 2
    sleep.assert_not_called()
    assert failures == ["EmailNotifier"]
    assert caught.value.smtp_code == 550
    assert caught.value.sender == FROM_ADDR
    for text in _texts(caught.value):
        assert PASSWORD not in text
    _assert_clean(output, _password_forms(), f"(550, b'5.1.0 sender {REDACTED}', '{FROM_ADDR}')", fmt)


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-data-refusal"])
def test_data_refusal_is_redacted(
    _ntf_id: int,
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    with SmtpRecorder(replies={"DATA": f"554 5.6.0 refused {PASSWORD}"}) as server:
        notifier = EmailNotifier(_email_config(server.port), _smtp_provider())
        output, sleep, failures = _run_dispatch(notifier, fmt, request, monkeypatch)
        with pytest.raises(smtplib.SMTPDataError) as caught:
            notifier.send(_report())

    assert server.connections == 2
    sleep.assert_not_called()
    assert failures == ["EmailNotifier"]
    assert caught.value.smtp_code == 554
    for text in _texts(caught.value):
        assert PASSWORD not in text
        assert REDACTED in text
    _assert_clean(output, _password_forms(), f"(554, b'5.6.0 refused {REDACTED}')", fmt)


# ---------------------------------------------------------------------------
# NTF-23: redact_exception on its own
# ---------------------------------------------------------------------------

S = "s3cr3t-value"


def _http_error(msg: str, body: bytes = b"body") -> urllib.error.HTTPError:
    return urllib.error.HTTPError("http://example.test/", 401, msg, Message(), io.BytesIO(body))


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-http-error"])
def test_unit_http_error_text_changes_and_nothing_else(_ntf_id: int) -> None:
    error = _http_error(f"bad {S}")

    assert redact_exception(error, (S,)) is None

    assert str(error) == f"HTTP Error 401: bad {REDACTED}"
    assert repr(error) == f"<HTTPError 401: 'bad {REDACTED}'>"
    assert error.code == 401
    assert error.read() == b"body"


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-str-and-bytes"])
def test_unit_str_and_bytes_values(_ntf_id: int) -> None:
    text = smtplib.SMTPResponseException(535, f"bad {S}")
    blob = smtplib.SMTPAuthenticationError(535, f"bad {S}".encode("utf-8"))

    redact_exception(text, (S,))
    redact_exception(blob, (S,))

    assert text.args == (535, f"bad {REDACTED}")
    assert text.smtp_error == f"bad {REDACTED}"
    assert str(text) == f"(535, 'bad {REDACTED}')"
    assert blob.args == (535, b"bad <redacted>")
    assert blob.smtp_error == b"bad <redacted>"
    assert str(blob) == "(535, b'bad <redacted>')"


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-bad-status-line"])
def test_unit_bad_status_line_attribute(_ntf_id: int) -> None:
    text = BadStatusLine(f"HTTP/1.1 4x1 {S}\r\n")
    raw_line: Any = f"HTTP/1.1 4x1 {S}\r\n".encode("ascii")
    blob = BadStatusLine(raw_line)

    redact_exception(text, (S,))
    redact_exception(blob, (S,))

    assert text.line == f"HTTP/1.1 4x1 {REDACTED}\r\n"
    assert str(text) == text.line
    assert blob.line == b"HTTP/1.1 4x1 <redacted>\r\n"
    assert S not in str(blob)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-nested-containers"])
def test_unit_goes_into_dictionaries_lists_and_tuples_and_keeps_numbers(_ntf_id: int) -> None:
    refused = smtplib.SMTPRecipientsRefused({
        f"a-{S}@example.test": (550, f"no {S}".encode("ascii")),
        "b@example.test": (450, [f"x {S}", (S.encode("ascii"), 7, 2.5, None, True)]),
    })

    redact_exception(refused, (S,))

    expected = {
        f"a-{REDACTED}@example.test": (550, b"no <redacted>"),
        "b@example.test": (450, [f"x {REDACTED}", (b"<redacted>", 7, 2.5, None, True)]),
    }
    assert refused.args == (expected,)
    assert refused.recipients == expected
    assert S not in str(refused)
    assert [type(v[0]) for v in refused.recipients.values()] == [int, int]
    assert refused.recipients["b@example.test"][1][1][4] is True
    assert isinstance(refused.recipients["b@example.test"][1], list)
    assert isinstance(refused.recipients["b@example.test"][1][1], tuple)


@pytest.mark.parametrize("secrets", [
    pytest.param(("abc", "abcdef"), id="NTF-23-unit-longest-first-ascending"),
    pytest.param(("abcdef", "abc"), id="NTF-23-unit-longest-first-descending"),
])
def test_unit_longest_secret_goes_first(secrets: tuple[str, ...]) -> None:
    error = ValueError("x abcdef y abc z")

    redact_exception(error, secrets)

    assert error.args == (f"x {REDACTED} y {REDACTED} z",)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-marker-is-not-rescanned"])
def test_unit_a_secret_inside_the_marker_does_not_corrupt_it(_ntf_id: int) -> None:
    error = ValueError("red act")

    redact_exception(error, ("red", "act", "e"))

    assert error.args == (f"{REDACTED} {REDACTED}",)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-empty-secret"])
def test_unit_empty_secrets_are_ignored(_ntf_id: int) -> None:
    error = ValueError("keep this", 3)
    args = error.args

    redact_exception(error, ("",))
    assert error.args is args

    redact_exception(error, ("", "this"))
    assert error.args == (f"keep {REDACTED}", 3)

    redact_exception(error, ())
    assert error.args == (f"keep {REDACTED}", 3)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-untouched-values"])
def test_unit_a_clean_exception_keeps_its_objects(_ntf_id: int) -> None:
    marker = object()
    nested = {"k": (1, "v")}
    error = smtplib.SMTPRecipientsRefused(nested)
    plain = ValueError("clean", marker, nested)
    args = plain.args

    redact_exception(error, (S,))
    redact_exception(plain, (S,))

    assert error.recipients is nested
    assert plain.args is args
    assert plain.args[1] is marker


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-keeps-type-traceback-chain"])
def test_unit_type_traceback_and_chain_objects_stay(_ntf_id: int) -> None:
    inner = ValueError(f"inner {S}")
    context = KeyError(f"context {S}")
    try:
        try:
            raise inner
        except ValueError as cause:
            try:
                raise context
            except KeyError:
                raise RuntimeError(f"outer {S}") from cause
    except RuntimeError as outer:
        caught = outer
    traceback_object = caught.__traceback__

    redact_exception(caught, (S,))

    assert type(caught) is RuntimeError
    assert caught.__traceback__ is traceback_object
    assert caught.__cause__ is inner
    assert caught.__context__ is context
    assert caught.args == (f"outer {REDACTED}",)
    assert inner.args == (f"inner {REDACTED}",)
    assert context.args == (f"context {REDACTED}",)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-cycle-guard"])
def test_unit_a_cause_cycle_ends(_ntf_id: int) -> None:
    first = ValueError(f"first {S}")
    second = ValueError(f"second {S}")
    third = ValueError(f"third {S}")
    first.__cause__ = second
    second.__context__ = first
    third.__context__ = third

    redact_exception(first, (S,))
    redact_exception(third, (S,))

    assert first.args == (f"first {REDACTED}",)
    assert second.args == (f"second {REDACTED}",)
    assert third.args == (f"third {REDACTED}",)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-wrapped-exception"])
def test_unit_a_wrapped_exception_cannot_carry_the_value(_ntf_id: int) -> None:
    wrapped = urllib.error.URLError(ConnectionError(f"reset {S}"))
    try:
        try:
            raise wrapped
        except urllib.error.URLError as error:
            raise OSError("outer") from error
    except OSError as outer:
        caught = outer

    redact_exception(caught, (S,))

    printed = "".join(traceback.format_exception(caught))
    assert S not in printed
    assert REDACTED in printed
    assert caught.__cause__ is wrapped


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-23-unit-url-error-reason"])
def test_unit_url_error_reason_text_and_wrapped_exception(_ntf_id: int) -> None:
    text = urllib.error.URLError(f"x {S}")
    wrapping = urllib.error.URLError(OSError(f"y {S}"))

    redact_exception(text, (S,))
    redact_exception(wrapping, (S,))

    assert str(text) == f"<urlopen error x {REDACTED}>"
    assert str(wrapping) == f"<urlopen error y {REDACTED}>"
    assert isinstance(wrapping.reason, OSError)


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(KeyboardInterrupt(f"stop {TOKEN}"), id="NTF-23-keyboard-interrupt"),
        pytest.param(SystemExit(f"exit {TOKEN}"), id="NTF-23-system-exit"),
        pytest.param(MemoryError(f"memory {TOKEN}"), id="NTF-23-memory-error"),
    ],
)
@pytest.mark.parametrize("kind", ["webhook", "email"])
def test_exceptions_that_must_not_be_handled_propagate_untouched(
    kind: str, error: BaseException, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def refuse(*args: object, **kwargs: object) -> None:
        raise error

    notifier: WebhookNotifier | EmailNotifier
    if kind == "webhook":
        monkeypatch.setattr("rpacore.notify.open_without_redirects", refuse)
        notifier = _credential_notifier("http://127.0.0.1:9/hook")
    else:
        monkeypatch.setattr(smtplib, "SMTP", refuse)
        notifier = EmailNotifier(_email_config(9), _smtp_provider())

    with pytest.raises(type(error)) as caught:
        notifier.send(_report())

    assert caught.value is error
    assert error.args[0].endswith(TOKEN)


# ---------------------------------------------------------------------------
# NTF-24: a password smtplib cannot send is refused with fixed text
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize(
    ("password", "error_type", "characters"),
    [
        pytest.param("péss", ValueError, ("é", "péss", "pss"), id="NTF-24-accent"),
        pytest.param("p€ss", ValueError, ("€", "p€ss", "pss"), id="NTF-24-euro"),
        pytest.param(None, TypeError, (), id="NTF-24-none"),
        pytest.param(b"hunter2", TypeError, ("hunter2",), id="NTF-24-ascii-bytes"),
        pytest.param(5521, TypeError, ("5521",), id="NTF-24-integer"),
    ],
)
def test_unusable_smtp_password_is_refused_before_a_connection(
    password: object,
    error_type: type[Exception],
    characters: tuple[str, ...],
    fmt: str,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trust_test_ca(monkeypatch)
    provider = _Provider({"smtp_password": password})
    with SmtpRecorder() as server:
        notifier = EmailNotifier(_email_config(server.port), provider)
        with pytest.raises(error_type) as caught:
            notifier.send(_report())
        output, sleep, failures = _run_dispatch(notifier, fmt, request, monkeypatch)

    assert server.connections == 0
    assert provider.reads == ["smtp_password", "smtp_password"]
    sleep.assert_not_called()
    assert failures == ["EmailNotifier"]
    assert "smtp_password" in str(caught.value)
    assert "smtp_password" in output
    for text in _texts(caught.value) + [output]:
        for character in characters:
            assert character not in text
        if password is None:
            assert "None" not in str(caught.value)
