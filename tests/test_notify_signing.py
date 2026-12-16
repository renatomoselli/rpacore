"""Signed webhooks (Standard Webhooks), on real local sockets.

Covers NTF-19, NTF-20, NTF-21 and NTF-22 of P10-175, plus the parts of NTF-12,
NTF-13 and NTF-14 that a signing secret touches. Each case carries its
requirement ID, with the hyphen, in the pytest parameter id. The expected
signatures are computed here with ``hmac`` and ``base64`` directly, never with
the code under test, and shared helpers come from
``tests.test_notify_transports``.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import traceback
import urllib.request
from io import StringIO
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, call

import pytest

import rpacore._notify_transport as transport
from rpacore._notify_transport import CredentialReference, open_without_redirects
from rpacore.credentials import CredentialNotFoundError
from rpacore.logger import configure_logger
from rpacore.status import Status
from rpacore.notify import WebhookNotifier, build_notifiers, dispatch
from tests.notify_servers import CannedResponse, HttpRecorder, RecordedRequest
from tests.test_notify_transports import (
    CREDENTIAL,
    TOKEN,
    _config,
    _make_report,
    _MustNotRead,
    _Provider,
    _reference,
    _report,
)

SIGNING = "signing_secret"
HMAC_SETTING = "notification.webhook.hmac_secret"
ID_PATTERN = re.compile(r"msg_[0-9a-f]{32}")


@pytest.fixture(autouse=True)
def _no_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every request on the local sockets the test started."""
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)


def _key_text(size: int, *, padded: bool = True) -> str:
    """Standard base64 of ``size`` deterministic bytes."""
    raw = bytes((index * 11 + 5) % 256 for index in range(size))
    text = base64.b64encode(raw).decode("ascii")
    return text if padded else text.rstrip("=")


def _secret(size: int = 32, *, padded: bool = True) -> str:
    return "whsec_" + _key_text(size, padded=padded)


def _signed_config(url: str, **webhook: object) -> dict[str, object]:
    return _config(url, hmac_secret={"credential": SIGNING}, **webhook)


def _independent_signature(secret: str, msg_id: str, timestamp: str, body: bytes) -> str:
    key = base64.b64decode(secret.removeprefix("whsec_"))
    signed = f"{msg_id}.{timestamp}.".encode("ascii") + body
    digest = hmac.new(key, signed, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode("ascii")


def _only(request: RecordedRequest, name: str) -> str:
    values = request.header_values(name)
    assert len(values) == 1, f"{name} sent {len(values)} times"
    return values[0]


def _assert_signed_correctly(request: RecordedRequest, secret: str) -> tuple[str, str]:
    """Recompute the signature from what the server received; return id and timestamp."""
    msg_id = _only(request, "webhook-id")
    timestamp = _only(request, "webhook-timestamp")
    signature = _only(request, "webhook-signature")
    assert ID_PATTERN.fullmatch(msg_id)
    assert re.fullmatch(r"[0-9]+", timestamp)
    assert signature == _independent_signature(secret, msg_id, timestamp, request.body)
    return msg_id, timestamp


def _leakable(secret: str, fragments: list[str]) -> list[str]:
    """The pieces of a bad secret that must stay out of every text.

    The bare prefix is public: the error states it as part of the expected form.
    """
    return [piece for piece in [secret, *fragments] if piece and piece != "whsec_"]


def _texts(exc: BaseException) -> list[str]:
    return [str(exc), repr(exc), "".join(traceback.format_exception(exc))]


# ---------------------------------------------------------------------------
# NTF-19: the signature covers id, timestamp and the exact bytes sent
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("options", "reference"),
    [
        pytest.param({}, "ref-signed", id="NTF-19"),
        pytest.param({}, "réf-€-ü", id="NTF-19-non-ascii-report"),
        pytest.param(
            {"include_report": True, "include_transaction": True},
            "réf-€-ü",
            id="NTF-19-larger-body",
        ),
    ],
)
def test_signature_matches_headers_and_raw_body_received(
    options: dict[str, object], reference: str,
) -> None:
    secret = _secret()
    provider = _Provider({SIGNING: secret})
    report = _make_report(reference=reference)
    with HttpRecorder() as server:
        WebhookNotifier(_signed_config(server.url("/hook"), **options), provider).send(report)
        (request,) = server.requests

    msg_id, _ = _assert_signed_correctly(request, secret)
    # The id comes from the body, so a retry of the same report keeps it.
    assert msg_id == "msg_" + hashlib.sha256(request.body).hexdigest()[:32]
    assert json.loads(request.body)["reference"] == reference
    assert provider.reads == [SIGNING]
    raw = "\n".join(f"{name}: {value}" for name, value in request.headers).encode("utf-8")
    assert secret.encode("ascii") not in raw + request.body
    assert _key_text(32).encode("ascii") not in raw + request.body


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-19-published-vector"])
def test_standard_webhooks_published_vector(_ntf_id: int) -> None:
    # The specification's own test vector, with its own id: the id is an
    # argument of signature_headers for exactly this reason.
    headers = transport.signature_headers(
        "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
        SIGNING,
        "msg_p5jXN8AQM9LWM0D4loKWxJek",
        b'{"test": 2432232314}',
        1614265330,
    )
    assert headers == {
        "webhook-id": "msg_p5jXN8AQM9LWM0D4loKWxJek",
        "webhook-timestamp": "1614265330",
        "webhook-signature": "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=",
    }


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-19-non-ascii-bytes"])
def test_signature_covers_raw_utf8_bytes(_ntf_id: int) -> None:
    body = "café € ☃".encode("utf-8")
    secret = _secret(40)
    headers = transport.signature_headers(secret, SIGNING, "msg_x", body, 1700000000)
    assert headers["webhook-signature"] == _independent_signature(
        secret, "msg_x", "1700000000", body,
    )


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-19-function-shape"])
def test_signature_headers_returns_exactly_the_three_headers(_ntf_id: int) -> None:
    headers = transport.signature_headers(_secret(), SIGNING, "msg_abc", b"{}", 1700000123)
    assert list(headers) == ["webhook-id", "webhook-timestamp", "webhook-signature"]
    assert headers["webhook-id"] == "msg_abc"
    assert headers["webhook-timestamp"] == "1700000123"
    assert headers["webhook-signature"].startswith("v1,")
    assert all(isinstance(value, str) for value in headers.values())


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-19-rotation"])
def test_signing_secret_is_read_again_on_each_send(_ntf_id: int) -> None:
    first, second = _secret(24), _secret(48)
    provider = _Provider({SIGNING: first})
    with HttpRecorder() as server:
        notifier = WebhookNotifier(_signed_config(server.url()), provider)
        notifier.send(_report())
        provider.values[SIGNING] = second
        notifier.send(_report())
        one, two = server.requests

    _assert_signed_correctly(one, first)
    _assert_signed_correctly(two, second)
    assert provider.reads == [SIGNING, SIGNING]


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-19-without-hmac-secret-unsigned"])
def test_no_signature_headers_without_hmac_secret(_ntf_id: int) -> None:
    with HttpRecorder() as server:
        WebhookNotifier(_config(server.url())).send(_report())
        (request,) = server.requests
    assert not [name for name in request.header_names if name.lower().startswith("webhook-")]


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-19-with-credential-header"])
def test_signature_and_credential_header_travel_together(_ntf_id: int) -> None:
    secret = _secret()
    provider = _Provider({SIGNING: secret, CREDENTIAL: TOKEN})
    with HttpRecorder() as server:
        config = _signed_config(
            server.url("/hook"),
            headers={"Authorization": _reference(prefix="Bearer "), "X-Team": "ops"},
        )
        WebhookNotifier(config, provider).send(_report())
        (request,) = server.requests

    _assert_signed_correctly(request, secret)
    assert request.header_values("Authorization") == [f"Bearer {TOKEN}"]
    assert request.header_values("X-Team") == ["ops"]
    assert sorted(provider.reads) == sorted([CREDENTIAL, SIGNING])


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-19-build-notifiers"])
def test_build_notifiers_passes_its_provider_for_the_signing_secret(_ntf_id: int) -> None:
    secret = _secret()
    provider = _Provider({SIGNING: secret})
    with HttpRecorder() as server:
        (notifier,) = build_notifiers(_signed_config(server.url("/hook")), provider)
        assert provider.reads == []
        notifier.send(_report())
        (request,) = server.requests
    _assert_signed_correctly(request, secret)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-19-message-id"])
def test_message_id_comes_from_the_body(_ntf_id: int) -> None:
    body = b'{"a": 1}'
    assert transport.message_id(body) == "msg_" + hashlib.sha256(body).hexdigest()[:32]
    assert ID_PATTERN.fullmatch(transport.message_id(body))
    assert transport.message_id(body) == transport.message_id(bytes(body))
    assert transport.message_id(body) != transport.message_id(b'{"a": 2}')
    assert transport.message_id(b"") == "msg_" + hashlib.sha256(b"").hexdigest()[:32]


# ---------------------------------------------------------------------------
# NTF-13 and NTF-14 with a signing secret: nothing secret is sent
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        pytest.param("http://hooks.example.com/hook", id="NTF-13-signed-remote-http"),
        pytest.param("http://10.0.0.5:8080/hook", id="NTF-13-signed-private-http"),
        pytest.param("https://hooks.example.com/hook", id="NTF-13-signed-https"),
    ],
)
def test_signed_webhook_does_not_need_https(url: str) -> None:
    # The signing secret is never sent, so a cleartext URL does not expose it.
    notifier = WebhookNotifier(_signed_config(url), _MustNotRead())
    assert notifier.url == url


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-14-signed-webhook-keeps-the-proxy"])
def test_signed_loopback_webhook_still_uses_the_configured_proxy(
    _ntf_id: int, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Spec answer Q9: adding a signature does not change the route. NO_PROXY is
    # the operator's control, and an unsigned webhook already goes through it.
    secret = _secret()
    provider = _Provider({SIGNING: secret})
    with HttpRecorder() as proxy, HttpRecorder() as target:
        monkeypatch.setenv("http_proxy", proxy.url(""))
        url = target.url("/hook")
        WebhookNotifier(_signed_config(url), provider).send(_report())
        (request,) = proxy.requests

    assert request.method == "POST"
    assert request.path == url
    _assert_signed_correctly(request, secret)
    assert target.connections == 0
    assert target.requests == []


# ---------------------------------------------------------------------------
# NTF-20: a retry keeps the id and takes a new timestamp
# ---------------------------------------------------------------------------


class _Clock:
    """Clock that moves ten seconds per read and counts the reads."""

    def __init__(self) -> None:
        self.reads = 0

    def time(self) -> float:
        value = 1_700_000_000.9 + 10 * self.reads
        self.reads += 1
        return value


def _answer_in_order(
    server: HttpRecorder, statuses: list[int], monkeypatch: pytest.MonkeyPatch,
) -> None:
    answers = iter([CannedResponse(status=status) for status in statuses])
    monkeypatch.setattr(server, "_answer_for", lambda path: next(answers))


def _patch_clock(monkeypatch: pytest.MonkeyPatch) -> tuple[_Clock, MagicMock]:
    # The notifier reads the clock through the module it imports, so the module
    # reference is replaced; the server thread keeps the real clock for its
    # Date header.
    clock, sleep = _Clock(), MagicMock()
    monkeypatch.setattr(
        "rpacore.notify.time", SimpleNamespace(time=clock.time, sleep=sleep),
    )
    return clock, sleep


@pytest.mark.parametrize(
    "fmt", [pytest.param("text", id="NTF-20-text"), pytest.param("json", id="NTF-20-json")],
)
def test_retries_keep_one_id_and_take_three_timestamps(
    fmt: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock, sleep = _patch_clock(monkeypatch)
    secret = _secret()
    provider = _Provider({SIGNING: secret})
    failures: list[str] = []
    stream = StringIO()
    logger = configure_logger(name=f"rpacore.test.ntf20.{fmt}", fmt=fmt, stream=stream)

    with HttpRecorder() as server:
        _answer_in_order(server, [503, 503, 200], monkeypatch)
        notifier = WebhookNotifier(_signed_config(server.url("/hook")), provider)
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)
        requests = server.requests

    assert len(requests) == 3
    assert failures == []
    assert sleep.call_args_list == [call(1), call(2)]
    assert clock.reads == 3
    pairs = [_assert_signed_correctly(request, secret) for request in requests]
    assert {msg_id for msg_id, _ in pairs} == {pairs[0][0]}
    assert [timestamp for _, timestamp in pairs] == ["1700000000", "1700000010", "1700000020"]
    assert len({request.body for request in requests}) == 1
    assert len({_only(request, "webhook-signature") for request in requests}) == 3
    assert provider.reads == [SIGNING] * 3
    assert secret not in stream.getvalue()


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-20-whole-seconds"])
def test_timestamp_is_whole_unix_seconds(_ntf_id: int, monkeypatch: pytest.MonkeyPatch) -> None:
    # 1700000000.9 truncates to 1700000000; rounding would give ...001.
    _patch_clock(monkeypatch)
    secret = _secret()
    with HttpRecorder() as server:
        WebhookNotifier(
            _signed_config(server.url()), _Provider({SIGNING: secret}),
        ).send(_report())
        (request,) = server.requests
    assert _only(request, "webhook-timestamp") == "1700000000"
    _assert_signed_correctly(request, secret)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-20-different-reports"])
def test_different_reports_get_different_ids(_ntf_id: int) -> None:
    secret = _secret()
    provider = _Provider({SIGNING: secret})
    with HttpRecorder() as server:
        notifier = WebhookNotifier(_signed_config(server.url()), provider)
        notifier.send(_make_report(reference="ref-one"))
        notifier.send(_make_report(reference="ref-two"))
        notifier.send(_make_report(reference="ref-one"))
        one, two, again = server.requests

    ids = [_assert_signed_correctly(request, secret)[0] for request in (one, two, again)]
    assert ids[0] != ids[1]
    assert ids[0] == ids[2]


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-20-id-follows-the-body-not-the-reference"])
def test_reports_with_one_reference_but_different_bodies_get_different_ids(_ntf_id: int) -> None:
    secret = _secret()
    provider = _Provider({SIGNING: secret})
    with HttpRecorder() as server:
        notifier = WebhookNotifier(_signed_config(server.url()), provider)
        notifier.send(_make_report(reference="ref-one", status=Status.SUCCESSFUL))
        notifier.send(_make_report(reference="ref-one", status=Status.FAILED))
        first, second = server.requests

    ids = [_assert_signed_correctly(request, secret)[0] for request in (first, second)]
    assert ids[0] != ids[1]


# ---------------------------------------------------------------------------
# NTF-21: an unusable secret stops the send before a connection
# ---------------------------------------------------------------------------

_GOOD_TEXT = _key_text(32)
_EXPECTED_FORM = ("whsec_", "24 to 64 bytes")


def _refused(secret: str, fragments: list[str], case: str) -> Any:
    return pytest.param(secret, fragments, id=f"NTF-21-{case}")


_REFUSED_SECRETS = [
    _refused(_GOOD_TEXT, [_GOOD_TEXT], "no-prefix"),
    _refused("whsec-" + _GOOD_TEXT, [_GOOD_TEXT], "wrong-prefix"),
    _refused("whsec_", [], "empty-key"),
    _refused("", [], "empty"),
    _refused(_secret() + "\n", [_GOOD_TEXT], "trailing-newline"),
    _refused(_secret() + "\r\n", [_GOOD_TEXT], "trailing-crlf"),
    _refused(_secret() + " ", [_GOOD_TEXT], "trailing-space"),
    _refused("whsec_ " + _GOOD_TEXT, [_GOOD_TEXT], "leading-space"),
    _refused(
        "whsec_" + _GOOD_TEXT[:8] + "-_*!" + _GOOD_TEXT[8:],
        [_GOOD_TEXT[:8], _GOOD_TEXT[8:]],
        "bad-alphabet",
    ),
    _refused(
        "whsec_" + _GOOD_TEXT[:8] + "\n" + _GOOD_TEXT[8:],
        [_GOOD_TEXT[:8], _GOOD_TEXT[8:]],
        "embedded-newline",
    ),
    _refused(
        "whsec_" + _GOOD_TEXT[:8] + "é" + _GOOD_TEXT[8:],
        [_GOOD_TEXT[:8], _GOOD_TEXT[8:]],
        "non-ascii",
    ),
    _refused("whsec_" + _GOOD_TEXT + "A", [_GOOD_TEXT], "impossible-length"),
    _refused(_secret(64) + "=", [_key_text(64)], "excess-padding"),
    _refused(_secret(64)[:-1], [_key_text(64)[:-1]], "short-padding"),
    _refused(_secret(23), [_key_text(23)], "23-bytes-padded"),
    _refused(_secret(23, padded=False), [_key_text(23, padded=False)], "23-bytes-unpadded"),
    _refused(_secret(65), [_key_text(65)], "65-bytes-padded"),
    _refused(_secret(65, padded=False), [_key_text(65, padded=False)], "65-bytes-unpadded"),
    _refused(_secret(1), [_key_text(1)], "1-byte"),
]

_UNUSABLE_VALUES = [
    pytest.param("missing", None, CredentialNotFoundError, id="NTF-21-missing"),
    pytest.param("none", None, TypeError, id="NTF-21-none"),
    pytest.param("bytes", _secret().encode("ascii"), TypeError, id="NTF-21-bytes"),
    pytest.param("integer", 5521, TypeError, id="NTF-21-integer"),
]


def _spy_open(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    opened: list[object] = []

    def spy(request: urllib.request.Request, **kwargs: Any) -> Any:
        opened.append(request)
        return open_without_redirects(request, **kwargs)

    monkeypatch.setattr("rpacore.notify.open_without_redirects", spy)
    return opened


@pytest.mark.parametrize(("secret", "fragments"), _REFUSED_SECRETS)
def test_malformed_secret_raises_before_any_connection(
    secret: str, fragments: list[str], monkeypatch: pytest.MonkeyPatch,
) -> None:
    opened = _spy_open(monkeypatch)
    provider = _Provider({SIGNING: secret})
    with HttpRecorder() as server:
        notifier = WebhookNotifier(_signed_config(server.url("/hook")), provider)
        with pytest.raises(ValueError) as caught:
            notifier.send(_report())
        requests, connections = server.requests, server.connections

    assert opened == []
    assert requests == []
    assert connections == 0
    message = str(caught.value)
    assert SIGNING in message
    for expected in _EXPECTED_FORM:
        assert expected in message
    texts = _texts(caught.value)
    for leaked in _leakable(secret, fragments):
        assert all(leaked not in text for text in texts)
    assert all("é" not in text for text in texts)


@pytest.mark.parametrize(("case", "value", "expected"), _UNUSABLE_VALUES)
def test_unusable_secret_value_raises_before_any_connection(
    case: str, value: object, expected: type[Exception], monkeypatch: pytest.MonkeyPatch,
) -> None:
    opened = _spy_open(monkeypatch)
    values = {} if case == "missing" else {SIGNING: value}
    with HttpRecorder() as server:
        notifier = WebhookNotifier(_signed_config(server.url("/hook")), _Provider(values))
        with pytest.raises(expected) as caught:
            notifier.send(_report())
        requests, connections = server.requests, server.connections

    assert opened == []
    assert requests == []
    assert connections == 0
    assert SIGNING in str(caught.value)
    texts = _texts(caught.value)
    for text in texts:
        assert _key_text(32) not in text
        assert "5521" not in text


@pytest.mark.parametrize("fmt", ["text", "json"])
@pytest.mark.parametrize(("secret", "fragments"), _REFUSED_SECRETS)
def test_dispatch_makes_one_attempt_for_a_malformed_secret(
    secret: str, fragments: list[str], fmt: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    provider = _Provider({SIGNING: secret})
    failures: list[str] = []
    stream = StringIO()
    name = f"rpacore.test.ntf21.{abs(hash((secret, fmt)))}"
    logger = configure_logger(name=name, fmt=fmt, stream=stream)

    with HttpRecorder() as server:
        notifier = WebhookNotifier(_signed_config(server.url("/hook")), provider)
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)
        requests, connections = server.requests, server.connections

    assert requests == []
    assert connections == 0
    assert provider.reads == [SIGNING]
    sleep.assert_not_called()
    assert failures == ["WebhookNotifier"]
    output = stream.getvalue()
    assert SIGNING in output
    for leaked in _leakable(secret, fragments):
        assert leaked not in output
    if fmt == "json":
        records = [json.loads(line) for line in output.splitlines()]
        assert [record["event"] for record in records] == ["rpacore.notifier.error"]
        assert records[0]["attributes"]["attempt"] == 1
    else:
        assert output.count("notifier_error") == 1
        assert "notifier_retry" not in output


@pytest.mark.parametrize(("case", "value", "expected"), _UNUSABLE_VALUES)
def test_dispatch_makes_one_attempt_for_an_unusable_secret_value(
    case: str, value: object, expected: type[Exception], monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    values = {} if case == "missing" else {SIGNING: value}
    provider = _Provider(values)
    failures: list[str] = []
    stream = StringIO()
    logger = configure_logger(name=f"rpacore.test.ntf21.value.{case}", fmt="json", stream=stream)

    with HttpRecorder() as server:
        notifier = WebhookNotifier(_signed_config(server.url("/hook")), provider)
        dispatch([notifier], _report(), logger=logger, on_failure=failures.append)
        requests = server.requests

    assert requests == []
    assert provider.reads == [SIGNING]
    sleep.assert_not_called()
    assert failures == ["WebhookNotifier"]
    assert _key_text(32) not in stream.getvalue()


@pytest.mark.parametrize(
    ("padded", "size"),
    [
        pytest.param(True, 24, id="NTF-21-24-bytes-padded"),
        pytest.param(False, 24, id="NTF-21-24-bytes-unpadded"),
        pytest.param(True, 64, id="NTF-21-64-bytes-padded"),
        pytest.param(False, 64, id="NTF-21-64-bytes-unpadded"),
        pytest.param(True, 32, id="NTF-21-32-bytes"),
    ],
)
def test_boundary_secret_sizes_are_accepted(padded: bool, size: int) -> None:
    secret = _secret(size, padded=padded)
    with HttpRecorder() as server:
        WebhookNotifier(
            _signed_config(server.url()), _Provider({SIGNING: secret}),
        ).send(_report())
        (request,) = server.requests
    # The recomputation decodes with the padding restored, as a verifier would.
    key = base64.b64decode(secret.removeprefix("whsec_") + "=" * (-len(secret[6:]) % 4))
    assert len(key) == size
    msg_id, timestamp = _only(request, "webhook-id"), _only(request, "webhook-timestamp")
    expected = hmac.new(
        key, f"{msg_id}.{timestamp}.".encode("ascii") + request.body, hashlib.sha256,
    ).digest()
    assert _only(request, "webhook-signature") == "v1," + base64.b64encode(expected).decode()


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-21-padding-optional"])
def test_padded_and_unpadded_secrets_sign_identically(_ntf_id: int) -> None:
    padded = transport.signature_headers(_secret(64), SIGNING, "msg_a", b"{}", 1700000000)
    unpadded = transport.signature_headers(_secret(64, padded=False), SIGNING, "msg_a", b"{}", 1700000000)
    assert padded == unpadded


@pytest.mark.parametrize(("secret", "fragments"), _REFUSED_SECRETS)
def test_signature_headers_refuses_a_malformed_secret_without_echoing_it(
    secret: str, fragments: list[str],
) -> None:
    with pytest.raises(ValueError) as caught:
        transport.signature_headers(secret, SIGNING, "msg_a", b"{}", 1700000000)
    message = str(caught.value)
    assert SIGNING in message
    for expected in _EXPECTED_FORM:
        assert expected in message
    for leaked in _leakable(secret, fragments):
        assert all(leaked not in text for text in _texts(caught.value))
    # The decoder's own error is not chained: a verbatim value could ride on it.
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None


@pytest.mark.parametrize(
    "secret",
    [
        pytest.param(None, id="NTF-21-function-none"),
        pytest.param(b"whsec_" + _GOOD_TEXT.encode("ascii"), id="NTF-21-function-bytes"),
        pytest.param(bytearray(b"whsec_abc"), id="NTF-21-function-bytearray"),
        pytest.param(5521, id="NTF-21-function-integer"),
    ],
)
def test_signature_headers_refuses_a_non_string_secret(secret: object) -> None:
    unchecked: Any = secret
    with pytest.raises((TypeError, ValueError)) as caught:
        transport.signature_headers(unchecked, SIGNING, "msg_a", b"{}", 1700000000)
    assert SIGNING in str(caught.value)
    for text in _texts(caught.value):
        assert _GOOD_TEXT not in text
        assert "5521" not in text


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-21-header-credential-checked-first"])
def test_a_bad_header_credential_is_reported_before_the_signing_secret(_ntf_id: int) -> None:
    provider = _Provider({CREDENTIAL: f"{TOKEN}\n", SIGNING: "not-a-secret"})
    with HttpRecorder() as server:
        config = _signed_config(server.url(), headers={"X-Token": _reference()})
        with pytest.raises(ValueError, match=CREDENTIAL) as caught:
            WebhookNotifier(config, provider).send(_report())
        assert server.requests == []
    assert SIGNING not in str(caught.value)


# ---------------------------------------------------------------------------
# NTF-22: hmac_secret is a table with exactly one credential name
# ---------------------------------------------------------------------------

_PLAIN = "whsec_plainly-pasted-4471"
_UNKNOWN_KEY = "unknown-key-8842"
_PREFIX_TEXT = "prefix-text-3391"

_BAD_REFERENCES = [
    pytest.param(_PLAIN, [_PLAIN], id="NTF-22-plain-string"),
    pytest.param("", [], id="NTF-22-empty-string"),
    pytest.param({}, [], id="NTF-22-empty-table"),
    pytest.param(
        {"credential": SIGNING, _UNKNOWN_KEY: _PLAIN}, [_UNKNOWN_KEY, _PLAIN],
        id="NTF-22-extra-key",
    ),
    pytest.param(
        {"credential": SIGNING, "prefix": _PREFIX_TEXT}, [_PREFIX_TEXT],
        id="NTF-22-prefix",
    ),
    pytest.param({"prefix": _PREFIX_TEXT}, [_PREFIX_TEXT], id="NTF-22-prefix-only"),
    pytest.param({"credential": ""}, [], id="NTF-22-empty-name"),
    pytest.param({"credential": 5521}, ["5521"], id="NTF-22-integer-name"),
    pytest.param({"credential": None}, [], id="NTF-22-none-name"),
    pytest.param({"credential": [SIGNING]}, [], id="NTF-22-list-name"),
    pytest.param({"credential": b"name-7731"}, ["name-7731"], id="NTF-22-bytes-name"),
    pytest.param(5521, ["5521"], id="NTF-22-integer"),
    pytest.param([SIGNING], [], id="NTF-22-list"),
    pytest.param(None, [], id="NTF-22-none"),
    pytest.param(True, [], id="NTF-22-bool"),
]


@pytest.mark.parametrize(("value", "fragments"), _BAD_REFERENCES)
def test_malformed_hmac_secret_is_refused_at_construction(
    value: object, fragments: list[str],
) -> None:
    config = _config("https://hooks.example.com/hook", hmac_secret=value)
    with pytest.raises((TypeError, ValueError)) as caught:
        WebhookNotifier(config, _MustNotRead())
    assert HMAC_SETTING in str(caught.value)
    for text in _texts(caught.value):
        for fragment in fragments:
            assert fragment not in text


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-22-valid-reference"])
def test_valid_hmac_secret_reference_is_accepted(_ntf_id: int) -> None:
    notifier = WebhookNotifier(_signed_config("https://hooks.example.com/hook"), _MustNotRead())
    assert isinstance(notifier, WebhookNotifier)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-22-configuration-error-before-wiring"])
def test_hmac_secret_error_is_reported_before_the_missing_credentials_argument(
    _ntf_id: int,
) -> None:
    config = _config("https://hooks.example.com/hook", hmac_secret={"credential": ""})
    with pytest.raises(ValueError) as caught:
        WebhookNotifier(config)
    assert HMAC_SETTING in str(caught.value)
    assert "credentials argument" not in str(caught.value)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-22-parse-secret-reference"])
def test_parse_secret_reference_returns_a_reference_and_names_the_field(_ntf_id: int) -> None:
    assert transport.parse_secret_reference({"credential": SIGNING}, HMAC_SETTING) == CredentialReference(
        name=SIGNING,
    )
    with pytest.raises((TypeError, ValueError)) as caught:
        transport.parse_secret_reference(_PLAIN, "custom.field")
    assert "custom.field" in str(caught.value)
    assert _PLAIN not in str(caught.value)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-22-reserved-names-stay-reserved"])
def test_signature_header_names_stay_reserved_with_a_secret(_ntf_id: int) -> None:
    config = _signed_config(
        "https://hooks.example.com/hook", headers={"Webhook-Signature": "v1,forged"},
    )
    with pytest.raises(ValueError, match="reserved"):
        WebhookNotifier(config, _MustNotRead())


# ---------------------------------------------------------------------------
# NTF-12: a signing secret counts as a credential reference
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-hmac-secret-needs-the-argument"])
def test_hmac_secret_without_provider_names_the_credentials_argument(_ntf_id: int) -> None:
    with pytest.raises(ValueError) as caught:
        WebhookNotifier(_signed_config("https://hooks.example.com/hook"))
    assert "credentials" in str(caught.value)
    assert "notification.webhook" in str(caught.value)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-hmac-secret-explicit-none"])
def test_hmac_secret_with_none_provider_is_refused(_ntf_id: int) -> None:
    with pytest.raises(ValueError, match="credentials"):
        WebhookNotifier(_signed_config("https://hooks.example.com/hook"), None)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-hmac-secret-checked-last"])
def test_headers_error_comes_before_the_missing_argument_for_a_signed_webhook(
    _ntf_id: int,
) -> None:
    config = _signed_config("https://hooks.example.com/hook", headers={"X-Bad": 5})
    with pytest.raises(TypeError) as caught:
        WebhookNotifier(config)
    assert "notification.webhook.headers" in str(caught.value)


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-hmac-secret-construction-reads-nothing"])
def test_constructing_a_signed_webhook_reads_no_credential(_ntf_id: int) -> None:
    provider = _Provider({SIGNING: _secret()})
    WebhookNotifier(_signed_config("https://hooks.example.com/hook"), provider)
    assert provider.reads == []


@pytest.mark.parametrize("_ntf_id", [0], ids=["NTF-12-hmac-secret-no-resolved-value-kept"])
def test_signed_notifier_holds_no_resolved_secret(_ntf_id: int) -> None:
    secret = _secret()
    provider = _Provider({SIGNING: secret})
    with HttpRecorder() as server:
        notifier = WebhookNotifier(_signed_config(server.url()), provider)
        notifier.send(_report())
    held = {name: value for name, value in vars(notifier).items() if value is not provider}
    assert secret not in repr(held)
    assert _key_text(32) not in repr(held)
