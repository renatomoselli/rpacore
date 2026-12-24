"""Providers, configurations and log helpers shared by the notification transport tests."""

from __future__ import annotations

import base64
import socket
import traceback
from io import StringIO
from typing import Any

import pytest

from rpacore.credentials import CredentialNotFoundError, EnvCredentialProvider
from rpacore.logger import configure_logger
from rpacore.report import TransactionReport
from tests.notify_servers import TLS_CA_FILE
from tests.test_notify import _make_report

CLIENT_TIMEOUT_SECONDS = 5

# The credential names the configurations reference, and the values behind them.
CREDENTIAL = "webhook_token"
TOKEN = "tok-7c1e5d93a4b84f2e"
SIGNING = "signing_secret"
PASSWORD = "smtp-pw-5b1c9e07"

FROM_ADDR = "robot@example.test"
TO_ADDR = "ops@example.test"


def clear_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every request on the local sockets the test started."""
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)


def prefer_ipv4_localhost(monkeypatch: pytest.MonkeyPatch) -> None:
    """Offer IPv4 addresses first, because the test servers listen on IPv4 only.

    Windows tries ``::1`` first for ``localhost`` and waits about 2 s for it.
    """
    resolve = socket.getaddrinfo

    def ipv4_first(*args: Any, **kwargs: Any) -> list[Any]:
        return sorted(resolve(*args, **kwargs), key=lambda answer: answer[0] != socket.AF_INET)

    monkeypatch.setattr(socket, "getaddrinfo", ipv4_first)


def exception_texts(exc: BaseException) -> list[str]:
    return [str(exc), repr(exc), "".join(traceback.format_exception(exc))]


def log_output(fmt: str, request: pytest.FixtureRequest) -> tuple[StringIO, Any]:
    """A logger of this format, named after the test case so none is shared."""
    stream = StringIO()
    name = f"rpacore.test.{request.node.nodeid}"
    return stream, configure_logger(name=name, fmt=fmt, stream=stream)


def trust_test_ca(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SSL_CERT_FILE", str(TLS_CA_FILE))
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)


def trust_nothing_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)


class FakeProvider:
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


class CountingEnvProvider:
    """The real environment provider, wrapped so reads can be counted."""

    def __init__(self) -> None:
        self.reads: list[str] = []
        self._inner = EnvCredentialProvider()

    def get(self, name: str) -> str:
        self.reads.append(name)
        return self._inner.get(name)


class MustNotReadProvider:
    """A provider that fails the test, and records the attempt, on any read."""

    def __init__(self) -> None:
        self.reads: list[str] = []

    def get(self, name: str) -> str:
        self.reads.append(name)
        raise AssertionError(f"credential {name!r} must not be read")


def smtp_provider() -> FakeProvider:
    return FakeProvider({"smtp_password": PASSWORD})


def sample_report() -> TransactionReport:
    return _make_report(reference="ref-transport")


def webhook_config(url: str, **webhook: object) -> dict[str, object]:
    return {
        "notification": {
            "webhook": {"url": url, "timeout": CLIENT_TIMEOUT_SECONDS, **webhook},
        }
    }


def credential_reference(name: str = CREDENTIAL, **extra: object) -> dict[str, object]:
    return {"credential": name, **extra}


def signed_webhook_config(url: str, **webhook: object) -> dict[str, object]:
    return webhook_config(url, hmac_secret=credential_reference(SIGNING), **webhook)


def signing_key_text(size: int, *, padded: bool = True) -> str:
    """Standard base64 of ``size`` deterministic bytes."""
    raw = bytes((index * 11 + 5) % 256 for index in range(size))
    text = base64.b64encode(raw).decode("ascii")
    return text if padded else text.rstrip("=")


def signing_secret_text(size: int = 32, *, padded: bool = True) -> str:
    return "whsec_" + signing_key_text(size, padded=padded)


def email_config(
    port: int | None = None, host: str = "127.0.0.1", **email: object,
) -> dict[str, object]:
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


def plain_login(identity: str) -> str:
    """What SMTP AUTH PLAIN sends for ``identity``, before base64."""
    return f"\0{identity}\0{PASSWORD}"
