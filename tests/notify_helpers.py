"""Utilities shared by the notification transport test modules."""

from __future__ import annotations

import traceback
from io import StringIO
from typing import Any

import pytest

from rpacore.credentials import CredentialNotFoundError, EnvCredentialProvider
from rpacore.logger import configure_logger
from tests.notify_servers import TLS_CA_FILE


def clear_proxy_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every request on the local sockets the test started."""
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)


def _texts(exc: BaseException) -> list[str]:
    return [str(exc), repr(exc), "".join(traceback.format_exception(exc))]


def _log_output(fmt: str, request: pytest.FixtureRequest) -> tuple[StringIO, Any]:
    """A logger of this format, named after the test case so none is shared."""
    stream = StringIO()
    name = f"rpacore.test.{request.node.nodeid}"
    return stream, configure_logger(name=name, fmt=fmt, stream=stream)


def _trust_test_ca(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SSL_CERT_FILE", str(TLS_CA_FILE))
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)


def _trust_nothing_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)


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
