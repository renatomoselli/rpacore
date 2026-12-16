"""Private transport rules for notification requests."""

from __future__ import annotations

import urllib.request
from dataclasses import dataclass
from email.message import Message
from typing import IO

from rpacore.credentials import CredentialProvider

HEADERS_SETTING = "notification.webhook.headers"
_REFERENCE_KEYS = frozenset({"credential", "prefix"})


@dataclass(frozen=True)
class CredentialReference:
    """A header value taken from a credential provider at send time."""

    name: str
    prefix: str = ""


def parse_headers(value: object) -> dict[str, str | CredentialReference]:
    """Parse ``[notification.webhook].headers`` without reading any credential.

    An entry is a plain string or a ``{ credential = "<name>", prefix = "<text>" }``
    table. Messages name the setting and the header, never a configured value.
    """
    if not isinstance(value, dict):
        raise TypeError(f"{HEADERS_SETTING} must be a table")
    headers: dict[str, str | CredentialReference] = {}
    for name, entry in value.items():
        if not isinstance(name, str):
            raise TypeError(f"{HEADERS_SETTING} names must be strings")
        headers[name] = _parse_header_entry(name, entry)
    return headers


def _parse_header_entry(name: str, entry: object) -> str | CredentialReference:
    setting = f"{HEADERS_SETTING}[{name!r}]"
    if isinstance(entry, str):
        return entry
    if not isinstance(entry, dict):
        raise TypeError(
            f"{setting} must be a string or a table with a 'credential' key"
        )
    if not set(entry) <= _REFERENCE_KEYS:
        raise ValueError(f"{setting} allows only the keys 'credential' and 'prefix'")
    if "credential" not in entry:
        raise ValueError(f"{setting} needs a 'credential' key")
    credential = entry["credential"]
    if not isinstance(credential, str):
        raise TypeError(f"{setting}.credential must be a string")
    if not credential:
        raise ValueError(f"{setting}.credential must not be empty")
    prefix = entry.get("prefix", "")
    if not isinstance(prefix, str):
        raise TypeError(f"{setting}.prefix must be a string")
    return CredentialReference(name=credential, prefix=prefix)


def read_credential(credentials: CredentialProvider, name: str) -> str:
    """Read one credential, refusing a non-string without printing it."""
    value: object = credentials.get(name)
    if not isinstance(value, str):
        raise TypeError(f"credential '{name}' must be a string")
    return value


def resolve_headers(
    headers: dict[str, str | CredentialReference],
    credentials: CredentialProvider | None,
) -> tuple[dict[str, str], tuple[str, ...]]:
    """Return the header values to send and the credential values to redact.

    Every credential is read from the provider and checked here, so a missing
    or malformed one raises before any connection exists. The error text names
    the credential and never its value.
    """
    resolved: dict[str, str] = {}
    secrets: list[str] = []
    for name, entry in headers.items():
        if isinstance(entry, str):
            resolved[name] = entry
            continue
        if credentials is None:
            raise ValueError(
                f"{HEADERS_SETTING} references credential '{entry.name}' "
                "but no credentials provider was given"
            )
        value = read_credential(credentials, entry.name)
        _check_header_credential(entry.name, value)
        resolved[name] = entry.prefix + value
        secrets.append(value)
    return resolved, tuple(secrets)


def _check_header_credential(name: str, value: str) -> None:
    if not value:
        raise ValueError(f"credential '{name}' must not be empty")
    if not all(" " <= char <= "~" for char in value) or value[0] == " " or value[-1] == " ":
        raise ValueError(
            f"credential '{name}' must be printable ASCII "
            "without leading or trailing whitespace"
        )


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Decline every redirect so urllib raises ``HTTPError`` with the status.

    Returning ``None`` from these methods sends urllib to its default error
    handler. The ``Location`` header is never parsed, so a malformed or
    secret-bearing value cannot reach an error message.
    """

    def http_error_301(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Message,
    ) -> None:
        return None

    http_error_302 = http_error_303 = http_error_307 = http_error_308 = http_error_301


def open_without_redirects(
    request: urllib.request.Request,
    *,
    timeout: int,
    bypass_proxy: bool,
) -> IO[bytes]:
    """Open ``request`` once, raising ``HTTPError`` for any 3xx answer.

    The opener is built for this call because, from Python 3.12, it fixes its
    proxy and TLS trust settings when built. Nothing process-wide changes, and
    an opener installed with ``install_opener`` does not apply. With
    ``bypass_proxy`` the request ignores proxy settings from the environment.
    """
    handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
    if bypass_proxy:
        handlers.append(urllib.request.ProxyHandler({}))
    opener = urllib.request.build_opener(*handlers)
    response: IO[bytes] = opener.open(request, timeout=timeout)
    return response
