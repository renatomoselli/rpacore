"""Private transport rules for notification requests."""

from __future__ import annotations

import base64
import hashlib
import hmac
import ipaddress
import re
import string
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from email.message import Message
from typing import IO, Any

from rpacore.credentials import CredentialProvider

HEADERS_SETTING = "notification.webhook.headers"
HMAC_SETTING = "notification.webhook.hmac_secret"
URL_SETTING = "notification.webhook.url"
_SECRET_PREFIX = "whsec_"
_SECRET_MIN_BYTES = 24
_SECRET_MAX_BYTES = 64
_REFERENCE_KEYS = frozenset({"credential", "prefix"})
# RFC 9110 token characters. http.client accepts "X Y" as a name, so the
# standard library does not enforce this.
_TOKEN_CHARACTERS = frozenset(string.ascii_letters + string.digits + "!#$%&'*+-.^_`|~")
# Names rpacore or the HTTP transport sets. The webhook-* names stay reserved
# even without a signing secret, so an unsigned request cannot look signed.
_RESERVED_NAMES = frozenset(
    {
        "connection",
        "content-length",
        "content-type",
        "host",
        "proxy-authorization",
        "transfer-encoding",
        "webhook-id",
        "webhook-timestamp",
        "webhook-signature",
    }
)
# Secrets travel only as credential references, never as plain text.
_REFERENCE_ONLY_NAMES = frozenset({"authorization", "cookie"})
_LOOPBACK_NETWORKS = (
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("::1/128"),
)
_REDACTED = "<redacted>"
# What http.client refuses in a host or a request target.
_DISALLOWED_URL_CHARACTERS = re.compile(r"[\x00-\x20\x7f]")
# The attributes that build the text of HTTPError (msg), SMTPResponseException
# (smtp_error), BadStatusLine (line), SMTPRecipientsRefused (recipients) and
# URLError (reason). HTTPError also keeps the request URL: url, which geturl()
# returns, and the OSError slot filename, which vars() does not list.
_REDACTED_ATTRIBUTES = frozenset(
    {"msg", "smtp_error", "line", "recipients", "reason", "url"}
)
# The response an HTTPError wraps repeats the URL and the reason phrase.
_REDACTED_RESPONSE_ATTRIBUTES = frozenset({"msg", "reason", "url"})


@dataclass(frozen=True)
class CredentialReference:
    """A credential name resolved from the provider at send time, plus an optional header prefix."""

    name: str
    prefix: str = ""


def parse_headers(value: object) -> dict[str, str | CredentialReference]:
    """Parse ``[notification.webhook].headers`` without reading any credential.

    An entry is a plain string or a ``{ credential = "<name>", prefix = "<text>" }``
    table. Messages name the setting and the header, never a configured value,
    a prefix, or an unknown key inside a reference.
    """
    if not isinstance(value, dict):
        raise TypeError(f"{HEADERS_SETTING} must be a table")
    headers: dict[str, str | CredentialReference] = {}
    names_by_lowercase: dict[str, str] = {}
    for name, entry in value.items():
        if not isinstance(name, str):
            raise TypeError(f"{HEADERS_SETTING} names must be strings")
        setting = f"{HEADERS_SETTING}[{name!r}]"
        if not name or not set(name) <= _TOKEN_CHARACTERS:
            raise ValueError(f"{setting} is not a valid HTTP header name")
        lowercase = name.lower()
        if lowercase in _RESERVED_NAMES:
            raise ValueError(
                f"{setting} is a reserved header name that rpacore or the "
                "HTTP transport sets"
            )
        if lowercase in names_by_lowercase:
            raise ValueError(
                f"{setting} repeats {names_by_lowercase[lowercase]!r}; "
                "header names must differ by more than letter case"
            )
        names_by_lowercase[lowercase] = name
        headers[name] = _parse_header_entry(name, entry, setting)
    return headers


def _credential_name(entry: dict[str, object], setting: str) -> str:
    credential = entry["credential"]
    if not isinstance(credential, str):
        raise TypeError(f"{setting}.credential must be a string")
    if not credential:
        raise ValueError(f"{setting}.credential must not be empty")
    return credential


def _parse_header_entry(name: str, entry: object, setting: str) -> str | CredentialReference:
    if isinstance(entry, str):
        if name.lower() in _REFERENCE_ONLY_NAMES:
            raise ValueError(
                f"{setting} must be a credential reference, not plain text: "
                'use { credential = "<name>" } so the secret stays out of the '
                "configuration file"
            )
        _check_header_text(setting, entry, trailing_space_allowed=False)
        return entry
    if not isinstance(entry, dict):
        raise TypeError(
            f"{setting} must be a string or a table with a 'credential' key"
        )
    if not set(entry) <= _REFERENCE_KEYS:
        raise ValueError(f"{setting} allows only the keys 'credential' and 'prefix'")
    if "credential" not in entry:
        raise ValueError(f"{setting} needs a 'credential' key")
    credential = _credential_name(entry, setting)
    prefix = entry.get("prefix", "")
    if not isinstance(prefix, str):
        raise TypeError(f"{setting}.prefix must be a string")
    _check_header_text(f"{setting}.prefix", prefix, trailing_space_allowed=True)
    return CredentialReference(name=credential, prefix=prefix)


def parse_secret_reference(value: object, field: str) -> CredentialReference:
    """Parse ``{ credential = "<name>" }``, the form of ``hmac_secret`` and ``url``.

    The table holds exactly one key. Messages name ``field`` and never a
    configured value or an unknown key.
    """
    if not isinstance(value, dict):
        raise TypeError(f"{field} must be a table with a 'credential' key")
    if "credential" not in value:
        raise ValueError(f"{field} needs a 'credential' key")
    if len(value) != 1:
        raise ValueError(f"{field} allows only the key 'credential'")
    return CredentialReference(name=_credential_name(value, field))


def _check_header_text(subject: str, text: str, *, trailing_space_allowed: bool) -> None:
    """Refuse text that ``http.client`` would reject or that ends up ambiguous.

    A ``prefix`` may end in spaces, because ``Bearer `` precedes the value. The
    message names ``subject`` and never ``text``, which the standard library
    would print.
    """
    if not (text.isascii() and text.isprintable()):
        raise ValueError(f"{subject} must be printable ASCII")
    if text.startswith(" "):
        raise ValueError(f"{subject} must not start with a space")
    if not trailing_space_allowed and text.endswith(" "):
        raise ValueError(f"{subject} must not end with a space")


def is_cleartext_remote_url(url: str) -> bool:
    """Say whether ``url`` is ``http`` to a host other than this machine.

    Loopback means ``localhost`` or an IP literal in ``127.0.0.0/8`` or
    ``::1/128``. The ranges are named instead of using ``is_loopback``, which
    answers differently for IPv4-mapped addresses on Python 3.11 and 3.12, so
    ``::ffff:127.0.0.1`` is remote everywhere. No name is resolved. A URL that
    does not parse, or has no host, is not reported as cleartext.
    """
    parsed = split_url(url)
    if parsed is None:
        return False
    host = parsed.hostname
    if parsed.scheme != "http" or not host or host == "localhost":
        return False
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return True
    return not any(address in network for network in _LOOPBACK_NETWORKS)


def split_url(url: str) -> urllib.parse.ParseResult | None:
    """Parse ``url``, or return ``None`` where ``urlparse`` refuses it.

    Its ``ValueError`` can hold the host, so it stays here and cannot be
    chained to the caller's.
    """
    try:
        return urllib.parse.urlparse(url)
    except ValueError:
        return None


def _has_valid_port(parsed: urllib.parse.ParseResult) -> bool:
    try:
        parsed.port  # noqa: B018 - the property raises for an invalid port
    except ValueError:
        return False
    return True


def check_credential_url(url: str, credential_name: str) -> urllib.parse.ParseResult:
    """Refuse a URL read from a credential before any connection exists.

    Errors name the credential and never any part of its value.
    """
    subject = f"credential '{credential_name}'"
    if not url:
        raise ValueError(f"{subject} must not be empty")
    if " " in url or not (url.isascii() and url.isprintable()):
        raise ValueError(
            f"{subject} must not contain spaces, control or non-ASCII characters"
        )
    parsed = split_url(url)
    if (
        parsed is None
        or parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or not _has_valid_port(parsed)
        # urllib decodes a percent-encoded host, and the decoded text can reach
        # an error message that redaction does not match.
        or "%" in parsed.netloc
    ):
        raise ValueError(
            f"{subject} must be an http or https URL with a plain host and a valid port"
        )
    if "@" in parsed.netloc:
        raise ValueError(f"{subject} must not embed a user name or password")
    if is_cleartext_remote_url(url):
        raise ValueError(
            f"{subject} must be an https URL, unless the host is localhost or "
            "a loopback address"
        )
    return parsed


def webhook_request(
    url: str, data: bytes, headers: dict[str, str], subject: str
) -> urllib.request.Request:
    """Build the POST, refusing what ``http.client`` would refuse and print.

    The error names ``subject`` and never the URL.
    """
    try:
        request = urllib.request.Request(url, data=data, headers=headers, method="POST")
    except ValueError:
        request = None
    if request is None or _refused_by_http_client(request):
        raise ValueError(
            f"{subject} must not contain spaces or control characters, its path "
            "must be ASCII and its port a number"
        )
    return request


def _refused_by_http_client(request: urllib.request.Request) -> bool:
    host, target = request.host or "", request.selector
    # A control character inside the scheme leaves a type urllib cannot open.
    if request.type not in {"http", "https"}:
        return True
    if _DISALLOWED_URL_CHARACTERS.search(host + target) or not target.isascii():
        return True
    colon = host.rfind(":")
    port = host[colon + 1 :] if colon > host.rfind("]") else ""
    try:
        int(port or "0")
    except ValueError:
        return True
    return False


def url_secrets(url: str, request: urllib.request.Request) -> tuple[str, ...]:
    """Return the forms of the URL to redact from a failed request.

    For services such as Slack the URL is the credential: the whole URL, the
    request target and the path alone. A path of ``/`` identifies nothing.
    """
    target = request.selector
    forms = (
        url,
        request.full_url,
        request.full_url.partition("#")[0],
        target,
        target.partition("?")[0],
    )
    return tuple(form for form in forms if form not in ("", "/"))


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
        subject = f"credential '{entry.name}'"
        if not value:
            raise ValueError(f"{subject} must not be empty")
        _check_header_text(subject, value, trailing_space_allowed=False)
        resolved[name] = entry.prefix + value
        secrets.append(value)
    return resolved, tuple(secrets)


def message_id(body: bytes) -> str:
    """Return the ``webhook-id`` for ``body``: the same bytes give the same id."""
    return "msg_" + hashlib.sha256(body).hexdigest()[:32]


def signature_headers(
    secret: str,
    credential_name: str,
    webhook_id: str,
    body: bytes,
    timestamp: int,
) -> dict[str, str]:
    """Return the three Standard Webhooks headers for ``body``.

    The signature is ``v1,`` and the base64 HMAC-SHA256 of
    ``<webhook_id>.<timestamp>.<body>``, keyed with the decoded part of
    ``secret`` after ``whsec_``. The caller supplies the id and the clock, so
    the function is pure. Errors name ``credential_name`` and the expected
    form, never the secret.
    """
    key = _signing_key(secret, credential_name)
    signed = f"{webhook_id}.{timestamp}.".encode("utf-8") + body
    digest = hmac.new(key, signed, hashlib.sha256).digest()
    return {
        "webhook-id": webhook_id,
        "webhook-timestamp": str(timestamp),
        "webhook-signature": "v1," + base64.b64encode(digest).decode("ascii"),
    }


def _signing_key(secret: str, credential_name: str) -> bytes:
    """Decode ``whsec_`` plus base64 of 24 to 64 bytes, refusing anything else."""
    key = _decode_canonical_base64(secret.removeprefix(_SECRET_PREFIX))
    if (
        not secret.startswith(_SECRET_PREFIX)
        or key is None
        or not _SECRET_MIN_BYTES <= len(key) <= _SECRET_MAX_BYTES
    ):
        raise ValueError(
            f"credential '{credential_name}' must be '{_SECRET_PREFIX}' followed by "
            f"base64 of {_SECRET_MIN_BYTES} to {_SECRET_MAX_BYTES} bytes"
        )
    return key


def _decode_canonical_base64(text: str) -> bytes | None:
    """Decode ``text``, or return ``None`` unless it is canonical base64.

    Padding is either complete or left out. Comparing with the canonical
    encoding catches what ``b64decode(validate=True)`` lets through, such as
    excess padding. The decoder's error can hold the value, so it stays here
    and cannot be chained to the caller's.
    """
    try:
        decoded = base64.b64decode(text + "=" * (-len(text) % 4), validate=True)
    except ValueError:
        return None
    canonical = base64.b64encode(decoded).decode("ascii")
    return decoded if text in (canonical, canonical.rstrip("=")) else None


@contextmanager
def redacting_errors(secrets: tuple[str, ...]) -> Iterator[None]:
    """Redact ``secrets`` from an exception raised in the block, then re-raise it."""
    try:
        yield
    except MemoryError:
        raise
    except Exception as exc:
        redact_exception(exc, secrets)
        raise


def redact_exception(exc: Exception, secrets: tuple[str, ...]) -> None:
    """Replace each secret in the text of ``exc`` with ``<redacted>``, in place.

    A server can repeat a credential in an HTTP reason phrase, a status line or
    an SMTP reply, and the standard library puts that text in the exception.
    This edits ``args`` and ``_REDACTED_ATTRIBUTES`` of ``exc`` and of every
    exception it is chained to or holds (``URLError`` wraps one). Only text
    changes: the type, the traceback, the response body and the status codes
    that decide a retry stay as they were. An ``HTTPError``'s wrapped response
    keeps its headers and body. Empty secrets are ignored. A credential is ASCII,
    checked before it is sent, so one encoding covers ``bytes`` text.
    """
    # Longest first and in one pass, so a secret that is part of another, or of
    # the marker, cannot leave a fragment behind.
    wanted = sorted(filter(None, secrets), key=len, reverse=True)
    if not wanted:
        return
    pattern = "|".join(re.escape(secret) for secret in wanted)
    text_pattern = re.compile(pattern)
    bytes_pattern = re.compile(pattern.encode("utf-8"))

    seen: set[int] = set()
    pending: list[BaseException | None] = [exc]

    def redact(value: Any) -> Any:
        """Return ``value`` with its text redacted; queue an exception found in it."""
        if isinstance(value, BaseException):
            pending.append(value)
        elif isinstance(value, str):
            return text_pattern.sub(_REDACTED, value)
        elif isinstance(value, bytes):
            return bytes_pattern.sub(_REDACTED.encode("ascii"), value)
        elif type(value) in (tuple, list):
            return type(value)(redact(item) for item in value)
        elif type(value) is dict:
            return {redact(key): redact(item) for key, item in value.items()}
        return value

    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        current.args = redact(current.args)
        attributes = vars(current)
        for name in attributes.keys() & _REDACTED_ATTRIBUTES:
            attributes[name] = redact(attributes[name])
        if isinstance(current, urllib.error.HTTPError):
            current.filename = redact(current.filename)
            if current.fp is not None:
                response = vars(current.fp)
                for name in response.keys() & _REDACTED_RESPONSE_ATTRIBUTES:
                    response[name] = redact(response[name])
        pending += (current.__cause__, current.__context__)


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
