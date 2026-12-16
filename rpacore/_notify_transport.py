"""Private transport rules for notification requests."""

from __future__ import annotations

import base64
import hashlib
import hmac
import ipaddress
import re
import string
import urllib.parse
import urllib.request
from dataclasses import dataclass
from email.message import Message
from typing import IO, Any

from rpacore.credentials import CredentialProvider

HEADERS_SETTING = "notification.webhook.headers"
HMAC_SETTING = "notification.webhook.hmac_secret"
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
# The attributes that build the text of HTTPError (msg), SMTPResponseException
# (smtp_error), BadStatusLine (line), SMTPRecipientsRefused (recipients) and
# URLError (reason).
_REDACTED_ATTRIBUTES = ("msg", "smtp_error", "line", "recipients", "reason")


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
    """Parse ``{ credential = "<name>" }``, the form of ``hmac_secret``.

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


def _is_printable_ascii(text: str) -> bool:
    return all(" " <= char <= "~" for char in text)


def _check_header_text(setting: str, text: str, *, trailing_space_allowed: bool) -> None:
    """Refuse text that ``http.client`` would reject or that ends up ambiguous.

    A ``prefix`` may end in spaces, because ``Bearer `` precedes the value. The
    message names ``setting`` and never ``text``: the standard library would
    print a rejected value, and with a credential appended that is the secret.
    """
    if not _is_printable_ascii(text):
        raise ValueError(f"{setting} must be printable ASCII")
    if text.startswith(" "):
        raise ValueError(f"{setting} must not start with a space")
    if not trailing_space_allowed and text.endswith(" "):
        raise ValueError(f"{setting} must not end with a space")


def is_cleartext_remote_url(url: str) -> bool:
    """Say whether ``url`` is ``http`` to a host other than this machine.

    Loopback means ``localhost`` or an IP literal in ``127.0.0.0/8`` or
    ``::1/128``. The ranges are named instead of using ``is_loopback``, which
    answers differently for IPv4-mapped addresses on Python 3.11 and 3.12, so
    ``::ffff:127.0.0.1`` is remote everywhere. No name is resolved. A URL that
    does not parse, or has no host, is not reported as cleartext.
    """
    try:
        parsed = urllib.parse.urlparse(url)
    except ValueError:
        return False
    host = parsed.hostname
    if parsed.scheme != "http" or not host or host == "localhost":
        return False
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return True
    return not any(address in network for network in _LOOPBACK_NETWORKS)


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
        # Checked before the read: http.client prints a rejected value, and
        # with a prefix in front that value is the credential.
        _check_header_text(
            f"{HEADERS_SETTING}[{name!r}].prefix",
            entry.prefix,
            trailing_space_allowed=True,
        )
        value = read_credential(credentials, entry.name)
        _check_header_credential(entry.name, value)
        resolved[name] = entry.prefix + value
        secrets.append(value)
    return resolved, tuple(secrets)


def _check_header_credential(name: str, value: str) -> None:
    if not value:
        raise ValueError(f"credential '{name}' must not be empty")
    if not _is_printable_ascii(value) or value[0] == " " or value[-1] == " ":
        raise ValueError(
            f"credential '{name}' must be printable ASCII "
            "without leading or trailing whitespace"
        )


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


def _signing_key(secret: object, credential_name: str) -> bytes:
    """Decode ``whsec_`` plus base64 of 24 to 64 bytes, refusing anything else.

    The alphabet is strict, so a stray newline or other character is refused
    instead of dropped. Padding may be left out, but a padded value must be
    padded correctly. The decoder's own error is dropped, not chained: it could carry
    the value.
    """
    if not isinstance(secret, str):
        raise TypeError(f"credential '{credential_name}' must be a string")
    form = (
        f"credential '{credential_name}' must be '{_SECRET_PREFIX}' followed by "
        f"base64 of {_SECRET_MIN_BYTES} to {_SECRET_MAX_BYTES} bytes"
    )
    if not secret.startswith(_SECRET_PREFIX):
        raise ValueError(form)
    encoded = secret[len(_SECRET_PREFIX):]
    padded = encoded if "=" in encoded else encoded + "=" * (-len(encoded) % 4)
    key: bytes | None
    try:
        key = base64.b64decode(padded, validate=True)
    except ValueError:
        key = None
    # Raised outside the handler, so the decoder's error, which can hold the value, is
    # neither the cause nor the context. The decoder alone ignores excess pads after a
    # complete quantum, so the encoded form must also be canonical: its padding fully
    # present or fully stripped.
    if key is None or not _SECRET_MIN_BYTES <= len(key) <= _SECRET_MAX_BYTES:
        raise ValueError(form)
    canonical = base64.b64encode(key).decode("ascii")
    if encoded not in (canonical, canonical.rstrip("=")):
        raise ValueError(form)
    return key


def redact_exception(exc: Exception, secrets: tuple[str, ...]) -> None:
    """Replace each secret in ``exc`` with ``<redacted>``, in place.

    The text of an exception raised while a credential was in use can repeat
    it: ``HTTPError`` prints the server's reason phrase, ``BadStatusLine`` the
    status line, ``SMTPResponseException`` the reply and ``SMTPRecipientsRefused``
    a dictionary of replies. This edits ``args`` and the attributes ``msg``,
    ``smtp_error``, ``line``, ``recipients`` and ``reason`` of ``exc`` and of
    every exception on its ``__cause__`` and ``__context__`` chain or held in
    those values (``URLError`` wraps one). It replaces
    inside ``str`` and ``bytes`` and goes into tuples, lists and dictionaries
    (keys too), keeping their shape and leaving numbers alone, so ``HTTPError.code``
    and ``smtp_code`` and the retry decision do not change. The longest secret
    goes first and one pass is made, so a secret that is part of another, or of
    the marker, cannot damage it. Type, traceback, chain objects and a readable
    response body stay. An empty secret is ignored.
    """
    wanted = sorted({secret for secret in secrets if secret}, key=len, reverse=True)
    if not wanted:
        return
    text_pattern = re.compile("|".join(re.escape(secret) for secret in wanted))
    forms: set[bytes] = set()
    for secret in wanted:
        for encoding in ("utf-8", "latin-1"):
            try:
                forms.add(secret.encode(encoding))
            except UnicodeEncodeError:
                continue
    # An empty alternation would match everywhere, so no form means never match.
    bytes_pattern = re.compile(
        b"|".join(re.escape(form) for form in sorted(forms, key=len, reverse=True))
        or b"(?!)"
    )
    marker = _REDACTED.encode("ascii")

    def scrub(value: Any) -> Any:
        """Return ``value`` itself when nothing in it changes."""
        if isinstance(value, BaseException):
            pending.append(value)
            return value
        if isinstance(value, str):
            text, count = text_pattern.subn(_REDACTED, value)
            return text if count else value
        if isinstance(value, bytes):
            blob, count = bytes_pattern.subn(marker, value)
            return blob if count else value
        if type(value) is tuple or type(value) is list:
            items = [scrub(item) for item in value]
            if all(new is old for new, old in zip(items, value)):
                return value
            return tuple(items) if type(value) is tuple else items
        if type(value) is dict:
            pairs = [(scrub(key), scrub(item)) for key, item in value.items()]
            if all(
                new_key is key and new_item is item
                for (new_key, new_item), (key, item) in zip(pairs, value.items())
            ):
                return value
            return dict(pairs)
        return value

    seen: set[int] = set()
    pending: list[BaseException] = [exc]
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        args = scrub(current.args)
        if args is not current.args:
            current.args = args
        attributes = vars(current)
        for name in _REDACTED_ATTRIBUTES:
            if name in attributes:
                attributes[name] = scrub(attributes[name])
        for link in (current.__cause__, current.__context__):
            if link is not None:
                pending.append(link)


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
