"""Notification dispatch for rpacore transactions."""

from __future__ import annotations

import base64
import json
import logging
import math
import os
import smtplib
import socket
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Callable, Literal, Protocol, cast, runtime_checkable

from rpacore._notify_transport import (
    HMAC_SETTING,
    URL_SETTING,
    CredentialReference,
    check_credential_url,
    is_cleartext_remote_url,
    message_id,
    open_without_redirects,
    parse_headers,
    parse_secret_reference,
    read_credential,
    redacting_errors,
    resolve_headers,
    signature_headers,
    split_url,
    url_secrets,
    webhook_request,
)
from rpacore._run_summary import (
    RunSummaryReport,
    _render_summary_html,
    _render_summary_text,
    _summary_payload,
    _summary_subject,
)
from rpacore._validation import type_error, value_error
from rpacore.credentials import CredentialProvider
from rpacore.logger import get_logger
from rpacore.report import (
    TransactionReport,
    _snapshot_report,
    render_html,
    render_json,
    render_text,
)
from rpacore.status import Status


# The valid ``notification.email.security`` modes and the port each one defaults to.
_DEFAULT_SMTP_PORTS = {"starttls": 587, "ssl": 465, "none": 25}


@runtime_checkable
class Notifier(Protocol):
    """Protocol for notification backends."""

    def send(self, report: TransactionReport) -> None:
        """Send a notification for the given report."""
        ...


_NOTIFY_ON_VALUES = frozenset({"always", "failure", "never"})


def _validate_policy(
    notify_on: object,
    summary: object,
    summary_interval: object,
    summary_every_items: object,
    prefix: str,
) -> None:
    """Check one policy; ``prefix`` makes errors name the config key or field."""
    if not isinstance(notify_on, str):
        raise type_error(f"{prefix}notify_on", "str", notify_on)
    if notify_on not in _NOTIFY_ON_VALUES:
        raise value_error(
            f"{prefix}notify_on", "'always', 'failure' or 'never'", notify_on
        )
    if not isinstance(summary, bool):
        raise type_error(f"{prefix}summary", "bool", summary)
    if summary_interval is not None:
        if isinstance(summary_interval, bool) or not isinstance(
            summary_interval, (int, float)
        ):
            raise type_error(f"{prefix}summary_interval", "int | float", summary_interval)
        try:
            valid_interval = math.isfinite(summary_interval) and summary_interval > 0
        except OverflowError:  # an int too large for a float
            valid_interval = False
        if not valid_interval:
            raise value_error(
                f"{prefix}summary_interval", "finite number > 0", summary_interval
            )
    if summary_every_items is not None:
        if isinstance(summary_every_items, bool) or not isinstance(
            summary_every_items, int
        ):
            raise type_error(f"{prefix}summary_every_items", "int", summary_every_items)
        if summary_every_items < 1:
            raise value_error(
                f"{prefix}summary_every_items", "int >= 1", summary_every_items
            )
    if summary:
        return
    for key, value in (
        ("summary_interval", summary_interval),
        ("summary_every_items", summary_every_items),
    ):
        if value is not None:
            raise ValueError(f"{prefix}{key} requires {prefix}summary to be true")
    if notify_on == "never":
        raise ValueError(
            f"{prefix}notify_on = 'never' requires {prefix}summary to be true"
        )


@dataclass(frozen=True)
class NotificationPolicy:
    """Which item reports a notifier receives and whether it sends summaries."""

    notify_on: Literal["always", "failure", "never"] = "always"
    summary: bool = False
    summary_interval: float | None = None
    summary_every_items: int | None = None

    def __post_init__(self) -> None:
        _validate_policy(
            self.notify_on,
            self.summary,
            self.summary_interval,
            self.summary_every_items,
            "",
        )


def _policy_from_section(
    cfg: dict[str, object], section: str
) -> NotificationPolicy:
    notify_on = cfg.get("notify_on", "always")
    summary = cfg.get("summary", False)
    summary_interval = cfg.get("summary_interval")
    summary_every_items = cfg.get("summary_every_items")
    _validate_policy(
        notify_on,
        summary,
        summary_interval,
        summary_every_items,
        f"notification.{section}.",
    )
    return NotificationPolicy(
        notify_on=cast(Literal["always", "failure", "never"], notify_on),
        summary=cast(bool, summary),
        summary_interval=cast("float | None", summary_interval),
        summary_every_items=cast("int | None", summary_every_items),
    )


_NO_POLICY = object()


def _notifier_policy(notifier: Notifier) -> NotificationPolicy:
    policy = getattr(notifier, "policy", _NO_POLICY)
    if policy is _NO_POLICY:
        return NotificationPolicy()
    if not isinstance(policy, NotificationPolicy):
        raise TypeError(
            f"{type(notifier).__name__}.policy must be a NotificationPolicy"
        )
    if policy.summary and not callable(getattr(notifier, "send_summary", None)):
        raise TypeError(
            f"{type(notifier).__name__}.send_summary must be callable "
            "when policy.summary is true"
        )
    return policy


class EmailNotifier:
    """Sends transaction reports via SMTP.

    The SMTP password is read from the CredentialProvider via
    credentials.get("smtp_password") — never stored in config.

    Config section: [notification.email]
      host      (str, required)
      port      (int, default 587; 465 when security = "ssl"; 25 when
                 security = "none")
      from_addr (str, required)
      to_addrs  (list[str] or comma-separated str, required)
      attach_screenshots (bool, default true)
      security  (str, "starttls" (default), "ssl" (TLS from the first byte) or
                 "none" (no TLS))
      auth      (bool, default true: log in with the smtp_password credential;
                 false sends no login and never reads the credential)
      username  (str, default from_addr: the SMTP login identity; the sender
                 address and the From header stay from_addr; not allowed when
                 auth is false)

    Both TLS modes verify the server certificate and host name before any
    credential or message is sent; ``starttls`` raises when the server does
    not offer STARTTLS. ``security = "none"`` never encrypts and so requires
    ``auth = false``: a login is never sent without TLS.

    Screenshots referenced in the report are attached as files if they
    exist on disk and attach_screenshots is true. Missing or unreadable
    screenshot paths are skipped so notification delivery cannot depend on
    artifact file availability.
    """

    def __init__(
        self,
        config: dict[str, object],
        credentials: CredentialProvider,
    ) -> None:
        raw = config.get("notification", {})
        if not isinstance(raw, dict):
            raise type_error("notification", "dict", raw)
        cfg = raw.get("email", {})
        if not isinstance(cfg, dict):
            raise type_error("notification.email", "dict", cfg)

        host = cfg.get("host", "")
        if not isinstance(host, str):
            raise type_error("notification.email.host", "str", host)
        if not host:
            raise value_error("notification.email.host", "non-empty str", host)

        security = cfg.get("security", "starttls")
        if not isinstance(security, str):
            raise type_error("notification.email.security", "str", security)
        if security not in _DEFAULT_SMTP_PORTS:
            raise value_error(
                "notification.email.security", "'starttls', 'ssl' or 'none'", security
            )

        port = cfg.get("port", _DEFAULT_SMTP_PORTS[security])
        if isinstance(port, bool) or not isinstance(port, int):
            raise type_error("notification.email.port", "int", port)

        from_addr = cfg.get("from_addr", "")
        if not isinstance(from_addr, str):
            raise type_error("notification.email.from_addr", "str", from_addr)
        if not from_addr:
            raise value_error(
                "notification.email.from_addr", "non-empty str", from_addr
            )

        to_addrs_raw = cfg.get("to_addrs", "")
        if isinstance(to_addrs_raw, list):
            if any(not isinstance(a, str) for a in to_addrs_raw):
                raise type_error("notification.email.to_addrs", "list[str]", to_addrs_raw)
            to_addrs = [a for a in to_addrs_raw]
        elif isinstance(to_addrs_raw, str):
            to_addrs = [a.strip() for a in to_addrs_raw.split(",") if a.strip()]
        else:
            raise type_error(
                "notification.email.to_addrs",
                "list[str] or comma-separated str",
                to_addrs_raw,
            )
        if not to_addrs:
            raise value_error(
                "notification.email.to_addrs", "non-empty list[str]", to_addrs_raw
            )

        timeout = cfg.get("timeout", 30)
        if isinstance(timeout, bool) or not isinstance(timeout, int):
            raise type_error("notification.email.timeout", "int", timeout)
        if timeout <= 0:
            raise value_error("notification.email.timeout", "int > 0", timeout)

        auth = cfg.get("auth", True)
        if not isinstance(auth, bool):
            raise type_error("notification.email.auth", "bool", auth)

        # A defaulted username is not checked: a from_addr that smtplib cannot encode
        # fails at login, as in v0.4.1, instead of blaming a key nobody wrote.
        username = cfg.get("username", from_addr)
        username_configured = "username" in cfg
        if username_configured:
            if not isinstance(username, str):
                raise type_error("notification.email.username", "str", username)
            if not username or not username.isascii():
                raise value_error(
                    "notification.email.username", "non-empty ASCII str", username
                )

        attach_screenshots = cfg.get("attach_screenshots", True)
        if not isinstance(attach_screenshots, bool):
            raise type_error(
                "notification.email.attach_screenshots",
                "bool",
                attach_screenshots,
            )

        # Combinations come after every type and value check. Fixed text: the
        # message names the keys and never a configured value.
        if security == "none" and auth:
            raise ValueError(
                "notification.email.auth must be false when "
                "notification.email.security is 'none': a login is never sent "
                "without TLS"
            )
        if not auth and username_configured:
            raise ValueError(
                "notification.email.username must not be set when "
                "notification.email.auth is false: no login is sent"
            )

        self.host: str = host
        self.port: int = port
        self.timeout: int = timeout
        self.from_addr: str = from_addr
        self.security: str = security
        self.auth: bool = auth
        self.username: str = username
        self.to_addrs: list[str] = to_addrs
        self.attach_screenshots: bool = attach_screenshots
        self.policy = _policy_from_section(cfg, "email")
        self._credentials: CredentialProvider = credentials

    def send(self, report: TransactionReport) -> None:
        """Build and send an HTML email with optional screenshot attachments."""
        self._deliver(self._build_message(report))

    def send_summary(self, summary: RunSummaryReport) -> None:
        """Send one run summary without item screenshot attachments."""
        message = MIMEMultipart("alternative")
        message["Subject"] = _summary_subject(summary)
        message["From"] = self.from_addr
        message["To"] = ", ".join(self.to_addrs)
        message.attach(MIMEText(_render_summary_text(summary), "plain", "utf-8"))
        message.attach(MIMEText(_render_summary_html(summary), "html", "utf-8"))
        self._deliver(message)

    def _deliver(self, message: MIMEMultipart) -> None:
        password = self._read_password() if self.auth else None
        raw_message = message.as_string()
        login_forms = () if password is None else _login_forms(self.username, password)
        with redacting_errors(login_forms), self._connect() as smtp:
            if self.security == "starttls":
                # Raises SMTPNotSupportedError when the server does not offer it.
                smtp.starttls(context=ssl.create_default_context())
            if password is not None:
                smtp.login(self.username, password)
            smtp.sendmail(self.from_addr, self.to_addrs, raw_message)

    def _read_password(self) -> str:
        password = read_credential(self._credentials, "smtp_password")
        # smtplib cannot send a non-ASCII password, and its own error would print
        # the character.
        if not password.isascii():
            raise ValueError("credential 'smtp_password' must be ASCII")
        return password

    def _connect(self) -> smtplib.SMTP:
        if self.security == "ssl":
            return smtplib.SMTP_SSL(
                self.host,
                self.port,
                timeout=self.timeout,
                context=ssl.create_default_context(),
            )
        return smtplib.SMTP(self.host, self.port, timeout=self.timeout)

    def _build_message(self, report: TransactionReport) -> MIMEMultipart:
        report_payload = json.loads(render_json(report))
        transaction = report_payload["transaction"]
        assert isinstance(transaction, dict)

        msg = MIMEMultipart("mixed")
        msg["Subject"] = (
            f"rpacore [{transaction['status']}] {transaction['reference']}"
        )
        msg["From"] = self.from_addr
        msg["To"] = ", ".join(self.to_addrs)

        alt = MIMEMultipart("alternative")
        alt.attach(MIMEText(render_text(report), "plain", "utf-8"))
        alt.attach(MIMEText(render_html(report), "html", "utf-8"))
        msg.attach(alt)

        if self.attach_screenshots:
            steps = report_payload["steps"]
            assert isinstance(steps, list)
            _attach_screenshots(msg, steps)
        return msg


def _attach_screenshots(msg: MIMEMultipart, steps: list[object]) -> None:
    """Attach each distinct screenshot once, skipping files that cannot be read."""
    seen: set[str] = set()
    for step in steps:
        assert isinstance(step, dict)
        exceptions = step["exceptions"]
        assert isinstance(exceptions, list)
        for exc in exceptions:
            assert isinstance(exc, dict)
            path = exc.get("screenshot_path")
            if not isinstance(path, str) or not path or path in seen:
                continue
            seen.add(path)
            try:
                with open(path, "rb") as fh:
                    part = MIMEApplication(fh.read())
            except OSError:
                continue
            filename = os.path.basename(path)
            part["Content-Disposition"] = f'attachment; filename="{filename}"'
            msg.attach(part)


def _login_forms(username: str, password: str) -> tuple[str, ...]:
    """The forms of ``password`` an SMTP login sends, which a reply may repeat.

    LOGIN sends base64 of the password; PLAIN sends base64 of
    ``\\0username\\0password``.
    """
    return (
        password,
        *(
            base64.b64encode(sent.encode("utf-8")).decode("ascii")
            for sent in (password, f"\0{username}\0{password}")
        ),
    )


class WebhookNotifier:
    """Posts transaction reports as JSON to a webhook URL.

    Works with any endpoint that accepts rpacore's JSON POST. Slack incoming
    webhooks are untested.

    Config section: [notification.webhook]
      url                 (str or table, required): a URL, or
                          { credential = "<name>" } naming the credential that
                          holds it; a referenced URL must use https unless the
                          host is loopback, and ``url`` is then ""
      include_transaction (bool, default false)
      include_report      (bool, default false)
      headers             (table, optional): each entry is a plain string or
                          { credential = "<name>", prefix = "<text>" }
      hmac_secret         (table, optional): { credential = "<name>" }; the
                          credential is ``whsec_`` plus base64 of 24 to 64
                          bytes, and each POST is signed as Standard Webhooks

    A URL, header or signing secret that references a credential reads it from
    the optional ``credentials`` provider on every send, never at construction.

    Only http and https URLs are accepted. Private, loopback, and link-local
    hosts are allowed because webhook URLs are trusted operator configuration.
    """

    def __init__(
        self,
        config: dict[str, object],
        credentials: CredentialProvider | None = None,
    ) -> None:
        raw = config.get("notification", {})
        if not isinstance(raw, dict):
            raise type_error("notification", "dict", raw)
        cfg = raw.get("webhook", {})
        if not isinstance(cfg, dict):
            raise type_error("notification.webhook", "dict", cfg)

        url = cfg.get("url", "")
        url_reference: CredentialReference | None = None
        parsed: urllib.parse.ParseResult | None = None
        if isinstance(url, dict):
            url_reference = parse_secret_reference(url, URL_SETTING)
            url = ""
        elif not isinstance(url, str):
            raise TypeError(
                f"{URL_SETTING} must be a string or a table with a 'credential' key"
            )
        elif not url:
            raise value_error(URL_SETTING, "non-empty str", url)
        else:
            parsed = split_url(url)
            if (
                parsed is None
                or parsed.scheme not in {"http", "https"}
                or not parsed.netloc
            ):
                raise _refused_url("http or https URL")
            if parsed.username or parsed.password:
                raise _refused_url("URL without embedded credentials")

        timeout = cfg.get("timeout", 30)
        if isinstance(timeout, bool) or not isinstance(timeout, int):
            raise type_error("notification.webhook.timeout", "int", timeout)
        if timeout <= 0:
            raise value_error("notification.webhook.timeout", "int > 0", timeout)

        include_transaction = cfg.get("include_transaction", False)
        if not isinstance(include_transaction, bool):
            raise type_error(
                "notification.webhook.include_transaction",
                "bool",
                include_transaction,
            )
        include_report = cfg.get("include_report", False)
        if not isinstance(include_report, bool):
            raise type_error(
                "notification.webhook.include_report",
                "bool",
                include_report,
            )

        headers = parse_headers(cfg.get("headers", {}))

        signing_raw = cfg.get("hmac_secret")
        signing: CredentialReference | None = None
        if "hmac_secret" in cfg:
            signing = parse_secret_reference(signing_raw, HMAC_SETTING)

        references_credential = any(
            isinstance(entry, CredentialReference) for entry in headers.values()
        )
        if references_credential and is_cleartext_remote_url(url):
            raise ValueError(
                "notification.webhook.url must use https when "
                "notification.webhook.headers references a credential, "
                "unless the host is localhost or a loopback address"
            )
        if (references_credential or signing is not None) and credentials is None:
            raise ValueError(
                "notification.webhook.headers or notification.webhook.hmac_secret "
                "references a credential, so WebhookNotifier needs the "
                "credentials argument"
            )
        if url_reference is not None and credentials is None:
            raise ValueError(
                f"{URL_SETTING} references a credential, so WebhookNotifier "
                "needs the credentials argument"
            )

        self.url: str = url
        self.timeout: int = timeout
        self.include_transaction: bool = include_transaction
        self.include_report: bool = include_report
        self._headers: dict[str, str | CredentialReference] = headers
        self._signing: CredentialReference | None = signing
        self._url_reference: CredentialReference | None = url_reference
        # Only reachable for loopback: the https rule above refuses the rest.
        self._bypass_proxy: bool = (
            references_credential and parsed is not None and parsed.scheme == "http"
        )
        self.policy = _policy_from_section(cfg, "webhook")
        self._credentials: CredentialProvider | None = credentials

    def send(self, report: TransactionReport) -> None:
        """POST a JSON payload to the configured webhook URL."""
        self._post(self._build_body(report))

    def send_summary(self, summary: RunSummaryReport) -> None:
        """POST one immutable run summary through the item request path."""
        payload = {
            "type": "run_summary",
            "summary": _summary_payload(summary),
            "text": _render_summary_text(summary),
        }
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self._post(data)

    def _post(self, data: bytes) -> None:
        headers, secrets = resolve_headers(self._headers, self._credentials)
        if self._signing is not None:
            assert self._credentials is not None  # checked by the constructor
            signing_secret = read_credential(self._credentials, self._signing.name)
            secrets += (signing_secret,)
            # One clock read per attempt: a retry sends the same id, derived
            # from the same bytes, with a timestamp of its own.
            headers |= signature_headers(
                signing_secret,
                self._signing.name,
                message_id(data),
                data,
                int(time.time()),
            )
        url, subject, bypass_proxy = self.url, URL_SETTING, self._bypass_proxy
        if self._url_reference is not None:
            assert self._credentials is not None  # checked by the constructor
            name = self._url_reference.name
            url = read_credential(self._credentials, name)
            # http passes the check only for loopback, which no proxy serves.
            bypass_proxy = check_credential_url(url, name).scheme == "http"
            subject = f"credential '{name}'"
        req = webhook_request(
            url, data, {"Content-Type": "application/json", **headers}, subject
        )
        secrets += url_secrets(url, req)
        with redacting_errors(secrets), open_without_redirects(
            req, timeout=self.timeout, bypass_proxy=bypass_proxy,
        ) as resp:
            resp.read()

    def _build_body(self, report: TransactionReport) -> bytes:
        report_payload = json.loads(render_json(report))
        transaction = report_payload["transaction"]
        assert isinstance(transaction, dict)
        artifacts = report_payload["artifacts"]
        assert isinstance(artifacts, list)
        payload = {
            "transaction_id": transaction["id"],
            "reference": transaction["reference"],
            "status": transaction["status"],
            "retry_count": transaction["retry_count"],
            "generated_at": report_payload["generated_at"],
            "metadata": transaction["metadata"],
            "artifacts": artifacts,
            "text": render_text(report),
        }
        transaction_record = report_payload["transaction_record"]
        if self.include_transaction and transaction_record:
            payload["transaction"] = transaction_record
        if self.include_report:
            payload["report"] = report_payload
        return json.dumps(payload).encode("utf-8")


def _refused_url(expected: str) -> ValueError:
    """Refuse a plain ``url`` without printing it: the URL can be the credential."""
    return ValueError(
        f"{URL_SETTING} expected {expected}; got str value=<value not shown>"
    )


def _retryable_notification_error(error: Exception) -> bool:
    """Recognize temporary transport failures without guessing from messages."""
    if isinstance(error, urllib.error.HTTPError):
        return error.code in {408, 429, 500, 502, 503, 504}
    if isinstance(error, smtplib.SMTPResponseException):
        return 400 <= error.smtp_code < 500
    if isinstance(error, smtplib.SMTPRecipientsRefused):
        return bool(error.recipients) and all(
            400 <= code < 500 for code, _ in error.recipients.values()
        )
    if isinstance(error, smtplib.SMTPServerDisconnected):
        return True
    reason = error.reason if isinstance(error, urllib.error.URLError) else error
    return isinstance(reason, (TimeoutError, ConnectionError)) or (
        isinstance(reason, socket.gaierror) and reason.errno == socket.EAI_AGAIN
    )


def _send_with_retries(
    notifier: Notifier,
    send: Callable[[], None],
    *,
    kind: str,
    log: logging.Logger,
    on_failure: Callable[[str], None] | None,
) -> None:
    notifier_name = type(notifier).__name__
    attempt = 1
    try:
        for attempt in range(1, 4):
            try:
                send()
            except MemoryError:
                raise
            except Exception as exc:
                if isinstance(exc, urllib.error.HTTPError):
                    exc.close()
                if attempt == 3 or not _retryable_notification_error(exc):
                    raise
                log.warning(
                    "Notifier %s failed on attempt %s/3; retrying in %s seconds",
                    notifier_name, attempt, attempt,
                    extra={
                        "event": "notifier_retry", "notifier": notifier_name,
                        "notification_kind": kind,
                        "attempt": attempt, "max_attempts": 3,
                        "wait_seconds": attempt,
                    },
                )
                time.sleep(attempt)
            else:
                break
    except MemoryError:
        raise
    except Exception:
        log.exception(
            "Notifier %s failed; swallowing to protect transaction outcome",
            notifier_name,
            extra={
                "event": "notifier_error", "notifier": notifier_name,
                "notification_kind": kind,
                "attempt": attempt, "max_attempts": 3,
            },
        )
        if on_failure is not None:
            try:
                on_failure(notifier_name)
            except MemoryError:
                raise
            except Exception:
                log.exception(
                    "Notification failure callback raised; swallowing to protect transaction outcome",
                    extra={"event": "notifier_failure_callback_error", "notifier": notifier_name},
                )


def _send_item(
    notifier: Notifier,
    report: TransactionReport,
    *,
    log: logging.Logger,
    on_failure: Callable[[str], None] | None,
) -> None:
    """Send one item report, every attempt from its own snapshot."""
    _send_with_retries(
        notifier,
        lambda: notifier.send(_snapshot_report(report)),
        kind="item",
        log=log,
        on_failure=on_failure,
    )


def _dispatch_item(
    targets: list[Notifier],
    report: TransactionReport,
    *,
    log: logging.Logger,
    on_failure: Callable[[str], None] | None,
) -> None:
    for notifier in targets:
        _send_item(notifier, report, log=log, on_failure=on_failure)


def _send_summary(
    notifier: Notifier,
    summary: RunSummaryReport,
    *,
    log: logging.Logger,
    on_failure: Callable[[str], None] | None,
) -> None:
    """Send a summary only to the notifier that owns its window."""
    _send_with_retries(
        notifier,
        lambda: getattr(notifier, "send_summary")(summary),
        kind="summary",
        log=log,
        on_failure=on_failure,
    )


def dispatch(
    notifiers: list[Notifier],
    report: TransactionReport,
    *,
    logger: logging.Logger | None = None,
    on_failure: Callable[[str], None] | None = None,
) -> None:
    """Send a report through notifiers whose policy selects its status.

    Temporary transport failures get at most three attempts, with waits of
    1 then 2 seconds. Every attempt receives an isolated snapshot. Delivery
    is best-effort: retries may duplicate notifications, and process exit or
    exhaustion may lose them. Direct notifier.send calls remain single-shot.
    Terminal failures are logged and swallowed. When supplied, on_failure
    receives the failed notifier class name once after terminal logging.
    The transaction outcome is never affected by notification failures.
    """
    log = logger if logger is not None else get_logger()
    # Every policy is checked before any notifier sends (NPL-23).
    policies = [(notifier, _notifier_policy(notifier)) for notifier in notifiers]
    wanted = {"always", "failure"} if report.status is Status.FAILED else {"always"}
    targets = [notifier for notifier, policy in policies if policy.notify_on in wanted]
    _dispatch_item(targets, report, log=log, on_failure=on_failure)


def build_notifiers(
    config: dict[str, object],
    credentials: CredentialProvider,
) -> list[Notifier]:
    """Construct notifiers from config. Missing sections produce no notifier.

    Returns a list containing whichever notifiers are configured.
    An absent [notification.email] or [notification.webhook] section is a no-op.
    """
    notifiers: list[Notifier] = []
    notification = config.get("notification", {})
    if not isinstance(notification, dict):
        return notifiers

    if "email" in notification:
        notifiers.append(EmailNotifier(config, credentials))
    if "webhook" in notification:
        notifiers.append(WebhookNotifier(config, credentials))

    return notifiers
