"""Static configuration discovery and privacy-bounded advisory diagnostics."""

from __future__ import annotations

import os
from collections import Counter
from dataclasses import dataclass
from difflib import get_close_matches
from pathlib import Path

from rpacore._config_env import PREFIX, StaticCredentials
from rpacore._doctor_check import FAIL, NOT_APPLICABLE, PASS, WARNING, DoctorCheck, input_failure
from rpacore._doctor_errors import input_error_details
from rpacore._notify_transport import is_cleartext_remote_url
from rpacore.config import _DEFAULTS, _load_config
from rpacore.manifest import ProjectManifest
from rpacore.notify import EmailNotifier, WebhookNotifier


# Advisory vocabulary follows these consumers; this is not a validation schema.
# Root: config._validate; queue: SqliteQueue.__init__; notification: build_notifiers;
# email/webhook: EmailNotifier.__init__/WebhookNotifier.__init__.
_CONTEXT_KEYS = {
    "": (*_DEFAULTS, "queue", "notification"),
    "queue": ("db_path", "lease_timeout", "max_retries", "retry_delay", "retry_backoff"),
    "notification": ("email", "webhook"),
    "notification.email": ("host", "port", "from_addr", "to_addrs", "timeout", "attach_screenshots", "security", "auth", "username", "notify_on", "summary", "summary_interval", "summary_every_items"),
    "notification.webhook": ("url", "timeout", "include_transaction", "include_report", "headers", "hmac_secret", "notify_on", "summary", "summary_interval", "summary_every_items"),
}


@dataclass(frozen=True)
class _TypoAdvisory:
    suggested_key: str
    count: int

    def to_dict(self) -> dict[str, object]:
        return {"code": "possible_framework_key_typo", "suggested_key": self.suggested_key, "count": self.count}

    def explanation(self) -> str:
        return f"Inspect {self.count} unrecognized key(s) near {self.suggested_key} for a possible typo"


def _typo_advisories(source: dict[str, object]) -> list[_TypoAdvisory]:
    suggestions: Counter[str] = Counter()
    for context, names in _CONTEXT_KEYS.items():
        section: object = source
        for part in context.split(".") if context else ():
            section = section.get(part) if isinstance(section, dict) else None
        if not isinstance(section, dict):
            continue
        for key in section:
            if key in names:
                continue
            # ponytail: heuristic may flag intentional app keys; use a separately
            # scoped declaration contract only if nonfatal guidance proves insufficient.
            matches = get_close_matches(key, sorted(names), n=1, cutoff=0.80)
            if matches:
                target = f"{context}.{matches[0]}" if context else matches[0]
                suggestions[target] += 1
    return [
        _TypoAdvisory(suggested_key=target, count=suggestions[target])
        for target in sorted(suggestions)
    ]


def _notification_sections(source: dict[str, object]) -> dict[str, object]:
    notification = source.get("notification")
    return notification if isinstance(notification, dict) else {}


def _cleartext_advisories(source: dict[str, object]) -> list[str]:
    sections = _notification_sections(source)
    settings: list[str] = []
    email = sections.get("email")
    if isinstance(email, dict) and email.get("security") == "none":
        settings.append("notification.email.security")
    webhook = sections.get("webhook")
    if isinstance(webhook, dict):
        url = webhook.get("url")
        if isinstance(url, str) and is_cleartext_remote_url(url):
            settings.append("notification.webhook.url")
    return settings


def _invalid_sections(source: dict[str, object]) -> list[str]:
    """Name each present section that build_notifiers would reject, without its message."""
    sections = _notification_sections(source)
    invalid: list[str] = []
    for name, notifier_class in (("email", EmailNotifier), ("webhook", WebhookNotifier)):
        if name not in sections:
            continue
        try:
            # The constructors open no connection and read no credential.
            notifier_class(source, StaticCredentials())
        except (TypeError, ValueError):
            # The message is dropped on purpose: it can hold a configured value.
            invalid.append(f"notification.{name}")
    return invalid


def _config_failure(exc: Exception) -> DoctorCheck:
    """Report a refused override by cause and variable names; drop every value."""
    variables = getattr(exc, "variables", None)
    if variables:
        cause = str(input_error_details(exc)["cause"])
        names = list(variables)
        return DoctorCheck(
            "project.config",
            FAIL,
            f"Configuration environment override: {cause} ({', '.join(names)}); "
            "check each variable's name and value",
            {"cause": cause, "variables": names},
        )
    return input_failure("project.config", "Configuration file", exc)


def discover_config(
    *,
    config_path: str | None,
    manifest: ProjectManifest | None,
) -> tuple[dict[str, object] | None, list[DoctorCheck]]:
    environ = dict(os.environ)
    has_overrides = any(name.upper().startswith(PREFIX) for name in environ)
    explicit = config_path is not None
    candidate: Path | None = None
    if config_path is not None:
        candidate = Path(config_path)
    elif manifest is not None:
        candidate = manifest.project_dir / "config.toml"
    if candidate is None:
        return None, [DoctorCheck("project.config", NOT_APPLICABLE, "No configuration file selected")]
    try:
        candidate.stat()
    except FileNotFoundError as exc:
        if explicit:
            return None, [input_failure("project.config", "Configuration file", exc)]
        if not has_overrides:
            return None, [DoctorCheck("project.config", NOT_APPLICABLE, "No configuration file selected")]
        try:
            loaded = _load_config(candidate, environ=environ)
        except Exception as exc:
            return None, [_config_failure(exc)]
        count = len(loaded.overrides)
        return loaded.config, [DoctorCheck(
            "project.config",
            PASS,
            f"No configuration file; {count} environment override(s) apply to the defaults",
            {"overrides": list(loaded.overrides)},
        )]
    except Exception as exc:
        return None, [input_failure("project.config", "Configuration file", exc)]
    try:
        loaded = _load_config(candidate, require_file=True, environ=environ)
    except Exception as exc:
        return None, [_config_failure(exc)]
    config, source, overrides = loaded.config, loaded.source, loaded.overrides
    queue = config.get("queue")
    if queue is not None and not isinstance(queue, dict):
        return None, [input_failure("project.config", "Configuration file", TypeError())]
    typos = _typo_advisories(source)
    advisories = [typo.to_dict() for typo in typos]
    explanations = [typo.explanation() for typo in typos]
    if manifest is not None and ("transaction_db_path" in source or "transaction_db_path" in overrides):
        if Path(str(config["transaction_db_path"])).resolve() != Path(manifest.transaction_db_path).resolve():
            advisories.append({"code": "transaction_path_mismatch"})
            explanations.append(
                "Explicit config transaction path differs from the manifest; generated/CLI-managed projects use "
                "manifest storage, while library applications choose their storage explicitly"
            )
    for setting in _cleartext_advisories(config):
        advisories.append({"code": "notification_cleartext_transport", "setting": setting})
        explanations.append(f"{setting} sends notification content without encryption")
    for setting in _invalid_sections(config):
        advisories.append({"code": "notification_section_invalid", "setting": setting})
        explanations.append(f"{setting} would be rejected when notifiers are built")
    details: dict[str, object] = {}
    if advisories:
        details["advisories"] = advisories
    if overrides:
        details["overrides"] = list(overrides)
    suffix = f"; {len(overrides)} environment override(s) apply" if overrides else ""
    if not advisories:
        return config, [DoctorCheck("project.config", PASS, f"Configuration file is valid{suffix}", details)]
    return config, [DoctorCheck(
        "project.config", WARNING, "; ".join(explanations) + suffix, details,
    )]
