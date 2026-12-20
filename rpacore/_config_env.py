"""Environment override rule for rpacore configuration."""

from __future__ import annotations

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from rpacore._validation import type_error

PREFIX = "RPACORE__"

Kind = Literal["text", "path", "integer", "number", "boolean"]

SETTINGS: Mapping[str, Kind] = {
    "max_retries": "integer",
    "retry_delay": "number",
    "retry_backoff": "number",
    "log_level": "text",
    "log_format": "text",
    "transaction_db_path": "path",
    "screenshot_dir": "path",
    "credential_provider": "text",
    "queue.db_path": "path",
    "queue.lease_timeout": "integer",
    "queue.max_retries": "integer",
    "queue.retry_delay": "number",
    "queue.retry_backoff": "number",
    "notification.email.host": "text",
    "notification.email.port": "integer",
    "notification.email.from_addr": "text",
    "notification.email.to_addrs": "text",
    "notification.email.timeout": "integer",
    "notification.email.attach_screenshots": "boolean",
    "notification.email.security": "text",
    "notification.email.auth": "boolean",
    "notification.email.username": "text",
    "notification.email.notify_on": "text",
    "notification.email.summary": "boolean",
    "notification.email.summary_interval": "number",
    "notification.email.summary_every_items": "integer",
    "notification.webhook.url": "text",
    "notification.webhook.timeout": "integer",
    "notification.webhook.include_transaction": "boolean",
    "notification.webhook.include_report": "boolean",
    "notification.webhook.notify_on": "text",
    "notification.webhook.summary": "boolean",
    "notification.webhook.summary_interval": "number",
    "notification.webhook.summary_every_items": "integer",
}

_EXAMPLES: Mapping[str, str] = {"integer": "3", "number": "2.5", "boolean": "true"}


def variable_name(setting: str) -> str:
    """Return the environment variable name for a dotted setting path."""
    return PREFIX + setting.upper().replace(".", "__")


@dataclass(frozen=True)
class Override:
    setting: str
    variable: str
    kind: Kind
    value: object
    raw: str


def check_environ(environ: object) -> None:
    """Refuse an environ that is not a mapping of str to str."""
    if not isinstance(environ, Mapping):
        raise TypeError(
            f"environ expected a mapping of str to str; got {type(environ).__name__}"
        )
    for key, value in environ.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise TypeError(
                "environ expected str keys and values; "
                f"got {type(key).__name__} key and {type(value).__name__} value"
            )


def read_overrides(environ: Mapping[str, str]) -> tuple[Override, ...]:
    """Parse every RPACORE__ variable, refusing names outside the allowlist."""
    by_variable = {variable_name(setting): setting for setting in SETTINGS}
    prefixed = [name for name in environ if name.upper().startswith(PREFIX)]
    unknown = sorted(name for name in prefixed if name not in by_variable)
    if unknown:
        raise ValueError(
            f"unknown environment variable(s) {', '.join(unknown)}; "
            f"the {PREFIX} prefix is reserved for documented settings"
        )
    overrides = [
        Override(
            setting=by_variable[name],
            variable=name,
            kind=SETTINGS[by_variable[name]],
            value=_parse_value(name, SETTINGS[by_variable[name]], environ[name]),
            raw=environ[name],
        )
        for name in prefixed
    ]
    return tuple(sorted(overrides, key=lambda override: override.setting))


def apply_overrides(
    config: dict[str, object],
    overrides: tuple[Override, ...],
    *,
    config_dir: Path,
) -> None:
    """Write each override at its dotted path, creating missing sections."""
    for override in overrides:
        parts = override.setting.split(".")
        section = config
        for index, part in enumerate(parts[:-1]):
            child = section.get(part)
            if child is None:
                child = {}
                section[part] = child
            elif not isinstance(child, dict):
                raise type_error(".".join(parts[: index + 1]), "dict", child)
            section = child
        section[parts[-1]] = override.value


def _parse_value(variable: str, kind: Kind, raw: str) -> object:
    if kind in ("text", "path"):
        return raw
    if raw != raw.strip() or "#" in raw or "\n" in raw or "\r" in raw:
        raise _refused(variable, kind)
    try:
        parsed = tomllib.loads("v = " + raw)
    except ValueError:
        raise _refused(variable, kind) from None
    value = parsed.get("v")
    if set(parsed) != {"v"} or not _matches_kind(kind, value):
        raise _refused(variable, kind)
    return value


def _matches_kind(kind: Kind, value: object) -> bool:
    if kind == "integer":
        return type(value) is int
    if kind == "number":
        return type(value) in (int, float)
    if kind == "boolean":
        return type(value) is bool
    return True


def _refused(variable: str, kind: Kind) -> ValueError:
    return ValueError(
        f"{variable} expects a TOML {kind} literal such as {_EXAMPLES[kind]}; "
        "the value is not shown"
    )
