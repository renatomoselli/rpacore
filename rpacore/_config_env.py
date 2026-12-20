"""Environment override rule for rpacore configuration."""

from __future__ import annotations

import re
import tomllib
from collections.abc import Callable, Mapping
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

_NOT_SHOWN = "<value not shown>"

_MESSAGE_TAIL = re.compile(r"^(?P<key>[\w.]+) expected (?P<rule>.+?); got \w+ value=")


class OverrideTypeError(TypeError):
    """A refused override reported as a TypeError, carrying its variable names."""

    def __init__(self, message: str, variables: tuple[str, ...]) -> None:
        super().__init__(message)
        self.variables = variables


class OverrideValueError(ValueError):
    """A refused override reported as a ValueError, carrying its variable names."""

    def __init__(self, message: str, variables: tuple[str, ...]) -> None:
        super().__init__(message)
        self.variables = variables


def variable_name(setting: str) -> str:
    """Return the environment variable name for a dotted setting path."""
    return PREFIX + setting.upper().replace(".", "__")


_SETTING_BY_VARIABLE: Mapping[str, str] = {
    variable_name(setting): setting for setting in SETTINGS
}


def is_reserved(name: str) -> bool:
    """Return whether an environment name falls under the reserved prefix."""
    return name.upper().startswith(PREFIX)


def resolve_path_value(base: Path, value: str) -> str:
    """Resolve a relative path against base, keeping blank, memory and absolute values."""
    if not value.strip() or value.strip() == ":memory:":
        return value
    path = Path(value)
    if path.is_absolute():
        return value
    return str(base / path)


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
    prefixed = [name for name in environ if is_reserved(name)]
    unknown = sorted(name for name in prefixed if name not in _SETTING_BY_VARIABLE)
    if unknown:
        raise OverrideValueError(
            f"unknown environment variable(s) {', '.join(unknown)}; "
            f"the {PREFIX} prefix is reserved for documented settings",
            tuple(unknown),
        )
    overrides = []
    for name in prefixed:
        setting = _SETTING_BY_VARIABLE[name]
        kind = SETTINGS[setting]
        raw = environ[name]
        overrides.append(
            Override(
                setting=setting,
                variable=name,
                kind=kind,
                value=_parse_value(name, kind, raw),
                raw=raw,
            )
        )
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
        if override.kind == "path":
            # Blank and :memory: values stay as given for validation to refuse.
            section[parts[-1]] = resolve_path_value(config_dir, override.raw)
        else:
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


def _refused(variable: str, kind: Kind) -> OverrideValueError:
    return OverrideValueError(
        f"{variable} expects a TOML {kind} literal such as {_EXAMPLES[kind]}; "
        "the value is not shown",
        (variable,),
    )


def _scrub(
    text: str, overrides: tuple[Override, ...], *, whole_tokens: bool
) -> str:
    for override in overrides:
        if override.kind not in ("text", "path") or not override.raw.strip():
            continue
        text = text.replace(repr(override.raw), _NOT_SHOWN)
        if whole_tokens:
            pattern = rf"(?<!\w){re.escape(override.raw)}(?!\w)"
            text = re.sub(pattern, lambda _match: _NOT_SHOWN, text)
        else:
            text = text.replace(override.raw, _NOT_SHOWN)
    return text


def redacted(
    exc: TypeError | ValueError, scope_overrides: tuple[Override, ...]
) -> OverrideTypeError | OverrideValueError:
    """Rebuild a validation failure with the value removed and its variable named.

    A ``<key> expected <rule>; got <type> value=<repr>`` message keeps only its
    key and rule; a rule that quotes the value as a whole token (``not
    :memory:``) has it scrubbed, but a value inside a word of the rule
    (``WARN`` in ``WARNING``) leaves the word intact. Any other message has
    every occurrence of a text or path override's raw value scrubbed.
    """
    message = str(exc)
    match = _MESSAGE_TAIL.match(message)
    key = match.group("key") if match else None
    if match:
        rule = _scrub(match.group("rule"), scope_overrides, whole_tokens=True)
        message = f"{key} expected {rule}"
    else:
        message = _scrub(message, scope_overrides, whole_tokens=False)
    by_setting = {override.setting: override.variable for override in scope_overrides}
    variables = tuple(sorted(by_setting.values()))
    if key is not None and key in by_setting:
        prefix = f"{by_setting[key]}: "
    else:
        prefix = f"with environment overrides {', '.join(variables)}: "
    error_type = OverrideTypeError if isinstance(exc, TypeError) else OverrideValueError
    return error_type(f"{prefix}{message}; the value is not shown", variables)


class StaticCredentials:
    """Stand-in provider for static checks: validation reads no credential."""

    def get(self, name: str) -> str:
        raise AssertionError("notifier constructors must not read a credential")


def _scope_overrides(
    overrides: tuple[Override, ...], scope: str
) -> tuple[Override, ...]:
    return tuple(
        override for override in overrides if override.setting.startswith(f"{scope}.")
    )


def validate_touched_sections(
    config: dict[str, object], overrides: tuple[Override, ...]
) -> None:
    """Check each overridden section whole with the rules its consumer applies."""
    if not overrides:
        return
    # Imported here so importing rpacore.config stays light.
    from rpacore.notify import EmailNotifier, WebhookNotifier
    from rpacore.queue import queue_settings

    def check_queue() -> None:
        queue = config["queue"]
        assert isinstance(queue, dict)  # apply_overrides created or checked it
        queue_settings(queue)

    checks: tuple[tuple[str, Callable[[], object]], ...] = (
        ("queue", check_queue),
        ("notification.email", lambda: EmailNotifier(config, StaticCredentials())),
        ("notification.webhook", lambda: WebhookNotifier(config, StaticCredentials())),
    )
    for scope, check in checks:
        scoped = _scope_overrides(overrides, scope)
        if not scoped:
            continue
        try:
            check()
        except (TypeError, ValueError) as exc:
            raise redacted(exc, scoped) from None
