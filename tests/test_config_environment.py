"""Tests for RPACORE__ environment overrides."""

from __future__ import annotations

import inspect
import json
import math
import socket
import tomllib
import traceback
from collections.abc import Callable, Mapping
from pathlib import Path

import pytest

import rpacore._purge_cli as purge_cli
from rpacore._config_env import (
    SETTINGS,
    OverrideTypeError,
    StaticCredentials,
    apply_overrides,
    read_overrides,
    variable_name,
)
from rpacore._doctor_config import _CONTEXT_KEYS
from rpacore.cli import main as cli_main
from rpacore.config import _load_config, load_config
from rpacore.credentials import EnvCredentialProvider
from rpacore.notify import EmailNotifier, WebhookNotifier, build_notifiers
from rpacore.persistence import save_transaction
from rpacore.queue import QueueItem, SqliteQueue
from rpacore.transaction import Transaction

MARKER = "secret-7f3a"
INVALID_TOML = "this is not TOML [\n"


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


# ENV-01


@pytest.mark.parametrize(
    ("file_text", "environ", "check"),
    [
        pytest.param(
            'log_level = "INFO"\n[queue]\nlease_timeout = 30\ndb_path = "queue.db"\n',
            {"RPACORE__LOG_LEVEL": "debug"},
            lambda config, root: config["log_level"] == "DEBUG",
            id="ENV-01-file",
        ),
        pytest.param(
            "[queue]\nlease_timeout = 30\n",
            {"RPACORE__MAX_RETRIES": "4"},
            lambda config, root: config["max_retries"] == 4,
            id="ENV-01-default",
        ),
        pytest.param(
            '[queue]\nlease_timeout = 30\ndb_path = "queue.db"\nmax_retries = 3\n',
            {"RPACORE__QUEUE__LEASE_TIMEOUT": "60"},
            lambda config, root: config["queue"]
            == {
                "lease_timeout": 60,
                "db_path": str(root.resolve() / "queue.db"),
                "max_retries": 3,
            },
            id="ENV-01-section",
        ),
    ],
)
def test_env_01_override_wins_over_file_and_default(
    tmp_path: Path,
    file_text: str,
    environ: Mapping[str, str],
    check: Callable[[dict[str, object], Path], bool],
) -> None:
    path = _write(tmp_path / "config.toml", file_text)

    config = load_config(path, environ=environ)

    assert check(config, tmp_path)


# ENV-08


@pytest.mark.parametrize(
    "environ",
    [
        pytest.param({"RPACORE__NOPE": MARKER}, id="ENV-08-unknown"),
        pytest.param({"rpacore__log_level": MARKER}, id="ENV-08-lowercase"),
        pytest.param({"RPACORE__": MARKER}, id="ENV-08-prefix-only"),
        pytest.param({"RPACORE___LOG_LEVEL": MARKER}, id="ENV-08-triple-underscore"),
        pytest.param(
            {"RPACORE__ZED": MARKER, "RPACORE__ALPHA": MARKER},
            id="ENV-08-sorted",
        ),
    ],
)
def test_env_08_unknown_prefixed_names_refused(
    tmp_path: Path, environ: Mapping[str, str]
) -> None:
    path = _write(tmp_path / "config.toml", INVALID_TOML)

    with pytest.raises(ValueError) as excinfo:
        load_config(path, environ=environ)

    message = str(excinfo.value)
    assert "reserved for documented settings" in message
    for name in environ:
        assert name in message
    if len(environ) > 1:
        assert "RPACORE__ALPHA, RPACORE__ZED" in message
    assert MARKER not in message


# ENV-09


@pytest.mark.parametrize(
    "environ",
    [
        pytest.param({"RPACORE_CRED_SMTP_PASSWORD": MARKER}, id="ENV-09-credential"),
        pytest.param({"RPACORE_LOG_LEVEL": MARKER}, id="ENV-09-single-underscore"),
        pytest.param({"PATH": MARKER}, id="ENV-09-unrelated"),
    ],
)
def test_env_09_other_names_ignored(
    tmp_path: Path, environ: Mapping[str, str]
) -> None:
    path = _write(tmp_path / "config.toml", 'log_level = "INFO"\nmax_retries = 2\n')

    assert load_config(path, environ=environ) == load_config(path, environ={})


# ENV-10


@pytest.mark.parametrize(
    "content",
    [
        pytest.param(None, id="ENV-10-missing-file"),
        pytest.param("SAMPLE", id="ENV-10-sample"),
        pytest.param(
            '[application]\nprivate_key = "kept"\nmax_retry = 3\n',
            id="ENV-10-custom-keys",
        ),
        pytest.param("max_retries = -1\n", id="ENV-10-invalid-file"),
    ],
)
def test_env_10_no_override_matches_empty_environ(
    tmp_path: Path, content: str | None
) -> None:
    path = tmp_path / "config.toml"
    if content == "SAMPLE":
        sample = Path(__file__).resolve().parents[1] / "config.toml"
        path.write_text(sample.read_text(encoding="utf-8"), encoding="utf-8")
    elif content is not None:
        path.write_text(content, encoding="utf-8")

    try:
        expected = load_config(path)
    except Exception as exc:  # the same error type and message must come back
        with pytest.raises(type(exc)) as excinfo:
            load_config(path, environ={})
        assert str(excinfo.value) == str(exc)
        with pytest.raises(type(exc)):
            _load_config(path)
    else:
        assert load_config(path, environ={}) == expected
        assert _load_config(path).overrides == ()


def test_env_10_unresolvable_missing_path_keeps_defaults(tmp_path: Path) -> None:
    # Path.exists() reports such a path as missing; resolving it would raise.
    unresolvable = tmp_path / "bad\0dir" / "config.toml"

    assert load_config(unresolvable) == load_config(tmp_path / "missing.toml")


# ENV-15


def _signature_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    parameter = inspect.signature(load_config).parameters["environ"]
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default is None


def _call_time_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _write(tmp_path / "config.toml", 'log_level = "INFO"\n')

    before = load_config(path)
    monkeypatch.setenv("RPACORE__LOG_LEVEL", "DEBUG")
    after = load_config(path)

    assert before["log_level"] == "INFO"
    assert after["log_level"] == "DEBUG"


def _empty_disables_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _write(tmp_path / "config.toml", 'log_level = "INFO"\n')
    monkeypatch.setenv("RPACORE__LOG_LEVEL", "DEBUG")

    assert load_config(path, environ={})["log_level"] == "INFO"
    assert load_config(path)["log_level"] == "DEBUG"


def _assert_environ_type_error(tmp_path: Path, environ: object) -> None:
    path = _write(tmp_path / "config.toml", INVALID_TOML)

    with pytest.raises(TypeError, match="environ"):
        load_config(path, environ=environ)  # type: ignore[arg-type]  # ENV-15: deliberately not a Mapping[str, str]


def _not_mapping_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _assert_environ_type_error(tmp_path, [("RPACORE__LOG_LEVEL", "DEBUG")])


def _non_str_key_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _assert_environ_type_error(tmp_path, {1: "DEBUG"})


def _non_str_value_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _assert_environ_type_error(tmp_path, {"RPACORE__LOG_LEVEL": b"DEBUG"})


_ENVIRON_CASES: dict[
    str, Callable[[Path, pytest.MonkeyPatch], None]
] = {
    "ENV-15-signature": _signature_case,
    "ENV-15-reads-os-environ-at-call": _call_time_case,
    "ENV-15-empty-disables": _empty_disables_case,
    "ENV-15-not-mapping": _not_mapping_case,
    "ENV-15-non-str-key": _non_str_key_case,
    "ENV-15-non-str-value": _non_str_value_case,
}


@pytest.mark.parametrize("case", list(_ENVIRON_CASES), ids=list(_ENVIRON_CASES))
def test_env_15_environ_parameter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    _ENVIRON_CASES[case](tmp_path, monkeypatch)


# ENV-02


# The 34 documented scalar settings, written independently of SETTINGS.
_ALLOWED_SETTINGS = (
    "max_retries",
    "retry_delay",
    "retry_backoff",
    "log_level",
    "log_format",
    "transaction_db_path",
    "screenshot_dir",
    "credential_provider",
    "queue.db_path",
    "queue.lease_timeout",
    "queue.max_retries",
    "queue.retry_delay",
    "queue.retry_backoff",
    "notification.email.host",
    "notification.email.port",
    "notification.email.from_addr",
    "notification.email.to_addrs",
    "notification.email.timeout",
    "notification.email.attach_screenshots",
    "notification.email.security",
    "notification.email.auth",
    "notification.email.username",
    "notification.email.notify_on",
    "notification.email.summary",
    "notification.email.summary_interval",
    "notification.email.summary_every_items",
    "notification.webhook.url",
    "notification.webhook.timeout",
    "notification.webhook.include_transaction",
    "notification.webhook.include_report",
    "notification.webhook.notify_on",
    "notification.webhook.summary",
    "notification.webhook.summary_interval",
    "notification.webhook.summary_every_items",
)

# One valid sample per setting, accepted by its consumer.
_SAMPLES: Mapping[str, str] = {
    "max_retries": "4",
    "retry_delay": "2.5",
    "retry_backoff": "2",
    "log_level": "debug",
    "log_format": "json",
    "transaction_db_path": "runs.db",
    "screenshot_dir": "shots",
    "credential_provider": "env",
    "queue.db_path": "queue.db",
    "queue.lease_timeout": "60",
    "queue.max_retries": "2",
    "queue.retry_delay": "0.5",
    "queue.retry_backoff": "2",
    "notification.email.host": "smtp.example.com",
    "notification.email.port": "587",
    "notification.email.from_addr": "rpacore@example.com",
    "notification.email.to_addrs": "admin@example.com",
    "notification.email.timeout": "30",
    "notification.email.attach_screenshots": "true",
    "notification.email.security": "starttls",
    "notification.email.auth": "true",
    "notification.email.username": "apikey",
    "notification.email.notify_on": "always",
    "notification.email.summary": "true",
    "notification.email.summary_interval": "3600",
    "notification.email.summary_every_items": "100",
    "notification.webhook.url": "https://hooks.example.com/rpacore",
    "notification.webhook.timeout": "30",
    "notification.webhook.include_transaction": "false",
    "notification.webhook.include_report": "true",
    "notification.webhook.notify_on": "always",
    "notification.webhook.summary": "true",
    "notification.webhook.summary_interval": "3600",
    "notification.webhook.summary_every_items": "100",
}

# Complete and valid for SqliteQueue, EmailNotifier and WebhookNotifier.
_BASELINE_CONFIG = """\
[queue]
db_path = "queue.db"
lease_timeout = 30
max_retries = 3
retry_delay = 1
retry_backoff = 2

[notification.email]
host = "smtp.example.com"
port = 587
from_addr = "rpacore@example.com"
to_addrs = "admin@example.com"
timeout = 30
attach_screenshots = true
security = "starttls"
auth = true
username = "apikey"
notify_on = "always"
summary = true
summary_interval = 3600
summary_every_items = 100

[notification.webhook]
url = "https://hooks.example.com/rpacore"
timeout = 30
include_transaction = false
include_report = false
notify_on = "always"
summary = true
summary_interval = 3600
summary_every_items = 100
"""


def _at(config: object, setting: str) -> object:
    node: object = config
    for part in setting.split("."):
        assert isinstance(node, dict)
        node = node[part]
    return node


def _applied(setting: str, raw: str, config_dir: Path) -> object:
    overrides = read_overrides({variable_name(setting): raw})
    assert [override.setting for override in overrides] == [setting]
    assert overrides[0].kind == SETTINGS[setting]
    config: dict[str, object] = {}
    apply_overrides(config, overrides, config_dir=config_dir)
    return _at(config, setting)


def _expected(raw: str, kind: str) -> object:
    if kind in ("text", "path"):
        return raw
    return tomllib.loads("v = " + raw)["v"]


def _matches_kind(kind: str, value: object) -> bool:
    if kind == "integer":
        return type(value) is int
    if kind == "number":
        return type(value) in (int, float)
    if kind == "boolean":
        return type(value) is bool
    return isinstance(value, str)


@pytest.mark.parametrize("setting", _ALLOWED_SETTINGS, ids=lambda s: f"ENV-02-{s}")
def test_env_02_every_setting_reachable(tmp_path: Path, setting: str) -> None:
    assert len(_ALLOWED_SETTINGS) == 34
    assert set(SETTINGS) == set(_ALLOWED_SETTINGS)
    assert {variable_name(name) for name in SETTINGS} == {
        variable_name(name) for name in _ALLOWED_SETTINGS
    }
    assert "RPACORE__NOTIFICATION__EMAIL__TO_ADDRS" in {
        variable_name(name) for name in SETTINGS
    }

    raw = _SAMPLES[setting]
    kind = SETTINGS[setting]
    expected = str(tmp_path / raw) if kind == "path" else _expected(raw, kind)

    assert _applied(setting, raw, tmp_path) == expected


def test_env_02_allowlist_is_known_to_doctor() -> None:
    known = {
        f"{context}.{name}" if context else name
        for context, names in _CONTEXT_KEYS.items()
        for name in names
    }

    assert set(SETTINGS) <= known


def test_env_02_fixture_tables_agree() -> None:
    baseline = tomllib.loads(_BASELINE_CONFIG)

    assert set(_SAMPLES) == set(_ALLOWED_SETTINGS)
    for setting in (name for name in _ALLOWED_SETTINGS if "." in name):
        _at(baseline, setting)


@pytest.mark.parametrize("setting", _ALLOWED_SETTINGS, ids=lambda s: f"ENV-02-{s}")
def test_env_02_kind_matches_consumer(tmp_path: Path, setting: str) -> None:
    path = _write(tmp_path / "config.toml", _BASELINE_CONFIG)

    config = load_config(path, environ={variable_name(setting): _SAMPLES[setting]})

    assert _matches_kind(SETTINGS[setting], _at(config, setting))


# ENV-03


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(" two  spaces ", id="ENV-03-spaces"),
        pytest.param("a#b", id="ENV-03-hash"),
        pytest.param("k=v", id="ENV-03-equals"),
        pytest.param("a@x.com, b@y.com", id="ENV-03-commas"),
        pytest.param("Zürich", id="ENV-03-non-ascii"),
        # Passed through environ=: Windows cannot set an empty variable.
        pytest.param("", id="ENV-03-empty"),
    ],
)
def test_env_03_text_verbatim(tmp_path: Path, raw: str) -> None:
    assert _applied("notification.email.host", raw, tmp_path) == raw


# ENV-04


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param("3", 3, id="ENV-04-plain"),
        pytest.param("+3", 3, id="ENV-04-plus"),
        pytest.param("-1", -1, id="ENV-04-negative"),
        pytest.param("1_000", 1000, id="ENV-04-underscore"),
        pytest.param("0x1F", 31, id="ENV-04-hex"),
    ],
)
def test_env_04_integer_literals(tmp_path: Path, raw: str, expected: int) -> None:
    value = _applied("queue.lease_timeout", raw, tmp_path)

    assert value == expected
    assert type(value) is int


# ENV-05


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param("2", 2, id="ENV-05-int"),
        pytest.param("2.5", 2.5, id="ENV-05-float"),
        pytest.param("1e3", 1000.0, id="ENV-05-exponent"),
        pytest.param("nan", math.nan, id="ENV-05-nan"),
        pytest.param("inf", math.inf, id="ENV-05-inf"),
    ],
)
def test_env_05_number_literals(
    tmp_path: Path, raw: str, expected: float
) -> None:
    value = _applied("queue.retry_delay", raw, tmp_path)

    if math.isnan(expected):
        assert isinstance(value, float) and math.isnan(value)
    else:
        assert value == expected
        assert type(value) is type(expected)


# ENV-06


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param("true", True, id="ENV-06-true"),
        pytest.param("false", False, id="ENV-06-false"),
    ],
)
def test_env_06_boolean_literals(tmp_path: Path, raw: str, expected: bool) -> None:
    value = _applied("notification.webhook.include_report", raw, tmp_path)

    assert value is expected


def _formatted(exc: BaseException) -> str:
    return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))


# ENV-07


_INTEGER = "queue.lease_timeout"
_BOOLEAN = "notification.webhook.include_report"


@pytest.mark.parametrize(
    ("setting", "raw", "kind", "marker"),
    [
        pytest.param(_INTEGER, "abc", "integer", "abc", id="ENV-07-word"),
        pytest.param(_INTEGER, "1.5", "integer", "1.5", id="ENV-07-float-for-integer"),
        pytest.param(_INTEGER, "", "integer", None, id="ENV-07-empty"),
        # " 3" is a substring of the message's "such as 3", so it is no marker.
        pytest.param(_INTEGER, " 3", "integer", None, id="ENV-07-leading-space"),
        pytest.param(_INTEGER, "3 # c", "integer", "3 # c", id="ENV-07-comment"),
        pytest.param(_INTEGER, "[1]", "integer", "[1]", id="ENV-07-array"),
        pytest.param(_INTEGER, '"3"', "integer", '"3"', id="ENV-07-quoted"),
        pytest.param(_INTEGER, "1" * 5000, "integer", "1" * 5000, id="ENV-07-huge"),
        pytest.param(_BOOLEAN, "True", "boolean", "True", id="ENV-07-capitalized-boolean"),
        pytest.param(_BOOLEAN, "yes", "boolean", "yes", id="ENV-07-yes"),
    ],
)
def test_env_07_typed_value_refused_without_value(
    tmp_path: Path, setting: str, raw: str, kind: str, marker: str | None
) -> None:
    path = _write(tmp_path / "config.toml", INVALID_TOML)
    variable = variable_name(setting)

    with pytest.raises(ValueError) as excinfo:
        load_config(path, environ={variable: raw})

    exc = excinfo.value
    assert variable in str(exc)
    assert kind in str(exc)
    assert "the value is not shown" in str(exc)
    if marker is not None:
        assert marker not in str(exc)
        assert marker not in _formatted(exc)


# ENV-11


@pytest.mark.parametrize(
    "case",
    [
        "ENV-11-existing-file",
        "ENV-11-missing-file",
        "ENV-11-absolute",
        "ENV-11-empty-screenshot-dir",
        "ENV-11-transaction",
    ],
)
def test_env_11_relative_path_resolves_against_config_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    path = project / "config.toml"
    if case != "ENV-11-missing-file":
        _write(path, '[queue]\ndb_path = "queue.db"\n')

    if case in ("ENV-11-existing-file", "ENV-11-missing-file"):
        config = load_config(path, environ={"RPACORE__QUEUE__DB_PATH": "data/q.db"})
        assert config["queue"]["db_path"] == str(project / "data" / "q.db")
    elif case == "ENV-11-absolute":
        absolute = str(elsewhere / "q.db")
        config = load_config(path, environ={"RPACORE__QUEUE__DB_PATH": absolute})
        assert config["queue"]["db_path"] == absolute
    elif case == "ENV-11-empty-screenshot-dir":
        config = load_config(path, environ={"RPACORE__SCREENSHOT_DIR": ""})
        assert config["screenshot_dir"] == ""
    else:
        config = load_config(path, environ={"RPACORE__TRANSACTION_DB_PATH": "runs.db"})
        assert config["transaction_db_path"] == str(project / "runs.db")


# ENV-12


def _base_exception(exc: BaseException) -> type[TypeError] | type[ValueError]:
    return TypeError if isinstance(exc, TypeError) else ValueError


@pytest.mark.parametrize(
    ("setting", "raw", "file_text", "marker"),
    [
        pytest.param("max_retries", "-1", "max_retries = -1\n", "-1", id="ENV-12-max-retries"),
        pytest.param(
            "log_format",
            "xml-secret-7f3a",
            'log_format = "xml-secret-7f3a"\n',
            "xml-secret-7f3a",
            id="ENV-12-log-format",
        ),
        pytest.param(
            "transaction_db_path",
            ":memory:",
            'transaction_db_path = ":memory:"\n',
            ":memory:",
            id="ENV-12-memory-path",
        ),
        pytest.param(
            "credential_provider",
            "vault-secret-7f3a",
            'credential_provider = "vault-secret-7f3a"\n',
            "vault-secret-7f3a",
            id="ENV-12-credential-provider",
        ),
        pytest.param(
            "queue.db_path",
            " ",
            '[queue]\ndb_path = " "\n',
            None,
            id="ENV-12-blank-queue-path",
        ),
    ],
)
def test_env_12_root_override_fails_like_file_without_value(
    tmp_path: Path, setting: str, raw: str, file_text: str, marker: str | None
) -> None:
    file_path = _write(tmp_path / "file.toml", file_text)
    with pytest.raises((TypeError, ValueError)) as file_excinfo:
        load_config(file_path, environ={})
    file_exc = file_excinfo.value
    rule = str(file_exc).split("; got ")[0]
    variable = variable_name(setting)

    override_path = _write(tmp_path / "override.toml", "")
    with pytest.raises((TypeError, ValueError)) as excinfo:
        load_config(override_path, environ={variable: raw})

    exc = excinfo.value
    assert isinstance(exc, _base_exception(file_exc))
    assert variable in str(exc)
    # The rule survives, with any value it quotes redacted as the override value is.
    expected_rule = rule if not raw.strip() else rule.replace(raw, "<value not shown>")
    assert expected_rule in str(exc)
    assert "value=" not in str(exc)
    if marker is not None:
        assert marker not in str(exc)
        assert marker not in _formatted(exc)


def test_env_12_type_error_is_redacted(tmp_path: Path) -> None:
    path = _write(tmp_path / "config.toml", 'max_retries = "secret-7f3a"\n')

    with pytest.raises(TypeError) as excinfo:
        load_config(path, environ={"RPACORE__LOG_LEVEL": "debug"})

    exc = excinfo.value
    assert type(exc) is OverrideTypeError
    assert "max_retries expected int" in str(exc)
    assert "with environment overrides RPACORE__LOG_LEVEL" in str(exc)
    assert "secret-7f3a" not in str(exc)
    assert "secret-7f3a" not in _formatted(exc)


@pytest.mark.parametrize(
    ("setting", "raw", "rule"),
    [
        pytest.param(
            "log_level",
            "WARN",
            "one of CRITICAL, ERROR, WARNING, INFO, DEBUG, NOTSET",
            id="ENV-12-inside-rule-word",
        ),
        pytest.param(
            "credential_provider",
            "key",
            "one of env, keyring",
            id="ENV-12-prefix-of-rule-word",
        ),
        pytest.param(
            "notification.email.security",
            "tls",
            "'starttls', 'ssl' or 'none'",
            id="ENV-13-suffix-of-rule-word",
        ),
    ],
)
def test_env_12_rule_words_are_not_cut_by_redaction(
    tmp_path: Path, setting: str, raw: str, rule: str
) -> None:
    path = _write(tmp_path / "config.toml", _BASELINE_CONFIG)

    with pytest.raises(ValueError) as excinfo:
        load_config(path, environ={variable_name(setting): raw})

    message = str(excinfo.value)
    assert f"{variable_name(setting)}: {setting} expected {rule};" in message
    assert "value=" not in message


# ENV-14


def _env_14_created(tmp_path: Path) -> None:
    path = _write(tmp_path / "config.toml", "")
    config = load_config(path, environ={"RPACORE__QUEUE__LEASE_TIMEOUT": "60"})

    assert config["queue"] == {"lease_timeout": 60}


def _env_14_queue_not_table(tmp_path: Path) -> None:
    path = _write(tmp_path / "config.toml", "queue = 5\n")
    with pytest.raises(TypeError, match="queue"):
        load_config(path, environ={"RPACORE__QUEUE__LEASE_TIMEOUT": "60"})


def _env_14_notification_not_table(tmp_path: Path) -> None:
    path = _write(tmp_path / "config.toml", 'notification = "x"\n')
    with pytest.raises(TypeError, match="notification"):
        load_config(
            path, environ={"RPACORE__NOTIFICATION__EMAIL__HOST": "smtp.example.com"}
        )


def _env_14_nested_not_table(tmp_path: Path) -> None:
    path = _write(tmp_path / "config.toml", "[notification]\nemail = 5\n")
    with pytest.raises(TypeError, match="notification.email"):
        load_config(
            path, environ={"RPACORE__NOTIFICATION__EMAIL__HOST": "smtp.example.com"}
        )


_ENV_14_CASES: dict[str, Callable[[Path], None]] = {
    "ENV-14-created": _env_14_created,
    "ENV-14-queue-not-table": _env_14_queue_not_table,
    "ENV-14-notification-not-table": _env_14_notification_not_table,
    "ENV-14-nested-not-table": _env_14_nested_not_table,
}


@pytest.mark.parametrize("case", list(_ENV_14_CASES), ids=list(_ENV_14_CASES))
def test_env_14_missing_section_created_and_non_table_refused(
    tmp_path: Path, case: str
) -> None:
    _ENV_14_CASES[case](tmp_path)


# ENV-13


def _fail_socket(*args: object, **kwargs: object) -> None:
    raise AssertionError("validation must not open a socket")


def _fail_credential(self: StaticCredentials, name: str) -> str:
    raise AssertionError("validation must not read a credential")


def _no_io(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(socket, "socket", _fail_socket)
    monkeypatch.setattr(StaticCredentials, "get", _fail_credential)


def _file_section_error(config: dict[str, object], setting: str) -> TypeError | ValueError:
    from rpacore.queue import queue_settings

    try:
        if setting.startswith("queue."):
            queue = config["queue"]
            assert isinstance(queue, dict)
            queue_settings(queue)
        elif setting.startswith("notification.email."):
            EmailNotifier(config, StaticCredentials())
        else:
            WebhookNotifier(config, StaticCredentials())
    except (TypeError, ValueError) as exc:
        return exc
    raise AssertionError("the file value was accepted")


_EMAIL_FILE = (
    "[notification.email]\n"
    'host = "smtp.example.com"\n'
    'from_addr = "rpacore@example.com"\n'
    'to_addrs = "admin@example.com"\n'
)


@pytest.mark.parametrize(
    ("setting", "raw", "file_text", "marker"),
    [
        pytest.param(
            "queue.lease_timeout",
            "0",
            '[queue]\ndb_path = "queue.db"\nlease_timeout = 0\n',
            None,
            id="ENV-13-lease-timeout",
        ),
        pytest.param(
            "queue.retry_delay",
            "90000",
            '[queue]\ndb_path = "queue.db"\nretry_delay = 90000\n',
            "90000",
            id="ENV-13-retry-delay",
        ),
        pytest.param(
            "notification.email.security",
            "none",
            _EMAIL_FILE + 'security = "none"\n',
            "none",
            id="ENV-13-security-none",
        ),
        pytest.param(
            "notification.webhook.url",
            f"ftp://{MARKER}.example/x",
            f'[notification.webhook]\nurl = "ftp://{MARKER}.example/x"\n',
            MARKER,
            id="ENV-13-webhook-url",
        ),
        pytest.param(
            "notification.email.username",
            f"sécret-{MARKER}",
            _EMAIL_FILE + f'username = "sécret-{MARKER}"\n',
            f"sécret-{MARKER}",
            id="ENV-13-username",
        ),
        pytest.param(
            "notification.email.to_addrs",
            " , ",
            '[notification.email]\nhost = "smtp.example.com"\n'
            'from_addr = "rpacore@example.com"\nto_addrs = " , "\n',
            " , ",
            id="ENV-13-to-addrs",
        ),
    ],
)
def test_env_13_section_override_fails_like_consumer_without_value(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    setting: str,
    raw: str,
    file_text: str,
    marker: str | None,
) -> None:
    _no_io(monkeypatch)
    file_config = load_config(_write(tmp_path / "file.toml", file_text), environ={})
    file_exc = _file_section_error(file_config, setting)

    override_path = _write(tmp_path / "override.toml", _BASELINE_CONFIG)
    with pytest.raises((TypeError, ValueError)) as excinfo:
        load_config(override_path, environ={variable_name(setting): raw})

    exc = excinfo.value
    assert isinstance(exc, _base_exception(file_exc))
    assert variable_name(setting) in str(exc)
    if "; got " in str(file_exc):
        rule = str(file_exc).split("; got ")[0]
        expected_rule = rule
        if SETTINGS[setting] in ("text", "path") and raw.strip():
            expected_rule = rule.replace(raw, "<value not shown>")
        assert expected_rule in str(exc)
    assert "value=" not in str(exc)
    if marker is not None:
        assert marker not in str(exc)
        assert marker not in _formatted(exc)
    assert not (tmp_path / "queue.db").exists()


# One refused value per setting whose consumer can refuse one; None means no
# parsed value is refused (the type is accepted as-is). The marker is the
# distinctive part asserted absent, or None when the rule itself names it.
_REFUSED_VALUES: Mapping[str, tuple[str, str | None] | None] = {
    "max_retries": ("-1", "-1"),
    "retry_delay": ("-1", "-1"),
    "retry_backoff": ("0.5", "0.5"),
    "log_level": ("LOUD-secret-7f3a", "LOUD-secret-7f3a"),
    "log_format": ("xml-secret-7f3a", "xml-secret-7f3a"),
    "transaction_db_path": (":memory:", None),
    "screenshot_dir": (" ", None),
    "credential_provider": ("vault-secret-7f3a", "vault-secret-7f3a"),
    "queue.db_path": (" ", None),
    "queue.lease_timeout": ("-1", "-1"),
    "queue.max_retries": ("-1", "-1"),
    "queue.retry_delay": ("90000", "90000"),
    "queue.retry_backoff": ("0.5", "0.5"),
    "notification.email.host": None,
    "notification.email.port": None,
    "notification.email.from_addr": ("", None),
    "notification.email.to_addrs": (" , ", " , "),
    "notification.email.timeout": ("-1", "-1"),
    "notification.email.attach_screenshots": None,
    "notification.email.security": ("bogus-secret-7f3a", "bogus-secret-7f3a"),
    "notification.email.auth": None,
    "notification.email.username": ("sécret-7f3a", "sécret-7f3a"),
    "notification.email.notify_on": ("sometimes-secret-7f3a", "sometimes-secret-7f3a"),
    "notification.email.summary": None,
    "notification.email.summary_interval": ("-1", "-1"),
    "notification.email.summary_every_items": ("0", None),
    "notification.webhook.url": ("ftp://secret-7f3a.example/x", "secret-7f3a"),
    "notification.webhook.timeout": ("-1", "-1"),
    "notification.webhook.include_transaction": None,
    "notification.webhook.include_report": None,
    "notification.webhook.notify_on": ("sometimes-secret-7f3a", "sometimes-secret-7f3a"),
    "notification.webhook.summary": None,
    "notification.webhook.summary_interval": ("-1", "-1"),
    "notification.webhook.summary_every_items": ("0", None),
}


@pytest.mark.parametrize("setting", _ALLOWED_SETTINGS, ids=lambda s: f"ENV-13-{s}")
def test_env_13_no_refused_value_is_ever_shown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, setting: str
) -> None:
    _no_io(monkeypatch)
    path = _write(tmp_path / "config.toml", _BASELINE_CONFIG)
    refused = _REFUSED_VALUES[setting]
    if refused is None:
        load_config(path, environ={variable_name(setting): _SAMPLES[setting]})
        return
    raw, marker = refused

    with pytest.raises((TypeError, ValueError)) as excinfo:
        load_config(path, environ={variable_name(setting): raw})

    exc = excinfo.value
    assert variable_name(setting) in str(exc)
    assert "value=" not in str(exc)
    if marker is not None:
        assert marker not in str(exc)
        assert marker not in _formatted(exc)


# ENV-16


@pytest.mark.parametrize(
    "case", ["ENV-16-queue", "ENV-16-email", "ENV-16-webhook"]
)
def test_env_16_consumers_use_overrides(tmp_path: Path, case: str) -> None:
    if case == "ENV-16-queue":
        path = _write(
            tmp_path / "config.toml",
            '[queue]\ndb_path = "queue.db"\nlease_timeout = 30\n'
            "max_retries = 3\nretry_delay = 1\nretry_backoff = 2\n",
        )
        config = load_config(
            path,
            environ={
                "RPACORE__QUEUE__LEASE_TIMEOUT": "60",
                "RPACORE__QUEUE__RETRY_DELAY": "0.5",
            },
        )
        queue = SqliteQueue(config["queue"])
        assert queue.lease_timeout == 60
        assert queue.retry_delay == 0.5
    elif case == "ENV-16-email":
        path = _write(tmp_path / "config.toml", _EMAIL_FILE)
        config = load_config(
            path,
            environ={
                "RPACORE__NOTIFICATION__EMAIL__HOST": "smtp-7f3a.example",
                "RPACORE__NOTIFICATION__EMAIL__PORT": "2525",
            },
        )
        (notifier,) = build_notifiers(config, EnvCredentialProvider())
        assert isinstance(notifier, EmailNotifier)
        assert notifier.host == "smtp-7f3a.example"
        assert notifier.port == 2525
    else:
        path = _write(
            tmp_path / "config.toml",
            '[notification.webhook]\nurl = "https://hooks.example.com/base"\n',
        )
        config = load_config(
            path,
            environ={
                "RPACORE__NOTIFICATION__WEBHOOK__URL": "https://hooks-7f3a.example/x"
            },
        )
        (notifier,) = build_notifiers(config, EnvCredentialProvider())
        assert isinstance(notifier, WebhookNotifier)
        assert notifier.url == "https://hooks-7f3a.example/x"


# DOCTOR-01..06


def _project(tmp_path: Path, config: str | None) -> Path:
    """A generated project: manifest plus sibling config.toml (omitted when None)."""
    project = tmp_path / "project"
    project.mkdir()
    (project / "rpacore.toml").write_text(
        '[project]\nentrypoint = "main:main"\n\n[storage]\ntransaction_db_path = "manifest.db"\n',
        encoding="utf-8",
    )
    (project / "main.py").write_text("def main():\n    return None\n", encoding="utf-8")
    if config is not None:
        (project / "config.toml").write_text(config, encoding="utf-8")
    return project


def _run_doctor(
    capsys: pytest.CaptureFixture[str], *args: str
) -> tuple[int, str, str]:
    code = cli_main(["doctor", *args])
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def _config_check(output: str) -> dict[str, object]:
    payload = json.loads(output)
    checks = [check for check in payload["checks"] if check["id"] == "project.config"]
    assert len(checks) == 1
    return checks[0]


def _set(monkeypatch: pytest.MonkeyPatch, environ: Mapping[str, str]) -> None:
    for name, value in environ.items():
        monkeypatch.setenv(name, value)


@pytest.mark.parametrize("case", ["DOCTOR-01-pass", "DOCTOR-01-warning"])
def test_doctor_01_overrides_listed_by_setting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    case: str,
) -> None:
    source = 'log_level = "INFO"\n'
    if case == "DOCTOR-01-warning":
        source += "max_retry = 3\n"
    project = _project(tmp_path, source)
    monkeypatch.chdir(project)
    _set(monkeypatch, {"RPACORE__LOG_LEVEL": "DEBUG", "RPACORE__QUEUE__DB_PATH": "other.db"})

    code, out, err = _run_doctor(capsys, "--json")

    check = _config_check(out)
    assert err == ""
    assert code == 0
    assert check["details"] == {
        **({"advisories": [
            {"code": "possible_framework_key_typo", "suggested_key": "max_retries", "count": 1}
        ]} if case == "DOCTOR-01-warning" else {}),
        "overrides": ["log_level", "queue.db_path"],
    }
    assert "2 environment override(s) apply" in str(check["summary"])
    if case == "DOCTOR-01-pass":
        assert check["status"] == "pass"
    else:
        assert check["status"] == "warning"
        assert str(check["summary"]).startswith(
            "Inspect 1 unrecognized key(s) near max_retries for a possible typo"
        )


_EMAIL_CONFIG = (
    '[notification.email]\nhost = "smtp.example.com"\n'
    'from_addr = "rpacore@example.com"\nto_addrs = "admin@example.com"\n'
)


@pytest.mark.parametrize(
    ("environ", "formats", "marker"),
    [
        pytest.param(
            {"RPACORE__NOTIFICATION__EMAIL__HOST": "smtp-json-7f3a.example"},
            (("--json",),),
            "7f3a",
            id="DOCTOR-02-valid-json",
        ),
        pytest.param(
            {"RPACORE__NOTIFICATION__EMAIL__HOST": "smtp-human-7f3a.example"},
            ((),),
            "7f3a",
            id="DOCTOR-02-valid-human",
        ),
        pytest.param(
            {"RPACORE__QUEUE__LEASE_TIMEOUT": "secret-7f3a"},
            ((), ("--json",)),
            "secret-7f3a",
            id="DOCTOR-02-unparsable",
        ),
        pytest.param(
            {"RPACORE__LOG_FORMAT": "secret-7f3a"},
            ((), ("--json",)),
            "secret-7f3a",
            id="DOCTOR-02-invalid",
        ),
        pytest.param(
            {"RPACORE__NOPE": "secret-7f3a"},
            ((), ("--json",)),
            "secret-7f3a",
            id="DOCTOR-02-unknown",
        ),
    ],
)
def test_doctor_02_output_never_contains_values(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    environ: Mapping[str, str],
    formats: tuple[tuple[str, ...], ...],
    marker: str,
) -> None:
    project = _project(tmp_path, _EMAIL_CONFIG)
    monkeypatch.chdir(project)
    _set(monkeypatch, environ)

    for args in formats:
        _, out, err = _run_doctor(capsys, *args)
        assert marker not in out + err


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        pytest.param("RPACORE__NOPE", "x", id="DOCTOR-03-unknown"),
        pytest.param("RPACORE__QUEUE__LEASE_TIMEOUT", "x", id="DOCTOR-03-unparsable"),
        pytest.param("RPACORE__LOG_FORMAT", "xml", id="DOCTOR-03-invalid"),
    ],
)
def test_doctor_03_bad_override_fails_check(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    variable: str,
    value: str,
) -> None:
    project = _project(tmp_path, "")
    monkeypatch.chdir(project)
    monkeypatch.setenv(variable, value)

    code, out, err = _run_doctor(capsys, "--json")

    check = _config_check(out)
    assert code == 1
    assert err == ""
    assert check["status"] == "fail"
    assert check["details"] == {"cause": "invalid_value", "variables": [variable]}
    assert variable in str(check["summary"])
    assert "check each variable's name and value" in str(check["summary"])


def test_doctor_03_file_type_error_beside_override_fails_check(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    project = _project(tmp_path, f'max_retries = "{MARKER}"\n')
    monkeypatch.chdir(project)
    monkeypatch.setenv("RPACORE__LOG_LEVEL", "debug")

    code, out, err = _run_doctor(capsys, "--json")

    check = _config_check(out)
    assert code == 1
    assert check["status"] == "fail"
    assert check["details"] == {"cause": "invalid_type", "variables": ["RPACORE__LOG_LEVEL"]}
    assert MARKER not in out + err


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        pytest.param({"RPACORE__LOG_LEVEL": "DEBUG"}, "valid", id="DOCTOR-04-valid"),
        pytest.param({"RPACORE__NOPE": "x"}, "invalid", id="DOCTOR-04-invalid"),
        pytest.param({}, "none", id="DOCTOR-04-none"),
    ],
)
def test_doctor_04_absent_config_with_overrides(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    environ: Mapping[str, str],
    expected: str,
) -> None:
    project = _project(tmp_path, None)
    monkeypatch.chdir(project)
    _set(monkeypatch, environ)

    code, out, err = _run_doctor(capsys, "--json")

    check = _config_check(out)
    assert err == ""
    if expected == "valid":
        assert code == 0
        assert check["status"] == "pass"
        assert check["details"] == {"overrides": ["log_level"]}
        assert check["summary"] == (
            "No configuration file; 1 environment override(s) apply to the defaults"
        )
    elif expected == "invalid":
        assert code == 1
        assert check["status"] == "fail"
        assert check["details"] == {"cause": "invalid_value", "variables": ["RPACORE__NOPE"]}
    else:
        assert code == 0
        assert check == {
            "id": "project.config",
            "status": "not_applicable",
            "summary": "No configuration file selected",
            "details": {},
        }


@pytest.mark.parametrize(
    "case",
    ["DOCTOR-05-queue-path", "DOCTOR-05-cleartext", "DOCTOR-05-path-mismatch"],
)
def test_doctor_05_effective_config_drives_checks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    case: str,
) -> None:
    if case == "DOCTOR-05-queue-path":
        project = _project(tmp_path, '[queue]\ndb_path = "missing.db"\n')
        database = project / "current.db"
        queue = SqliteQueue({"db_path": str(database)})
        queue.add(QueueItem(reference="one", payload={}))
        monkeypatch.setenv("RPACORE__QUEUE__DB_PATH", str(database))
    elif case == "DOCTOR-05-cleartext":
        project = _project(
            tmp_path, '[notification.webhook]\nurl = "https://hooks.example.com/x"\n'
        )
        monkeypatch.setenv(
            "RPACORE__NOTIFICATION__WEBHOOK__URL", "http://hooks.example.com/x"
        )
    else:
        project = _project(tmp_path, "")
        monkeypatch.setenv("RPACORE__TRANSACTION_DB_PATH", "elsewhere.db")
    monkeypatch.chdir(project)

    _, out, err = _run_doctor(capsys, "--json")

    checks = {check["id"]: check for check in json.loads(out)["checks"]}
    assert err == ""
    if case == "DOCTOR-05-queue-path":
        assert checks["queue.schema"]["status"] == "pass"
        assert checks["queue.health"]["status"] == "pass"
        assert checks["queue.health"]["details"]["pending_items"] == 1
    elif case == "DOCTOR-05-cleartext":
        assert checks["project.config"]["status"] == "warning"
        assert {
            "code": "notification_cleartext_transport",
            "setting": "notification.webhook.url",
        } in checks["project.config"]["details"]["advisories"]
    else:
        assert checks["project.config"]["status"] == "warning"
        assert {"code": "transaction_path_mismatch"} in checks["project.config"]["details"][
            "advisories"
        ]


def test_doctor_04_absent_config_keeps_effective_advisories(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    project = _project(tmp_path, None)
    monkeypatch.chdir(project)
    monkeypatch.setenv("RPACORE__NOTIFICATION__WEBHOOK__URL", "http://hooks-7f3a.example/x")

    _, out, err = _run_doctor(capsys, "--json")

    check = _config_check(out)
    assert check["status"] == "warning"
    assert check["details"] == {
        "advisories": [
            {"code": "notification_cleartext_transport", "setting": "notification.webhook.url"}
        ],
        "overrides": ["notification.webhook.url"],
    }
    assert check["summary"] == (
        "No configuration file; "
        "notification.webhook.url sends notification content without encryption; "
        "1 environment override(s) apply to the defaults"
    )
    assert "7f3a" not in out + err


def _all_keys(node: object) -> list[str]:
    if isinstance(node, dict):
        return [str(key) for key in node] + [
            nested for value in node.values() for nested in _all_keys(value)
        ]
    if isinstance(node, list):
        return [key for value in node for key in _all_keys(value)]
    return []


@pytest.mark.parametrize(
    "case", ["DOCTOR-06-clean", "DOCTOR-06-typo", "DOCTOR-06-absent"]
)
def test_doctor_06_no_override_output_unchanged(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    case: str,
) -> None:
    config = {
        "DOCTOR-06-clean": "max_retries = 2\n",
        "DOCTOR-06-typo": "max_retry = 2\n",
        "DOCTOR-06-absent": None,
    }[case]
    project = _project(tmp_path, config)
    monkeypatch.chdir(project)

    code, out, err = _run_doctor(capsys, "--json")

    payload = json.loads(out)
    check = _config_check(out)
    assert err == ""
    assert code == 0
    assert "overrides" not in _all_keys(payload)
    assert "variables" not in _all_keys(payload)
    if case == "DOCTOR-06-clean":
        assert check == {
            "id": "project.config",
            "status": "pass",
            "summary": "Configuration file is valid",
            "details": {},
        }
    elif case == "DOCTOR-06-typo":
        assert check["status"] == "warning"
        assert check["details"] == {"advisories": [
            {"code": "possible_framework_key_typo", "suggested_key": "max_retries", "count": 1}
        ]}
    else:
        assert check == {
            "id": "project.config",
            "status": "not_applicable",
            "summary": "No configuration file selected",
            "details": {},
        }


# CLI-01..03


def _queue_with_item(path: Path, item_id: str) -> None:
    SqliteQueue({"db_path": str(path)}).add(
        QueueItem(id=item_id, reference=item_id, payload={})
    )


@pytest.mark.parametrize("case", ["override", "db-flag-wins"], ids=["CLI-01-override", "CLI-01-db-flag-wins"])
def test_cli_01_queue_list_uses_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    case: str,
) -> None:
    first = tmp_path / "first.db"
    second = tmp_path / "second.db"
    _queue_with_item(first, "first-item")
    _queue_with_item(second, "second-item")
    config = _write(tmp_path / "config.toml", '[queue]\ndb_path = "first.db"\n')

    if case == "override":
        monkeypatch.setenv("RPACORE__QUEUE__DB_PATH", str(second))
        assert cli_main(["queue", "list", "--config", str(config), "--json"]) == 0
        records = json.loads(capsys.readouterr().out)["records"]
        assert [record["id"] for record in records] == ["second-item"]
    else:
        monkeypatch.setenv("RPACORE__NOPE", "x")
        assert cli_main(["queue", "list", "--db", str(first), "--json"]) == 0
        records = json.loads(capsys.readouterr().out)["records"]
        assert [record["id"] for record in records] == ["first-item"]


@pytest.mark.parametrize("case", ["override", "absent"], ids=["CLI-02-override", "CLI-02-absent"])
def test_cli_02_purge_uses_transaction_path_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    case: str,
) -> None:
    queue_path = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(queue_path)})
    transaction_path = tmp_path / "transactions.db"
    save_transaction(Transaction(reference="cli-02"), str(transaction_path))
    config = _write(tmp_path / "config.toml", '[queue]\ndb_path = "queue.db"\n')
    calls: list[dict[str, object]] = []
    real = purge_cli.purge_queue_items

    def spy(*args: object, **kwargs: object) -> object:
        calls.append(kwargs)
        return real(*args, **kwargs)  # type: ignore[arg-type]  # CLI-02: spy keeps the real call

    monkeypatch.setattr(purge_cli, "purge_queue_items", spy)
    args = [
        "queue", "purge", "--config", str(config), "--older-than", "30d", "--dry-run", "--json",
    ]

    if case == "override":
        monkeypatch.setenv("RPACORE__TRANSACTION_DB_PATH", str(transaction_path))
        assert cli_main(args) == 0
        captured = capsys.readouterr()
        assert calls[0]["transaction_db_path"] == str(transaction_path)
        assert [db["component"] for db in json.loads(captured.out)["databases"]] == [
            "queue",
            "transactions",
        ]
    else:
        assert cli_main(args) == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "Missing transaction_db_path; pass --transaction-db" in captured.err
        assert calls == []


@pytest.mark.parametrize(
    "command",
    [["queue", "list"], ["queue", "purge", "--older-than", "30d", "--dry-run"]],
    ids=["CLI-03-queue", "CLI-03-purge"],
)
def test_cli_03_invalid_override_exits_without_value(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    SqliteQueue({"db_path": str(tmp_path / "queue.db")})
    save_transaction(Transaction(reference="cli-03"), str(tmp_path / "transactions.db"))
    config = _write(
        tmp_path / "config.toml",
        f'log_format = "{MARKER}"\ntransaction_db_path = "transactions.db"\n[queue]\ndb_path = "queue.db"\n',
    )
    args = [*command, "--config", str(config)]

    file_code = cli_main(args)
    capsys.readouterr()

    _write(
        config,
        '[queue]\ndb_path = "queue.db"\ntransaction_db_path = "transactions.db"\n',
    )
    monkeypatch.setenv("RPACORE__LOG_FORMAT", MARKER)
    env_code = cli_main(args)
    captured = capsys.readouterr()

    assert env_code == file_code != 0
    assert MARKER not in captured.out + captured.err


# DOCS-02


def _documented_table() -> dict[str, tuple[str, str]]:
    config_doc = Path(__file__).resolve().parents[1] / "docs" / "config.md"
    lines = config_doc.read_text(encoding="utf-8").splitlines()
    start = lines.index("### Environment overrides")
    rows: dict[str, tuple[str, str]] = {}
    for line in lines[start + 1 :]:
        if line.startswith("### "):
            break
        cells = [cell.strip().strip("`") for cell in line.strip().strip("|").split("|")]
        if len(cells) != 3 or not cells[0].startswith("RPACORE__"):
            continue
        variable, setting, kind = cells
        assert variable not in rows, variable
        rows[variable] = (setting, kind)
    return rows


def test_docs_02_config_table_matches_allowlist() -> None:
    # _ALLOWED_SETTINGS is the independent 34-name list ENV-02 also checks against SETTINGS,
    # so a setting added to the code but forgotten in the docs fails here too.
    expected = {
        variable_name(setting): (setting, SETTINGS[setting])
        for setting in _ALLOWED_SETTINGS
    }

    assert _documented_table() == expected
