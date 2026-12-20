"""Tests for RPACORE__ environment overrides (S1)."""

from __future__ import annotations

import inspect
import math
import tomllib
from collections.abc import Callable, Mapping
from pathlib import Path

import pytest

from rpacore._config_env import SETTINGS, apply_overrides, read_overrides, variable_name
from rpacore._doctor_config import _CONTEXT_KEYS
from rpacore.config import _load_config, load_config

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

    assert _applied(setting, raw, tmp_path) == _expected(raw, SETTINGS[setting])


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
