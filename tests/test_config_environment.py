"""Tests for RPACORE__ environment overrides (S1)."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping
from pathlib import Path

import pytest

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
