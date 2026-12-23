"""The static-analysis settings, their CI wiring and the defects they catch.

Each test carries its requirement ID in a parametrize id, so a proof checker can
match it in verbose output. Planted defects run the real tools on a one-file
package beside a copy of the repository's ``pyproject.toml``.
"""

from __future__ import annotations

import importlib.util
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from unittest.mock import patch

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "ci.yml"

MYPY_COMMANDS = (
    "python -m mypy --platform linux rpacore",
    "python -m mypy --platform win32 rpacore",
)


def _mypy(
    cwd: Path, *args: str, cache_dir: Path, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            "--cache-dir",
            str(cache_dir),
            *args,
        ],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )


def _plant(tmp_path: Path, source: str) -> Path:
    """A one-file rpacore package beside a copy of the real pyproject.toml."""
    project = tmp_path / "project"
    (project / "rpacore").mkdir(parents=True)
    (project / "rpacore" / "__init__.py").write_text(source, encoding="utf-8")
    shutil.copy(REPO_ROOT / "pyproject.toml", project / "pyproject.toml")
    return project


@pytest.mark.parametrize("_case", [0], ids=["TYPE-01-static-job"])
def test_type_01_ci_runs_both_platforms_in_the_static_job(_case: int) -> None:
    workflow = WORKFLOW.read_text(encoding="utf-8")
    static = workflow.split("\n  static:\n", 1)[1].split("\n  package:\n", 1)[0]

    for command in MYPY_COMMANDS:
        assert f"run: {command}" in static
    assert static.count("python -m mypy ") == 2


@pytest.mark.parametrize("_case", [0], ids=["TYPE-02-strict-311"])
def test_type_02_mypy_is_strict_at_the_lowest_supported_python(_case: int) -> None:
    with (REPO_ROOT / "pyproject.toml").open("rb") as handle:
        project = tomllib.load(handle)
    mypy = project["tool"]["mypy"]
    match = re.search(r"(\d+)\.(\d+)", project["project"]["requires-python"])
    assert match is not None

    assert mypy["strict"] is True
    assert mypy["python_version"] == "3.11"
    assert mypy["python_version"] == f"{match.group(1)}.{match.group(2)}"


@pytest.mark.parametrize(
    "platform", ["linux", "win32"], ids=["TYPE-03-linux", "TYPE-03-win32"]
)
def test_type_03_strict_mypy_is_clean_on_both_platforms(
    tmp_path: Path, platform: str
) -> None:
    result = _mypy(
        REPO_ROOT, "--platform", platform, "rpacore", cache_dir=tmp_path / "cache"
    )

    assert result.returncode == 0, result.stdout + result.stderr


def _fake_library(root: Path, name: str, *, stub: bool) -> None:
    package = root / name
    package.mkdir(parents=True)
    source = "def anything(value: int) -> bytes: ...\n"
    if stub:
        (package / "__init__.pyi").write_text(source, encoding="utf-8")
    else:
        (package / "__init__.py").write_text(source, encoding="utf-8")
        (package / "py.typed").write_text("", encoding="utf-8")


@pytest.mark.parametrize(
    "case",
    ["absent", "wrong-packages", "wrong-stubs"],
    ids=["TYPE-04-absent", "TYPE-04-wrong-packages", "TYPE-04-wrong-stubs"],
)
def test_type_04_optional_libraries_do_not_change_the_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    if case != "absent":
        fakes = tmp_path / "fakes"
        for name in ("keyring", "mss"):
            _fake_library(fakes, name, stub=case == "wrong-stubs")
        monkeypatch.setenv("MYPYPATH", str(fakes))

    result = _mypy(
        REPO_ROOT,
        "--platform",
        "linux",
        "--no-site-packages",
        "rpacore",
        cache_dir=tmp_path / "cache",
    )

    assert result.returncode == 0, result.stdout + result.stderr


# case: (defect source, clean twin, platform, expected mypy error code)
TYPE_05_CASES = {
    "unannotated": (
        "def f(x):\n    return x\n",
        "def f(x: int) -> int:\n    return x\n",
        "linux",
        "no-untyped-def",
    ),
    "newer-api": (
        "from itertools import batched\n",
        "from itertools import chain\n",
        "linux",
        "attr-defined",
    ),
    "windows-only": (
        'import sys\n\nif sys.platform == "win32":\n    value: int = "text"\n',
        'import sys\n\nif sys.platform == "win32":\n    value: int = 1\n',
        "win32",
        "assignment",
    ),
}


@pytest.mark.parametrize(
    "case",
    ["unannotated", "newer-api", "windows-only"],
    ids=["TYPE-05-unannotated", "TYPE-05-newer-api", "TYPE-05-windows-only"],
)
def test_type_05_refuses_a_planted_type_defect(tmp_path: Path, case: str) -> None:
    defect, clean, platform, code = TYPE_05_CASES[case]

    defect_result = _mypy(
        _plant(tmp_path / "defect", defect),
        "--platform",
        platform,
        cache_dir=tmp_path / "defect-cache",
    )
    clean_result = _mypy(
        _plant(tmp_path / "clean", clean),
        "--platform",
        platform,
        cache_dir=tmp_path / "clean-cache",
    )

    assert defect_result.returncode != 0, defect_result.stdout
    assert f"[{code}]" in defect_result.stdout
    assert clean_result.returncode == 0, clean_result.stdout


@pytest.mark.parametrize("_case", [0], ids=["TYPE-05-windows-only-passes-linux"])
def test_type_05_windows_only_error_passes_on_linux(
    tmp_path: Path, _case: int
) -> None:
    project = _plant(tmp_path, TYPE_05_CASES["windows-only"][0])

    result = _mypy(
        project, "--platform", "linux", cache_dir=tmp_path / "cache"
    )

    assert result.returncode == 0, result.stdout


def _load_wheel_script():
    script = REPO_ROOT / "scripts" / "validate_installed_wheel.py"
    spec = importlib.util.spec_from_file_location("validate_installed_wheel", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("_case", [0], ids=["TYPE-06-work-folder-in-checkout"])
def test_type_06_installed_wheel_ignores_the_repo_mypy_config(
    tmp_path: Path, _case: int
) -> None:
    module = _load_wheel_script()
    repo_root = tmp_path / "repo"
    wheel_dir = repo_root / "dist"
    work_dir = repo_root / "validation-artifacts" / "installed-wheel"
    wheel_dir.mkdir(parents=True)
    work_dir.mkdir(parents=True)
    (wheel_dir / "rpacore-0.1.0-py3-none-any.whl").write_bytes(b"wheel")
    calls: list[list[str]] = []

    def fake_run(command, *, cwd, allowed_roots) -> None:
        calls.append(list(command))

    with (
        patch.object(module, "_run", side_effect=fake_run),
        patch.object(module, "_venv_python", return_value=tmp_path / "venv" / "python"),
        patch.object(module, "_venv_script", return_value=tmp_path / "venv" / "rpacore"),
    ):
        module.validate_installed_wheel(
            repo_root=repo_root,
            work_dir=work_dir,
            wheel_dir=wheel_dir,
            examples_repo=None,
            examples_pytest=[],
        )

    mypy = next(c for c in calls if c[1:4] == ["-m", "mypy", "--no-incremental"])
    assert mypy[4] == "--config-file="
    assert mypy[-1] == "typing_consumer.py"


def _project_settings() -> dict:
    with (REPO_ROOT / "pyproject.toml").open("rb") as handle:
        return tomllib.load(handle)


def _ruff(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "ruff", "check", "--no-cache", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize("_case", [0], ids=["LINT-01-rule-selection"])
def test_lint_01_selects_exactly_the_defect_rules(_case: int) -> None:
    lint = _project_settings()["tool"]["ruff"]["lint"]

    assert lint["select"] == ["B", "BLE001", "DTZ", "E7", "F", "PGH", "PLE", "RUF100"]
    assert lint["ignore"] == ["B009"]
    # No per-file ignore or extra rule key could switch a rule off again.
    assert set(lint) == {"select", "ignore"}


@pytest.mark.parametrize("_case", [0], ids=["LINT-02-clean"])
def test_lint_02_ruff_reports_nothing(_case: int) -> None:
    result = _ruff(REPO_ROOT, "rpacore")

    assert result.returncode == 0, result.stdout + result.stderr


LINT_03_CASES = {
    # case: (source, expected rule, or None when it must pass)
    "broad-handler": ("try:\n    pass\nexcept Exception:\n    pass\n", "BLE001"),
    "bare-except": ("try:\n    pass\nexcept:\n    pass\n", "E722"),
    "naive-now": ("from datetime import datetime\n\ndatetime.now()\n", "DTZ005"),
    "loop-closure": (
        "funcs = []\nfor i in range(2):\n    funcs.append(lambda: i)\n",
        "B023",
    ),
    "ignore-without-code": ('value: int = "text"  # type: ignore\n', "PGH003"),
    "unused-ignore": ("value = 1  # noqa: F841\nprint(value)\n", "RUF100"),
    "logs-traceback": (
        'import logging\n\nlog = logging.getLogger(__name__)\ntry:\n    pass\n'
        'except Exception:\n    log.exception("failed")\n',
        None,
    ),
}


@pytest.mark.parametrize(
    "case",
    list(LINT_03_CASES),
    ids=[f"LINT-03-{case}" for case in LINT_03_CASES],
)
def test_lint_03_refuses_a_planted_defect(tmp_path: Path, case: str) -> None:
    source, code = LINT_03_CASES[case]
    project = _plant(tmp_path, source)

    result = _ruff(project, "rpacore")

    if code is None:
        assert result.returncode == 0, result.stdout
    else:
        assert result.returncode != 0, result.stdout
        assert code in result.stdout


@pytest.mark.parametrize("_case", [0], ids=["LINT-04-noqa-reasons"])
def test_lint_04_every_noqa_names_its_rule_and_reason(_case: int) -> None:
    pattern = re.compile(r"#\s*noqa:\s*[A-Z]+\d+(?:, ?[A-Z]+\d+)* - \S", re.I)
    directives = [
        line
        for path in (REPO_ROOT / "rpacore").rglob("*.py")
        for line in path.read_text(encoding="utf-8").splitlines()
        if re.search(r"#\s*noqa", line, re.I)
    ]

    assert directives
    for line in directives:
        assert pattern.search(line), line


@pytest.mark.parametrize("_case", [0], ids=["LINT-05-ruff-pin"])
def test_lint_05_dev_extra_pins_one_ruff_version(_case: int) -> None:
    dev = _project_settings()["project"]["optional-dependencies"]["dev"]
    ruff = [entry for entry in dev if entry.startswith("ruff")]

    assert len(ruff) == 1
    assert re.fullmatch(r"ruff==\d+\.\d+\.\d+", ruff[0]), ruff[0]
