"""The page's worker.py: duration, stop file, signals and exit codes."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path

import pytest

from rpacore.cli import main as cli_main
from scripts.scheduling_recipe import extract_recipe, materialize
from tests.cli_helpers import run_cli

REPO_ROOT = Path(__file__).resolve().parents[1]
PAGE = REPO_ROOT / "docs" / "scheduling.md"


@pytest.fixture(autouse=True)
def scheduling_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """TST-01: every test runs in its own directory and leaves no root database."""

    def stray_databases() -> list[str]:
        return [name for name in ("rpacore.db", "queue.db") if (REPO_ROOT / name).exists()]

    assert stray_databases() == []
    monkeypatch.chdir(tmp_path)
    yield
    assert stray_databases() == []


def _env() -> dict[str, str]:
    env = os.environ.copy()
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = str(REPO_ROOT) if not existing else str(REPO_ROOT) + os.pathsep + existing
    return env


def _project(tmp_path: Path) -> Path:
    project = tmp_path / "demo"
    assert cli_main(["init", str(project)]) == 0
    materialize(
        extract_recipe(PAGE.read_text(encoding="utf-8")),
        project_dir=project,
        rpacore_exe=tmp_path / "bin" / "rpacore.exe",
        python_exe=Path(sys.executable),
    )
    return project


def _add_item(project: Path, reference: str, *, db: Path | None = None) -> str:
    result = run_cli(
        "queue",
        "add",
        "--db",
        str(db or project / "queue.db"),
        "--reference",
        reference,
        "--create",
        "--json",
        cwd=project,
    )
    assert result.returncode == 0, result.stderr
    return str(json.loads(result.stdout)["added"][0]["id"])


def _queue_statuses(project: Path, *, db: Path | None = None) -> dict[str, str]:
    result = run_cli(
        "queue",
        "list",
        "--db",
        str(db or project / "queue.db"),
        "--json",
        cwd=project,
    )
    assert result.returncode == 0, result.stderr
    return {record["id"]: record["status"] for record in json.loads(result.stdout)["records"]}


def _wait_until(predicate: Callable[[], bool], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError(f"condition not met within {timeout} seconds")


def _wait_exit(process: subprocess.Popen[bytes], timeout: float = 15.0) -> int:
    try:
        return process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        raise


@pytest.mark.parametrize("case", ["max-duration"], ids=["WRK-01-max-duration"])
def test_wrk_01_max_duration(tmp_path: Path, case: str) -> None:
    project = _project(tmp_path)
    item_ids = [_add_item(project, "CASE-1"), _add_item(project, "CASE-2")]
    log_path = tmp_path / "worker.log"

    with log_path.open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            [sys.executable, "worker.py", "--max-duration", "4"],
            cwd=project,
            env=_env(),
            stdout=subprocess.DEVNULL,
            stderr=log,
        )
        try:
            _wait_until(lambda: (project / "out").exists())
            item_ids.append(_add_item(project, "CASE-LATE"))
            code = _wait_exit(process, timeout=30)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()

    assert code == 75, log_path.read_text(encoding="utf-8", errors="replace")
    for item_id in item_ids:
        assert (project / "out" / f"{item_id}.txt").exists()
    assert "max_duration" in log_path.read_text(encoding="utf-8")


@pytest.mark.parametrize("case", ["queue-section"], ids=["WRK-01-queue-section"])
def test_wrk_01_uses_queue_section_from_any_cwd(tmp_path: Path, case: str) -> None:
    project = _project(tmp_path)
    with (project / "config.toml").open("a", encoding="utf-8") as handle:
        handle.write('\n[queue]\ndb_path = "state/queue.db"\n')
    (project / "state").mkdir()
    queue_db = project / "state" / "queue.db"
    item = _add_item(project, "CASE-1", db=queue_db)

    result = subprocess.run(
        [sys.executable, str(project / "worker.py"), "--max-duration", "3"],
        cwd=tmp_path,
        env=_env(),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 75, result.stdout + result.stderr
    assert (project / "out" / f"{item}.txt").exists()
    assert not (project / "queue.db").exists()
    assert not (tmp_path / "queue.db").exists()


@pytest.mark.parametrize("case", ["stop-file"], ids=["WRK-02-stop-file"])
def test_wrk_02_stop_file(tmp_path: Path, case: str) -> None:
    project = _project(tmp_path)
    log_path = tmp_path / "worker.log"
    with log_path.open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            [sys.executable, "worker.py"],
            cwd=project,
            env=_env(),
            stdout=subprocess.DEVNULL,
            stderr=log,
        )
        try:
            _wait_until(lambda: (project / "out").exists())
            (project / "worker.stop").write_text("", encoding="utf-8")
            _wait_until(
                lambda: "stop file found" in log_path.read_text(encoding="utf-8", errors="replace")
            )
            late = _add_item(project, "CASE-LATE")
            assert _wait_exit(process) == 0
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()

    assert not (project / "out" / f"{late}.txt").exists()
    assert _queue_statuses(project) == {late: "pending"}


@pytest.mark.parametrize("case", ["stop-file-present"], ids=["WRK-03-stop-file-present"])
def test_wrk_03_stop_file_present(tmp_path: Path, case: str) -> None:
    project = _project(tmp_path)
    item = _add_item(project, "CASE-1")
    (project / "worker.stop").write_text("", encoding="utf-8")

    result = subprocess.run(
        [sys.executable, "worker.py"],
        cwd=project,
        env=_env(),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert not (project / "out").exists()
    assert _queue_statuses(project) == {item: "pending"}
    assert "stop file present" in result.stderr


@pytest.mark.parametrize(
    "name",
    [
        pytest.param(
            "CTRL_BREAK_EVENT",
            marks=pytest.mark.skipif(os.name != "nt", reason="Windows console event"),
            id="WRK-04-ctrl-break",
        ),
        pytest.param(
            "SIGTERM",
            marks=pytest.mark.skipif(os.name == "nt", reason="POSIX signal; proven by check C3 on Linux"),
            id="WRK-04-sigterm",
        ),
        pytest.param(
            "SIGINT",
            marks=pytest.mark.skipif(os.name == "nt", reason="POSIX signal; proven by check C3 on Linux"),
            id="WRK-04-sigint",
        ),
    ],
)
def test_wrk_04_signal(tmp_path: Path, name: str) -> None:
    project = _project(tmp_path)
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    log_path = tmp_path / "worker.log"
    with log_path.open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            [sys.executable, "worker.py"],
            cwd=project,
            env=_env(),
            stdout=subprocess.DEVNULL,
            stderr=log,
            creationflags=creationflags,
        )
        try:
            _wait_until(lambda: (project / "out").exists() or process.poll() is not None)
            assert process.poll() is None, log_path.read_text(encoding="utf-8", errors="replace")
            process.send_signal(getattr(signal, name))
            code = _wait_exit(process)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()

    assert code == 0, log_path.read_text(encoding="utf-8", errors="replace")


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            "stop-file",
            id="WRK-06-stop-file-exit-0",
            marks=pytest.mark.skipif(os.name != "nt", reason="runs the .cmd wrapper on Windows"),
        ),
        pytest.param(
            "recycle",
            id="WRK-06-recycle-exit-75",
            marks=pytest.mark.skipif(os.name != "nt", reason="runs the .cmd wrapper on Windows"),
        ),
        pytest.param(
            "crash",
            id="WRK-06-crash-exit-1",
            marks=pytest.mark.skipif(os.name != "nt", reason="runs the .cmd wrapper on Windows"),
        ),
        pytest.param(
            "outside-cwd",
            id="WRK-06-outside-cwd",
            marks=pytest.mark.skipif(os.name != "nt", reason="runs the .cmd wrapper on Windows"),
        ),
    ],
)
def test_wrk_06_wrapper_exit_code_and_log(tmp_path: Path, case: str) -> None:
    project = _project(tmp_path)
    worker_id = "test-worker"
    wrapper = project / "run-worker.cmd"
    cwd = tmp_path if case == "outside-cwd" else project
    if case in ("stop-file", "outside-cwd"):
        (project / "worker.stop").write_text("", encoding="utf-8")
    elif case == "recycle":
        # The page's wrapper runs a full day; shorten it so the recycle is observable.
        data = wrapper.read_bytes()
        assert b"--max-duration 82800" in data
        wrapper.write_bytes(data.replace(b"--max-duration 82800", b"--max-duration 3"))
    else:
        (project / "config.toml").write_text("max_retries = [", encoding="utf-8")
    env = _env()
    env["WORKER_ID"] = worker_id
    before = datetime.now().date()

    result = subprocess.run(
        ["cmd", "/c", str(wrapper)],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )

    expected = {"stop-file": 0, "outside-cwd": 0, "recycle": 75, "crash": 1}[case]
    assert result.returncode == expected, result.stdout + result.stderr
    logs = list((project / "logs").glob(f"worker-{worker_id}-*.log"))
    assert len(logs) == 1
    run_date = logs[0].stem.removeprefix(f"worker-{worker_id}-")
    assert run_date in {before.isoformat(), datetime.now().date().isoformat()}
    log_text = logs[0].read_text(encoding="utf-8", errors="replace")
    assert f"starting worker {worker_id}" in log_text
    if case == "crash":
        assert "Traceback" in log_text
    else:
        assert ("stop file present" if case != "recycle" else "max_duration") in log_text
