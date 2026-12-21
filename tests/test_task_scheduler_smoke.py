"""The Task Scheduler smoke: refusals and cleanup, without a real scheduler."""

from __future__ import annotations

import json
import os
import sys
import threading
import tomllib
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import cast

import pytest

import scripts.smoke_task_scheduler as smoke
from scripts.smoke_task_scheduler import (
    ENDED,
    NOT_RUN,
    PROJECT_SUBDIR,
    REFUSED,
    RUNNING,
    SmokeResult,
    TaskScheduler,
    main,
    run_smoke,
)
from tests.cli_helpers import env_with_repo_root

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _rpacore_importable(monkeypatch: pytest.MonkeyPatch) -> None:
    """The smoke's child CLI processes import rpacore from the checkout."""
    monkeypatch.setenv("PYTHONPATH", env_with_repo_root()["PYTHONPATH"])


@pytest.fixture(autouse=True)
def scheduling_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """TST-01: every test runs in its own directory and leaves no root database."""

    def stray_databases() -> list[str]:
        return [name for name in ("rpacore.db", "queue.db") if (REPO_ROOT / name).exists()]

    assert stray_databases() == []
    monkeypatch.chdir(tmp_path)
    yield
    assert stray_databases() == []


class FakeScheduler:
    """Records calls, holds task states and can fail any step."""

    def __init__(
        self,
        folder: str = "\\rpacore-smoke-0123abcd\\",
        *,
        folder_created: bool = False,
        results: dict[str, list[int]] | None = None,
        fail_on: Callable[[str, str], bool] | None = None,
        on_run: Callable[[str], None] | None = None,
    ) -> None:
        self.folder = folder
        self.calls: list[tuple[str, str]] = []
        self.tasks: dict[str, int] = {}
        self.folder_created = folder_created
        self._results = {name: list(values) for name, values in (results or {}).items()}
        self.fail_on = fail_on
        self.on_run = on_run

    def _guard(self, name: str) -> None:
        if "\\" in name or "/" in name:
            raise ValueError(f"task name is outside {self.folder}: {name!r}")

    def _record(self, method: str, name: str = "") -> None:
        self._guard(name)
        self.calls.append((method, name))
        if self.fail_on is not None and self.fail_on(method, name):
            raise RuntimeError(f"fake scheduler failed: {method} {name}")

    def create(self, name: str, xml_path: Path) -> None:
        self._record("create", name)
        self.tasks[name] = NOT_RUN
        self.folder_created = True

    def run(self, name: str) -> None:
        self._record("run", name)
        sequence = self._results.get(name)
        self.tasks[name] = sequence.pop(0) if sequence else 0
        if self.on_run is not None:
            self.on_run(name)

    def end(self, name: str) -> None:
        self._record("end", name)
        self.tasks[name] = ENDED

    def last_result(self, name: str) -> int:
        self._guard(name)
        return self.tasks.get(name, NOT_RUN)

    def is_running(self, name: str) -> bool:
        self._guard(name)
        return self.tasks.get(name) == RUNNING

    def delete(self, name: str) -> None:
        self._record("delete", name)
        self.tasks.pop(name, None)

    def folder_exists(self) -> bool:
        self.calls.append(("folder_exists", ""))
        return self.folder_created

    def delete_folder(self) -> None:
        self.calls.append(("delete_folder", ""))
        self.folder_created = False


def _project(work_dir: Path) -> Path:
    return work_dir / PROJECT_SUBDIR


def _write_receipt(work_dir: Path) -> Callable[[str], None]:
    def on_run(name: str) -> None:
        logs = _project(work_dir) / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        with (logs / "scheduled-test.log").open("a", encoding="utf-8") as handle:
            handle.write(f"Transaction fake-{name}: SUCCESSFUL\nrpacore transaction show fake-{name}\n")

    return on_run


def _run(work_dir: Path, scheduler: FakeScheduler, *, timeout: float = 1.0) -> SmokeResult:
    return run_smoke(
        work_dir,
        cast(TaskScheduler, scheduler),
        rpacore_exe=Path(sys.executable),
        python_exe=Path(sys.executable),
        logon_user="SMOKE\\tester",
        timeout=timeout,
    )


class _ScriptedScheduler(FakeScheduler):
    """Behaves like Task Scheduler running the recipe's tasks, every check passing.

    The scheduled task logs a receipt and ends 0, then 1 (broken config). The
    worker task logs one "starting worker" line per instance, completes every
    queued item, refuses a run while it runs (IgnoreNew: the last result reads
    REFUSED and the worker keeps running), and, like worker.py, stops with 0
    once worker.stop appears.
    """

    def __init__(self, work_dir: Path) -> None:
        super().__init__(results={"scheduled": [0, 1]}, on_run=_write_receipt(work_dir))
        self.project = _project(work_dir)
        self.stopped = threading.Event()
        self.worker_running = False
        self._lock = threading.Lock()
        self._worker = threading.Thread(target=self._watch_stop_file, daemon=True)
        self._worker.start()

    def _log(self, line: str) -> None:
        logs = self.project / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        with (logs / "worker-test.log").open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")

    def run(self, name: str) -> None:
        if name != "worker":
            super().run(name)
            return
        self._record("run", name)
        with self._lock:
            if self.worker_running:
                self.tasks[name] = REFUSED
                return
            self.worker_running = True
            self.tasks[name] = RUNNING
            self._log("starting worker test")
        queue_db = self.project / "queue.db"
        for item_id in _ORIGINAL_QUEUE_STATUSES(Path(sys.executable), queue_db):
            out = self.project / "out"
            out.mkdir(exist_ok=True)
            (out / f"{item_id}.txt").write_text("done", encoding="utf-8")

    def _watch_stop_file(self) -> None:
        while not self.stopped.wait(0.01):
            with self._lock:
                if self.worker_running and (self.project / "worker.stop").exists():
                    self._log("worker stopped: stop_event")
                    self.worker_running = False
                    self.tasks["worker"] = 0

    def is_running(self, name: str) -> bool:
        if name == "worker":
            return self.worker_running
        return super().is_running(name)

    def end(self, name: str) -> None:
        super().end(name)
        if name == "worker":
            self.worker_running = False


_ORIGINAL_QUEUE_STATUSES = smoke._queue_statuses


@pytest.mark.parametrize("case", [pytest.param("all-pass", id="SMK-01-fake-success-path")])
def test_smk_01_every_check_passes_with_a_working_scheduler(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    work_dir = tmp_path / "work"
    monkeypatch.setattr(smoke, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(smoke, "SECOND_RUN_GRACE_SECONDS", 0.2)
    # The scripted worker writes the outputs; it does not run the queue.
    monkeypatch.setattr(
        smoke,
        "_queue_statuses",
        lambda python_exe, queue_db: {
            item_id: "successful" for item_id in _ORIGINAL_QUEUE_STATUSES(python_exe, queue_db)
        },
    )
    scheduler = _ScriptedScheduler(work_dir)
    try:
        result = _run(work_dir, scheduler, timeout=5.0)
    finally:
        scheduler.stopped.set()

    assert result.error is None, result.error
    assert result.cleanup_errors == []
    assert result.passed is True
    assert [check.name for check in result.checks] == [
        "scheduled-run-exit",
        "scheduled-run-receipt",
        "broken-config-exit",
        "worker-started",
        "queued-items-complete",
        "second-run-starts-no-worker",
        "second-run-worker-still-running",
        "worker-stop-logged",
        "worker-stop-exit",
        "worker-restarted",
        "ended-task-result",
    ]
    assert scheduler.tasks == {}
    assert scheduler.folder_created is False
    assert not (_project(work_dir) / "worker.stop").exists()
    evidence = json.loads((work_dir / "smoke-evidence.json").read_text(encoding="utf-8"))
    assert evidence["passed"] is True


@pytest.mark.parametrize("case", [pytest.param("failed-check", id="SMK-02-failed-check")])
def test_smk_02_failure_cleans_up_and_restores(tmp_path: Path, case: str) -> None:
    work_dir = tmp_path / "work"
    scheduler = FakeScheduler(
        results={"scheduled": [0, 0]}, on_run=_write_receipt(work_dir)
    )
    project = _project(work_dir)

    result = _run(work_dir, scheduler, timeout=0.5)

    assert result.passed is False
    assert result.error is not None and result.error.startswith("SmokeError: broken-config-exit")
    # The broken config is restored before cleanup.
    assert (project / "config.toml").read_text(encoding="utf-8").startswith("max_retries = 0")
    # Every registered task and the folder are gone.
    assert scheduler.tasks == {}
    assert scheduler.folder_created is False
    methods = [method for method, _ in scheduler.calls]
    assert methods.count("delete") == 2
    assert "delete_folder" in methods
    evidence = json.loads((work_dir / "smoke-evidence.json").read_text(encoding="utf-8"))
    assert evidence["passed"] is False
    assert evidence["error"]
    broken = [check for check in evidence["checks"] if check["name"] == "broken-config-exit"]
    assert broken and broken[0]["passed"] is False


@pytest.mark.parametrize(
    "case", [pytest.param("running-task", id="SMK-02-cleanup-ends-running-task")]
)
def test_smk_02_cleanup_ends_a_running_task(tmp_path: Path, case: str) -> None:
    work_dir = tmp_path / "work"
    scheduler = FakeScheduler(
        results={"scheduled": [0, 1], "worker": [RUNNING]},
        on_run=_write_receipt(work_dir),
    )

    result = _run(work_dir, scheduler, timeout=0.2)

    assert result.passed is False
    assert "end worker" in result.cleanup
    worker_calls = [method for method, name in scheduler.calls if name == "worker"]
    assert worker_calls.index("end") < worker_calls.index("delete")


@pytest.mark.parametrize(
    "case", [pytest.param("cleanup-error", id="SMK-02-cleanup-error-recorded")]
)
def test_smk_02_cleanup_error_is_recorded(tmp_path: Path, case: str) -> None:
    work_dir = tmp_path / "work"
    scheduler = FakeScheduler(
        results={"scheduled": [0, 0]},
        fail_on=lambda method, name: method == "delete" and name == "worker",
        on_run=_write_receipt(work_dir),
    )

    result = _run(work_dir, scheduler, timeout=0.5)

    assert result.passed is False
    assert any("delete worker" in error for error in result.cleanup_errors)
    methods = [method for method, _ in scheduler.calls]
    assert methods.count("delete") == 2
    assert "delete_folder" in methods
    evidence = json.loads((work_dir / "smoke-evidence.json").read_text(encoding="utf-8"))
    assert evidence["passed"] is False
    assert evidence["cleanup_errors"]


@pytest.mark.parametrize(
    "case", [pytest.param("queue-db", id="SMK-04-paths-under-work-dir")])
def test_smk_04_every_path_lives_under_work_dir(tmp_path: Path, case: str) -> None:
    work_dir = tmp_path / "work"
    scheduler = FakeScheduler(
        results={"scheduled": [0, 1]},
        fail_on=lambda method, name: method == "run" and name == "worker",
        on_run=_write_receipt(work_dir),
    )

    result = _run(work_dir, scheduler)

    project = _project(work_dir)
    assert result.passed is False
    assert result.error is not None and "RuntimeError" in result.error
    assert project.is_dir()
    assert any("\u03a9" in part for part in project.parts)
    # The project database is configured inside the project, not by an absolute
    # path elsewhere, and the queue database is passed explicitly under it.
    manifest = tomllib.loads((project / "rpacore.toml").read_text(encoding="utf-8"))
    assert manifest["storage"]["transaction_db_path"] == "rpacore.db"
    assert (project / "queue.db").exists()
    databases = list(tmp_path.rglob("*.db"))
    assert databases and all(path.is_relative_to(work_dir) for path in databases)
    logs = list(tmp_path.rglob("scheduled-*.log"))
    assert logs and all(path.is_relative_to(work_dir) for path in logs)


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("fresh-folder", id="SMK-05-fresh-folder"),
        pytest.param("existing-folder", id="SMK-05-folder-already-exists"),
        pytest.param("bad-folder", id="SMK-05-folder-name"),
    ],
)
def test_smk_05_only_its_own_folder(tmp_path: Path, case: str) -> None:
    work_dir = tmp_path / "work"
    if case == "fresh-folder":
        scheduler = FakeScheduler(
            results={"scheduled": [0]},
            fail_on=lambda method, name: method == "run",
            on_run=_write_receipt(work_dir),
        )
        result = _run(work_dir, scheduler)
        assert result.passed is False
        assert result.folder == "\\rpacore-smoke-0123abcd\\"
        task_calls = [
            (method, name)
            for method, name in scheduler.calls
            if method in {"create", "run", "end", "delete"}
        ]
        assert task_calls
        assert all("\\" not in name and "/" not in name for _, name in task_calls)
        assert scheduler.folder_created is False
        assert ("delete_folder", "") in scheduler.calls
    elif case == "existing-folder":
        scheduler = FakeScheduler(folder_created=True)
        result = _run(work_dir, scheduler)
        assert result.passed is False
        assert "already exists" in (result.error or "")
        # A folder that was not ours is neither used nor deleted.
        assert scheduler.calls == [("folder_exists", "")]
        assert scheduler.folder_created is True
    else:
        scheduler = FakeScheduler(folder="\\not-a-smoke-folder\\")
        result = _run(work_dir, scheduler)
        assert result.passed is False
        assert "not a smoke folder" in (result.error or "")
        assert scheduler.calls == []
    assert (work_dir / "smoke-evidence.json").exists()


@pytest.mark.parametrize(
    "method",
    [
        pytest.param("create", id="SMK-05-refuses-create"),
        pytest.param("run", id="SMK-05-refuses-run"),
        pytest.param("end", id="SMK-05-refuses-end"),
        pytest.param("last_result", id="SMK-05-refuses-last-result"),
        pytest.param("is_running", id="SMK-05-refuses-is-running"),
        pytest.param("delete", id="SMK-05-refuses-delete"),
    ],
)
def test_smk_05_scheduler_refuses_names_outside_folder(tmp_path: Path, method: str) -> None:
    scheduler = TaskScheduler("\\rpacore-smoke-0123abcd\\")
    arguments: tuple[object, ...] = (
        (r"\other\task", tmp_path / "task.xml") if method == "create" else (r"\other\task",)
    )

    with pytest.raises(ValueError, match="outside"):
        getattr(scheduler, method)(*arguments)


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            "platform",
            id="SMK-03-non-windows",
            marks=pytest.mark.skipif(os.name == "nt", reason="runs only off Windows"),
        ),
        pytest.param(
            "non-empty",
            id="SMK-03-non-empty-work-dir",
            marks=pytest.mark.skipif(os.name != "nt", reason="the platform check comes first"),
        ),
    ],
)
def test_smk_03_refuses_before_task_scheduler(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], case: str
) -> None:
    work_dir = tmp_path / "work"
    if case == "non-empty":
        work_dir.mkdir()
        (work_dir / "keep.txt").write_text("operator data", encoding="utf-8")

    assert main(["--work-dir", str(work_dir)]) == 2

    message = capsys.readouterr().err
    assert message.strip()
    if case == "platform":
        assert "Windows" in message
        assert not work_dir.exists()
    else:
        assert "not empty" in message
        assert (work_dir / "keep.txt").read_text(encoding="utf-8") == "operator data"


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            "file",
            id="SMK-03-work-dir-is-file",
            marks=pytest.mark.skipif(os.name != "nt", reason="the platform check comes first"),
        )
    ],
)
def test_smk_03_work_dir_is_a_file(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    case: str,
) -> None:
    target = tmp_path / "work"
    target.write_text("operator data", encoding="utf-8")

    assert main(["--work-dir", str(target)]) == 2

    assert "not a directory" in capsys.readouterr().err
    assert target.read_text(encoding="utf-8") == "operator data"


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            "passed",
            id="SMK-01-main-returns-0",
            marks=pytest.mark.skipif(os.name != "nt", reason="the platform check comes first"),
        ),
        pytest.param(
            "failed",
            id="SMK-02-main-returns-1",
            marks=pytest.mark.skipif(os.name != "nt", reason="the platform check comes first"),
        ),
    ],
)
def test_main_reports_result(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    result = SmokeResult(passed=case == "passed", evidence_path=tmp_path / "evidence.json")
    monkeypatch.setattr("scripts.smoke_task_scheduler.run_smoke", lambda *args, **kwargs: result)

    assert main(["--work-dir", str(tmp_path / "work")]) == (0 if case == "passed" else 1)

    captured = capsys.readouterr()
    if case == "passed":
        assert "smoke passed" in captured.out
    else:
        assert "smoke failed" in captured.err
