"""Register the scheduling recipe's Windows tasks for real and record evidence.

Run it by hand on a logged-on Windows desktop:

    python scripts/smoke_task_scheduler.py --work-dir <empty directory>

It creates a project under ``--work-dir`` in a directory whose name is outside
cp1252, registers the page's scheduled-run and logged-on worker tasks in a fresh
Task Scheduler folder, checks them, always cleans up, writes
``smoke-evidence.json`` under ``--work-dir`` and exits 0 only when every check
passed. Exit 2 means it refused before touching Task Scheduler.

The fake-scheduler tests (``tests/test_task_scheduler_smoke.py``) prove the
refusals and the cleanup-on-failure; the real run is check C1 in the task.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import secrets
import subprocess
import sys
import sysconfig
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from importlib import metadata
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
# Run as a script from scripts/ before rpacore is installed, like
# scripts/validate_installed_wheel.py.
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.scheduling_recipe import extract_recipe, materialize

PAGE = REPO_ROOT / "docs" / "scheduling.md"
PROJECT_SUBDIR = Path("\u03a9 smoke") / "invoices"  # Omega: outside cp1252
POLL_SECONDS = 0.5
# A chosen margin, not a measured bound: the worker wrapper logs "starting
# worker" within about a second (its PowerShell date call included), so a
# second instance would show well inside it.
SECOND_RUN_GRACE_SECONDS = 5.0
RUNNING = 0x41301
# HRESULT_FROM_WIN32(ERROR_REQUEST_REFUSED): IgnoreNew refused a start while an
# instance ran. It replaces the last result, so it says nothing about the state.
REFUSED = 0x800710E0
NOT_RUN = 0x41303
ENDED = 0x41306
SCHEDULED = "scheduled"
WORKER = "worker"
QUEUE_REFERENCES = ("SMOKE-1", "SMOKE-2", "SMOKE-3")
_FOLDER = re.compile(r"^\\rpacore-smoke-[0-9a-f]{8}\\$")
_TASK_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


class SmokeError(RuntimeError):
    """A check failed or the smoke cannot continue."""


@dataclass
class Check:
    name: str
    expected: object
    observed: object
    passed: bool


@dataclass
class SmokeResult:
    passed: bool = False
    folder: str = ""
    checks: list[Check] = field(default_factory=list)
    cleanup: list[str] = field(default_factory=list)
    cleanup_errors: list[str] = field(default_factory=list)
    error: str | None = None
    evidence_path: Path | None = None


def _normalize_folder(folder: str) -> str:
    return "\\" + folder.strip("\\") + "\\"


def _powershell_quote(text: str) -> str:
    return text.replace("'", "''")


class TaskScheduler:
    """The real Task Scheduler, restricted to one folder.

    Every task method takes a bare task name and refuses anything that could
    leave ``folder`` (SMK-05, N4).
    """

    def __init__(self, folder: str) -> None:
        self.folder = _normalize_folder(folder)

    def _task_path(self, name: str) -> str:
        if not _TASK_NAME.fullmatch(name):
            raise ValueError(f"task name is outside {self.folder}: {name!r}")
        return self.folder + name

    def _run(self, *command: str) -> subprocess.CompletedProcess[str]:
        completed = subprocess.run(list(command), check=False, capture_output=True, text=True)
        if completed.returncode != 0:
            detail = (completed.stderr or completed.stdout).strip()
            raise SmokeError(
                f"{command[0]} {command[1] if len(command) > 1 else ''} "
                f"failed with {completed.returncode}: {detail}"
            )
        return completed

    def create(self, name: str, xml_path: Path) -> None:
        task = self._task_path(name)
        self._run("schtasks", "/Create", "/XML", str(xml_path), "/TN", task, "/F")

    def run(self, name: str) -> None:
        self._run("schtasks", "/Run", "/TN", self._task_path(name))

    def end(self, name: str) -> None:
        self._run("schtasks", "/End", "/TN", self._task_path(name))

    def _powershell_task(self, name: str, cmdlet: str, expression: str) -> str:
        """Run ``cmdlet`` on the task as ``$task`` and return ``expression``."""
        self._task_path(name)
        script = (
            f"$task = {cmdlet} -TaskPath '{_powershell_quote(self.folder)}' "
            f"-TaskName '{_powershell_quote(name)}'; {expression}"
        )
        completed = self._run(
            "powershell", "-NoProfile", "-NonInteractive", "-Command", script
        )
        return completed.stdout.strip()

    def last_result(self, name: str) -> int:
        """The Last Run Result, numeric so the Windows language does not matter."""
        return int(
            self._powershell_task(name, "Get-ScheduledTaskInfo", "[uint32]$task.LastTaskResult")
        )

    def is_running(self, name: str) -> bool:
        """The task's state; the Last Run Result cannot tell (see ``REFUSED``)."""
        state = self._powershell_task(name, "Get-ScheduledTask", "$task.State.ToString()")
        return state == "Running"

    def delete(self, name: str) -> None:
        self._run("schtasks", "/Delete", "/TN", self._task_path(name), "/F")

    def folder_exists(self) -> bool:
        completed = subprocess.run(
            ["schtasks", "/Query", "/TN", self.folder],
            check=False,
            capture_output=True,
            text=True,
        )
        return completed.returncode == 0

    def delete_folder(self) -> None:
        folder_name = self.folder.strip("\\")
        script = (
            "$service = New-Object -ComObject Schedule.Service; "
            "$service.Connect(); "
            f"$service.GetFolder('\\').DeleteFolder('{_powershell_quote(folder_name)}', 0)"
        )
        self._run("powershell", "-NoProfile", "-NonInteractive", "-Command", script)


def _cli(python_exe: Path, *args: str, cwd: Path | None = None) -> str:
    # The project path is outside cp1252, and a Windows console defaults to
    # cp1252: without this, rpacore's own receipt fails to print.
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    completed = subprocess.run(
        [str(python_exe), "-m", "rpacore.cli", *args],
        cwd=None if cwd is None else str(cwd),
        env=env,
        check=False,
        capture_output=True,
        encoding="utf-8",
    )
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip()
        raise SmokeError(
            f"rpacore {' '.join(args[:2])} failed with {completed.returncode}: {detail}"
        )
    return completed.stdout


def _check(
    checks: list[Check], name: str, expected: object, observed: object
) -> None:
    passed = expected == observed
    checks.append(Check(name, expected, observed, passed))
    if not passed:
        raise SmokeError(f"{name}: expected {expected!r}, observed {observed!r}")


def _wait_finished(
    scheduler: TaskScheduler, name: str, *, after: int, timeout: float
) -> int:
    """Poll until the task reports a terminal result newer than ``after``."""
    deadline = time.monotonic() + timeout
    changed = False
    while True:
        value = scheduler.last_result(name)
        if value != after:
            changed = True
        if changed and value not in (RUNNING, NOT_RUN):
            return value
        if time.monotonic() >= deadline:
            return value
        time.sleep(POLL_SECONDS)


def _wait_value(scheduler: TaskScheduler, name: str, expected: int, timeout: float) -> int:
    deadline = time.monotonic() + timeout
    while True:
        value = scheduler.last_result(name)
        if value == expected or time.monotonic() >= deadline:
            return value
        time.sleep(POLL_SECONDS)


def _wait_for(predicate: Callable[[], bool], timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(POLL_SECONDS)
    return predicate()


def _read_logs(project: Path, pattern: str) -> str:
    chunks = [
        path.read_text(encoding="utf-8", errors="replace")
        for path in sorted((project / "logs").glob(pattern))
    ]
    return "\n".join(chunks)


def _queue_statuses(python_exe: Path, queue_db: Path) -> dict[str, str]:
    output = _cli(python_exe, "queue", "list", "--db", str(queue_db), "--json")
    records = json.loads(output)["records"]
    return {str(record["id"]): str(record["status"]) for record in records}


def _current_logon_user() -> str:
    """The account the logged-on worker task's logon trigger names."""
    return f"{os.environ['USERDOMAIN']}\\{os.environ['USERNAME']}"


def _rpacore_version() -> str:
    try:
        return metadata.version("rpacore")
    except metadata.PackageNotFoundError:
        return "unknown"


def _sanitize(message: str, work_dir: Path) -> str:
    """Keep user names and absolute paths out of the recorded evidence."""
    text = message.replace(str(work_dir), "<work-dir>")
    return text.replace(str(Path.home()), "~")


def _relative(path: Path, work_dir: Path) -> str:
    try:
        return path.resolve().relative_to(work_dir.resolve()).as_posix()
    except ValueError:
        return path.name


def _write_evidence(
    result: SmokeResult,
    *,
    work_dir: Path,
    project: Path,
    queue_db: Path,
    rpacore_exe: Path,
    python_exe: Path,
) -> None:
    evidence = {
        "passed": result.passed,
        "error": result.error,
        "folder": result.folder,
        "checks": [
            {
                "name": check.name,
                "expected": check.expected,
                "observed": check.observed,
                "passed": check.passed,
            }
            for check in result.checks
        ],
        "cleanup": result.cleanup,
        "cleanup_errors": result.cleanup_errors,
        "windows_version": f"{platform.system()} {platform.release()} {platform.version()}",
        "python_version": platform.python_version(),
        "rpacore_version": _rpacore_version(),
        "paths": {
            "project": _relative(project, work_dir),
            "queue_db": _relative(queue_db, work_dir),
            "log_dir": _relative(project / "logs", work_dir),
            "evidence": "smoke-evidence.json",
        },
        "executables": {
            "rpacore": rpacore_exe.name,
            "python": python_exe.name,
        },
    }
    path = work_dir / "smoke-evidence.json"
    path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    result.evidence_path = path


def run_smoke(
    work_dir: Path,
    scheduler: TaskScheduler,
    *,
    rpacore_exe: Path,
    python_exe: Path,
    logon_user: str,
    timeout: float,
) -> SmokeResult:
    """Run the recipe's Windows tasks through ``scheduler``; always clean up."""
    work_dir = Path(work_dir).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    project = work_dir / PROJECT_SUBDIR
    queue_db = project / "queue.db"
    config = project / "config.toml"
    result = SmokeResult(folder=scheduler.folder)
    created: list[str] = []
    folder_owned = False

    try:
        if not _FOLDER.fullmatch(scheduler.folder):
            raise SmokeError(f"task folder is not a smoke folder: {scheduler.folder!r}")
        if scheduler.folder_exists():
            raise SmokeError(f"task folder already exists: {scheduler.folder}")
        folder_owned = True

        _cli(python_exe, "init", str(project), cwd=work_dir)
        recipe = extract_recipe(PAGE.read_text(encoding="utf-8"))
        materialize(
            recipe,
            project_dir=project,
            rpacore_exe=rpacore_exe,
            python_exe=python_exe,
            logon_user=logon_user,
        )

        scheduler.create(SCHEDULED, project / "rpacore-scheduled.xml")
        created.append(SCHEDULED)
        scheduler.create(WORKER, project / "rpacore-worker.xml")
        created.append(WORKER)

        scheduler.run(SCHEDULED)
        observed = _wait_finished(scheduler, SCHEDULED, after=NOT_RUN, timeout=timeout)
        _check(result.checks, "scheduled-run-exit", 0, observed)
        log_text = _read_logs(project, "scheduled-*.log")
        _check(
            result.checks,
            "scheduled-run-receipt",
            True,
            "Transaction " in log_text and "rpacore transaction show " in log_text,
        )

        config_text = config.read_text(encoding="utf-8")
        config.write_text("max_retries = [", encoding="utf-8")
        try:
            scheduler.run(SCHEDULED)
            observed = _wait_finished(scheduler, SCHEDULED, after=0, timeout=timeout)
            _check(result.checks, "broken-config-exit", 1, observed)
        finally:
            config.write_text(config_text, encoding="utf-8")

        item_ids: list[str] = []
        for reference in QUEUE_REFERENCES:
            output = _cli(
                python_exe,
                "queue",
                "add",
                "--db",
                str(queue_db),
                "--reference",
                reference,
                "--create",
                "--json",
                cwd=project,
            )
            item_ids.append(str(json.loads(output)["added"][0]["id"]))

        scheduler.run(WORKER)
        observed = _wait_value(scheduler, WORKER, RUNNING, timeout)
        _check(result.checks, "worker-started", RUNNING, observed)

        def items_done() -> bool:
            return all(
                (project / "out" / f"{item_id}.txt").exists() for item_id in item_ids
            ) and all(
                status == "successful"
                for status in _queue_statuses(python_exe, queue_db).values()
            )

        _check(result.checks, "queued-items-complete", True, _wait_for(items_done, timeout))

        starts_before = _read_logs(project, "worker-*.log").count("starting worker")
        try:
            scheduler.run(WORKER)
        except SmokeError:
            # IgnoreNew may refuse the second run, which is the point.
            pass
        time.sleep(SECOND_RUN_GRACE_SECONDS)
        starts_after = _read_logs(project, "worker-*.log").count("starting worker")
        _check(result.checks, "second-run-starts-no-worker", starts_before, starts_after)
        _check(
            result.checks,
            "second-run-worker-still-running",
            True,
            scheduler.is_running(WORKER),
        )

        (project / "worker.stop").write_text("", encoding="utf-8")
        stopped = _wait_for(
            lambda: "worker stopped: stop_event" in _read_logs(project, "worker-*.log"),
            timeout,
        )
        _check(result.checks, "worker-stop-logged", True, stopped)
        _check(result.checks, "worker-stop-exit", 0, _wait_value(scheduler, WORKER, 0, timeout))
        (project / "worker.stop").unlink()

        scheduler.run(WORKER)
        observed = _wait_value(scheduler, WORKER, RUNNING, timeout)
        _check(result.checks, "worker-restarted", RUNNING, observed)
        scheduler.end(WORKER)
        observed = _wait_finished(scheduler, WORKER, after=RUNNING, timeout=timeout)
        _check(result.checks, "ended-task-result", ENDED, observed)
    except Exception as exc:  # every failure is evidence and exit 1
        result.error = _sanitize(f"{type(exc).__name__}: {exc}", work_dir)
    finally:
        stop_file = project / "worker.stop"
        if stop_file.exists():
            try:
                stop_file.unlink()
                result.cleanup.append("remove worker.stop")
            except OSError as exc:
                result.cleanup_errors.append(f"remove worker.stop: {type(exc).__name__}: {exc}")
        for name in created:
            try:
                if scheduler.is_running(name):
                    scheduler.end(name)
                    result.cleanup.append(f"end {name}")
            except Exception as exc:  # cleanup never masks the report
                result.cleanup_errors.append(f"end {name}: {type(exc).__name__}: {exc}")
            try:
                scheduler.delete(name)
                result.cleanup.append(f"delete {name}")
            except Exception as exc:
                result.cleanup_errors.append(f"delete {name}: {type(exc).__name__}: {exc}")
        if folder_owned:
            try:
                if scheduler.folder_exists():
                    scheduler.delete_folder()
                    result.cleanup.append("delete folder")
            except Exception as exc:
                result.cleanup_errors.append(f"delete folder: {type(exc).__name__}: {exc}")
            try:
                if scheduler.folder_exists():
                    result.cleanup_errors.append("folder still exists after cleanup")
            except Exception as exc:
                result.cleanup_errors.append(
                    f"folder check: {type(exc).__name__}: {exc}"
                )
        result.passed = (
            result.error is None
            and not result.cleanup_errors
            and bool(result.checks)
            and all(check.passed for check in result.checks)
        )
        result.cleanup_errors = [_sanitize(error, work_dir) for error in result.cleanup_errors]
        try:
            _write_evidence(
                result,
                work_dir=work_dir,
                project=project,
                queue_db=queue_db,
                rpacore_exe=rpacore_exe,
                python_exe=python_exe,
            )
        except OSError as exc:
            result.passed = False
            result.cleanup_errors.append(f"write evidence: {type(exc).__name__}: {exc}")
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="seconds to wait for each task result (default: 120)",
    )
    args = parser.parse_args(argv)

    if os.name != "nt":
        print("the Task Scheduler smoke runs only on Windows", file=sys.stderr)
        return 2
    work_dir: Path = args.work_dir.resolve()
    if work_dir.exists():
        if not work_dir.is_dir():
            print(f"--work-dir is not a directory: {work_dir}", file=sys.stderr)
            return 2
        if any(work_dir.iterdir()):
            print(f"--work-dir is not empty: {work_dir}", file=sys.stderr)
            return 2
    work_dir.mkdir(parents=True, exist_ok=True)

    scripts = Path(sysconfig.get_path("scripts") or "")
    rpacore_exe = scripts / "rpacore.exe"
    scheduler = TaskScheduler(f"\\rpacore-smoke-{secrets.token_hex(4)}\\")
    result = run_smoke(
        work_dir,
        scheduler,
        rpacore_exe=rpacore_exe,
        python_exe=Path(sys.executable),
        logon_user=_current_logon_user(),
        timeout=args.timeout,
    )
    if result.passed:
        print(f"smoke passed; evidence: {result.evidence_path}")
        return 0
    print(f"smoke failed: {result.error or result.cleanup_errors}", file=sys.stderr)
    print(f"evidence: {result.evidence_path}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
