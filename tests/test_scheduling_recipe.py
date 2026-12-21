"""The scheduling recipe page, its extractor, and the scheduled wrapper."""

from __future__ import annotations

import configparser
import os
import re
import shlex
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path

import pytest

from rpacore.cli import main as cli_main
from scripts.scheduling_recipe import (
    RECIPE_FILES,
    crontab_command,
    extract_recipe,
    materialize,
)
from tests.cli_helpers import env_with_repo_root

REPO_ROOT = Path(__file__).resolve().parents[1]
PAGE = REPO_ROOT / "docs" / "scheduling.md"
TASK_NS = {"t": "http://schemas.microsoft.com/windows/2004/02/mit/task"}
WINDOWS_ONLY = pytest.mark.skipif(os.name != "nt", reason="runs the .cmd wrapper on Windows")
POSIX_FLOCK = pytest.mark.skipif(
    os.name == "nt" or shutil.which("flock") is None,
    reason="needs a POSIX shell with flock",
)


@pytest.fixture(autouse=True)
def scheduling_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """TST-01: every test runs in its own directory and leaves no root database."""

    def stray_databases() -> list[str]:
        return [name for name in ("rpacore.db", "queue.db") if (REPO_ROOT / name).exists()]

    assert stray_databases() == []
    monkeypatch.chdir(tmp_path)
    yield
    assert stray_databases() == []


def _page_text() -> str:
    return PAGE.read_text(encoding="utf-8")


def _section(markdown: str, heading: str) -> str:
    level = len(heading) - len(heading.lstrip("#"))
    start = markdown.index(heading) + len(heading)
    rest = markdown[start:]
    end = re.search(rf"\n#{{1,{level}}} ", rest)
    return rest if end is None else rest[: end.start()]


def _normalized_section(heading: str) -> str:
    return " ".join(_section(_page_text(), heading).split())


def _write_rpacore_shim(directory: Path) -> Path:
    """Stand in for the installed ``rpacore.exe`` the wrapper would call."""
    shim = directory / "rpacore.cmd"
    shim.write_bytes(
        ("\r\n".join(("@echo off", f'"{sys.executable}" -m rpacore.cli %*')) + "\r\n").encode("ascii")
    )
    return shim


def _init_project(parent: Path) -> Path:
    project = parent / "demo"
    assert cli_main(["init", str(project)]) == 0
    return project


def _run_wrapper(
    project: Path, *, cwd: Path | None = None, wrapper: str = "run-scheduled.cmd"
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["cmd", "/c", str(project / wrapper)],
        cwd=cwd or project,
        env=env_with_repo_root(),
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize(
    "case",
    ["page-title", "intro", "readme-entry"],
    ids=["DOC-01-page-title", "DOC-01-intro", "DOC-01-readme-entry"],
)
def test_doc_01_page_is_indexed(case: str) -> None:
    text = _page_text()
    if case == "page-title":
        assert text.startswith("# Running on a Schedule\n")
    elif case == "intro":
        intro = " ".join(text.split("\n## ", 1)[0].split())
        assert "no built-in scheduler" in intro
        assert "operating system's scheduler" in intro
    else:
        index = (REPO_ROOT / "docs" / "README.md").read_text(encoding="utf-8")
        assert "[Running on a Schedule](scheduling.md)" in index


@pytest.mark.parametrize(
    "phrase",
    [
        "`rpacore run` finds `rpacore.toml` from the working directory",
        "must start it in the project directory",
        "`schtasks /Create` has no option that sets that directory",
    ],
    ids=[
        "WIN-02-working-directory",
        "WIN-02-project-directory",
        "WIN-02-schtasks-no-directory",
    ],
)
def test_win_02_scheduler_requirements(phrase: str) -> None:
    section = _normalized_section("## What every scheduler must provide")

    assert phrase in section


@pytest.mark.parametrize(
    "case",
    ["no-declaration", "single-instance", "battery", "time-limit", "start-when-available", "logon", "action"],
    ids=[
        "WIN-06-no-encoding-declaration",
        "WIN-06-ignore-new",
        "WIN-06-battery",
        "WIN-06-time-limit",
        "WIN-06-start-when-available",
        "WIN-06-logon",
        "WIN-06-action",
    ],
)
def test_win_06_scheduled_task_xml(case: str) -> None:
    xml_text = extract_recipe(_page_text())["rpacore-scheduled.xml"]
    if case == "no-declaration":
        assert not xml_text.lstrip().startswith("<?xml")
        return

    root = ET.fromstring(xml_text)
    settings = root.find("t:Settings", TASK_NS)
    assert settings is not None
    if case == "single-instance":
        assert settings.findtext("t:MultipleInstancesPolicy", namespaces=TASK_NS) == "IgnoreNew"
    elif case == "battery":
        assert settings.findtext("t:DisallowStartIfOnBatteries", namespaces=TASK_NS) == "false"
        assert settings.findtext("t:StopIfGoingOnBatteries", namespaces=TASK_NS) == "false"
    elif case == "time-limit":
        assert settings.findtext("t:ExecutionTimeLimit", namespaces=TASK_NS) == "PT2H"
    elif case == "start-when-available":
        assert settings.findtext("t:StartWhenAvailable", namespaces=TASK_NS) == "true"
    elif case == "logon":
        principal = root.find("t:Principals/t:Principal", TASK_NS)
        assert principal is not None
        assert principal.findtext("t:LogonType", namespaces=TASK_NS) == "InteractiveToken"
        assert principal.find("t:UserId", TASK_NS) is None
    else:
        action = root.find("t:Actions/t:Exec", TASK_NS)
        assert action is not None
        assert action.findtext("t:Command", namespaces=TASK_NS) == "cmd.exe"
        assert action.findtext("t:Arguments", namespaces=TASK_NS) == '/c call "C:\\Robots\\invoices\\run-scheduled.cmd"'
        assert action.findtext("t:WorkingDirectory", namespaces=TASK_NS) == r"C:\Robots\invoices"


@pytest.mark.parametrize(
    "case",
    ["no-declaration", "logon-trigger", "single-instance", "battery", "time-limit", "time-limit-exceeds-duration", "logon", "action"],
    ids=[
        "WRK-05-no-encoding-declaration",
        "WRK-05-logon-trigger-repeat",
        "WRK-05-ignore-new",
        "WRK-05-battery",
        "WRK-05-time-limit",
        "WRK-05-time-limit-exceeds-duration",
        "WRK-05-logon",
        "WRK-05-action",
    ],
)
def test_wrk_05_worker_task_xml(case: str) -> None:
    recipe = extract_recipe(_page_text())
    xml_text = recipe["rpacore-worker.xml"]
    if case == "time-limit-exceeds-duration":
        limit = ET.fromstring(xml_text).findtext("t:Settings/t:ExecutionTimeLimit", namespaces=TASK_NS)
        duration = re.search(r"--max-duration (\d+)", recipe["run-worker.cmd"])
        assert limit is not None and duration is not None
        hours = int(limit.removeprefix("PT").removesuffix("H"))
        assert hours * 3600 > int(duration.group(1))
        return
    if case == "no-declaration":
        assert not xml_text.lstrip().startswith("<?xml")
        return

    root = ET.fromstring(xml_text)
    settings = root.find("t:Settings", TASK_NS)
    assert settings is not None
    if case == "logon-trigger":
        trigger = root.find("t:Triggers/t:LogonTrigger", TASK_NS)
        assert trigger is not None
        assert trigger.findtext("t:Repetition/t:Interval", namespaces=TASK_NS) == "PT5M"
        assert trigger.find("t:Repetition/t:Duration", TASK_NS) is None
        assert trigger.findtext("t:UserId", namespaces=TASK_NS) == r"DOMAIN\user"
        children = [child.tag.rsplit("}", 1)[-1] for child in trigger]
        assert children.index("Repetition") < children.index("Enabled")
    elif case == "single-instance":
        assert settings.findtext("t:MultipleInstancesPolicy", namespaces=TASK_NS) == "IgnoreNew"
    elif case == "battery":
        assert settings.findtext("t:DisallowStartIfOnBatteries", namespaces=TASK_NS) == "false"
        assert settings.findtext("t:StopIfGoingOnBatteries", namespaces=TASK_NS) == "false"
    elif case == "time-limit":
        assert settings.findtext("t:ExecutionTimeLimit", namespaces=TASK_NS) == "PT24H"
    elif case == "logon":
        principal = root.find("t:Principals/t:Principal", TASK_NS)
        assert principal is not None
        assert principal.findtext("t:LogonType", namespaces=TASK_NS) == "InteractiveToken"
        assert principal.find("t:UserId", TASK_NS) is None
    else:
        action = root.find("t:Actions/t:Exec", TASK_NS)
        assert action is not None
        assert action.findtext("t:Command", namespaces=TASK_NS) == "cmd.exe"
        assert (
            action.findtext("t:Arguments", namespaces=TASK_NS)
            == '/c call "C:\\Robots\\invoices\\run-worker.cmd"'
        )
        assert action.findtext("t:WorkingDirectory", namespaces=TASK_NS) == r"C:\Robots\invoices"


@pytest.mark.parametrize(
    "case",
    ["no-declaration", "boot-trigger", "single-instance", "battery", "time-limit", "logon", "action", "matches-logged-on-task", "page-registration"],
    ids=[
        "WRK-08-no-encoding-declaration",
        "WRK-08-boot-trigger-repeat",
        "WRK-08-ignore-new",
        "WRK-08-battery",
        "WRK-08-time-limit",
        "WRK-08-password-logon",
        "WRK-08-action",
        "WRK-08-matches-logged-on-task",
        "WRK-08-elevated-registration",
    ],
)
def test_wrk_08_headless_worker_task_xml(case: str) -> None:
    recipe = extract_recipe(_page_text())
    if case == "page-registration":
        section = _normalized_section("### Long-running worker")
        assert "elevated prompt" in section
        assert "/RU <user>" in section
        return
    if case == "matches-logged-on-task":
        logged = ET.fromstring(recipe["rpacore-worker.xml"])
        headless = ET.fromstring(recipe["rpacore-worker-headless.xml"])
        for element in ("t:Settings", "t:Actions"):
            logged_element = logged.find(element, TASK_NS)
            headless_element = headless.find(element, TASK_NS)
            assert logged_element is not None and headless_element is not None
            assert ET.tostring(logged_element) == ET.tostring(headless_element)
        assert logged.findtext("t:Principals/t:Principal/t:LogonType", namespaces=TASK_NS) == "InteractiveToken"
        return

    xml_text = recipe["rpacore-worker-headless.xml"]
    if case == "no-declaration":
        assert not xml_text.lstrip().startswith("<?xml")
        return

    root = ET.fromstring(xml_text)
    settings = root.find("t:Settings", TASK_NS)
    assert settings is not None
    if case == "boot-trigger":
        trigger = root.find("t:Triggers/t:BootTrigger", TASK_NS)
        assert trigger is not None
        assert trigger.findtext("t:Repetition/t:Interval", namespaces=TASK_NS) == "PT5M"
        assert trigger.find("t:Repetition/t:Duration", TASK_NS) is None
        children = [child.tag.rsplit("}", 1)[-1] for child in trigger]
        assert children.index("Repetition") < children.index("Enabled")
    elif case == "single-instance":
        assert settings.findtext("t:MultipleInstancesPolicy", namespaces=TASK_NS) == "IgnoreNew"
    elif case == "battery":
        assert settings.findtext("t:DisallowStartIfOnBatteries", namespaces=TASK_NS) == "false"
        assert settings.findtext("t:StopIfGoingOnBatteries", namespaces=TASK_NS) == "false"
    elif case == "time-limit":
        assert settings.findtext("t:ExecutionTimeLimit", namespaces=TASK_NS) == "PT24H"
    elif case == "logon":
        principal = root.find("t:Principals/t:Principal", TASK_NS)
        assert principal is not None
        assert principal.findtext("t:LogonType", namespaces=TASK_NS) == "Password"
        assert principal.find("t:UserId", TASK_NS) is None
    else:
        action = root.find("t:Actions/t:Exec", TASK_NS)
        assert action is not None
        assert action.findtext("t:Command", namespaces=TASK_NS) == "cmd.exe"
        assert (
            action.findtext("t:Arguments", namespaces=TASK_NS)
            == '/c call "C:\\Robots\\invoices\\run-worker.cmd"'
        )
        assert action.findtext("t:WorkingDirectory", namespaces=TASK_NS) == r"C:\Robots\invoices"


@pytest.mark.parametrize(
    "phrase",
    [
        "The worker's exit codes and what each supervisor does with them",
        "`0` - stopped on purpose",
        "Leave it stopped",
        "systemd's `Restart=on-failure` does not restart it",
        "`75` - recycled after `--max-duration`",
        "`1` - crashed",
        "Start it again",
        "Each copy of `run-worker.cmd` needs its own `WORKER_ID`",
        "`IgnoreNew` keeps one worker per task",
        "`worker.stop` stops every worker of the project after the item in flight",
        "while it exists each start exits `0` at once without claiming an item",
        "Ending the task kills the worker",
        "when-task-scheduler-stops-a-task",
    ],
    ids=[
        "WRK-07-exit-codes",
        "WRK-07-exit-zero",
        "WRK-07-zero-stays-stopped",
        "WRK-07-systemd-no-restart",
        "WRK-07-exit-recycle",
        "WRK-07-exit-crash",
        "WRK-07-restarts",
        "WRK-07-own-worker-id",
        "WRK-07-ignore-new",
        "WRK-07-stop-file-all-workers",
        "WRK-07-stop-file-exits-zero",
        "WRK-07-end-kills",
        "WRK-07-end-kills-link",
    ],
)
def test_wrk_07_worker_operating_rules(phrase: str) -> None:
    assert phrase in _normalized_section("### Long-running worker")


@pytest.mark.parametrize(
    "phrase",
    [
        "schtasks /Create /XML",
        "/TN",
        "UTF-16 LE",
        "ASCII",
        "refuses a UTF-8 file that declares its encoding",
        "schtasks /Run",
        "Get-ScheduledTaskInfo",
        "LastTaskResult",
        "/RU <user>",
        "and no `/RP`",
        "prompts for the password",
        "never appears on a command line or in a file",
    ],
    ids=[
        "WIN-07-create-command",
        "WIN-07-task-name",
        "WIN-07-utf16",
        "WIN-07-ascii",
        "WIN-07-utf8-declaration-refused",
        "WIN-07-run-command",
        "WIN-07-get-task-info",
        "WIN-07-last-task-result",
        "WIN-07-run-as-user",
        "WIN-07-no-password-flag",
        "WIN-07-password-prompt",
        "WIN-07-password-not-in-file",
    ],
)
def test_win_07_register_and_check_a_task(phrase: str) -> None:
    section = _normalized_section("### Register and check a task")

    assert phrase in section


@pytest.mark.parametrize("case", ["no-rp-command"], ids=["WIN-07-no-rp-command"])
def test_win_07_section_uses_no_rp_flag(case: str) -> None:
    section = _section(_page_text(), "### Register and check a task")
    commands = [
        line.strip() for line in section.splitlines() if line.strip().startswith("schtasks")
    ]

    assert commands
    assert all("/RP" not in command for command in commands)


@pytest.mark.parametrize(
    "value,meaning",
    [
        ("0x0", "succeeded"),
        ("0x1", "raised"),
        ("0x2", "manifest"),
        ("0x7", "hexadecimal"),
        ("0x4B", "max-duration"),
        ("0xA", "rpacore.toml"),
        ("0x41301", "still running"),
        ("0x41303", "not run yet"),
        ("0x41306", "operator"),
        ("0x800710E0", "already running"),
    ],
    ids=[
        "WIN-10-0x0",
        "WIN-10-0x1",
        "WIN-10-0x2",
        "WIN-10-0x7",
        "WIN-10-0x4B",
        "WIN-10-0xA",
        "WIN-10-0x41301",
        "WIN-10-0x41303",
        "WIN-10-0x41306",
        "WIN-10-0x800710E0",
    ],
)
def test_win_10_last_run_result_table(value: str, meaning: str) -> None:
    rows = [
        line for line in _page_text().splitlines() if line.startswith(f"| `{value}` |")
    ]

    assert len(rows) == 1, rows
    assert meaning in rows[0]


@pytest.mark.parametrize(
    "phrase",
    [
        "Run only when user is logged on",
        "`InteractiveToken`",
        "The only mode that runs in the user's desktop session",
        "required by steps that drive a UI",
        "Run whether user is logged on or not",
        "`Password`",
        "headless",
        "Recommended when the project uses the `keyring` credential provider",
        "`S4U`",
        "no access to the network or to encrypted files",
        "needs an elevated prompt",
        '"Run with highest privileges" is not needed by RPA Core',
    ],
    ids=[
        "WIN-09-interactive-option",
        "WIN-09-interactive-token",
        "WIN-09-desktop-session",
        "WIN-09-ui-steps",
        "WIN-09-password-option",
        "WIN-09-password-logon-type",
        "WIN-09-headless",
        "WIN-09-keyring",
        "WIN-09-s4u",
        "WIN-09-s4u-limits",
        "WIN-09-s4u-elevated",
        "WIN-09-no-highest-privileges",
    ],
)
def test_win_09_logon_modes(phrase: str) -> None:
    assert phrase in _normalized_section("### Choose how the task logs on")


@pytest.mark.parametrize(
    "phrase",
    [
        "General",
        "Triggers",
        "Actions",
        "Start in",
        'clear "Start the task only if the computer is on AC power"',
        'and "Stop if the computer switches to battery power"',
        '"Daily" at 06:00',
        '"At log on" with "Specific user"',
        '"Repeat task every"',
        "choose the logon option from [Choose how the task logs on](#choose-how-the-task-logs-on)",
        "Stop the task if it runs longer than",
        "Run task as soon as possible after a scheduled start is missed",
        "Do not start a new instance",
        "Export",
        "Import",
        "writes the same XML",
    ],
    ids=[
        "WIN-08-general-tab",
        "WIN-08-trigger",
        "WIN-08-action",
        "WIN-08-start-in",
        "WIN-08-ac-power",
        "WIN-08-battery-power",
        "WIN-08-daily-trigger",
        "WIN-08-worker-trigger",
        "WIN-08-repeat",
        "WIN-08-logon-option",
        "WIN-08-time-limit",
        "WIN-08-start-when-available",
        "WIN-08-ignore-new",
        "WIN-08-export",
        "WIN-08-import",
        "WIN-08-same-xml",
    ],
)
def test_win_08_gui_steps(phrase: str) -> None:
    assert phrase in _normalized_section("### Create the task in the GUI")


@pytest.mark.parametrize(
    "phrase",
    [
        "terminates the process without running any Python handler",
        "does not resume the interrupted one",
        "new transaction",
        "`transaction_db_path`",
        "after the item's lease expires",
        "at least once",
        "resumes the bound transaction",
        "may run again",
        "durability.md",
    ],
    ids=[
        "WIN-11-no-python-handler",
        "WIN-11-new-transaction",
        "WIN-11-starts-new",
        "WIN-11-transaction-db-path",
        "WIN-11-lease-expires",
        "WIN-11-at-least-once",
        "WIN-11-resumes-bound",
        "WIN-11-may-run-again",
        "WIN-11-durability-link",
    ],
)
def test_win_11_what_a_stop_does(phrase: str) -> None:
    assert phrase in _normalized_section("### When Task Scheduler stops a task")


@pytest.mark.parametrize(
    "case", ["no-graceful", "no-exactly-once"], ids=["WIN-11-no-graceful", "WIN-11-no-exactly-once"]
)
def test_win_11_never_promises_graceful_exactly_once(case: str) -> None:
    text = " ".join(_page_text().split())
    if case == "no-graceful":
        assert "graceful" not in _normalized_section("### When Task Scheduler stops a task").lower()
    else:
        assert re.search(r"(?<!not )exactly[- ]once", text, re.IGNORECASE) is None


@pytest.mark.parametrize(
    "phrase",
    [
        "`ExecutionTimeLimit` kills the run mid-step",
        "must exceed the longest run the project expects",
        "`PT2H` in the example XML is an example",
        "`--max-duration` plus the longest item",
        "defaults leave one hour",
        "lower `--max-duration` for longer items",
    ],
    ids=[
        "WIN-13-kills-mid-step",
        "WIN-13-scheduled-limit",
        "WIN-13-pt2h-example",
        "WIN-13-worker-limit",
        "WIN-13-defaults-one-hour",
        "WIN-13-lower-max-duration",
    ],
)
def test_win_13_time_limits(phrase: str) -> None:
    assert phrase in _normalized_section("## What every scheduler must provide")


@pytest.mark.parametrize(
    "case",
    ["statement", "no-secret-assignment", "no-password-element"],
    ids=["DOC-03-statement", "DOC-03-no-secret-assignment", "DOC-03-no-password-element"],
)
def test_doc_03_no_secrets_in_recipe(case: str) -> None:
    if case == "statement":
        section = _normalized_section("## What every scheduler must provide")
        assert "No secret goes in a wrapper, task XML, crontab or unit file" in section
        assert "`keyring` credential provider" in section
        assert "environment variables set outside those files" in section
        return

    for name, body in extract_recipe(_page_text()).items():
        if case == "no-password-element":
            assert re.search(r"<Password\b", body, re.IGNORECASE) is None, name
        else:
            names = re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*=", body)
            bad = [
                assigned
                for assigned in names
                if any(word in assigned.upper() for word in ("PASSWORD", "SECRET", "TOKEN"))
            ]
            assert bad == [], (name, bad)


@pytest.mark.parametrize(
    "phrase",
    [
        "RPA Core itself needs no desktop",
        "Steps that drive a UI need the logged-on mode",
        "unlocked interactive session",
    ],
    ids=["DOC-06-no-desktop", "DOC-06-ui-logged-on", "DOC-06-unlocked-session"],
)
def test_doc_06_desktop(phrase: str) -> None:
    assert phrase in _normalized_section("## What every scheduler must provide")


@pytest.mark.parametrize(
    "phrase",
    [
        "Task Scheduler sets no per-task environment",
        "non-secret `RPACORE__` overrides go in the wrapper with `set`",
        "config.md#environment-overrides",
    ],
    ids=["DOC-07-no-task-environment", "DOC-07-wrapper-set", "DOC-07-environment-link"],
)
def test_doc_07_environment(phrase: str) -> None:
    assert phrase in _normalized_section("## What every scheduler must provide")


DOC_PATHS = {
    "readme": REPO_ROOT / "docs" / "README.md",
    "cli": REPO_ROOT / "docs" / "cli.md",
    "config": REPO_ROOT / "docs" / "config.md",
    "changelog": REPO_ROOT / "CHANGELOG.md",
}
SCHEDULING_LINK = re.compile(r"\[[^\]]+\]\(scheduling\.md\)")


def _doc_text(name: str) -> str:
    return DOC_PATHS[name].read_text(encoding="utf-8")


def _unreleased_text() -> str:
    return _doc_text("changelog").split("## Unreleased", 1)[1].split("\n## ", 1)[0]


def _unreleased_added_entries() -> list[str]:
    text = _unreleased_text()
    added = text.split("### Added", 1)[1].split("\n### ", 1)[0]
    entries: list[str] = []
    for line in added.splitlines():
        if line.startswith("- "):
            entries.append(line[2:])
        elif entries and line.startswith("  "):
            entries[-1] += " " + line.strip()
    return entries


@pytest.mark.parametrize(
    "case",
    ["cli-run-section", "cli-scheduler-sentence", "config-scheduler-sentence"],
    ids=[
        "DOC-02-cli-run-section",
        "DOC-02-cli-scheduler-sentence",
        "DOC-02-config-scheduler-sentence",
    ],
)
def test_doc_02_reference_links(case: str) -> None:
    if case == "cli-run-section":
        assert SCHEDULING_LINK.search(_section(_doc_text("cli"), "## `rpacore run`"))
        return
    name, pattern = (
        ("cli", r"through your \[scheduler or supervisor\]\(scheduling\.md\)")
        if case == "cli-scheduler-sentence"
        else ("config", r"through your \[external scheduler or supervisor\]\(scheduling\.md\)")
    )
    assert re.search(pattern, " ".join(_doc_text(name).split()))


@pytest.mark.parametrize(
    "case",
    ["page", "readme", "cli", "config", "changelog", "page-orchestrator", "page-managed-service"],
    ids=[
        "DOC-04-no-coordinator-page",
        "DOC-04-no-coordinator-readme",
        "DOC-04-no-coordinator-cli",
        "DOC-04-no-coordinator-config",
        "DOC-04-no-coordinator-changelog",
        "DOC-04-page-no-orchestrator",
        "DOC-04-page-no-managed-service",
    ],
)
def test_doc_04_no_coordinator(case: str) -> None:
    if case == "page-orchestrator":
        assert "orchestrat" not in _page_text().lower()
    elif case == "page-managed-service":
        assert re.search(r"managed[\s-]+(cloud\s+)?service", _page_text().lower()) is None
    elif case == "changelog":
        assert "coordinator" not in _unreleased_text().lower()
    else:
        text = _page_text() if case == "page" else _doc_text(case)
        assert "coordinator" not in text.lower()


@pytest.mark.parametrize(
    "case",
    ["names-guide", "one-added-entry", "no-runtime-or-schema-change", "no-examples-update"],
    ids=[
        "DOC-05-names-guide",
        "DOC-05-one-added-entry",
        "DOC-05-no-runtime-or-schema-change",
        "DOC-05-no-examples-update",
    ],
)
def test_doc_05_changelog_entry(case: str) -> None:
    entries = [
        " ".join(entry.split())
        for entry in _unreleased_added_entries()
        if "scheduling" in entry.lower() and "smoke_task_scheduler.py" in entry
    ]
    assert len(entries) == 1, entries
    entry = entries[0].lower()
    if case == "names-guide":
        assert "running on a schedule" in entry
    elif case == "one-added-entry":
        assert len([e for e in _unreleased_added_entries() if "scheduling" in e.lower()]) == 1
    elif case == "no-runtime-or-schema-change":
        assert "no runtime behaviour or schema changed" in entry
    else:
        assert "no examples-repository update is needed" in entry


@pytest.mark.parametrize(
    "case,expected",
    [
        ("success", 0),
        ("returns-7", 7),
        ("raises", 1),
        ("invalid-manifest", 2),
    ],
    ids=["WIN-03-success", "WIN-03-returns-7", "WIN-03-raises", "WIN-03-invalid-manifest"],
)
@WINDOWS_ONLY
def test_win_03_wrapper_exit_code(tmp_path: Path, case: str, expected: int) -> None:
    project = _init_project(tmp_path)
    if case == "returns-7":
        with (project / "main.py").open("a", encoding="utf-8") as handle:
            handle.write("\n\ndef main() -> int:\n    return 7\n")
    elif case == "raises":
        with (project / "main.py").open("a", encoding="utf-8") as handle:
            handle.write("\n\ndef main() -> int:\n    raise RuntimeError('scheduled run failure')\n")
    elif case == "invalid-manifest":
        (project / "rpacore.toml").write_text("[project\nentrypoint =", encoding="utf-8")
    materialize(
        extract_recipe(_page_text()),
        project_dir=project,
        rpacore_exe=_write_rpacore_shim(tmp_path),
        python_exe=Path(sys.executable),
    )

    result = _run_wrapper(project)

    assert result.returncode == expected, result.stdout + result.stderr


@WINDOWS_ONLY
@pytest.mark.parametrize("case", ["space-in-path"], ids=["WIN-03-space-in-path"])
def test_win_03_wrapper_in_project_with_space(tmp_path: Path, case: str) -> None:
    project = _init_project(tmp_path / "my project")
    materialize(
        extract_recipe(_page_text()),
        project_dir=project,
        rpacore_exe=_write_rpacore_shim(tmp_path),
        python_exe=Path(sys.executable),
    )

    result = _run_wrapper(project)

    assert result.returncode == 0, result.stdout + result.stderr


@WINDOWS_ONLY
@pytest.mark.parametrize("case", ["two-runs"], ids=["WIN-04-two-runs"])
def test_win_04_wrapper_appends_both_streams(tmp_path: Path, case: str) -> None:
    project = _init_project(tmp_path)
    materialize(
        extract_recipe(_page_text()),
        project_dir=project,
        rpacore_exe=_write_rpacore_shim(tmp_path),
        python_exe=Path(sys.executable),
    )
    before = datetime.now().date()

    first = _run_wrapper(project)
    assert first.returncode == 0, first.stdout + first.stderr
    logs = list((project / "logs").glob("scheduled-*.log"))
    assert len(logs) == 1
    run_date = logs[0].stem.removeprefix("scheduled-")
    assert run_date in {before.isoformat(), datetime.now().date().isoformat()}
    first_text = logs[0].read_text(encoding="utf-8")
    assert "INFO | transaction_started" in first_text
    assert "rpacore transaction show" in first_text

    second = _run_wrapper(project)
    assert second.returncode == 0, second.stdout + second.stderr
    second_text = logs[0].read_text(encoding="utf-8")

    assert second_text.startswith(first_text)
    assert second_text.count("rpacore transaction show") == 2


@WINDOWS_ONLY
@pytest.mark.parametrize("case", ["non-cp1252-path"], ids=["WIN-05-non-cp1252-path"])
def test_win_05_wrapper_with_non_cp1252_project_path(tmp_path: Path, case: str) -> None:
    project = _init_project(tmp_path / "\u03a9 project")
    written = materialize(
        extract_recipe(_page_text()),
        project_dir=project,
        rpacore_exe=_write_rpacore_shim(tmp_path),
        python_exe=Path(sys.executable),
    )
    wrapper = written["run-scheduled.cmd"].read_bytes()

    assert str(project.resolve()) not in wrapper.decode("ascii")
    assert b"PYTHONIOENCODING" in wrapper
    assert b"PYTHONUTF8" not in wrapper

    result = _run_wrapper(project, cwd=tmp_path)

    assert result.returncode == 0, result.stdout + result.stderr
    logs = list((project / "logs").glob("scheduled-*.log"))
    assert len(logs) == 1
    text = logs[0].read_bytes().decode("utf-8")
    assert str(project.resolve()) in text


@WINDOWS_ONLY
@pytest.mark.parametrize(
    "wrapper",
    ["run-scheduled.cmd", "run-worker.cmd"],
    ids=["WIN-12-no-manifest", "WIN-12-worker-no-manifest"],
)
def test_win_12_wrapper_without_manifest(tmp_path: Path, wrapper: str) -> None:
    lonely = tmp_path / "lonely"
    materialize(
        extract_recipe(_page_text()),
        project_dir=lonely,
        rpacore_exe=_write_rpacore_shim(tmp_path),
        python_exe=Path(sys.executable),
    )

    result = _run_wrapper(lonely, wrapper=wrapper)

    assert result.returncode == 10
    assert not (lonely / "rpacore.db").exists()
    assert not (lonely / "queue.db").exists()
    assert not (lonely / "logs").exists()


@pytest.mark.parametrize("case", ["cwd-is-tmp-path"], ids=["TST-01-cwd-is-tmp-path"])
def test_tst_01_runs_in_tmp_path(case: str, tmp_path: Path) -> None:
    assert case == "cwd-is-tmp-path"
    assert Path.cwd() == tmp_path


def test_page_holds_every_recipe_file() -> None:
    assert set(extract_recipe(_page_text())) == set(RECIPE_FILES)


@pytest.mark.parametrize(
    "markdown,message",
    [
        (
            "<!-- recipe: run-scheduled.cmd -->\n```\na\n```\n"
            "<!-- recipe: run-scheduled.cmd -->\n```\nb\n```\n",
            "duplicate recipe block",
        ),
        ("<!-- recipe: run-scheduled.cmd -->\nplain text\n", "without a fenced block"),
        ("<!-- recipe: run-scheduled.cmd -->\n```\na\n", "unterminated fenced block"),
        ("<!-- recipe: run-scheduled.cmd -->\n```\na\n```\n", "missing recipe blocks"),
    ],
    ids=["duplicate", "marker-without-block", "unterminated", "missing-name"],
)
def test_extract_recipe_refuses(markdown: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        extract_recipe(markdown)


def test_materialize_writes_ascii_crlf_wrapper(tmp_path: Path) -> None:
    shim = tmp_path / "bin" / "rpacore.exe"
    python = tmp_path / "bin" / "python.exe"
    written = materialize(
        extract_recipe(_page_text()),
        project_dir=tmp_path / "project",
        rpacore_exe=shim,
        python_exe=python,
    )

    data = written["run-scheduled.cmd"].read_bytes()

    data.decode("ascii")
    assert data.count(b"\r\n") == data.count(b"\n")
    assert str(shim).encode("ascii") in data
    assert rb"%PROJECT%\.venv\Scripts\rpacore.exe" not in data

    worker_data = written["run-worker.cmd"].read_bytes()

    worker_data.decode("ascii")
    assert worker_data.count(b"\r\n") == worker_data.count(b"\n")
    assert str(python).encode("ascii") in worker_data
    assert rb"%PROJECT%\.venv\Scripts\python.exe" not in worker_data


def test_materialize_writes_utf16_xml_with_bom(tmp_path: Path) -> None:
    project = tmp_path / "project"
    written = materialize(
        extract_recipe(_page_text()),
        project_dir=project,
        rpacore_exe=tmp_path / "rpacore.exe",
        python_exe=tmp_path / "python.exe",
    )

    for name, wrapper in (
        ("rpacore-scheduled.xml", "run-scheduled.cmd"),
        ("rpacore-worker.xml", "run-worker.cmd"),
        ("rpacore-worker-headless.xml", "run-worker.cmd"),
    ):
        data = written[name].read_bytes()
        text = data.decode("utf-16")

        assert data.startswith(b"\xff\xfe"), name
        assert r"C:\Robots\invoices" not in text, name
        action = ET.fromstring(text).find("t:Actions/t:Exec", TASK_NS)
        assert action is not None, name
        assert action.findtext("t:WorkingDirectory", namespaces=TASK_NS) == str(project), name
        assert action.findtext("t:Arguments", namespaces=TASK_NS) == (
            f'/c call "{project}\\{wrapper}"'
        ), name


@pytest.mark.parametrize(
    "name", ["rpacore-scheduled.xml", "rpacore-worker.xml", "rpacore-worker-headless.xml"]
)
def test_materialize_escapes_xml_special_characters(tmp_path: Path, name: str) -> None:
    project = tmp_path / "a&b"
    written = materialize(
        extract_recipe(_page_text()),
        project_dir=project,
        rpacore_exe=tmp_path / "rpacore.exe",
        python_exe=tmp_path / "python.exe",
    )
    wrapper = "run-scheduled.cmd" if name == "rpacore-scheduled.xml" else "run-worker.cmd"

    action = ET.parse(written[name]).find("t:Actions/t:Exec", TASK_NS)

    assert action is not None
    assert action.findtext("t:WorkingDirectory", namespaces=TASK_NS) == str(project)
    assert action.findtext("t:Arguments", namespaces=TASK_NS) == f'/c call "{project}\\{wrapper}"'


@pytest.mark.parametrize(
    "name", ["rpacore-scheduled.xml", "rpacore-worker.xml", "rpacore-worker-headless.xml"]
)
def test_materialize_refuses_missing_recipe_block(tmp_path: Path, name: str) -> None:
    recipe = extract_recipe(_page_text())
    del recipe[name]

    with pytest.raises(ValueError, match="missing recipe block"):
        materialize(
            recipe,
            project_dir=tmp_path,
            rpacore_exe=tmp_path / "rpacore.exe",
            python_exe=tmp_path / "python.exe",
        )


def test_materialize_refuses_non_ascii_executable(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="ASCII"):
        materialize(
            extract_recipe(_page_text()),
            project_dir=tmp_path,
            rpacore_exe=tmp_path / "\u03a9" / "rpacore.exe",
            python_exe=tmp_path / "python.exe",
        )


def test_materialize_refuses_non_ascii_python(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="ASCII"):
        materialize(
            extract_recipe(_page_text()),
            project_dir=tmp_path,
            rpacore_exe=tmp_path / "rpacore.exe",
            python_exe=tmp_path / "\u03a9" / "python.exe",
        )


@pytest.mark.parametrize("user", [None, "CORP\\robot&ops"], ids=["placeholder-kept", "user-set"])
def test_materialize_sets_the_worker_logon_user(tmp_path: Path, user: str | None) -> None:
    written = materialize(
        extract_recipe(_page_text()),
        project_dir=tmp_path / "project",
        rpacore_exe=tmp_path / "rpacore.exe",
        python_exe=tmp_path / "python.exe",
        logon_user=user,
    )

    trigger_user = ET.parse(written["rpacore-worker.xml"]).findtext(
        "t:Triggers/t:LogonTrigger/t:UserId", namespaces=TASK_NS
    )

    assert trigger_user == (user or r"DOMAIN\user")


def test_materialize_refuses_missing_logon_user_placeholder(tmp_path: Path) -> None:
    recipe = extract_recipe(_page_text())
    recipe["rpacore-worker.xml"] = recipe["rpacore-worker.xml"].replace(
        r"<UserId>DOMAIN\user</UserId>", ""
    )

    with pytest.raises(ValueError, match="does not contain"):
        materialize(
            recipe,
            project_dir=tmp_path,
            rpacore_exe=tmp_path / "rpacore.exe",
            python_exe=tmp_path / "python.exe",
            logon_user="CORP\\robot",
        )


@pytest.mark.parametrize("name", ["run-scheduled.cmd", "run-worker.cmd"])
def test_materialize_refuses_missing_substitution(tmp_path: Path, name: str) -> None:
    recipe = extract_recipe(_page_text())
    line = (
        r'set "RPACORE=%PROJECT%\.venv\Scripts\rpacore.exe"'
        if name == "run-scheduled.cmd"
        else r'set "PYTHON=%PROJECT%\.venv\Scripts\python.exe"'
    )
    recipe[name] = recipe[name].replace(line, "rem removed")

    with pytest.raises(ValueError, match="does not contain"):
        materialize(
            recipe,
            project_dir=tmp_path,
            rpacore_exe=tmp_path / "rpacore.exe",
            python_exe=tmp_path / "python.exe",
        )


@pytest.mark.parametrize(
    "case",
    ["flock", "cd-project", "both-streams", "no-percent", "venv-rpacore-run"],
    ids=["LNX-01-flock", "LNX-01-cd-project", "LNX-01-both-streams", "LNX-01-no-percent", "LNX-01-venv-rpacore-run"],
)
def test_lnx_01_crontab_line(case: str) -> None:
    line = extract_recipe(_page_text())["crontab"]
    if case == "flock":
        assert "flock -n" in line
        assert ".rpacore-scheduled.lock" in line
    elif case == "cd-project":
        assert "cd /opt/robots/invoices" in line
    elif case == "both-streams":
        assert ">> logs/scheduled.log 2>&1" in line
    elif case == "venv-rpacore-run":
        assert ".venv/bin/rpacore run" in line
    else:
        assert "%" not in line


@pytest.mark.parametrize(
    "case", ["exact", "missing", "percent", "no-command", "missing-rpacore"], ids=["LNX-01-crontab-command-exact", "LNX-01-crontab-command-missing", "LNX-01-crontab-command-percent", "LNX-01-crontab-command-no-command", "LNX-01-crontab-command-missing-rpacore"]
)
def test_lnx_01_crontab_command(tmp_path: Path, case: str) -> None:
    recipe = extract_recipe(_page_text())
    project = tmp_path / "in voices"
    exe = tmp_path / "bin" / "rpacore"
    if case == "percent":
        command = crontab_command(recipe, project_dir=tmp_path / "100% robot", rpacore_exe=exe)
        assert command.count("%") == command.count(r"\%")
        return
    if case == "no-command":
        recipe["crontab"] = "*/15 * * * *\n"
        with pytest.raises(ValueError, match="has no command"):
            crontab_command(recipe, project_dir=project, rpacore_exe=exe)
        return
    if case == "missing-rpacore":
        recipe["crontab"] = recipe["crontab"].replace(".venv/bin/rpacore", "/usr/bin/rpacore")
        with pytest.raises(ValueError, match="does not contain"):
            crontab_command(recipe, project_dir=project, rpacore_exe=exe)
        return
    if case == "missing":
        recipe["crontab"] = recipe["crontab"].replace("/opt/robots/invoices", "/elsewhere")
        with pytest.raises(ValueError, match="does not contain"):
            crontab_command(recipe, project_dir=project, rpacore_exe=exe)
        return

    command = crontab_command(recipe, project_dir=project, rpacore_exe=exe)

    assert command == (
        f"cd {shlex.quote(str(project))} && mkdir -p logs && "
        f"flock -n .rpacore-scheduled.lock {shlex.quote(str(exe))} run "
        ">> logs/scheduled.log 2>&1"
    )
    assert "/opt/robots/invoices" not in command
    assert ".venv/bin/rpacore" not in command


@POSIX_FLOCK
@pytest.mark.parametrize("case", ["single-instance"], ids=["LNX-01-flock-single-instance"])
def test_lnx_01_flock_runs_one_copy(tmp_path: Path, case: str) -> None:
    project = tmp_path / "project"
    project.mkdir()
    stand_in = tmp_path / "rpacore"
    stand_in.write_text("#!/bin/sh\necho run >> runs.txt\nsleep 3\n", encoding="utf-8")
    stand_in.chmod(0o755)
    command = crontab_command(
        extract_recipe(_page_text()), project_dir=project, rpacore_exe=stand_in
    )
    runs = project / "runs.txt"

    first = subprocess.Popen(["sh", "-c", command], cwd=tmp_path)
    try:
        deadline = time.monotonic() + 10
        while not runs.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert runs.exists(), "the first copy never started"
        second = subprocess.run(
            ["sh", "-c", command], cwd=tmp_path, capture_output=True, text=True, timeout=10
        )
        assert second.returncode != 0
        assert runs.read_text(encoding="utf-8").count("run") == 1
    finally:
        first.wait(timeout=30)


class _UnitParser(configparser.ConfigParser):
    """A systemd unit parser: directive names keep their case."""

    def optionxform(self, optionstr: str) -> str:
        return optionstr


def _unit(name: str) -> configparser.ConfigParser:
    parser = _UnitParser(interpolation=None)
    parser.read_string(extract_recipe(_page_text())[name])
    return parser


@pytest.mark.parametrize(
    "directive,value",
    [
        ("Type", "oneshot"),
        ("WorkingDirectory", "/opt/robots/invoices"),
        ("User", "robot"),
        ("ExecStart", "/opt/robots/invoices/.venv/bin/rpacore run"),
    ],
    ids=["LNX-02-type-oneshot", "LNX-02-working-directory", "LNX-02-user", "LNX-02-exec-start"],
)
def test_lnx_02_scheduled_service(directive: str, value: str) -> None:
    assert _unit("rpacore-scheduled.service")["Service"][directive] == value


@pytest.mark.parametrize(
    "directive,value",
    [("OnCalendar", "*-*-* 06:00:00"), ("Persistent", "true")],
    ids=["LNX-02-timer-on-calendar", "LNX-02-timer-persistent"],
)
def test_lnx_02_scheduled_timer(directive: str, value: str) -> None:
    assert _unit("rpacore-scheduled.timer")["Timer"][directive] == value


@pytest.mark.parametrize(
    "case",
    [
        "working-directory",
        "user",
        "exec-start",
        "restart",
        "restart-sec",
        "timeout-stop-sec",
        "no-kill-signal",
        "install-target",
    ],
    ids=[
        "LNX-03-working-directory",
        "LNX-03-user",
        "LNX-03-exec-start",
        "LNX-03-restart-on-failure",
        "LNX-03-restart-sec",
        "LNX-03-timeout-stop-sec",
        "LNX-03-no-kill-signal",
        "LNX-03-install-target",
    ],
)
def test_lnx_03_worker_service(case: str) -> None:
    unit = _unit("rpacore-worker.service")
    service = unit["Service"]
    if case == "working-directory":
        assert service["WorkingDirectory"] == "/opt/robots/invoices"
    elif case == "user":
        assert service["User"] == "robot"
    elif case == "exec-start":
        assert service["ExecStart"] == (
            "/opt/robots/invoices/.venv/bin/python worker.py --max-duration 82800"
        )
    elif case == "restart":
        assert service["Restart"] == "on-failure"
    elif case == "restart-sec":
        assert service["RestartSec"] == "60"
    elif case == "timeout-stop-sec":
        assert service["TimeoutStopSec"] == "1h"
    elif case == "install-target":
        assert unit["Install"]["WantedBy"] == "multi-user.target"
    else:
        assert "KillSignal" not in service


@pytest.mark.parametrize("case", ["install-target"], ids=["LNX-02-timer-install-target"])
def test_lnx_02_timer_install(case: str) -> None:
    assert _unit("rpacore-scheduled.timer")["Install"]["WantedBy"] == "timers.target"


@pytest.mark.parametrize(
    "phrase",
    [
        "must exceed the longest item",
        "after a recycle (`75`) or a crash (`1`)",
        "leaves a deliberate stop (`0`) stopped",
    ],
    ids=[
        "LNX-03-timeout-exceeds-item",
        "LNX-03-restart-recycle-and-crash",
        "LNX-03-restart-deliberate-stop",
    ],
)
def test_lnx_03_timeout_stop_sec_explained(phrase: str) -> None:
    assert phrase in _normalized_section("## Linux")


def test_materialize_ignores_linux_only_blocks(tmp_path: Path) -> None:
    recipe = extract_recipe(_page_text())
    del recipe["crontab"]

    written = materialize(
        recipe,
        project_dir=tmp_path,
        rpacore_exe=tmp_path / "rpacore.exe",
        python_exe=tmp_path / "python.exe",
    )

    assert "crontab" not in written


def test_materialize_writes_only_its_files(tmp_path: Path) -> None:
    written = materialize(
        extract_recipe(_page_text()),
        project_dir=tmp_path / "project",
        rpacore_exe=tmp_path / "rpacore.exe",
        python_exe=tmp_path / "python.exe",
    )

    assert set(written) == {
        "run-scheduled.cmd",
        "run-worker.cmd",
        "rpacore-scheduled.xml",
        "rpacore-worker.xml",
        "rpacore-worker-headless.xml",
        "worker.py",
    }
