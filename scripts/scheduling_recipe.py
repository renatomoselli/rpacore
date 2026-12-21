"""Extract the scheduling recipe from the docs page and materialize it.

The page ``docs/scheduling.md`` is the single source of the recipe: every file
an operator copies sits in a fenced block preceded by ``<!-- recipe: NAME -->``.
"""

from __future__ import annotations

import re
import shlex
from pathlib import Path
from xml.sax.saxutils import escape

# Each wrapper's executable line on the page, the line that replaces it, and
# which executable fills that line.
_WRAPPER_EXECUTABLES = {
    "run-scheduled.cmd": (
        r'set "RPACORE=%PROJECT%\.venv\Scripts\rpacore.exe"',
        'set "RPACORE={}"',
        "rpacore",
    ),
    "run-worker.cmd": (
        r'set "PYTHON=%PROJECT%\.venv\Scripts\python.exe"',
        'set "PYTHON={}"',
        "Python",
    ),
}
_WRAPPER_FILES = tuple(_WRAPPER_EXECUTABLES)
_TASK_FILES = ("rpacore-scheduled.xml", "rpacore-worker.xml", "rpacore-worker-headless.xml")
# Files written into a project. The Linux files are only parsed from the page.
MATERIALIZED_FILES: tuple[str, ...] = (*_WRAPPER_FILES, *_TASK_FILES, "worker.py")
_LINUX_FILES = (
    "crontab",
    "rpacore-scheduled.service",
    "rpacore-scheduled.timer",
    "rpacore-worker.service",
)
RECIPE_FILES: tuple[str, ...] = (*MATERIALIZED_FILES, *_LINUX_FILES)

# The page's example values, each replaced by exact match.
_EXAMPLE_PROJECT_PATH = r"C:\Robots\invoices"
_EXAMPLE_LOGON_USER = r"DOMAIN\user"
_CRON_EXAMPLE_PROJECT = "/opt/robots/invoices"
_CRON_EXAMPLE_RPACORE = ".venv/bin/rpacore"
_MARKER = re.compile(r"^<!-- recipe: (?P<name>\S+) -->$")


def extract_recipe(markdown: str) -> dict[str, str]:
    """Return every marked fenced block of ``markdown`` by file name."""
    lines = markdown.splitlines()
    recipe: dict[str, str] = {}
    index = 0
    while index < len(lines):
        marker = _MARKER.match(lines[index].strip())
        if marker is None:
            index += 1
            continue
        name = marker.group("name")
        if name in recipe:
            raise ValueError(f"duplicate recipe block: {name}")
        fence_at = index + 1
        while fence_at < len(lines) and not lines[fence_at].strip():
            fence_at += 1
        if fence_at >= len(lines) or not lines[fence_at].startswith("```"):
            raise ValueError(f"recipe marker without a fenced block: {name}")
        opening = lines[fence_at]
        fence = opening[: len(opening) - len(opening.lstrip("`"))]
        body: list[str] = []
        fence_at += 1
        while fence_at < len(lines) and not lines[fence_at].startswith(fence):
            body.append(lines[fence_at])
            fence_at += 1
        if fence_at >= len(lines):
            raise ValueError(f"unterminated fenced block: {name}")
        recipe[name] = "\n".join(body) + "\n"
        index = fence_at + 1
    missing = [name for name in RECIPE_FILES if name not in recipe]
    if missing:
        raise ValueError(f"missing recipe blocks: {', '.join(missing)}")
    return recipe


def _replace(text: str, old: str, new: str) -> str:
    if old not in text:
        raise ValueError(f"recipe text does not contain: {old}")
    return text.replace(old, new)


def _ascii_path(path: Path, label: str) -> str:
    resolved = str(path.resolve())
    if not resolved.isascii():
        raise ValueError(f"{label} path is not ASCII: {resolved}")
    return resolved


def _write_wrapper(path: Path, text: str) -> None:
    """``cmd.exe`` reads a batch file in the console code page: ASCII, CRLF."""
    crlf = text.replace("\r\n", "\n").replace("\n", "\r\n")
    path.write_bytes(crlf.encode("ascii"))


def _write_task(path: Path, text: str) -> None:
    """``schtasks /XML`` accepts UTF-16 LE with a BOM."""
    path.write_bytes(b"\xff\xfe" + text.encode("utf-16-le"))


def crontab_command(
    recipe: dict[str, str], *, project_dir: Path, rpacore_exe: Path
) -> str:
    """Return the crontab line's command with the page's example paths replaced."""
    line = recipe["crontab"].strip()
    fields = line.split(None, 5)
    if len(fields) != 6:
        raise ValueError(f"crontab line has no command: {line}")
    command = _replace(fields[5], _CRON_EXAMPLE_PROJECT, shlex.quote(str(project_dir)))
    command = _replace(command, _CRON_EXAMPLE_RPACORE, shlex.quote(str(rpacore_exe)))
    # cron reads an unescaped % as end-of-command and feeds the rest as stdin.
    return command.replace("%", r"\%")


def materialize(
    recipe: dict[str, str],
    *,
    project_dir: Path,
    rpacore_exe: Path,
    python_exe: Path,
    logon_user: str | None = None,
) -> dict[str, Path]:
    """Write the recipe's Windows files and ``worker.py`` into ``project_dir``.

    The wrappers get absolute executables instead of the project's virtual
    environment; the task XMLs get ``project_dir`` instead of the example path,
    and, when ``logon_user`` is given, the worker's logon trigger gets that
    account instead of ``DOMAIN\\user``. Returns the written paths by name.
    """
    missing = [name for name in MATERIALIZED_FILES if name not in recipe]
    if missing:
        raise ValueError(f"missing recipe block: {', '.join(missing)}")
    executables = {"rpacore": rpacore_exe, "Python": python_exe}
    wrapper_lines = {
        name: (example, template.format(_ascii_path(executables[label], f"{label} executable")))
        for name, (example, template, label) in _WRAPPER_EXECUTABLES.items()
    }
    project_dir = project_dir.resolve()
    project_dir.mkdir(parents=True, exist_ok=True)
    written: dict[str, Path] = {name: project_dir / name for name in MATERIALIZED_FILES}

    for name, (example_line, line) in wrapper_lines.items():
        _write_wrapper(written[name], _replace(recipe[name], example_line, line))

    tasks = {
        name: _replace(recipe[name], _EXAMPLE_PROJECT_PATH, escape(str(project_dir)))
        for name in _TASK_FILES
    }
    if logon_user is not None:
        tasks["rpacore-worker.xml"] = _replace(
            tasks["rpacore-worker.xml"], _EXAMPLE_LOGON_USER, escape(logon_user)
        )
    for name, text in tasks.items():
        _write_task(written[name], text)

    written["worker.py"].write_bytes(recipe["worker.py"].encode("utf-8"))
    return written
