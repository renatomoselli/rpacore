"""Extract the scheduling recipe from the docs page and materialize it.

The page ``docs/scheduling.md`` is the single source of the recipe: every file
an operator copies sits in a fenced block preceded by ``<!-- recipe: NAME -->``.
"""

from __future__ import annotations

import re
import shlex
from pathlib import Path
from xml.sax.saxutils import escape

# Files the page defines. The Linux files are parsed from the page, never
# written into a project, so they are kept apart from the materialized ones.
_LINUX_ONLY = frozenset(
    {"crontab", "rpacore-scheduled.service", "rpacore-scheduled.timer", "rpacore-worker.service"}
)

MATERIALIZED_FILES: tuple[str, ...] = (
    "run-scheduled.cmd",
    "run-worker.cmd",
    "rpacore-scheduled.xml",
    "rpacore-worker.xml",
    "rpacore-worker-headless.xml",
    "worker.py",
)

RECIPE_FILES: tuple[str, ...] = MATERIALIZED_FILES + tuple(sorted(_LINUX_ONLY))

_EXAMPLE_PROJECT_PATH = r"C:\Robots\invoices"
_RPACORE_LINE = r'set "RPACORE=%PROJECT%\.venv\Scripts\rpacore.exe"'
_PYTHON_LINE = r'set "PYTHON=%PROJECT%\.venv\Scripts\python.exe"'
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
        fence = lines[fence_at][: len(lines[fence_at]) - len(lines[fence_at].lstrip("`"))]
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


def _crlf(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\n", "\r\n")


def _ascii_path(path: Path, label: str) -> str:
    resolved = str(path.resolve())
    try:
        resolved.encode("ascii")
    except UnicodeEncodeError as exc:
        raise ValueError(f"{label} path is not ASCII: {resolved}") from exc
    return resolved


def _write_wrapper(path: Path, text: str) -> None:
    path.write_bytes(_crlf(text).encode("ascii"))


def _write_task(path: Path, text: str) -> None:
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
    recipe: dict[str, str], *, project_dir: Path, rpacore_exe: Path, python_exe: Path
) -> dict[str, Path]:
    """Write the recipe's files into ``project_dir`` and return their paths."""
    project_dir = project_dir.resolve()
    executable = _ascii_path(rpacore_exe, "rpacore executable")
    python = _ascii_path(python_exe, "Python executable")
    for name in MATERIALIZED_FILES:
        if name not in recipe:
            raise ValueError(f"missing recipe block: {name}")

    project_dir.mkdir(parents=True, exist_ok=True)
    written: dict[str, Path] = {}

    wrappers = {
        "run-scheduled.cmd": (_RPACORE_LINE, f'set "RPACORE={executable}"'),
        "run-worker.cmd": (_PYTHON_LINE, f'set "PYTHON={python}"'),
    }
    for name, (old, new) in wrappers.items():
        path = project_dir / name
        _write_wrapper(path, _replace(recipe[name], old, new))
        written[name] = path

    for name in RECIPE_FILES:
        if name.endswith(".xml"):
            path = project_dir / name
            task = _replace(recipe[name], _EXAMPLE_PROJECT_PATH, escape(str(project_dir)))
            _write_task(path, task)
            written[name] = path

    worker_path = project_dir / "worker.py"
    worker_path.write_bytes(recipe["worker.py"].encode("utf-8"))
    written["worker.py"] = worker_path

    unwritten = set(MATERIALIZED_FILES) - set(written)
    if unwritten:
        raise ValueError(f"materialize does not handle: {', '.join(sorted(unwritten))}")

    return written
