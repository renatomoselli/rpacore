"""Extract the scheduling recipe from the docs page and materialize it.

The page ``docs/scheduling.md`` is the single source of the recipe: every file
an operator copies sits in a fenced block preceded by ``<!-- recipe: NAME -->``.
"""

from __future__ import annotations

import re
from pathlib import Path
from xml.sax.saxutils import escape

# Files this module provides. Later slices extend this tuple.
RECIPE_FILES: tuple[str, ...] = (
    "run-scheduled.cmd",
    "rpacore-scheduled.xml",
    "worker.py",
)

_EXAMPLE_PROJECT_PATH = r"C:\Robots\invoices"
_RPACORE_LINE = r'set "RPACORE=%PROJECT%\.venv\Scripts\rpacore.exe"'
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


def materialize(
    recipe: dict[str, str], *, project_dir: Path, rpacore_exe: Path
) -> dict[str, Path]:
    """Write the recipe's files into ``project_dir`` and return their paths."""
    project_dir = project_dir.resolve()
    executable = str(rpacore_exe.resolve())
    try:
        executable.encode("ascii")
    except UnicodeEncodeError as exc:
        raise ValueError(f"rpacore executable path is not ASCII: {executable}") from exc
    for name in RECIPE_FILES:
        if name not in recipe:
            raise ValueError(f"missing recipe block: {name}")

    project_dir.mkdir(parents=True, exist_ok=True)
    written: dict[str, Path] = {}

    wrapper = _replace(recipe["run-scheduled.cmd"], _RPACORE_LINE, f'set "RPACORE={executable}"')
    wrapper_path = project_dir / "run-scheduled.cmd"
    wrapper_path.write_bytes(_crlf(wrapper).encode("ascii"))
    written["run-scheduled.cmd"] = wrapper_path

    task = _replace(
        recipe["rpacore-scheduled.xml"],
        _EXAMPLE_PROJECT_PATH,
        escape(str(project_dir)),
    )
    task_path = project_dir / "rpacore-scheduled.xml"
    task_path.write_bytes(b"\xff\xfe" + task.encode("utf-16-le"))
    written["rpacore-scheduled.xml"] = task_path

    worker_path = project_dir / "worker.py"
    worker_path.write_bytes(recipe["worker.py"].encode("utf-8"))
    written["worker.py"] = worker_path

    return written
