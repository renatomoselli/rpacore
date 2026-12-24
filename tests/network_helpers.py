"""Shared helpers for network-path tests: platform markers, UNC forms, drives."""

from __future__ import annotations

import ctypes
import os
import string
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest


def _share_readable() -> bool:
    """Whether the local administrative share of the temp drive can be read."""
    if sys.platform != "win32":
        return False
    try:
        return Path(admin_share(Path(tempfile.gettempdir()))).is_dir()
    except (OSError, ValueError):
        return False


def admin_share(path: Path) -> str:
    """Address one file through the local administrative share of its drive."""
    relative = path.relative_to(path.anchor)
    return f"\\\\localhost\\{path.drive[0]}$\\{relative}"


def extended_unc(path: Path) -> str:
    return "\\\\?\\UNC\\" + admin_share(path)[2:]


def device_unc(path: Path) -> str:
    return "\\\\.\\UNC\\" + admin_share(path)[2:]


def forward_slash_unc(path: Path) -> str:
    return admin_share(path).replace("\\", "/")


windows_only = pytest.mark.skipif(
    sys.platform != "win32", reason="needs Windows drives"
)
linux_only = pytest.mark.skipif(
    sys.platform != "linux", reason="needs Linux mount information"
)
needs_admin_share = pytest.mark.skipif(
    not _share_readable(),
    reason="the local administrative share \\\\localhost\\<drive>$ is not readable",
)


def free_drive(used: int, worker: int = 0, workers: int = 1) -> str:
    """Return an unused Windows drive such as ``Z:``, searching from the end.

    ``used`` has one bit for each letter. Drive letters belong to the whole
    machine, so each parallel test worker only takes letters no other one takes.
    """
    for index in reversed(range(len(string.ascii_uppercase))):
        if index % workers == worker and not used & (1 << index):
            return f"{string.ascii_uppercase[index]}:"
    raise RuntimeError("no free drive letter to map")


def _free_drive() -> str:
    return free_drive(
        ctypes.windll.kernel32.GetLogicalDrives(),
        # pytest-xdist sets both: gw0, gw1 and so on, and how many there are.
        int(os.environ.get("PYTEST_XDIST_WORKER", "gw0").removeprefix("gw")),
        int(os.environ.get("PYTEST_XDIST_WORKER_COUNT", "1")),
    )


@contextmanager
def subst_drive(folder: str) -> Iterator[str]:
    """Map a free drive letter to a folder with ``subst``."""
    drive = _free_drive()
    subprocess.run(["subst", drive, folder], capture_output=True, check=True)
    try:
        yield drive
    finally:
        subprocess.run(["subst", drive, "/D"], capture_output=True, check=True)


@contextmanager
def network_drive(share: str) -> Iterator[str]:
    """Map a free drive letter to a share with ``net use``."""
    drive = _free_drive()
    subprocess.run(
        ["net", "use", drive, share, "/persistent:no"], capture_output=True, check=True
    )
    try:
        yield drive
    finally:
        subprocess.run(
            ["net", "use", drive, "/delete", "/yes"], capture_output=True, check=True
        )
