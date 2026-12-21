"""Shared helpers for network-path tests (UNC shares and platform skips)."""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

import pytest


def _share_readable() -> bool:
    """Whether the local administrative share of the temp drive can be read."""
    if sys.platform != "win32":
        return False
    drive = Path(tempfile.gettempdir()).drive
    if not drive:
        return False
    try:
        return Path(f"\\\\localhost\\{drive[0]}$").is_dir()
    except OSError:
        return False


windows_only = pytest.mark.skipif(
    sys.platform != "win32", reason="needs Windows UNC paths"
)
linux_only = pytest.mark.skipif(
    sys.platform != "linux", reason="needs Linux mount information"
)
needs_admin_share = pytest.mark.skipif(
    not _share_readable(),
    reason="the local administrative share \\\\localhost\\<drive>$ is not readable",
)


def _admin_share(path: Path) -> str:
    """Address one file through the local administrative share of its drive."""
    drive = path.drive
    relative = path.relative_to(f"{drive}\\")
    return f"\\\\localhost\\{drive[0]}$\\{relative}"


def _extended_unc(path: Path) -> str:
    return "\\\\?\\UNC\\" + _admin_share(path)[2:]


def _unc_forms(path: Path) -> dict[str, str]:
    share = _admin_share(path)
    return {
        "share": share,
        "forward-slash": share.replace("\\", "/"),
        "extended-unc": _extended_unc(path),
        "device-unc": "\\\\.\\UNC\\" + share[2:],
    }
