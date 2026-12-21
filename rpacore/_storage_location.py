"""Best-effort storage location facts for the doctor advisory."""

from __future__ import annotations

import ntpath
import os
import sys
from collections.abc import Callable


def is_network_path(db_path: str) -> bool:
    """Return whether a database path is on network storage.

    Lets ``OSError`` and ``ValueError`` propagate: the caller owns the policy
    for a location it cannot determine.
    """
    if sys.platform == "win32":
        return windows_network_path(
            db_path, drive_type=_windows_drive_type, resolve=os.path.realpath
        )
    return False


def windows_network_path(
    path: str,
    *,
    drive_type: Callable[[str], int],
    resolve: Callable[[str], str],
) -> bool:
    """Return whether a Windows path is on network storage.

    The given path is judged first, by text and then by drive type, so an
    unreachable share is never resolved (NET-12). Only then is it resolved and
    judged again, which catches links, ``subst`` drives and relative paths.
    """
    if _unc_by_text(path) or _remote_drive(path, drive_type):
        return True
    resolved = resolve(path)
    return _unc_by_text(resolved) or _remote_drive(resolved, drive_type)


def _remote_drive(path: str, drive_type: Callable[[str], int]) -> bool:
    """Return whether the drive holding a path is a remote drive."""
    drive, _ = ntpath.splitdrive(path)
    return bool(drive) and drive_type(drive + "\\") == 4


def _windows_drive_type(root: str) -> int:
    """Return the ``GetDriveTypeW`` type of a drive root such as ``C:\\``."""
    import ctypes

    if sys.platform != "win32":  # pragma: no cover - only called on Windows
        raise OSError("drive types are only available on Windows")
    get_drive_type = ctypes.windll.kernel32.GetDriveTypeW
    get_drive_type.argtypes = [ctypes.c_wchar_p]
    get_drive_type.restype = ctypes.c_uint
    return get_drive_type(root)


def _unc_by_text(path: str) -> bool:
    """Return whether a Windows path is UNC from its text alone."""
    normalized = path.replace("/", "\\")
    if normalized.startswith(("\\\\?\\", "\\\\.\\")):
        return normalized[4:].lower().startswith("unc\\")
    return normalized.startswith("\\\\")
