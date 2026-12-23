"""Best-effort storage location facts for the doctor advisory.

The platform functions gather facts; ``windows_network_path`` and
``linux_network_device`` are the rules, and take those facts as arguments.
"""

from __future__ import annotations

import ntpath
import os
import sys
from collections.abc import Callable


_DRIVE_REMOTE = 4  # GetDriveTypeW

# Types that always mean network storage. Host-shared folders such as ``9p``
# often expose a disk of the same computer, so they are left out.
_NETWORK_FILESYSTEM_TYPES = frozenset(
    {
        "nfs",
        "nfs4",
        "cifs",
        "smb3",
        "afs",
        "ceph",
        "lustre",
        "fuse.sshfs",
        "fuse.glusterfs",
    }
)


def is_network_path(db_path: str) -> bool:
    """Return whether a database path is on network storage.

    ``False`` also covers a platform without a rule. ``OSError`` and
    ``ValueError`` propagate: the caller owns the policy for a location that
    cannot be determined.
    """
    if sys.platform == "win32":
        return windows_network_path(
            db_path, drive_type=_windows_drive_type, resolve=os.path.realpath
        )
    if sys.platform == "linux":
        device = _nearest_existing_device(db_path)
        return linux_network_device(
            f"{os.major(device)}:{os.minor(device)}", _read_mountinfo()
        )
    return False


def windows_network_path(
    path: str,
    *,
    drive_type: Callable[[str], int],
    resolve: Callable[[str], str],
) -> bool:
    """Return whether a Windows path is on network storage.

    The given path is judged before it is resolved, because resolving a path
    on an unreachable server waits for the network. Judging the resolved path
    then catches links, ``subst`` drives and relative paths.
    """
    return _names_network_storage(path, drive_type) or _names_network_storage(
        resolve(path), drive_type
    )


def _names_network_storage(path: str, drive_type: Callable[[str], int]) -> bool:
    """Judge a Windows path as written: UNC by its text, or a remote drive."""
    if _is_unc(path):
        return True
    drive, _ = ntpath.splitdrive(path)
    return bool(drive) and drive_type(drive + "\\") == _DRIVE_REMOTE


def _is_unc(path: str) -> bool:
    """Return whether a Windows path is UNC from its text alone."""
    normalized = path.replace("/", "\\")
    if normalized.startswith(("\\\\?\\", "\\\\.\\")):
        return normalized[4:].lower().startswith("unc\\")
    return normalized.startswith("\\\\")


def _windows_drive_type(root: str) -> int:
    """Return the ``GetDriveTypeW`` type of a drive root such as ``C:\\``."""
    if sys.platform != "win32":  # pragma: no cover - narrows the type check
        raise OSError("drive types are only available on Windows")
    import ctypes

    get_drive_type = ctypes.windll.kernel32.GetDriveTypeW
    get_drive_type.argtypes = [ctypes.c_wchar_p]
    get_drive_type.restype = ctypes.c_uint
    drive_type: int = get_drive_type(root)
    return drive_type


def linux_network_device(device: str, mountinfo: str) -> bool:
    """Return whether a Linux device belongs to a network filesystem mount.

    ``device`` is ``"major:minor"``, the third field of a
    ``/proc/self/mountinfo`` line. The filesystem type is the first field after
    the `` - `` separator; a line without either field is ignored.
    """
    for line in mountinfo.splitlines():
        mount, _, filesystem = line.partition(" - ")
        if (
            mount.split()[2:3] == [device]
            and filesystem.partition(" ")[0] in _NETWORK_FILESYSTEM_TYPES
        ):
            return True
    return False


def _nearest_existing_device(path: str) -> int:
    """Return the device of a path, or of its nearest existing parent.

    The path is resolved first, so an absent database behind a link is judged
    where SQLite would create it and not where the link is.
    """
    candidate = os.path.realpath(path)
    while True:
        try:
            return os.stat(candidate).st_dev
        except FileNotFoundError:
            parent = os.path.dirname(candidate)
            if parent == candidate:
                raise
            candidate = parent


def _read_mountinfo() -> str:
    """Return the current process's mount table."""
    # A mount point can hold any bytes; only the ASCII fields are compared.
    with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as mounts:
        return mounts.read()
