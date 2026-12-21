"""Best-effort storage location facts for the doctor advisory."""

from __future__ import annotations

import sys


def is_network_path(db_path: str) -> bool:
    """Return whether a database path is on network storage.

    Lets ``OSError`` and ``ValueError`` propagate: the caller owns the policy
    for a location it cannot determine.
    """
    if sys.platform != "win32":
        # The Linux mount rule arrives with NET-04; other platforms stay silent.
        return False
    return _unc_by_text(db_path)


def _unc_by_text(path: str) -> bool:
    """Return whether a Windows path is UNC from its text alone."""
    normalized = path.replace("/", "\\")
    if normalized.startswith(("\\\\?\\", "\\\\.\\")):
        return normalized[4:].lower().startswith("unc\\")
    return normalized.startswith("\\\\")
