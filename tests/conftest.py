"""Shared pytest isolation for environment overrides."""

from __future__ import annotations

import os

import pytest


@pytest.fixture(autouse=True)
def _isolated_rpacore_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove every RPACORE__ variable so the developer's environment never leaks in."""
    for name in list(os.environ):
        if name.upper().startswith("RPACORE__"):
            monkeypatch.delenv(name, raising=False)
