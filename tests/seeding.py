"""Bulk setup rows without a disk flush for each one."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import patch

import rpacore.persistence as persistence


@contextmanager
def unflushed_saves() -> Iterator[None]:
    """Skip the disk flushes of ``save_transaction`` inside this block.

    The real function still writes the rows. Only the loop that creates them
    belongs inside, so the behavior under test gets the connection users get.
    """
    connect = persistence.connect_sqlite

    def connect_unflushed(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        connection = connect(*args, **kwargs)
        connection.execute("PRAGMA synchronous = OFF")
        return connection

    with patch.object(persistence, "connect_sqlite", connect_unflushed):
        yield
