"""Shared helpers for the purge tests: records, clocks and lock pauses."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pytest

import rpacore._purge as purge_module

_JSON_COLUMNS = ("statuses", "deleted")

# How long a write transaction held the lock, and the pause that must follow it.
HOLD_PAUSE_CASES = [(0.01, 0.1), (0.4, 0.4), (5.0, 1.0)]


class RecordingClock:
    """A fixed clock that records sleeps and can act during each of them."""

    def __init__(
        self,
        now: datetime,
        on_sleep: Callable[[RecordingClock], None] | None = None,
    ) -> None:
        self.now = now
        self.sleeps: list[float] = []
        self._on_sleep = on_sleep

    def now_utc(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        if self._on_sleep is not None:
            self._on_sleep(self)


def freeze_lock_timer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make every write transaction look instant, so each pause is the minimum."""
    monkeypatch.setattr(purge_module, "_perf_counter", lambda: 0.0)


def record_writes_and_pauses(
    monkeypatch: pytest.MonkeyPatch, *, now: datetime, held: float
) -> list[str | float]:
    """Record each committed write as ``"write"`` and each pause as its seconds.

    Time advances by ``held`` inside every write transaction and nowhere else.
    """
    events: list[str | float] = []
    elapsed = 0.0
    original = purge_module._write_transaction

    @contextmanager
    def write_transaction(conn: sqlite3.Connection) -> Iterator[None]:
        nonlocal elapsed
        with original(conn):
            yield
            elapsed += held
        events.append("write")

    # Rounded, because adding up the holds leaves binary fractions behind.
    clock = RecordingClock(
        now, on_sleep=lambda clock: events.append(round(clock.sleeps[-1], 6))
    )
    monkeypatch.setattr(purge_module, "_write_transaction", write_transaction)
    monkeypatch.setattr(purge_module, "_perf_counter", lambda: elapsed)
    monkeypatch.setattr(purge_module, "_clock", clock)
    return events


def interrupt_on_batch(number: int) -> Callable[[], None]:
    """Return a seam that raises on its ``number``-th call.

    Earlier batches have already committed when it raises.
    """
    calls: list[int] = []

    def seam() -> None:
        calls.append(len(calls) + 1)
        if len(calls) == number:
            raise RuntimeError(f"interrupted in batch {number}")

    return seam


def file_free_bytes(db_path: str) -> int:
    """Return a database file's free bytes: ``freelist_count * page_size``."""
    with sqlite3.connect(db_path) as conn:
        freelist_count = conn.execute("PRAGMA freelist_count").fetchone()[0]
        page_size = conn.execute("PRAGMA page_size").fetchone()[0]
    return int(freelist_count) * int(page_size)


def read_purge_records(db_path: str, table: str) -> list[dict[str, Any]]:
    """Read every purge record in sequence order, decoding its JSON columns."""
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(f"SELECT * FROM {table} ORDER BY sequence").fetchall()
    return [_decode(row) for row in rows]


def read_purge_record(db_path: str, table: str, sequence: int) -> dict[str, Any]:
    """Read one purge record by its sequence, decoding its JSON columns."""
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            f"SELECT * FROM {table} WHERE sequence = ?", (sequence,)
        ).fetchone()
    assert row is not None
    return _decode(row)


def _decode(row: sqlite3.Row) -> dict[str, Any]:
    record = dict(row)
    for column in _JSON_COLUMNS:
        record[column] = json.loads(record[column])
    return record


@dataclass(frozen=True)
class RecordTarget:
    """One purge record table to check, and the rows a rerun should leave behind."""

    component: str
    db_path: str
    table: str
    deleted_table: str
    count_remaining: Callable[[], int]
    extra_remaining: int = 0


def assert_interrupted_then_rerun(
    purge: Callable[..., Any],
    *,
    monkeypatch: pytest.MonkeyPatch,
    arguments: Mapping[str, Any],
    batch: int,
    targets: Sequence[RecordTarget],
) -> Any:
    """Interrupt a run in batch 3, check every record, then rerun and check again.

    Returns the rerun's result so a test can still assert its per-table counts.
    """
    monkeypatch.setattr(purge_module, "_BATCH_SIZE", batch)
    monkeypatch.setattr(purge_module, "_after_batch_deletes", interrupt_on_batch(3))
    with pytest.raises(RuntimeError):
        purge(**arguments)

    for target in targets:
        records = read_purge_records(target.db_path, target.table)
        assert len(records) == 1
        assert records[0]["deleted"][target.deleted_table] == 2 * batch
        assert records[0]["finished_at"] is None
        assert target.count_remaining() == batch + target.extra_remaining

    rerun = purge(**arguments)
    sections = {section.component: section for section in rerun.databases}

    for target in targets:
        records = read_purge_records(target.db_path, target.table)
        assert len(records) == 2
        assert records[0]["deleted"][target.deleted_table] == 2 * batch
        assert records[0]["finished_at"] is None
        assert records[1]["deleted"][target.deleted_table] == batch
        assert records[1]["finished_at"] is not None
        section = sections[target.component]
        finished = read_purge_record(
            target.db_path, target.table, section.purge_id
        )
        assert finished["finished_at"] is not None
        assert finished["deleted"] == dict(section.deleted)
        assert target.count_remaining() == target.extra_remaining
    return rerun


OPERATOR_CASES = ("given", "padded", "os-user", "os-cannot-tell")
OPERATOR_IDS = ("given", "padded", "os-user", "no-login")


def operator_arguments(
    case: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[dict[str, str], str]:
    """Return the purge keyword arguments and the operator the record should hold."""
    if case == "given":
        return {"operator": "alice"}, "alice"
    if case == "padded":
        return {"operator": "  ops  "}, "ops"
    if case == "os-user":
        monkeypatch.setattr(purge_module.getpass, "getuser", lambda: "os-login")
        return {}, "os-login"

    def cannot_tell() -> str:
        raise OSError("no login name")

    monkeypatch.setattr(purge_module.getpass, "getuser", cannot_tell)
    return {}, ""
