"""Shared fixtures for the run_queue_worker tests."""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from rpacore import (
    QueueRunSummary,
    QueueWorkerSummary,
    run_queue_loop,
    run_queue_worker,
)
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.queue import QueueItem, SqliteQueue
from rpacore.step import Step
from rpacore.transaction import Transaction as _Transaction


class Transaction(_Transaction):
    """Test transaction with the suite's explicit automation identity."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("definition_identity", "tests.worker/v1")
        super().__init__(*args, **kwargs)


CREDS = EnvCredentialProvider()


def sqlite_queue(tmp_path, name: str = "queue.db") -> SqliteQueue:
    return SqliteQueue({"db_path": str(tmp_path / name), "retry_delay": 0})


T0 = datetime(2026, 7, 27, 12, 0, 0, tzinfo=timezone.utc)


class FakeClock:
    """Manual clock: ``sleep`` records, advances ``now`` and may stop the worker."""

    def __init__(self, now: datetime = T0) -> None:
        self._start = now
        self.now = now
        self.sleeps: list[float] = []
        self.stop_event: threading.Event | None = None
        self.stop_after_sleeps: int | None = None
        self.on_sleep: Callable[["FakeClock"], None] | None = None

    def now_utc(self) -> datetime:
        return self.now

    def monotonic(self) -> float:
        return (self.now - self._start).total_seconds()

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += timedelta(seconds=seconds)
        if self.on_sleep is not None:
            self.on_sleep(self)
        if (
            self.stop_event is not None
            and self.stop_after_sleeps is not None
            and len(self.sleeps) >= self.stop_after_sleeps
        ):
            self.stop_event.set()


class CountingSqliteQueue(SqliteQueue):
    """SqliteQueue recording the fake-clock time of every claim attempt."""

    def __init__(self, config) -> None:
        super().__init__(config)
        self.next_item_calls: list[datetime] = []

    def next_item(self, worker_id: str = ""):
        self.next_item_calls.append(self._clock.now_utc())
        return super().next_item(worker_id)


class NoopStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        pass


def success_transaction(queued: QueueItem) -> Transaction:
    return Transaction(reference=queued.reference, steps=[NoopStep("step", 1)])


def fake_sqlite_queue(tmp_path, clock: FakeClock) -> CountingSqliteQueue:
    queue = CountingSqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0}
    )
    queue._clock = clock
    return queue


def contended_records(caplog) -> list[logging.LogRecord]:
    return event_records(caplog, "queue_claim_contended")


class RecordingScopeManager:
    def __init__(self, factory: "RecordingScopeFactory", index: int) -> None:
        self._factory = factory
        self.index = index
        self.session = object()
        self.exits: list[tuple[Any, Any, Any]] = []

    def __enter__(self) -> dict[str, object]:
        self._factory.enters.append(self)
        if self._factory.monotonic is not None:
            self._factory.enter_times.append(self._factory.monotonic())
        return {"session": self.session, "scope_index": self.index}

    def __exit__(self, exc_type, exc, tb) -> bool:
        record = (exc_type, exc, tb)
        self.exits.append(record)
        self._factory.exits.append(record)
        if self._factory.monotonic is not None:
            self._factory.exit_times.append(self._factory.monotonic())
        return self._factory.exit_returns_true


class RecordingScopeFactory:
    def __init__(self, *, monotonic=None, exit_returns_true: bool = False) -> None:
        self.monotonic = monotonic
        self.exit_returns_true = exit_returns_true
        self.calls = 0
        self.enters: list[RecordingScopeManager] = []
        self.exits: list[tuple[Any, Any, Any]] = []
        self.enter_times: list[float] = []
        self.exit_times: list[float] = []

    def __call__(self) -> RecordingScopeManager:
        self.calls += 1
        return RecordingScopeManager(self, self.calls)


def run_worker(
    queue: Any,
    build_transaction: Callable[[QueueItem], _Transaction] = success_transaction,
    **options: Any,
) -> QueueWorkerSummary:
    """Run ``run_queue_worker`` with the arguments no worker test varies."""
    return run_queue_worker(queue, Engine(), build_transaction, {}, CREDS, **options)


def run_loop(
    queue: Any,
    build_transaction: Callable[[QueueItem], _Transaction] = success_transaction,
    **options: Any,
) -> QueueRunSummary:
    """Run ``run_queue_loop`` with the arguments no worker test varies."""
    return run_queue_loop(queue, Engine(), build_transaction, {}, CREDS, **options)


def one_step(step_type: type[Step]) -> Callable[[QueueItem], Transaction]:
    """Build each item's transaction from one ``step_type`` step."""
    return lambda queued: Transaction(
        reference=queued.reference, steps=[step_type("step", 1)]
    )


def event_records(caplog: Any, event: str) -> list[logging.LogRecord]:
    """The captured log records of one structured event."""
    return [record for record in caplog.records if getattr(record, "event", None) == event]
