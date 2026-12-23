"""Shared SQLite retry helpers for short-lived lock handling."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable
from typing import TypeVar

from rpacore._clock import _Clock

_Result = TypeVar("_Result")


def is_transient_sqlite_lock(error: sqlite3.OperationalError) -> bool:
    """Return True for SQLite lock/busy errors worth a short retry."""
    message = str(error).lower()
    return "locked" in message or "busy" in message


def sqlite_retry_delay(attempt: int, *, base_delay_seconds: float) -> float:
    """Return the exponential retry delay for a zero-based attempt index."""
    delay: float = base_delay_seconds * (2**attempt)
    return delay


def _sleep_before_sqlite_retry(
    attempt: int,
    *,
    clock: _Clock,
    delay_seconds: float,
    log: logging.Logger,
    event: str,
    operation: str,
    queue_item_id: str,
    worker_id: str,
    error: sqlite3.OperationalError,
    max_attempts: int,
) -> None:
    delay = sqlite_retry_delay(attempt, base_delay_seconds=delay_seconds)
    log.warning(
        "Retrying transient SQLite operation after lock/busy error",
        extra={
            "event": event,
            "operation": operation,
            "queue_item_id": queue_item_id,
            "worker_id": worker_id,
            "attempt": attempt + 1,
            "max_attempts": max_attempts,
            "retry_delay_seconds": delay,
        },
        exc_info=(type(error), error, error.__traceback__),
    )
    clock.sleep(delay)


class _PreparationStopped(Exception):
    """A stop was requested between preparation attempts; no attempt ran after it."""


def _run_preparation_with_retries(
    prepare: Callable[[], _Result],
    *,
    max_attempts: int,
    delay_seconds: float,
    clock: _Clock,
    log_source: Callable[[], logging.Logger],
    event: str,
    operation: str,
    worker_id: str,
    queue_item_id: str,
    should_stop: Callable[[], bool] | None = None,
) -> _Result:
    """Run one storage-preparation attempt, retrying transient SQLite locks.

    The logger is resolved only when a retry happens. After a retry wait,
    a set ``should_stop`` predicate raises ``_PreparationStopped`` instead of
    another attempt; callers that pass no predicate never stop early. The
    final attempt's error, and any non-transient error, propagate unchanged.
    """
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")
    attempt = 0
    while True:
        try:
            return prepare()
        except sqlite3.OperationalError as error:
            if not is_transient_sqlite_lock(error) or attempt == max_attempts - 1:
                raise
            _sleep_before_sqlite_retry(
                attempt,
                clock=clock,
                delay_seconds=delay_seconds,
                log=log_source(),
                event=event,
                operation=operation,
                queue_item_id=queue_item_id,
                worker_id=worker_id,
                error=error,
                max_attempts=max_attempts,
            )
            if should_stop is not None and should_stop():
                raise _PreparationStopped from error
            attempt += 1
