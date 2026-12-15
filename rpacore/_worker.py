"""Long-running queue worker."""

from __future__ import annotations

import logging
import random
import socket
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Callable

from rpacore._clock import _Clock, _SYSTEM_CLOCK
from rpacore._kernel import _TransitionSinkError
from rpacore.credentials import CredentialProvider
from rpacore.engine import Engine
from rpacore.logger import get_logger
from rpacore.notify import Notifier
from rpacore.queue import QueueItem, QueueProvider
from rpacore.runner import (
    QueueRunSummary,
    _clock_for_queue,
    _finish_queue_run,
    _next_item_with_retries,
    _prepare_queue_run,
    _run_one_claimed_item,
)
from rpacore.transaction import Transaction
from rpacore.transition import ExecutionTransition


_monotonic = time.monotonic


class _IdleBackoff:
    """Doubling idle waits from ``poll_interval`` up to ``max_poll_interval``.

    Each wait is the current base times a factor in [0.75, 1.0] drawn from
    the worker's shared ``random.Random``; ``reset`` restores the base after
    a claim.
    """

    def __init__(
        self, rng: random.Random, poll_interval: float, max_poll_interval: float
    ) -> None:
        self._rng = rng
        self._poll_interval = poll_interval
        self._cap = max_poll_interval
        self._base = poll_interval

    def next_wait(self) -> float:
        wait = self._base * self._rng.uniform(0.75, 1.0)
        self._base = min(self._base * 2, self._cap)
        return wait

    def reset(self) -> None:
        self._base = self._poll_interval


def _idle_wait(clock: _Clock, wait_event: threading.Event, seconds: float) -> None:
    """Wait idle: interruptibly on the system clock, else via the fake clock.

    S6 slices the system-clock wait to at most 1 s; with an injected clock
    one ``sleep`` lets tests advance time and set the stop event.
    """
    if clock is _SYSTEM_CLOCK:
        wait_event.wait(seconds)
    else:
        clock.sleep(seconds)


class QueueWorkerStopReason(StrEnum):
    STOP_EVENT = "stop_event"
    MAX_ITEMS = "max_items"
    MAX_DURATION = "max_duration"


@dataclass
class QueueWorkerSummary(QueueRunSummary):
    stop_reason: QueueWorkerStopReason | None = None
    scopes_entered: int = 0


def run_queue_worker(
    queue: QueueProvider,
    engine: Engine,
    build_transaction: Callable[[QueueItem], Transaction],
    config: dict[str, object],
    credentials: CredentialProvider,
    *,
    worker_id: str = "",
    notifiers: list[Notifier] | None = None,
    logger: logging.Logger | None = None,
    after_item: Callable[[QueueItem, Transaction | None, Exception | None], None] | None = None,
    stop_event: threading.Event | None = None,
    retry_business_failures: bool = False,
    transaction_db_path: str | None = None,
    on_finish: Callable[[QueueWorkerSummary], None] | None = None,
    transition_sink: Callable[[ExecutionTransition], None] | None = None,
    transition_state_fields: Iterable[str] = (),
    poll_interval: float = 1.0,
    max_poll_interval: float = 30.0,
) -> QueueWorkerSummary:
    log = logger if logger is not None else get_logger()
    if not worker_id:
        worker_id = socket.gethostname()
    _notifiers: list[Notifier] = notifiers if notifiers is not None else []
    summary = QueueWorkerSummary()
    run_error: BaseException | None = None
    wait_event = stop_event if stop_event is not None else threading.Event()

    try:
        try:
            fields_tuple = _prepare_queue_run(
                queue,
                transaction_db_path=transaction_db_path,
                transition_sink=transition_sink,
                transition_state_fields=transition_state_fields,
                log=log,
                worker_id=worker_id,
                stop_event=stop_event,
            )
            if fields_tuple is None:
                summary.stop_reason = QueueWorkerStopReason.STOP_EVENT
                return summary
            clock = _clock_for_queue(queue)
            rng = random.Random(worker_id)
            backoff = _IdleBackoff(rng, poll_interval, max_poll_interval)
            # The wake-time probe is chosen once. S6 adds the has_due_item
            # timing (first poll / probe true / reclaim interval) here;
            # until then a has_due_item-only provider claims every poll,
            # exactly like a provider with neither probe.
            next_due_at_probe = getattr(queue, "next_due_at", None)
            if not callable(next_due_at_probe):
                next_due_at_probe = None
            while True:
                if stop_event is not None and stop_event.is_set():
                    summary.stop_reason = QueueWorkerStopReason.STOP_EVENT
                    break
                if next_due_at_probe is not None:
                    due_at = next_due_at_probe()
                    if due_at is None:
                        _idle_wait(clock, wait_event, backoff.next_wait())
                        continue
                    if not (
                        isinstance(due_at, datetime)
                        and due_at.tzinfo is not None
                        and due_at.tzinfo.utcoffset(due_at) is not None
                    ):
                        raise TypeError(
                            "run_queue_worker: queue.next_due_at() must return "
                            "an aware datetime or None"
                        )
                    now = clock.now_utc()
                    if due_at > now:
                        # Backoff draw before the wake-jitter draw.
                        backoff_wait = backoff.next_wait()
                        wake_wait = (due_at - now).total_seconds() + rng.uniform(
                            0.0, poll_interval / 4
                        )
                        _idle_wait(clock, wait_event, min(backoff_wait, wake_wait))
                        continue
                item = _next_item_with_retries(
                    queue, worker_id=worker_id, log=log, stop_event=stop_event
                )
                if item is None:
                    _idle_wait(clock, wait_event, backoff.next_wait())
                    continue
                backoff.reset()
                _run_one_claimed_item(
                    queue,
                    engine,
                    build_transaction,
                    config,
                    credentials,
                    item,
                    worker_id=worker_id,
                    notifiers=_notifiers,
                    log=log,
                    after_item=after_item,
                    retry_business_failures=retry_business_failures,
                    transaction_db_path=transaction_db_path,
                    shared_resources={},
                    summary=summary,
                    transition_sink=transition_sink,
                    transition_state_fields=fields_tuple,
                    lease_loss_stops=False,
                )
            return summary
        except _TransitionSinkError as exc:
            sink_error = exc.original
        # The one unwrap point: raised after the except clause, so the caller
        # sees its own exception with no rpacore wrapper in its context chain.
        raise sink_error
    except BaseException as error:
        run_error = error
        raise
    finally:
        _finish_queue_run(
            on_finish=on_finish,
            summary=summary,
            run_error=run_error,
            log=log,
            worker_id=worker_id,
            extra={
                "stop_reason": summary.stop_reason,
                "scopes_entered": summary.scopes_entered,
            },
        )
