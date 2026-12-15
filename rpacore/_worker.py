"""Long-running queue worker."""

from __future__ import annotations

import logging
import math
import random
import socket
import sqlite3
import threading
import time
from collections.abc import Iterable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from enum import StrEnum
from types import TracebackType
from typing import Callable

from rpacore._clock import _Clock, _SYSTEM_CLOCK, _is_aware_datetime
from rpacore._kernel import _TransitionSinkError, _sink_exc_info
from rpacore._sqlite_retry import is_transient_sqlite_lock
from rpacore._validation import type_error, value_error
from rpacore.credentials import CredentialProvider
from rpacore.engine import Engine
from rpacore.logger import get_logger
from rpacore.notify import Notifier
from rpacore.queue import QueueItem, QueueProvider
from rpacore.runner import (
    _FATAL_SIGNALS,
    QueueRunSummary,
    _add_cleanup_failure_note,
    _clock_for_queue,
    _finish_queue_run,
    _is_builtin_probe,
    _lease_timeout_seconds,
    _log_resource_scope,
    _next_item_with_retries,
    _prepare_queue_run,
    _run_one_claimed_item,
    _uses_builtin_claim,
)
from rpacore.transaction import Transaction
from rpacore.transition import ExecutionTransition


_monotonic = time.monotonic


def _primary_error(error: BaseException) -> BaseException:
    """The sink's original exception for a sink wrapper, else the error itself."""
    return error.original if isinstance(error, _TransitionSinkError) else error


def _positive_finite_real(key: str, value: object, *, allow_zero: bool = False) -> float:
    """Return ``value`` as a float when it is a finite real number above 0.

    With ``allow_zero`` the bound is inclusive (at least 0).
    """
    expected = "a finite real number of at least 0" if allow_zero else "a finite real number above 0"
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise type_error(key, "a real number", value)
    try:
        number = float(value)
    except OverflowError:
        raise value_error(key, expected, value) from None
    if not math.isfinite(number) or number < 0 or (number == 0 and not allow_zero):
        raise value_error(key, expected, value)
    return number


def _positive_int(key: str, value: object) -> int:
    """Return ``value`` when it is an int (not bool) of at least 1."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise type_error(key, "an int or None", value)
    if value < 1:
        raise value_error(key, "an int of at least 1 or None", value)
    return value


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

    The system-clock wait runs in slices of at most 1 s so a stop request
    is honoured promptly even when the blocking wait is not interrupted;
    with an injected clock one ``sleep`` lets tests advance time and set
    the stop event.
    """
    if clock is _SYSTEM_CLOCK:
        deadline = _monotonic() + seconds
        while True:
            remaining = deadline - _monotonic()
            if remaining <= 0:
                return
            if wait_event.wait(min(1.0, remaining)):
                return
    else:
        clock.sleep(seconds)


class _Poller:
    """Decide claim-now vs idle-wait for one poll, owning probe state.

    The wake-time probe is chosen once: ``next_due_at`` when callable, else
    ``has_due_item`` when callable, else no probe (claim every poll). A probe
    counts as built-in only when the queue also uses the built-in claim and
    the probe is SqliteQueue's own method, compared against the class
    attribute at selection time; a lock-contended built-in probe counts as
    due. ``wait_seconds`` returns ``None`` to claim now, else the idle wait.
    """

    def __init__(
        self,
        queue: QueueProvider,
        *,
        clock: _Clock,
        rng: random.Random,
        backoff: _IdleBackoff,
        poll_interval: float,
    ) -> None:
        self._clock = clock
        self._rng = rng
        self._backoff = backoff
        self._poll_interval = poll_interval
        self._next_due_at_probe = getattr(queue, "next_due_at", None)
        self._has_due_probe = None
        self._builtin_next_due = False
        self._builtin_has_due = False
        if callable(self._next_due_at_probe):
            self._builtin_next_due = _is_builtin_probe(
                queue, self._next_due_at_probe, "next_due_at"
            )
        else:
            self._next_due_at_probe = None
            candidate = getattr(queue, "has_due_item", None)
            if callable(candidate):
                self._has_due_probe = candidate
                self._builtin_has_due = _is_builtin_probe(
                    queue, candidate, "has_due_item"
                )
        lease_timeout = _lease_timeout_seconds(queue)
        self._reclaim_interval = lease_timeout if lease_timeout is not None else 30.0
        self._last_claim_at: float | None = None

    def note_claim(self) -> None:
        self._last_claim_at = _monotonic()

    def wait_seconds(self) -> float | None:
        if self._next_due_at_probe is not None:
            return self._wait_for_next_due_at()
        if self._has_due_probe is not None:
            return self._wait_for_has_due()
        return None

    def _wait_for_next_due_at(self) -> float | None:
        assert self._next_due_at_probe is not None
        try:
            due_at = self._next_due_at_probe()
        except sqlite3.OperationalError as exc:
            if self._builtin_next_due and is_transient_sqlite_lock(exc):
                return None
            raise
        if due_at is None:
            return self._backoff.next_wait()
        if not _is_aware_datetime(due_at):
            raise TypeError(
                "run_queue_worker: queue.next_due_at() must return "
                "an aware datetime or None"
            )
        now = self._clock.now_utc()
        if due_at > now:
            # Backoff draw before the wake-jitter draw.
            backoff_wait = self._backoff.next_wait()
            wake_wait = (due_at - now).total_seconds() + self._rng.uniform(
                0.0, self._poll_interval / 4
            )
            return min(backoff_wait, wake_wait)
        return None

    def _wait_for_has_due(self) -> float | None:
        assert self._has_due_probe is not None
        if self._last_claim_at is not None and (
            _monotonic() - self._last_claim_at < self._reclaim_interval
        ):
            try:
                due_now = self._has_due_probe()
            except sqlite3.OperationalError as exc:
                if self._builtin_has_due and is_transient_sqlite_lock(exc):
                    return None
                raise
            if not due_now:
                return self._backoff.next_wait()
        return None


class QueueWorkerStopReason(StrEnum):
    STOP_EVENT = "stop_event"
    MAX_ITEMS = "max_items"
    MAX_DURATION = "max_duration"


@dataclass
class QueueWorkerSummary(QueueRunSummary):
    stop_reason: QueueWorkerStopReason | None = None
    scopes_entered: int = 0


class _ScopeHolder:
    """Own at most one open scope; clear it before calling ``__exit__``."""

    def __init__(
        self,
        factory: Callable[[], AbstractContextManager[dict[str, object] | None]] | None,
        *,
        summary: QueueWorkerSummary,
        log: logging.Logger,
        worker_id: str,
        release_scope_after_idle: float | None,
        recycle_after_items: int | None = None,
        recycle_after_seconds: float | None = None,
        recycle_after_failures: int | None = None,
        scope_check: Callable[[dict[str, object]], bool] | None = None,
    ) -> None:
        self._factory = factory
        self._summary = summary
        self._log = log
        self._worker_id = worker_id
        self._release_scope_after_idle = release_scope_after_idle
        self._recycle_after_items = recycle_after_items
        self._recycle_after_seconds = recycle_after_seconds
        self._recycle_after_failures = recycle_after_failures
        self._scope_check = scope_check
        self._manager: AbstractContextManager[dict[str, object] | None] | None = None
        self._resources: dict[str, object] | None = None
        self._entered_at: float | None = None
        self._idle_since: float | None = None
        self._items = 0
        self._failures_in_row = 0

    def _detach(self):
        """Clear all open-scope state before ``__exit__``; return what was open."""
        manager = self._manager
        resources = self._resources
        self._manager = None
        self._resources = None
        self._entered_at = None
        self._idle_since = None
        self._items = 0
        self._failures_in_row = 0
        return manager, resources

    def ensure_open(self) -> dict[str, object]:
        if self._manager is not None:
            assert self._resources is not None
            return self._resources
        assert self._factory is not None
        manager = self._factory()
        yielded = manager.__enter__()
        self._manager = manager
        self._entered_at = _monotonic()
        self._summary.scopes_entered += 1
        self._idle_since = None
        if yielded is None:
            resources: dict[str, object] = {}
        elif isinstance(yielded, dict):
            resources = dict(yielded)
        else:
            raise type_error("resource_scope yield", "dict | None", yielded)
        self._resources = resources
        _log_resource_scope(
            self._log, "resource_scope_acquired", self._worker_id, resources
        )
        return resources

    def idle_poll(self) -> None:
        if self._manager is None:
            return
        if self._idle_since is None:
            self._idle_since = _monotonic()
        if self._release_scope_after_idle is not None and (
            _monotonic() - self._idle_since >= self._release_scope_after_idle
        ):
            self.release("idle")

    def idle_release_left(self) -> float | None:
        if (
            self._manager is None
            or self._release_scope_after_idle is None
            or self._idle_since is None
        ):
            return None
        return max(
            0.0,
            self._release_scope_after_idle - (_monotonic() - self._idle_since),
        )

    def note_activity(self) -> None:
        self._idle_since = None

    def release_if_idle_expired(self) -> None:
        """Release an idle-anchored scope whose grace elapsed before a claim.

        Unlike ``idle_poll`` this never anchors a new idle timestamp, so
        back-to-back claims are unaffected.
        """
        if (
            self._manager is None
            or self._idle_since is None
            or self._release_scope_after_idle is None
        ):
            return
        if _monotonic() - self._idle_since >= self._release_scope_after_idle:
            self.release("idle")

    def item_settled(self, completed: bool) -> str | None:
        if self._manager is None:
            return None
        self._idle_since = None
        self._items += 1
        if completed:
            self._failures_in_row = 0
        else:
            self._failures_in_row += 1
        if self._scope_check is not None:
            assert self._resources is not None
            try:
                healthy = self._scope_check(dict(self._resources))
            except _FATAL_SIGNALS:
                raise
            except Exception as exc:
                self._log.warning(
                    "Resource scope unhealthy: scope_check raised %s: %s",
                    type(exc).__name__,
                    exc,
                    extra={
                        "event": "resource_scope_unhealthy",
                        "worker_id": self._worker_id,
                        "error": str(exc),
                    },
                    exc_info=(type(exc), exc, exc.__traceback__),
                )
                return "unhealthy"
            if not healthy:
                self._log.warning(
                    "Resource scope unhealthy: scope_check returned False",
                    extra={
                        "event": "resource_scope_unhealthy",
                        "worker_id": self._worker_id,
                    },
                )
                return "unhealthy"
        if self._recycle_after_items is not None and self._items >= self._recycle_after_items:
            return "items"
        if (
            self._recycle_after_failures is not None
            and self._failures_in_row >= self._recycle_after_failures
        ):
            return "failures"
        if self._recycle_after_seconds is not None:
            assert self._entered_at is not None
            if _monotonic() - self._entered_at >= self._recycle_after_seconds:
                return "age"
        return None

    def release(self, reason: str) -> None:
        manager, resources = self._detach()
        if manager is None:
            return
        manager.__exit__(None, None, None)
        _log_resource_scope(
            self._log,
            "resource_scope_released",
            self._worker_id,
            resources or {},
            reason=reason,
        )

    def exit_with(self, error: BaseException) -> None:
        manager, resources = self._detach()
        if manager is None:
            return
        resources = resources or {}
        primary = _primary_error(error)
        if isinstance(error, _TransitionSinkError):
            exc_info: tuple[type[BaseException], BaseException, TracebackType | None] = (
                _sink_exc_info(error.original)
            )
        else:
            exc_info = (type(error), error, error.__traceback__)
        try:
            manager.__exit__(*exc_info)
        except BaseException as cleanup:
            if cleanup is not primary:
                _add_cleanup_failure_note(primary, "resource_scope", cleanup)
        else:
            _log_resource_scope(
                self._log,
                "resource_scope_released",
                self._worker_id,
                resources,
                reason="error",
            )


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
    max_items: int | None = None,
    max_duration: float | None = None,
    resource_scope_factory: Callable[[], AbstractContextManager[dict[str, object] | None]] | None = None,
    release_scope_after_idle: float | None = 0.0,
    recycle_after_items: int | None = None,
    recycle_after_seconds: float | None = None,
    recycle_after_failures: int | None = None,
    scope_check: Callable[[dict[str, object]], bool] | None = None,
) -> QueueWorkerSummary:
    log = logger if logger is not None else get_logger()
    if not worker_id:
        worker_id = socket.gethostname()
    _notifiers: list[Notifier] = notifiers if notifiers is not None else []
    summary = QueueWorkerSummary()
    run_error: BaseException | None = None
    wait_event = stop_event if stop_event is not None else threading.Event()

    try:
        poll_interval = _positive_finite_real(
            "run_queue_worker.poll_interval", poll_interval
        )
        max_poll_interval = _positive_finite_real(
            "run_queue_worker.max_poll_interval", max_poll_interval
        )
        if max_poll_interval < poll_interval:
            raise value_error(
                "run_queue_worker.max_poll_interval",
                f"at least poll_interval ({poll_interval})",
                max_poll_interval,
            )
        if max_duration is not None:
            max_duration = _positive_finite_real(
                "run_queue_worker.max_duration", max_duration
            )
        if release_scope_after_idle is not None:
            release_scope_after_idle = _positive_finite_real(
                "run_queue_worker.release_scope_after_idle",
                release_scope_after_idle,
                allow_zero=True,
            )
        if (
            resource_scope_factory is None
            and release_scope_after_idle != 0.0
        ):
            raise value_error(
                "run_queue_worker.release_scope_after_idle",
                "0.0 unless resource_scope_factory is given",
                release_scope_after_idle,
            )
        if recycle_after_items is not None:
            recycle_after_items = _positive_int(
                "run_queue_worker.recycle_after_items", recycle_after_items
            )
        if recycle_after_seconds is not None:
            recycle_after_seconds = _positive_finite_real(
                "run_queue_worker.recycle_after_seconds", recycle_after_seconds
            )
        if recycle_after_failures is not None:
            recycle_after_failures = _positive_int(
                "run_queue_worker.recycle_after_failures", recycle_after_failures
            )
        if scope_check is not None and not callable(scope_check):
            raise type_error(
                "run_queue_worker.scope_check", "a callable or None", scope_check
            )
        if resource_scope_factory is None:
            for option_name, option_value in (
                ("recycle_after_items", recycle_after_items),
                ("recycle_after_seconds", recycle_after_seconds),
                ("recycle_after_failures", recycle_after_failures),
                ("scope_check", scope_check),
            ):
                if option_value is not None:
                    raise value_error(
                        f"run_queue_worker.{option_name}",
                        "None unless resource_scope_factory is given",
                        option_value,
                    )
        if max_items is not None:
            max_items = _positive_int("run_queue_worker.max_items", max_items)
        # Preparation counts toward max_duration; read the seam only
        # when a duration limit exists.
        deadline = (
            _monotonic() + max_duration if max_duration is not None else None
        )
        holder = _ScopeHolder(
            resource_scope_factory,
            summary=summary,
            log=log,
            worker_id=worker_id,
            release_scope_after_idle=release_scope_after_idle,
            recycle_after_items=recycle_after_items,
            recycle_after_seconds=recycle_after_seconds,
            recycle_after_failures=recycle_after_failures,
            scope_check=scope_check,
        )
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
            poller = _Poller(
                queue,
                clock=clock,
                rng=rng,
                backoff=backoff,
                poll_interval=poll_interval,
            )

            def _idle(seconds: float) -> None:
                holder.idle_poll()
                if deadline is not None:
                    duration_left = deadline - _monotonic()
                    if duration_left <= 0:
                        return
                    seconds = min(seconds, duration_left)
                left = holder.idle_release_left()
                if left is not None:
                    seconds = min(seconds, left)
                _idle_wait(clock, wait_event, seconds)

            while True:
                if stop_event is not None and stop_event.is_set():
                    summary.stop_reason = QueueWorkerStopReason.STOP_EVENT
                    break
                if max_items is not None and summary.processed >= max_items:
                    summary.stop_reason = QueueWorkerStopReason.MAX_ITEMS
                    break
                if deadline is not None and _monotonic() >= deadline:
                    summary.stop_reason = QueueWorkerStopReason.MAX_DURATION
                    break
                wait_seconds = poller.wait_seconds()
                if wait_seconds is not None:
                    _idle(wait_seconds)
                    continue
                holder.release_if_idle_expired()
                poller.note_claim()
                try:
                    item = _next_item_with_retries(
                        queue, worker_id=worker_id, log=log, stop_event=stop_event
                    )
                except sqlite3.OperationalError as exc:
                    if not (
                        _uses_builtin_claim(queue) and is_transient_sqlite_lock(exc)
                    ):
                        raise
                    log.warning(
                        "Queue claim contended; treating poll as empty: %s",
                        exc,
                        extra={
                            "event": "queue_claim_contended",
                            "worker_id": worker_id,
                            "error": str(exc),
                        },
                        exc_info=(type(exc), exc, exc.__traceback__),
                    )
                    _idle(backoff.next_wait())
                    continue
                if item is None:
                    _idle(backoff.next_wait())
                    continue
                backoff.reset()
                holder.note_activity()
                completed_before = summary.completed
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
                    summary=summary,
                    transition_sink=transition_sink,
                    transition_state_fields=fields_tuple,
                    lease_loss_stops=False,
                    scope_opener=(
                        holder.ensure_open
                        if resource_scope_factory is not None
                        else None
                    ),
                )
                reason = holder.item_settled(summary.completed > completed_before)
                if reason is not None:
                    holder.release(reason)
            holder.release("stop")
            return summary
        except BaseException as error:
            holder.exit_with(error)
            if isinstance(error, _TransitionSinkError):
                sink_error = _primary_error(error)
            else:
                raise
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
