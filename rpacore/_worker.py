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
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Callable

from rpacore._cleanup import (
    _FATAL_SIGNALS,
    _add_cleanup_failure_note,
    _fatal_outranks,
)
from rpacore._clock import _Clock, _SYSTEM_CLOCK, _is_aware_datetime
from rpacore._kernel import _TransitionSinkError
from rpacore._run_notifications import _RunNotifications
from rpacore._sqlite_retry import is_transient_sqlite_lock
from rpacore._validation import type_error, value_error
from rpacore.credentials import CredentialProvider
from rpacore.engine import Engine
from rpacore.logger import get_logger
from rpacore.notify import Notifier
from rpacore.queue import QueueItem, QueueProvider, SqliteQueue
from rpacore.runner import (
    QueueRunSummary,
    _clock_for_queue,
    _finish_queue_run,
    _lease_timeout_seconds,
    _log_resource_scope,
    _next_item_with_retries,
    _prepare_queue_run,
    _run_one_claimed_item,
    _uses_builtin_claim,
)
from rpacore.transaction import Transaction
from rpacore.transition import ExecutionTransition


# Reclaim interval for a has_due_item-only provider without a lease_timeout.
_DEFAULT_RECLAIM_INTERVAL_SECONDS = 30.0
# Upper bound on one blocking wait, so a stop is honoured promptly even where
# a signal does not interrupt the wait.
_IDLE_SLICE_SECONDS = 1.0
_monotonic = time.monotonic


class QueueWorkerStopReason(StrEnum):
    """Why a ``run_queue_worker()`` call returned."""

    STOP_EVENT = "stop_event"
    MAX_ITEMS = "max_items"
    MAX_DURATION = "max_duration"


@dataclass
class QueueWorkerSummary(QueueRunSummary):
    """``QueueRunSummary`` totals for one whole ``run_queue_worker()`` call.

    ``stop_reason`` is always set on a returned summary; ``on_finish`` can see
    ``None`` when the run raised. ``scopes_entered`` counts the resource scopes
    whose ``__enter__`` returned.
    """

    stop_reason: QueueWorkerStopReason | None = None
    scopes_entered: int = 0


@dataclass(frozen=True)
class _WorkerLimits:
    """Validated polling and stop options."""

    poll_interval: float
    max_poll_interval: float
    max_items: int | None
    max_duration: float | None


@dataclass(frozen=True)
class _ScopePolicy:
    """Validated rules for releasing and recycling the resource scope."""

    release_after_idle: float | None
    recycle_after_items: int | None
    recycle_after_seconds: float | None
    recycle_after_failures: int | None
    check: Callable[[dict[str, object]], bool] | None


def _finite_real(option: str, value: object, *, allow_zero: bool = False) -> float:
    """Return ``value`` as a finite float above 0, or at least 0 with ``allow_zero``."""
    key = f"run_queue_worker.{option}"
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise type_error(key, "a real number", value)
    expected = f"a finite real number {'of at least' if allow_zero else 'above'} 0"
    try:
        number = float(value)
    except OverflowError:
        raise value_error(key, expected, value) from None
    if not math.isfinite(number) or number < 0 or (number == 0 and not allow_zero):
        raise value_error(key, expected, value)
    return number


def _optional_finite_real(option: str, value: object) -> float | None:
    return None if value is None else _finite_real(option, value)


def _optional_count(option: str, value: object) -> int | None:
    """Return ``value`` when it is ``None`` or an int (not bool) of at least 1."""
    if value is None:
        return None
    key = f"run_queue_worker.{option}"
    if isinstance(value, bool) or not isinstance(value, int):
        raise type_error(key, "an int or None", value)
    if value < 1:
        raise value_error(key, "an int of at least 1 or None", value)
    return value


def _validated_limits(
    *,
    poll_interval: float,
    max_poll_interval: float,
    max_items: int | None,
    max_duration: float | None,
) -> _WorkerLimits:
    limits = _WorkerLimits(
        poll_interval=_finite_real("poll_interval", poll_interval),
        max_poll_interval=_finite_real("max_poll_interval", max_poll_interval),
        max_items=_optional_count("max_items", max_items),
        max_duration=_optional_finite_real("max_duration", max_duration),
    )
    if limits.max_poll_interval < limits.poll_interval:
        raise value_error(
            "run_queue_worker.max_poll_interval",
            f"at least poll_interval ({limits.poll_interval})",
            max_poll_interval,
        )
    return limits


def _validated_scope_policy(
    *,
    resource_scope_factory: object,
    release_scope_after_idle: float | None,
    recycle_after_items: int | None,
    recycle_after_seconds: float | None,
    recycle_after_failures: int | None,
    scope_check: Callable[[dict[str, object]], bool] | None,
) -> _ScopePolicy:
    for option, value in (
        ("resource_scope_factory", resource_scope_factory),
        ("scope_check", scope_check),
    ):
        if value is not None and not callable(value):
            raise type_error(f"run_queue_worker.{option}", "a callable or None", value)
    policy = _ScopePolicy(
        release_after_idle=None
        if release_scope_after_idle is None
        else _finite_real(
            "release_scope_after_idle", release_scope_after_idle, allow_zero=True
        ),
        recycle_after_items=_optional_count("recycle_after_items", recycle_after_items),
        recycle_after_seconds=_optional_finite_real(
            "recycle_after_seconds", recycle_after_seconds
        ),
        recycle_after_failures=_optional_count(
            "recycle_after_failures", recycle_after_failures
        ),
        check=scope_check,
    )
    if resource_scope_factory is None:
        for option, value, default in (
            ("release_scope_after_idle", policy.release_after_idle, 0.0),
            ("recycle_after_items", policy.recycle_after_items, None),
            ("recycle_after_seconds", policy.recycle_after_seconds, None),
            ("recycle_after_failures", policy.recycle_after_failures, None),
            ("scope_check", policy.check, None),
        ):
            if value != default:
                raise value_error(
                    f"run_queue_worker.{option}",
                    f"{default} unless resource_scope_factory is given",
                    value,
                )
    return policy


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


def _needs_claim_to_settle(error: sqlite3.OperationalError) -> bool:
    """Whether a failed built-in probe should be answered by a claim attempt.

    A lock clears on its own. A hot journal left by a process that died inside
    a commit does not: a read-only connection may not roll it back, but the
    writable connection of the next claim does.
    """
    return is_transient_sqlite_lock(error) or (
        getattr(error, "sqlite_errorcode", None) == sqlite3.SQLITE_READONLY_ROLLBACK
    )


class _Poller:
    """Decide between claiming now and waiting, owning the probe and backoff state.

    The probe is chosen once: ``next_due_at`` when callable, else
    ``has_due_item`` when callable, else none, which claims on every poll.
    """

    def __init__(
        self,
        queue: QueueProvider,
        *,
        clock: _Clock,
        worker_id: str,
        limits: _WorkerLimits,
    ) -> None:
        self._clock = clock
        self._rng = random.Random(worker_id)
        self._max_wake_jitter = limits.poll_interval / 4
        self._backoff = _IdleBackoff(
            self._rng, limits.poll_interval, limits.max_poll_interval
        )
        self._probe_name = ""
        self._probe: Callable[[], object] | None = None
        for name in ("next_due_at", "has_due_item"):
            probe = getattr(queue, name, None)
            if callable(probe):
                self._probe_name, self._probe = name, probe
                break
        self._probe_is_builtin = _uses_builtin_claim(queue) and (
            getattr(self._probe, "__func__", None)
            is getattr(SqliteQueue, self._probe_name, None)
        )
        self._reclaim_interval = (
            _lease_timeout_seconds(queue) or _DEFAULT_RECLAIM_INTERVAL_SECONDS
        )
        self._last_claim_at: float | None = None

    def wait_before_claim(self) -> float | None:
        """Return ``None`` to claim now, else the idle seconds before the next poll."""
        until_due = self._seconds_until_due()
        if until_due == 0:
            self._last_claim_at = _monotonic()
            return None
        return self._idle_seconds(until_due)

    def wait_after_empty_claim(self) -> float:
        """Return the idle seconds after a claim that delivered nothing.

        ``next_due_at`` is read again: the claim may have scheduled a reclaimed
        item's retry, or lost a race to a worker whose item is not the next one
        due. Work that still looks due waits the backoff, so a claim that keeps
        coming back empty never spins.
        """
        if self._probe_name == "next_due_at":
            return self._idle_seconds(self._seconds_until_due())
        return self._idle_seconds(None)

    def claimed(self) -> None:
        self._backoff.reset()

    def _idle_seconds(self, until_due: float | None) -> float:
        wait = self._backoff.next_wait()
        if until_due:
            wait = min(wait, until_due + self._rng.uniform(0.0, self._max_wake_jitter))
        return wait

    def _seconds_until_due(self) -> float | None:
        """Return 0 when a claim is due, the seconds until it is, or ``None`` if unknown."""
        if self._probe is None:
            return 0.0
        if self._probe_name == "has_due_item" and self._reclaim_pass_due():
            return 0.0
        try:
            answer = self._probe()
        except sqlite3.OperationalError as error:
            if self._probe_is_builtin and _needs_claim_to_settle(error):
                return 0.0
            raise
        if self._probe_name != "next_due_at":
            return 0.0 if answer else None
        if answer is None:
            return None
        if not _is_aware_datetime(answer):
            raise TypeError(
                "run_queue_worker: queue.next_due_at() must return "
                "an aware datetime or None"
            )
        return max(0.0, (answer - self._clock.now_utc()).total_seconds())

    def _reclaim_pass_due(self) -> bool:
        """``has_due_item`` does not see every expired lease, so claim periodically."""
        return (
            self._last_claim_at is None
            or _monotonic() - self._last_claim_at >= self._reclaim_interval
        )


def _idle_wait(clock: _Clock, wait_event: threading.Event, seconds: float) -> None:
    """Wait idle: interruptibly on the system clock, else one injected ``sleep``."""
    if seconds <= 0:
        return
    if clock is not _SYSTEM_CLOCK:
        clock.sleep(seconds)
        return
    deadline = _monotonic() + seconds
    while (remaining := deadline - _monotonic()) > 0:
        if wait_event.wait(min(_IDLE_SLICE_SECONDS, remaining)):
            return


def _claim_item(
    queue: QueueProvider,
    *,
    worker_id: str,
    log: logging.Logger,
    stop_event: threading.Event | None,
) -> QueueItem | None:
    """Claim one item; a built-in claim that stays lock-contended delivers nothing."""
    try:
        return _next_item_with_retries(
            queue, worker_id=worker_id, log=log, stop_event=stop_event
        )
    except sqlite3.OperationalError as error:
        if not (_uses_builtin_claim(queue) and is_transient_sqlite_lock(error)):
            raise
        log.warning(
            "Queue claim contended; treating poll as empty: %s",
            error,
            extra={
                "event": "queue_claim_contended",
                "worker_id": worker_id,
                "error": str(error),
            },
            exc_info=(type(error), error, error.__traceback__),
        )
        return None


@dataclass
class _OpenScope:
    """One entered resource scope and the counters that decide when it ends."""

    manager: AbstractContextManager[dict[str, object] | None]
    entered_at: float
    resources: dict[str, object] = field(default_factory=dict)
    items: int = 0
    failures_in_row: int = 0
    idle_since: float | None = None


class _ScopeHolder:
    """Own at most one open resource scope.

    Every entered context manager gets exactly one ``__exit__`` call: the
    holder forgets the scope before calling it, so no later path can exit it
    again or hand its resources to another item. Without a factory the holder
    is inert and every item gets empty resources.
    """

    def __init__(
        self,
        factory: Callable[[], AbstractContextManager[dict[str, object] | None]] | None,
        policy: _ScopePolicy,
        *,
        summary: QueueWorkerSummary,
        log: logging.Logger,
        worker_id: str,
    ) -> None:
        self._factory = factory
        self._policy = policy
        self._summary = summary
        self._log = log
        self._worker_id = worker_id
        self._open: _OpenScope | None = None

    def item_resources(self) -> dict[str, object]:
        """Return the open scope's resources, entering a new scope when none is open."""
        if self._factory is None:
            return {}
        if self._open is not None:
            return self._open.resources
        manager = self._factory()
        yielded = manager.__enter__()
        scope = self._open = _OpenScope(manager, entered_at=_monotonic())
        self._summary.scopes_entered += 1
        if yielded is not None:
            if not isinstance(yielded, dict):
                raise type_error("resource_scope yield", "dict | None", yielded)
            scope.resources = dict(yielded)
        self._log_scope("resource_scope_acquired", scope)
        return scope.resources

    def item_claimed(self) -> None:
        if self._open is not None:
            self._open.idle_since = None

    def item_settled(self, *, completed: bool) -> None:
        """Count one settled item and recycle the scope when a limit is reached."""
        scope = self._open
        if scope is None:
            return
        scope.items += 1
        scope.failures_in_row = 0 if completed else scope.failures_in_row + 1
        reason = self._recycle_reason(scope)
        if reason is not None:
            self.release(reason)

    def idle_poll(self) -> float | None:
        """Note an empty poll; return the seconds until idle release, if any."""
        if self._open is not None and self._open.idle_since is None:
            self._open.idle_since = _monotonic()
        self.release_if_idle_expired()
        return self._idle_release_left()

    def release_if_idle_expired(self) -> None:
        left = self._idle_release_left()
        if left is not None and left <= 0:
            self.release("idle")

    def release(self, reason: str) -> None:
        """Exit the open scope, if any; an ``__exit__`` failure propagates."""
        scope, self._open = self._open, None
        if scope is not None:
            scope.manager.__exit__(None, None, None)
            self._log_scope("resource_scope_released", scope, reason=reason)

    def exit_with(self, error: BaseException) -> None:
        """Exit the open scope, if any, with the error that ends the run.

        The caller raises ``error`` whatever ``__exit__`` returns. A cleanup
        failure is noted on it, except that a fatal signal outranks an
        ordinary error.
        """
        scope, self._open = self._open, None
        if scope is None:
            return
        try:
            scope.manager.__exit__(type(error), error, error.__traceback__)
        except BaseException as cleanup_error:
            if cleanup_error is error:
                return
            if _fatal_outranks(cleanup_error, error):
                raise cleanup_error from error
            _add_cleanup_failure_note(error, "resource_scope", cleanup_error)
        else:
            self._log_scope("resource_scope_released", scope, reason="error")

    def _idle_release_left(self) -> float | None:
        grace = self._policy.release_after_idle
        if self._open is None or self._open.idle_since is None or grace is None:
            return None
        return grace - (_monotonic() - self._open.idle_since)

    def _recycle_reason(self, scope: _OpenScope) -> str | None:
        policy = self._policy
        if not self._healthy(scope):
            return "unhealthy"
        if policy.recycle_after_items is not None and (
            scope.items >= policy.recycle_after_items
        ):
            return "items"
        if policy.recycle_after_failures is not None and (
            scope.failures_in_row >= policy.recycle_after_failures
        ):
            return "failures"
        if policy.recycle_after_seconds is not None and (
            _monotonic() - scope.entered_at >= policy.recycle_after_seconds
        ):
            return "age"
        return None

    def _healthy(self, scope: _OpenScope) -> bool:
        if self._policy.check is None:
            return True
        extra: dict[str, object] = {
            "event": "resource_scope_unhealthy",
            "worker_id": self._worker_id,
        }
        try:
            if self._policy.check(dict(scope.resources)):
                return True
        except _FATAL_SIGNALS:
            raise
        except Exception as error:  # noqa: BLE001 - a raising scope check is logged and treated as unhealthy, not fatal
            self._log.warning(
                "Resource scope unhealthy: scope_check raised %s: %s",
                type(error).__name__,
                error,
                extra={**extra, "error": str(error)},
                exc_info=(type(error), error, error.__traceback__),
            )
        else:
            self._log.warning(
                "Resource scope unhealthy: scope_check returned a false value",
                extra=extra,
            )
        return False

    def _log_scope(
        self, event: str, scope: _OpenScope, *, reason: str | None = None
    ) -> None:
        _log_resource_scope(
            self._log, event, self._worker_id, scope.resources, reason=reason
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
    resource_scope_factory: Callable[[], AbstractContextManager[dict[str, object] | None]] | None = None,
    on_finish: Callable[[QueueWorkerSummary], None] | None = None,
    transition_sink: Callable[[ExecutionTransition], None] | None = None,
    transition_state_fields: Iterable[str] = (),
    poll_interval: float = 1.0,
    max_poll_interval: float = 30.0,
    max_items: int | None = None,
    max_duration: float | None = None,
    release_scope_after_idle: float | None = 0.0,
    recycle_after_items: int | None = None,
    recycle_after_seconds: float | None = None,
    recycle_after_failures: int | None = None,
    scope_check: Callable[[dict[str, object]], bool] | None = None,
) -> QueueWorkerSummary:
    """Keep one worker running: process items as they fall due until told to stop.

    Each claimed item runs exactly as in ``run_queue_loop()``. The differences:

    - The worker waits for items added later and for delayed retries instead of
      returning when nothing is eligible. It asks ``queue.next_due_at()`` when
      the provider offers it, else ``queue.has_due_item()``, else claims on
      every poll, so an idle worker on ``SqliteQueue`` takes no write lock.
    - One item's lease loss, or a built-in claim that stays lock-contended, is
      logged and the worker carries on.
    - Resources come from ``resource_scope_factory``, entered after a claim
      while the item's lease is renewed, and exited on the release and recycle
      rules below. A true ``__exit__`` result never suppresses an error.

    Stop requests and limits are checked between items only, so an item in
    flight always finishes with its queue transition.

    Args:
        queue, engine, build_transaction, config, credentials, notifiers, logger,
        after_item, retry_business_failures, transaction_db_path, transition_sink,
        transition_state_fields:
                           As in run_queue_loop().
        worker_id:         Worker identifier passed to queue.next_item(), also the seed
                           of the idle jitter. Defaults to hostname; workers that run
                           at the same time need distinct values.
        stop_event:        Optional threading.Event that ends the run. The caller sets
                           it (e.g. from a signal handler); the library never calls
                           signal.signal().
        resource_scope_factory:
                           Optional zero-argument callable returning a new context
                           manager, called when an item is claimed and no scope is
                           open. What it yields is shallow-copied into every item.
        on_finish:         Optional callback fired exactly once with the final summary,
                           also when the run raises. Ordinary exceptions are logged
                           and swallowed.
        poll_interval:     Seconds of the first idle wait; doubles after each empty poll.
        max_poll_interval: Longest idle wait in seconds.
        max_items:         Stop after claiming this many items.
        max_duration:      Stop claiming this many seconds after the start.
        release_scope_after_idle:
                           Exit the scope after this many idle seconds; 0 exits on the
                           first empty poll, None keeps it open while idle.
        recycle_after_items:
                           Exit the scope after this many items.
        recycle_after_seconds:
                           Exit the scope when an item settles at this age or later.
        recycle_after_failures:
                           Exit the scope after this many items in a row that did not
                           complete.
        scope_check:       Optional callable given a copy of the resources after each
                           item; a false result or an exception exits the scope.

    Returns:
        QueueWorkerSummary with the run's totals and the reason it stopped.
    """
    log = logger if logger is not None else get_logger()
    if not worker_id:
        worker_id = socket.gethostname()
    summary = QueueWorkerSummary()
    run_error: BaseException | None = None
    notifications: _RunNotifications | None = None

    try:
        notifications = _RunNotifications(
            notifiers if notifiers is not None else [],
            worker_id=worker_id,
            log=log,
            run_summary=summary,
            now_utc=_clock_for_queue(queue).now_utc,
        )
        limits = _validated_limits(
            poll_interval=poll_interval,
            max_poll_interval=max_poll_interval,
            max_items=max_items,
            max_duration=max_duration,
        )
        scopes = _ScopeHolder(
            resource_scope_factory,
            _validated_scope_policy(
                resource_scope_factory=resource_scope_factory,
                release_scope_after_idle=release_scope_after_idle,
                recycle_after_items=recycle_after_items,
                recycle_after_seconds=recycle_after_seconds,
                recycle_after_failures=recycle_after_failures,
                scope_check=scope_check,
            ),
            summary=summary,
            log=log,
            worker_id=worker_id,
        )
        # Storage preparation counts toward max_duration.
        deadline = (
            None if limits.max_duration is None else _monotonic() + limits.max_duration
        )
        wait_event = stop_event if stop_event is not None else threading.Event()

        def stop_reason() -> QueueWorkerStopReason | None:
            if stop_event is not None and stop_event.is_set():
                return QueueWorkerStopReason.STOP_EVENT
            if limits.max_items is not None and summary.processed >= limits.max_items:
                return QueueWorkerStopReason.MAX_ITEMS
            if deadline is not None and _monotonic() >= deadline:
                return QueueWorkerStopReason.MAX_DURATION
            return None

        def idle(seconds: float) -> None:
            release_left = scopes.idle_poll()
            if release_left is not None:
                seconds = min(seconds, release_left)
            if deadline is not None:
                seconds = min(seconds, deadline - _monotonic())
            summary_due = notifications.seconds_until_due()
            if summary_due is not None:
                seconds = min(seconds, summary_due)
            _idle_wait(clock, wait_event, seconds)
            notifications.send_due()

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
            poller = _Poller(queue, clock=clock, worker_id=worker_id, limits=limits)
            while (reason := stop_reason()) is None:
                wait = poller.wait_before_claim()
                if wait is not None:
                    idle(wait)
                    continue
                scopes.release_if_idle_expired()
                item = _claim_item(
                    queue, worker_id=worker_id, log=log, stop_event=stop_event
                )
                if item is None:
                    idle(poller.wait_after_empty_claim())
                    continue
                poller.claimed()
                scopes.item_claimed()
                completed_before = summary.completed
                _run_one_claimed_item(
                    queue,
                    engine,
                    build_transaction,
                    config,
                    credentials,
                    item,
                    worker_id=worker_id,
                    notifications=notifications,
                    log=log,
                    after_item=after_item,
                    retry_business_failures=retry_business_failures,
                    transaction_db_path=transaction_db_path,
                    item_resources=scopes.item_resources,
                    summary=summary,
                    transition_sink=transition_sink,
                    transition_state_fields=fields_tuple,
                    lease_loss_stops=False,
                )
                scopes.item_settled(completed=summary.completed > completed_before)
            summary.stop_reason = reason
            scopes.release("stop")
            return summary
        except BaseException as error:  # noqa: BLE001 - releases the scopes and raises the unwrapped failure, so BLE001 still reports
            failure = (
                error.original if isinstance(error, _TransitionSinkError) else error
            )
        # Past the except clause, so neither the scope's __exit__ nor the caller
        # sees the sink wrapper in an exception's context chain.
        scopes.exit_with(failure)
        raise failure
    except BaseException as error:
        run_error = error
        raise
    finally:
        _finish_queue_run(
            on_finish=on_finish,
            summary=summary,
            run_error=run_error,
            notifications=notifications,
            stop_reason=(
                summary.stop_reason.value
                if summary.stop_reason is not None
                else None
            ),
            log=log,
            worker_id=worker_id,
            extra={
                "stop_reason": summary.stop_reason,
                "scopes_entered": summary.scopes_entered,
            },
        )
