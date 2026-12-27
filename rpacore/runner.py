"""Runner — queue-driven execution loop."""

from __future__ import annotations

import logging
import socket
import sqlite3
import sys
import threading
import time
from collections.abc import Iterable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from functools import partial
from typing import Callable, TypeVar

from rpacore._cleanup import (
    _FATAL_SIGNALS,
    _add_cleanup_failure_note,
    _exit_scope_for_fatal,
    _fatal_outranks,
)
from rpacore._clock import _Clock, _SYSTEM_CLOCK
from rpacore._definition import validate_definition_identity
from rpacore._json_state import JsonStateError, validate_json_object
from rpacore._kernel import (
    _TransitionSinkError,
    _engine_run_kwargs,
    _sink_exc_info,
    _validate_transition_args,
)
from rpacore._lease import (
    _LeaseHeartbeat,
    _lease_checked_checkpoint,
    _lease_first_checkpoint,
    _lease_only_checkpoint,
    _renewal_failure,
)
from rpacore._queue_checkpoint import (
    _save_local_transaction_fenced,
    _save_queue_transaction_fenced,
)
from rpacore._run_notifications import _ItemDisposition, _RunNotifications
from rpacore._sqlite_retry import (
    _PreparationStopped,
    _run_preparation_with_retries,
    _sleep_before_sqlite_retry,
    is_transient_sqlite_lock,
)
from rpacore._validation import type_error
from rpacore.context import ProcessContext
from rpacore.credentials import CredentialProvider
from rpacore.exceptions import BusinessException, ConfigurationError, ExecutionValidationError, SystemException
from rpacore.engine import Engine
from rpacore.logger import bind_log_context, get_logger
from rpacore.notify import Notifier
from rpacore.outcome import OutcomeCategory
from rpacore.persistence import (
    TransactionFenceError,
    _load_transaction_with_revision,
    _prepare_transaction_database,
    load_transaction,
)
from rpacore.queue import (
    QueueAttemptOutcome,
    QueueItem,
    QueueLeaseLostError,
    QueueProvider,
    SqliteQueue,
)
from rpacore.recovery import _prepare_resumed_transaction
from rpacore.report import TransactionReport, generate_report
from rpacore.status import Status
from rpacore.transaction import HistoryEvent, Transaction
from rpacore.transition import ExecutionTransition


_PERSISTENCE_SAVE_ATTEMPTS = 3
_PERSISTENCE_RETRY_DELAY_SECONDS = 0.05
_LEASE_RENEW_ATTEMPTS = 3
_LEASE_RETRY_DELAY_SECONDS = 0.05
_CLAIM_ATTEMPTS = 3
_CLAIM_RETRY_DELAY_SECONDS = 0.05
_TRANSACTION_PREPARE_ATTEMPTS = 3
_TRANSACTION_PREPARE_RETRY_DELAY_SECONDS = 0.05
_DEFAULT_LEASE_RENEWAL_INTERVAL_SECONDS = 10.0
_monotonic = time.monotonic


class _CheckpointError(RuntimeError):
    """Internal wrapper carrying queue retry policy for checkpoint failures."""

    def __init__(self, original: Exception, *, retry: bool) -> None:
        super().__init__(str(original))
        self.original = original
        self.retry = retry


class _DurableTransactionBindingError(RuntimeError):
    """Raised when a persisted queue transaction binding cannot be honored."""


@dataclass
class QueueRunSummary:
    """Claim and transition counts from a completed ``run_queue_loop()`` call.

    ``processed`` and ``failed`` are compatibility aggregates: processed means
    claims handed to this runner, while failed includes terminal failures,
    scheduled retries, and lease loss. The disposition-specific counters are
    authoritative when present; ``transition_unknown`` covers providers that
    do not attest the result of ``fail()``.
    """

    processed: int = field(default=0)
    completed: int = field(default=0)
    failed: int = field(default=0)
    callback_errors: int = field(default=0)
    persistence_errors: int = field(default=0)
    lifecycle_errors: int = field(default=0)
    notification_errors: int = field(default=0)
    retry_scheduled: int = field(default=0)
    terminal_failed: int = field(default=0)
    lease_lost: int = field(default=0)
    transition_unknown: int = field(default=0)


_SummaryT = TypeVar("_SummaryT", bound=QueueRunSummary)


def run_queue_loop(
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
    resource_scope: AbstractContextManager[dict[str, object] | None] | None = None,
    on_finish: Callable[[QueueRunSummary], None] | None = None,
    transition_sink: Callable[[ExecutionTransition], None] | None = None,
    transition_state_fields: Iterable[str] = (),
) -> QueueRunSummary:
    """Drain a queue by running each item through the engine.

    Claims items one at a time until none is currently eligible. Delayed pending
    work remains for a later invocation. For each item:
    - Calls build_transaction(item) to construct a Transaction (user responsibility).
    - Builds a ProcessContext with the item's payload in transaction.state.
    - Runs engine.run(ctx).
        - Supplies a strict transaction checkpoint when transaction_db_path is set.
        - Generates a report after engine.run(ctx). ``always`` notifiers receive it
          before after_item and the final transition; ``failure`` notifiers receive
          it only after a successful terminal or unattested fail() transition.
    - Calls queue.complete() if transaction.status is SUCCESSFUL.
    - Calls queue.fail() with retry=False for business-only transaction failures
      unless retry_business_failures=True.
    - Calls queue.fail() with retry=False for configuration and validation failures,
      whatever retry_business_failures is.
    - Calls queue.fail() with retry=True for other system failures and unexpected errors.
    - Also calls queue.fail() if build_transaction() or any unexpected error raises.
    - Calls after_item(item, transaction, error) once per item on ordinary item
      outcomes after execution, checkpointing, reporting, and notification.
            transaction is None if build_transaction() raised; error is None on normal paths
            and set for unexpected processing, reporting, or transaction persistence failures.
      Fires before the final queue state transition (complete/fail). If the callback
      raises on a success-path item, the item is still marked complete (the automation
      ran) but the error is counted in QueueRunSummary.callback_errors. If the callback
      raises on a failure-path item, queue.fail() is called as normal. Ordinary
      callback failures do not stop the loop. Confirmed lease loss skips the callback
      because the worker no longer owns the item outcome.
    - Enters resource_scope before claiming any items. Returned resources are
      shallow-copied into every item context. Top-level resource names are isolated;
      nested resource objects retain shared identity.
    - Calls on_finish(summary) exactly once after the loop exits. Exceptions are logged
      and swallowed so cleanup cannot change the run outcome.
    - Starts one runner-owned heartbeat thread per claimed item. The heartbeat
      only renews the queue lease. If the lease is lost, the next checkpoint or
      final transition raises QueueLeaseLostError, skips the final queue
      transition, logs the loss, and stops the worker from claiming more work.
      A stale transaction token or revision raises TransactionFenceError with
      the same stop-without-transition behavior.

    Args:
        queue:             The queue to drain.
        engine:            Configured Engine instance.
        build_transaction: User-supplied callable mapping a QueueItem to a Transaction.
        config:            Framework config dict (passed to ProcessContext).
        credentials:       Credential provider (passed to ProcessContext).
        worker_id:         Worker identifier passed to queue.next_item(). Defaults to hostname.
        notifiers:         Optional list of notifiers. Each one's ``policy`` selects its item
                           reports and run summaries. Defaults to []. Notification failures
                           are logged and counted but never change transaction or queue
                           outcomes.
        logger:            Optional logger. Defaults to the rpacore logger.
        after_item:        Optional callback fired after each item. Receives (item, transaction, error).
        stop_event:        Optional threading.Event. When set, the loop stops before claiming
                           the next item. The item currently in-flight completes normally.
                           The caller is responsible for setting the event (e.g. from a
                           signal handler). The library never calls signal.signal().
        retry_business_failures:
                           If True, retry failed business transactions according to the
                           queue retry policy. Defaults to False so deterministic business
                           failures are terminal queue outcomes.
        transaction_db_path:
                           Optional SQLite transaction database path. When set,
                           the runner supplies fenced checkpoints throughout
                           engine.run(ctx) and checkpoint failures stop execution
                           and prevent queue completion. With SqliteQueue (or a
                           subclass) the claim and checkpoint commit together;
                           that single commit for save and binding applies to
                           SqliteQueue only. With any other QueueProvider the
                           runner saves the pending transaction locally, calls
                           bind_transaction, and makes one lease check before
                           the transaction_started checkpoint and before each
                           step_started checkpoint; see "Custom Queue Providers
                           with Local Checkpoints" in the durability
                           documentation for the provider obligations and
                           failure outcomes. For an
                           unbound item the built transaction id must not
                           already be in the local database (a collision fails
                           the item without retry and without binding); for a
                           bound item the built id is ignored.
        resource_scope:    Optional context manager entered before queue claims and
                           exited after processing. It may return shared resources
                           shallow-copied into every item context. Cleanup failures
                           propagate after already-decided queue outcomes.
        on_finish:         Optional callback fired exactly once after the loop exits.
                           Receives the final summary. Exceptions are logged and swallowed.
        transition_sink:   Optional callable receiving each execution transition
                           fact synchronously in the worker thread.
        transition_state_fields:
                           Iterable of transaction state keys copied into each
                           fact's checkpoint_state (resume facts carry an
                           empty checkpoint_state); requires transition_sink
                           and is materialized once for the whole run.

    Returns:
        QueueRunSummary with counts of processed, completed, and failed items.
    """
    log = logger if logger is not None else get_logger()
    if not worker_id:
        worker_id = socket.gethostname()
    summary = QueueRunSummary()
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
                return summary
            shared_resources: dict[str, object] = {}
            if resource_scope is None:
                return _run_items(
                    queue,
                    engine,
                    build_transaction,
                    config,
                    credentials,
                    worker_id=worker_id,
                    notifications=notifications,
                    log=log,
                    after_item=after_item,
                    stop_event=stop_event,
                    retry_business_failures=retry_business_failures,
                    transaction_db_path=transaction_db_path,
                    shared_resources=shared_resources,
                    summary=summary,
                    transition_sink=transition_sink,
                    transition_state_fields=fields_tuple,
                )

            scope_resources = resource_scope.__enter__()
            deferred_sink: Exception | None = None
            try:
                if scope_resources is not None:
                    if not isinstance(scope_resources, dict):
                        raise type_error("resource_scope yield", "dict | None", scope_resources)
                    shared_resources = dict(scope_resources)
                _log_resource_scope(log, "resource_scope_acquired", worker_id, shared_resources)
                result = _run_items(
                    queue,
                    engine,
                    build_transaction,
                    config,
                    credentials,
                    worker_id=worker_id,
                    notifications=notifications,
                    log=log,
                    after_item=after_item,
                    stop_event=stop_event,
                    retry_business_failures=retry_business_failures,
                    transaction_db_path=transaction_db_path,
                    shared_resources=shared_resources,
                    summary=summary,
                    transition_sink=transition_sink,
                    transition_state_fields=fields_tuple,
                )
            except BaseException as error:
                if isinstance(error, _TransitionSinkError):
                    # Defer __exit__ until after this handler so a cleanup
                    # failure (or a scope re-raising the sink exception) is
                    # not born with the wrapper as its context.
                    deferred_sink = error.original
                elif isinstance(error, _FATAL_SIGNALS):
                    _exit_scope_for_fatal(resource_scope, error)
                    raise
                elif not resource_scope.__exit__(*sys.exc_info()):
                    raise
                result = summary
            else:
                resource_scope.__exit__(None, None, None)
            if deferred_sink is not None:
                try:
                    resource_scope.__exit__(*_sink_exc_info(deferred_sink))
                except _FATAL_SIGNALS as cleanup_error:
                    raise cleanup_error from deferred_sink
                except Exception as cleanup_error:  # noqa: BLE001 - noted on the deferred sink error, which stays primary
                    if cleanup_error is not deferred_sink:
                        _add_cleanup_failure_note(
                            deferred_sink, "resource_scope", cleanup_error
                        )
                raise _TransitionSinkError(deferred_sink)
            _log_resource_scope(log, "resource_scope_released", worker_id, shared_resources)
            return result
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
            notifications=notifications,
            stop_reason=None,
            log=log,
            worker_id=worker_id,
        )


def _prepare_queue_run(
    queue: QueueProvider,
    *,
    transaction_db_path: str | None,
    transition_sink: Callable[[ExecutionTransition], None] | None,
    transition_state_fields: Iterable[str],
    log: logging.Logger,
    worker_id: str,
    stop_event: threading.Event | None,
) -> tuple[str, ...] | None:
    """Validate the run arguments and prepare transaction storage.

    Returns the materialized transition state fields, or ``None`` when a stop
    was requested during preparation.
    """
    fields_tuple = _validate_transition_args(transition_sink, transition_state_fields)
    if transaction_db_path is not None:
        _require_checkpoint_provider(queue)
        try:
            _run_preparation_with_retries(
                lambda: _prepare_transaction_database(transaction_db_path),
                max_attempts=_TRANSACTION_PREPARE_ATTEMPTS,
                delay_seconds=_TRANSACTION_PREPARE_RETRY_DELAY_SECONDS,
                clock=_clock_for_queue(queue),
                log_source=lambda: log,
                event="transaction_prepare_retry",
                operation="prepare_transaction_database",
                worker_id=worker_id,
                queue_item_id="",
                should_stop=stop_event.is_set if stop_event is not None else None,
            )
        except _PreparationStopped:
            return None
    return fields_tuple


def _finish_queue_run(
    *,
    on_finish: Callable[[_SummaryT], None] | None,
    summary: _SummaryT,
    run_error: BaseException | None,
    notifications: _RunNotifications | None,
    stop_reason: str | None,
    log: logging.Logger,
    worker_id: str,
    extra: dict[str, object] | None = None,
) -> None:
    """Send final summaries, call ``on_finish`` once, then log the run."""
    try:
        try:
            if notifications is not None:
                notifications.finish(run_error=run_error, stop_reason=stop_reason)
        finally:
            if on_finish is not None:
                try:
                    on_finish(summary)
                except _FATAL_SIGNALS as cleanup_error:
                    if isinstance(run_error, _FATAL_SIGNALS):
                        _add_cleanup_failure_note(run_error, "on_finish", cleanup_error)
                    else:
                        raise
                except Exception:
                    summary.lifecycle_errors += 1
                    log.exception(
                        "on_finish callback raised during lifecycle cleanup",
                        extra={"event": "on_finish_error", "worker_id": worker_id},
                    )
    except BaseException as error:
        run_error = error
        raise
    finally:
        log.log(
            logging.ERROR if run_error is not None else logging.INFO,
            "Queue run aborted" if run_error is not None else "Queue run completed",
            extra={
                "event": "queue_run_aborted" if run_error is not None else "queue_run_completed",
                "worker_id": worker_id,
                "processed": summary.processed,
                "completed": summary.completed,
                "failed": summary.failed,
                "retry_scheduled": summary.retry_scheduled,
                "terminal_failed": summary.terminal_failed,
                "lease_lost": summary.lease_lost,
                "transition_unknown": summary.transition_unknown,
                **(extra or {}),
            },
            exc_info=(type(run_error), run_error, run_error.__traceback__)
            if run_error is not None else None,
        )


def _uses_builtin_claim(queue: QueueProvider) -> bool:
    """Whether claims run ``SqliteQueue.next_item``, whose lock failures leave no claim."""
    return (
        isinstance(queue, SqliteQueue)
        and getattr(queue.next_item, "__func__", None) is SqliteQueue.next_item
    )


def _run_items(
    queue: QueueProvider,
    engine: Engine,
    build_transaction: Callable[[QueueItem], Transaction],
    config: dict[str, object],
    credentials: CredentialProvider,
    *,
    worker_id: str,
    notifications: _RunNotifications,
    log: logging.Logger,
    after_item: Callable[[QueueItem, Transaction | None, Exception | None], None] | None,
    stop_event: threading.Event | None,
    retry_business_failures: bool,
    transaction_db_path: str | None,
    shared_resources: dict[str, object],
    summary: QueueRunSummary,
    transition_sink: Callable[[ExecutionTransition], None] | None,
    transition_state_fields: tuple[str, ...],
) -> QueueRunSummary:
    """Process queue items after lifecycle startup has completed."""
    while True:
        item = _next_item_with_retries(queue, worker_id=worker_id, log=log, stop_event=stop_event)
        if item is None:
            break

        should_continue = _run_one_claimed_item(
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
            item_resources=lambda: shared_resources,
            summary=summary,
            transition_sink=transition_sink,
            transition_state_fields=transition_state_fields,
        )
        if not should_continue:
            break

    return summary


def _settle_scope_entry_failure(
    queue: QueueProvider,
    item: QueueItem,
    *,
    worker_id: str,
    log: logging.Logger,
    summary: QueueRunSummary,
    notifications: _RunNotifications,
    heartbeat: _LeaseHeartbeat,
    error: Exception,
    retry_business_failures: bool,
    lease_loss_stops: bool,
) -> None:
    """Fail a claimed item whose resource scope could not be entered.

    The caller re-raises ``error`` afterwards. A heartbeat-confirmed lease
    loss records the loss with no transition; a transition failure is noted
    on the entry error instead of masking it; fatal signals propagate.
    """
    log.error(
        "Unexpected error processing queue item",
        extra={"event": "queue_item_error", "queue_item_id": item.id, "queue_reference": item.reference, "worker_id": worker_id},
        exc_info=(type(error), error, error.__traceback__),
    )
    try:
        heartbeat.raise_if_failed()
    except QueueLeaseLostError as lost:
        _record_lease_loss(log, item, worker_id, lost, summary, stopping=lease_loss_stops)
        notifications.item_settled(
            item,
            _ItemDisposition.LEASE_LOST,
            report=None,
            transaction=None,
            error=error,
        )
        return
    except _FATAL_SIGNALS:
        raise
    except Exception:  # noqa: BLE001 - the lease is not known to be lost; the fail transition decides
        pass
    try:
        _, disposition = _fail_claimed_item(
            queue,
            item,
            worker_id=worker_id,
            log=log,
            summary=summary,
            heartbeat=heartbeat,
            transaction=None,
            ctx=None,
            error=error,
            outcome_error=error,
            callback_failed=False,
            sink_error=None,
            retry_business_failures=retry_business_failures,
            lease_loss_stops=lease_loss_stops,
            force_retry=True,
        )
    except _FATAL_SIGNALS:
        raise
    except Exception as transition_error:  # noqa: BLE001 - noted on the original error, which stays primary
        if transition_error is not error:
            _add_cleanup_failure_note(error, "queue.fail", transition_error)
    else:
        if disposition is not None:
            notifications.item_settled(
                item,
                disposition,
                report=None,
                transaction=None,
                error=error,
            )


def _run_one_claimed_item(
    queue: QueueProvider,
    engine: Engine,
    build_transaction: Callable[[QueueItem], Transaction],
    config: dict[str, object],
    credentials: CredentialProvider,
    item: QueueItem,
    *,
    worker_id: str,
    notifications: _RunNotifications,
    log: logging.Logger,
    after_item: Callable[[QueueItem, Transaction | None, Exception | None], None] | None,
    retry_business_failures: bool,
    transaction_db_path: str | None,
    item_resources: Callable[[], dict[str, object]],
    summary: QueueRunSummary,
    transition_sink: Callable[[ExecutionTransition], None] | None,
    transition_state_fields: tuple[str, ...],
    lease_loss_stops: bool = True,
) -> bool:
    """Run one claimed item under its lease heartbeat; return whether to continue.

    ``item_resources`` is called once the heartbeat runs, so a worker can enter
    a slow resource scope there without losing the lease. When it raises, the
    item is failed for retry and the exception propagates.
    """
    summary.processed += 1
    log.info(
        "Processing queue item",
        extra={"event": "queue_item_start", "queue_item_id": item.id, "queue_reference": item.reference, "worker_id": worker_id},
    )
    heartbeat = _start_lease_heartbeat(queue, item, worker_id=worker_id, log=log)
    try:
        try:
            shared_resources = item_resources()
        except _FATAL_SIGNALS:
            raise
        except Exception as error:
            _settle_scope_entry_failure(
                queue,
                item,
                worker_id=worker_id,
                log=log,
                summary=summary,
                notifications=notifications,
                heartbeat=heartbeat,
                error=error,
                retry_business_failures=retry_business_failures,
                lease_loss_stops=lease_loss_stops,
            )
            raise
        return _run_claimed_item(
            queue=queue,
            engine=engine,
            build_transaction=build_transaction,
            config=config,
            credentials=credentials,
            item=item,
            worker_id=worker_id,
            notifications=notifications,
            log=log,
            after_item=after_item,
            retry_business_failures=retry_business_failures,
            transaction_db_path=transaction_db_path,
            shared_resources=shared_resources,
            summary=summary,
            heartbeat=heartbeat,
            transition_sink=transition_sink,
            transition_state_fields=transition_state_fields,
            lease_loss_stops=lease_loss_stops,
        )
    finally:
        _stop_lease_heartbeat_preserving_error(heartbeat)


def _next_item_with_retries(
    queue: QueueProvider,
    *,
    worker_id: str,
    log: logging.Logger,
    stop_event: threading.Event | None,
) -> QueueItem | None:
    """Retry only the built-in claim, whose lock failures leave no new claim."""
    claim = queue.next_item
    can_retry = _uses_builtin_claim(queue)
    for attempt in range(_CLAIM_ATTEMPTS):
        if stop_event is not None and stop_event.is_set():
            return None
        try:
            return claim(worker_id)
        except sqlite3.OperationalError as error:
            if not can_retry or not is_transient_sqlite_lock(error) or attempt == _CLAIM_ATTEMPTS - 1:
                raise
            _sleep_before_sqlite_retry(
                attempt,
                clock=_clock_for_queue(queue),
                delay_seconds=_CLAIM_RETRY_DELAY_SECONDS,
                log=log,
                event="queue_claim_retry",
                operation="next_item",
                queue_item_id="",
                worker_id=worker_id,
                error=error,
                max_attempts=_CLAIM_ATTEMPTS,
            )
    raise RuntimeError("Queue claim exhausted without a result")


def _run_claimed_item(
    queue: QueueProvider,
    engine: Engine,
    build_transaction: Callable[[QueueItem], Transaction],
    config: dict[str, object],
    credentials: CredentialProvider,
    item: QueueItem,
    *,
    worker_id: str,
    notifications: _RunNotifications,
    log: logging.Logger,
    after_item: Callable[[QueueItem, Transaction | None, Exception | None], None] | None,
    retry_business_failures: bool,
    transaction_db_path: str | None,
    shared_resources: dict[str, object],
    summary: QueueRunSummary,
    heartbeat: _LeaseHeartbeat,
    transition_sink: Callable[[ExecutionTransition], None] | None,
    transition_state_fields: tuple[str, ...],
    lease_loss_stops: bool = True,
) -> bool:
    """Process one claimed item; return whether the queue loop should continue."""
    with bind_log_context(
        queue_item_id=item.id,
        queue_reference=item.reference,
        worker_id=worker_id,
    ):
        return _run_claimed_item_with_context(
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
            shared_resources=shared_resources,
            summary=summary,
            heartbeat=heartbeat,
            transition_sink=transition_sink,
            transition_state_fields=transition_state_fields,
            lease_loss_stops=lease_loss_stops,
        )


def _run_claimed_item_with_context(
    queue: QueueProvider,
    engine: Engine,
    build_transaction: Callable[[QueueItem], Transaction],
    config: dict[str, object],
    credentials: CredentialProvider,
    item: QueueItem,
    *,
    worker_id: str,
    notifications: _RunNotifications,
    log: logging.Logger,
    after_item: Callable[[QueueItem, Transaction | None, Exception | None], None] | None,
    retry_business_failures: bool,
    transaction_db_path: str | None,
    shared_resources: dict[str, object],
    summary: QueueRunSummary,
    heartbeat: _LeaseHeartbeat,
    transition_sink: Callable[[ExecutionTransition], None] | None,
    transition_state_fields: tuple[str, ...],
    lease_loss_stops: bool = True,
) -> bool:
    """Process one claimed item with queue correlation bound."""
    transaction: Transaction | None = None
    ctx: ProcessContext | None = None
    report: TransactionReport | None = None
    error: Exception | None = None
    outcome_error: Exception | None = None
    originally_intended_complete = False
    callback_failed = False
    lease_lost = False
    sink_error: Exception | None = None

    try:
        transaction, transaction_revision, consume_owed = _transaction_for_queue_item(
            queue,
            item,
            build_transaction,
            transaction_db_path=transaction_db_path,
            retry_business_failures=retry_business_failures,
            worker_id=worker_id,
            log=log,
            summary=summary,
            operation_lock=heartbeat.operation_lock,
        )
        ctx = ProcessContext(
            transaction=transaction,
            config=config,
            resources=dict(shared_resources),
            credentials=credentials,
        )
        if transaction_db_path is None or transaction.status is not Status.SUCCESSFUL:
            checkpoint = _claimed_item_checkpoint(
                queue,
                item,
                heartbeat,
                transaction_db_path=transaction_db_path,
                transaction_revision=transaction_revision,
                worker_id=worker_id,
                log=log,
                summary=summary,
                consume_owed=consume_owed,
            )
            engine.run(
                ctx,
                **_engine_run_kwargs(
                    checkpoint, transition_sink, transition_state_fields
                ),
            )
        heartbeat.raise_if_failed()
        validate_json_object(ctx.transaction.state, path="transaction.state")
        originally_intended_complete = ctx.transaction.status == Status.SUCCESSFUL
    except _FATAL_SIGNALS:
        raise
    except Exception as exc:
        if isinstance(exc, _TransitionSinkError):
            # Classify by origin, not class: a sink error never means lease loss.
            sink_error = exc.original
            error = outcome_error = sink_error
        else:
            error = outcome_error = exc
            lease_lost = isinstance(exc, (QueueLeaseLostError, TransactionFenceError))
        log.error(
            "Unexpected error processing queue item",
            extra={"event": "queue_item_error", "queue_item_id": item.id, "queue_reference": item.reference, "worker_id": worker_id},
            exc_info=(type(error), error, error.__traceback__),
        )

    if not lease_lost:
        try:
            heartbeat.raise_if_failed()
        except QueueLeaseLostError as exc:
            error = exc
            outcome_error = exc
            lease_lost = True
        except _FATAL_SIGNALS:
            raise
        except Exception as exc:  # noqa: BLE001 - a post-run heartbeat failure becomes the item's error unless one is already set
            if error is None:
                error = exc
            if outcome_error is None:
                outcome_error = exc

    if ctx is not None and not lease_lost:
        try:
            report = generate_report(ctx.transaction)
        except _FATAL_SIGNALS:
            raise
        except Exception as exc:
            if error is None:
                error = exc
            log.exception(
                "Post-run report generation failed; preserving queue outcome",
                extra={"event": "queue_item_postprocess_error", "queue_item_id": item.id, "queue_reference": item.reference, "worker_id": worker_id},
            )
        else:
            notifications.item_reported(report)

    if after_item is not None and not lease_lost:
        try:
            after_item(item, transaction, error)
        except _FATAL_SIGNALS:
            raise
        except Exception:
            callback_failed = True
            log.exception(
                "after_item callback raised during post-processing",
                extra={"event": "after_item_error", "queue_item_id": item.id, "worker_id": worker_id},
            )

    if not lease_lost:
        try:
            heartbeat.raise_if_failed()
        except QueueLeaseLostError as exc:
            error = exc
            outcome_error = exc
            lease_lost = True
        except _FATAL_SIGNALS:
            raise
        except Exception as exc:  # noqa: BLE001 - a heartbeat failure before settlement becomes the item's error unless one is already set
            if error is None:
                error = exc
            if outcome_error is None:
                outcome_error = exc

    should_continue: bool
    disposition: _ItemDisposition | None = None
    if lease_lost:
        should_continue = _record_lease_loss(
            log, item, worker_id, error, summary, stopping=lease_loss_stops
        )
        disposition = _ItemDisposition.LEASE_LOST
    elif originally_intended_complete:
        with heartbeat.operation_lock:
            transition_error = _complete_queue_item_with_retries(
                queue,
                item,
                worker_id=worker_id,
                log=log,
            )
        if isinstance(transition_error, QueueLeaseLostError):
            should_continue = _record_lease_loss(
                log, item, worker_id, transition_error, summary, stopping=lease_loss_stops
            )
            disposition = _ItemDisposition.LEASE_LOST
        elif transition_error is not None:
            raise transition_error
        else:
            summary.completed += 1
            if callback_failed:
                summary.callback_errors += 1
            log.info(
                "Completed queue item",
                extra={"event": "queue_item_complete", "queue_item_id": item.id, "queue_reference": item.reference, "worker_id": worker_id},
            )
            should_continue = True
            disposition = _ItemDisposition.COMPLETED
    else:
        should_continue, disposition = _fail_claimed_item(
            queue,
            item,
            worker_id=worker_id,
            log=log,
            summary=summary,
            heartbeat=heartbeat,
            transaction=transaction,
            ctx=ctx,
            error=error,
            outcome_error=outcome_error,
            callback_failed=callback_failed,
            sink_error=sink_error,
            retry_business_failures=retry_business_failures,
            lease_loss_stops=lease_loss_stops,
        )
    if disposition is not None:
        notifications.item_settled(item, disposition, report, transaction, error)
    if sink_error is not None:
        # The item is settled (or its lease is lost); now stop the worker.
        raise _TransitionSinkError(sink_error)
    return should_continue


def _fail_claimed_item(
    queue: QueueProvider,
    item: QueueItem,
    *,
    worker_id: str,
    log: logging.Logger,
    summary: QueueRunSummary,
    heartbeat: _LeaseHeartbeat,
    transaction: Transaction | None,
    ctx: ProcessContext | None,
    error: Exception | None,
    outcome_error: Exception | None,
    callback_failed: bool,
    sink_error: Exception | None,
    retry_business_failures: bool,
    lease_loss_stops: bool = True,
    force_retry: bool = False,
) -> tuple[bool, _ItemDisposition | None]:
    """Fail the item; return its continue flag and attested disposition."""
    # A sink error may share its class with a terminal error, so it is judged by
    # origin and never reaches the class-based decision.
    retry = (
        force_retry
        or sink_error is not None
        or _failure_allows_queue_retry(
            transaction,
            outcome_error,
            retry_business_failures=retry_business_failures,
        )
    )
    with heartbeat.operation_lock:
        transition_outcome, transition_error = _fail_queue_item_with_retries(
            queue,
            item,
            retry=retry,
            worker_id=worker_id,
            log=log,
        )
    if isinstance(transition_error, QueueLeaseLostError):
        return (
            _record_lease_loss(
                log, item, worker_id, transition_error, summary, stopping=lease_loss_stops
            ),
            _ItemDisposition.LEASE_LOST,
        )
    if transition_error is not None:
        if sink_error is not None:
            log.error(
                "Queue fail transition failed after sink error",
                extra={"event": "queue_item_transition_error", "queue_item_id": item.id, "queue_reference": item.reference, "worker_id": worker_id},
                exc_info=(type(transition_error), transition_error, transition_error.__traceback__),
            )
            _add_cleanup_failure_note(sink_error, "queue.fail", transition_error)
            return False, None
        raise transition_error
    summary.failed += 1
    if transition_outcome is QueueAttemptOutcome.RETRY_SCHEDULED:
        summary.retry_scheduled += 1
        disposition = _ItemDisposition.RETRY_SCHEDULED
    elif transition_outcome is QueueAttemptOutcome.FAILED:
        summary.terminal_failed += 1
        disposition = _ItemDisposition.FAILED
    else:
        summary.transition_unknown += 1
        disposition = _ItemDisposition.UNKNOWN
    if not error and not callback_failed and ctx is not None:
        log.warning(
            "Queue item failed (transaction status: %s)",
            ctx.transaction.status,
            extra={"event": "queue_item_fail", "queue_item_id": item.id, "queue_reference": item.reference, "worker_id": worker_id},
        )
    return True, disposition


def _failure_allows_queue_retry(
    transaction: Transaction | None,
    outcome_error: Exception | None,
    *,
    retry_business_failures: bool,
) -> bool:
    """Decide whether another delivery could end differently.

    An error raised around the Engine run decides first, because the
    transaction may then lack a trustworthy outcome of its own.
    """
    if isinstance(outcome_error, _CheckpointError):
        return outcome_error.retry
    if isinstance(
        outcome_error,
        (
            _DurableTransactionBindingError,
            ConfigurationError,
            ExecutionValidationError,
            JsonStateError,
        ),
    ):
        return False
    if outcome_error is not None:
        return True
    if (
        transaction is not None
        and transaction.outcome_category is OutcomeCategory.VALIDATION_FAILED
    ):
        return False
    return retry_business_failures or not _transaction_has_only_business_failures(
        transaction
    )


def _claimed_item_checkpoint(
    queue: QueueProvider,
    item: QueueItem,
    heartbeat: _LeaseHeartbeat,
    *,
    transaction_db_path: str | None,
    transaction_revision: int,
    worker_id: str,
    log: logging.Logger,
    summary: QueueRunSummary,
    consume_owed: bool = False,
) -> Callable[[Transaction], None]:
    """Return the engine checkpoint for one claimed item.

    Without a transaction database it only enforces lease loss. A
    ``SqliteQueue`` saves under the heartbeat lock with its claim fenced in the
    same commit; any other provider confirms its claim before start
    checkpoints and saves locally.
    """
    if transaction_db_path is None:
        return _lease_only_checkpoint(heartbeat)
    queue_db_path = _fencing_queue_db_path(queue)
    save = _strict_transaction_checkpoint(
        db_path=transaction_db_path,
        queue_db_path=queue_db_path,
        item=item,
        initial_revision=transaction_revision,
        worker_id=worker_id,
        log=log,
        summary=summary,
        clock=_clock_for_queue(queue),
    )
    if queue_db_path is not None:
        return _lease_checked_checkpoint(heartbeat, save)

    def renew() -> Exception | None:
        return _renew_lease_with_retries(
            queue,
            item.id,
            claimed_by=item.claimed_by,
            claim_token=item.claim_token,
            log=log,
            worker_id=worker_id,
        )

    consume = partial(_consume_fresh_attempt, queue, item) if consume_owed else None
    return _lease_first_checkpoint(
        heartbeat, renew, save, item_id=item.id, consume=consume
    )


def _log_resource_scope(
    log: logging.Logger,
    event: str,
    worker_id: str,
    resources: dict[str, object],
    reason: str | None = None,
) -> None:
    extra: dict[str, object] = {
        "event": event,
        "worker_id": worker_id,
        "resource_count": len(resources),
        "resource_names": sorted(resources),
    }
    if reason is not None:
        extra["reason"] = reason
    log.info(
        "Resource scope event",
        extra=extra,
    )


def _start_lease_heartbeat(
    queue: QueueProvider,
    item: QueueItem,
    *,
    worker_id: str,
    log: logging.Logger,
) -> _LeaseHeartbeat:
    """Start one runner-owned heartbeat thread for a claimed queue item."""
    stop_event = threading.Event()
    heartbeat = _LeaseHeartbeat(
        stop_event=stop_event,
        thread=threading.Thread(target=lambda: None),
    )

    started_at = _monotonic()

    def run() -> None:
        last_renewal = started_at
        while not stop_event.is_set():
            interval = _lease_renewal_interval(queue)
            if stop_event.wait(interval):
                return
            try:
                with heartbeat.operation_lock:
                    error = _renew_lease_with_retries(
                        queue,
                        item.id,
                        claimed_by=item.claimed_by,
                        claim_token=item.claim_token,
                        log=log,
                        worker_id=worker_id,
                    )
            except _FATAL_SIGNALS as error:
                heartbeat.error = error
                return
            if error is not None:
                heartbeat.error = _renewal_failure(item.id, error)
                return
            renewed_at = _monotonic()
            _warn_if_renewal_late(
                queue,
                item,
                worker_id=worker_id,
                log=log,
                interval=interval,
                gap=renewed_at - last_renewal,
            )
            last_renewal = renewed_at

    heartbeat.thread = threading.Thread(
        name=f"rpacore-lease-{item.id}",
        target=run,
        daemon=True,
    )
    heartbeat.thread.start()
    return heartbeat


def _stop_lease_heartbeat(heartbeat: _LeaseHeartbeat) -> None:
    heartbeat.stop_event.set()
    heartbeat.thread.join()


def _warn_if_renewal_late(
    queue: QueueProvider,
    item: QueueItem,
    *,
    worker_id: str,
    log: logging.Logger,
    interval: float,
    gap: float,
) -> None:
    """Warn when ``gap`` exceeds two renewal intervals or half the lease."""
    lease_timeout = _lease_timeout_seconds(queue)
    threshold = 2 * interval
    if lease_timeout is not None:
        threshold = min(threshold, lease_timeout / 2)
    if gap > threshold:
        log.warning(
            "Lease renewal was late; the heartbeat thread may be starved",
            extra={
                "event": "queue_lease_renewal_late",
                "queue_item_id": item.id,
                "worker_id": worker_id,
                "gap_seconds": gap,
                "lease_timeout": lease_timeout,
            },
        )


def _stop_lease_heartbeat_preserving_error(heartbeat: _LeaseHeartbeat) -> None:
    """Stop a heartbeat without replacing an exception already in flight.

    A fatal signal, such as Ctrl+C while the thread is joined, still outranks
    an ordinary error.
    """
    in_flight = sys.exception()
    active_error = (
        in_flight.original
        if isinstance(in_flight, _TransitionSinkError)
        else in_flight
    )
    try:
        _stop_lease_heartbeat(heartbeat)
    except BaseException as cleanup_error:
        if active_error is None:
            raise
        if _fatal_outranks(cleanup_error, active_error):
            if cleanup_error.__context__ is in_flight:
                # Python set the context; keep the sink wrapper out of it.
                cleanup_error.__context__ = active_error
            raise cleanup_error from active_error
        _add_cleanup_failure_note(active_error, "lease heartbeat", cleanup_error)


def _lease_timeout_seconds(queue: QueueProvider) -> float | None:
    """The provider's lease timeout when it is a real number above 0, else None."""
    lease_timeout = getattr(queue, "lease_timeout", None)
    if (
        isinstance(lease_timeout, (int, float))
        and not isinstance(lease_timeout, bool)
        and lease_timeout > 0
    ):
        return float(lease_timeout)
    return None


def _lease_renewal_interval(queue: QueueProvider) -> float:
    lease_timeout = _lease_timeout_seconds(queue)
    if lease_timeout is None:
        return _DEFAULT_LEASE_RENEWAL_INTERVAL_SECONDS
    return min(max(lease_timeout / 3.0, 0.1), _DEFAULT_LEASE_RENEWAL_INTERVAL_SECONDS)


def _renew_lease_with_retries(
    queue: QueueProvider,
    item_id: str,
    *,
    claimed_by: str,
    claim_token: str,
    log: logging.Logger,
    worker_id: str,
) -> Exception | None:
    for attempt in range(_LEASE_RENEW_ATTEMPTS):
        try:
            queue.renew_lease(
                item_id,
                claimed_by=claimed_by,
                claim_token=claim_token,
            )
            return None
        except sqlite3.OperationalError as exc:
            if not is_transient_sqlite_lock(exc) or attempt == _LEASE_RENEW_ATTEMPTS - 1:
                return exc
            _sleep_before_sqlite_retry(
                attempt,
                clock=_clock_for_queue(queue),
                delay_seconds=_LEASE_RETRY_DELAY_SECONDS,
                log=log,
                event="queue_lease_renewal_retry",
                operation="renew_lease",
                queue_item_id=item_id,
                worker_id=worker_id,
                error=exc,
                max_attempts=_LEASE_RENEW_ATTEMPTS,
            )
        except MemoryError as exc:
            return exc
        except Exception as exc:  # noqa: BLE001 - returned to the caller as the renewal failure
            return exc
    return None


def _complete_queue_item_with_retries(
    queue: QueueProvider,
    item: QueueItem,
    *,
    worker_id: str,
    log: logging.Logger,
) -> Exception | None:
    """Complete a queue item, retrying short-lived SQLite lock failures."""
    for attempt in range(_LEASE_RENEW_ATTEMPTS):
        try:
            queue.complete(
                item.id,
                claimed_by=item.claimed_by,
                claim_token=item.claim_token,
            )
            return None
        except sqlite3.OperationalError as exc:
            if not is_transient_sqlite_lock(exc) or attempt == _LEASE_RENEW_ATTEMPTS - 1:
                return exc
            _sleep_before_sqlite_retry(
                attempt,
                clock=_clock_for_queue(queue),
                delay_seconds=_LEASE_RETRY_DELAY_SECONDS,
                log=log,
                event="queue_transition_retry",
                operation="complete",
                queue_item_id=item.id,
                worker_id=worker_id,
                error=exc,
                max_attempts=_LEASE_RENEW_ATTEMPTS,
            )
        except MemoryError:
            raise
        except Exception as exc:  # noqa: BLE001 - returned as the completion failure
            return exc
    return None


def _fail_queue_item_with_retries(
    queue: QueueProvider,
    item: QueueItem,
    *,
    retry: bool,
    worker_id: str,
    log: logging.Logger,
) -> tuple[QueueAttemptOutcome | None, Exception | None]:
    """Fail one claim and return its actual disposition when the provider attests it."""
    for attempt in range(_LEASE_RENEW_ATTEMPTS):
        try:
            outcome = queue.fail(
                item.id,
                retry=retry,
                claimed_by=item.claimed_by,
                claim_token=item.claim_token,
            )
            if outcome not in (
                None,
                QueueAttemptOutcome.RETRY_SCHEDULED,
                QueueAttemptOutcome.FAILED,
            ):
                return None, RuntimeError(
                    "QueueProvider.fail() must return None, retry_scheduled, or failed; "
                    f"got {outcome!r}"
                )
            return outcome, None
        except sqlite3.OperationalError as exc:
            if not is_transient_sqlite_lock(exc) or attempt == _LEASE_RENEW_ATTEMPTS - 1:
                return None, exc
            _sleep_before_sqlite_retry(
                attempt,
                clock=_clock_for_queue(queue),
                delay_seconds=_LEASE_RETRY_DELAY_SECONDS,
                log=log,
                event="queue_transition_retry",
                operation="fail",
                queue_item_id=item.id,
                worker_id=worker_id,
                error=exc,
                max_attempts=_LEASE_RENEW_ATTEMPTS,
            )
        except MemoryError:
            raise
        except Exception as exc:  # noqa: BLE001 - returned as the fail-transition failure
            return None, exc
    return None, RuntimeError("Queue fail transition exhausted without a result")


def _record_lease_loss(
    log: logging.Logger,
    item: QueueItem,
    worker_id: str,
    error: Exception | None,
    summary: QueueRunSummary,
    *,
    stopping: bool,
) -> bool:
    """Count and log one lost lease; return whether the caller may continue."""
    summary.failed += 1
    summary.lease_lost += 1
    _log_lease_lost(log, item, worker_id, error, stopping=stopping)
    return not stopping


def _log_lease_lost(
    log: logging.Logger,
    item: QueueItem,
    worker_id: str,
    error: Exception | None,
    *,
    stopping: bool = True,
) -> None:
    log.error(
        "Queue item lease lost; skipping final queue transition and stopping worker"
        if stopping
        else "Queue item lease lost; skipping final queue transition and continuing with the next claim",
        extra={
            "event": "queue_item_lease_lost",
            "queue_item_id": item.id,
            "queue_reference": item.reference,
            "claimed_by": item.claimed_by,
            "worker_id": worker_id,
        },
        exc_info=(type(error), error, error.__traceback__) if error is not None else None,
    )


_CHECKPOINT_PROVIDER_METHODS = (
    "next_item",
    "bind_transaction",
    "renew_lease",
    "complete",
    "fail",
)


def _require_checkpoint_provider(queue: QueueProvider) -> None:
    """Require the provider methods a checkpointed queue run calls."""
    if isinstance(queue, SqliteQueue):
        return
    missing = [
        name
        for name in _CHECKPOINT_PROVIDER_METHODS
        if not callable(getattr(queue, name, None))
    ]
    if missing:
        raise TypeError(
            "transaction_db_path requires a queue provider with callable "
            f"methods; missing: {', '.join(missing)}"
        )


def _fencing_queue_db_path(queue: QueueProvider) -> str | None:
    """Return the queue database for atomic fencing, or None for a local save."""
    return queue.db_path if isinstance(queue, SqliteQueue) else None


def _clock_for_queue(queue: QueueProvider) -> _Clock:
    """Return a private queue clock, defaulting custom providers to system time."""
    if isinstance(queue, SqliteQueue):
        return queue._clock
    clock = getattr(queue, "_clock", None)
    return clock if isinstance(clock, _Clock) else _SYSTEM_CLOCK


def _load_bound_transaction_with_retries(
    transaction_id: str,
    *,
    db_path: str,
    log: logging.Logger,
    queue_item_id: str,
    worker_id: str,
    clock: _Clock,
) -> tuple[Transaction, int]:
    """Load a bound transaction, retrying short-lived SQLite locks.

    A transaction owned by another queue item raises ``ValueError``.
    Any other error, and a lock that outlasts the last attempt, propagates
    unwrapped so the caller can classify it.
    """
    for attempt in range(_PERSISTENCE_SAVE_ATTEMPTS):
        try:
            return _load_transaction_with_revision(
                transaction_id,
                db_path,
                readonly=False,
                queue_item_id=queue_item_id,
            )
        except sqlite3.OperationalError as exc:
            if (
                not is_transient_sqlite_lock(exc)
                or attempt == _PERSISTENCE_SAVE_ATTEMPTS - 1
            ):
                raise
            _sleep_before_sqlite_retry(
                attempt,
                clock=clock,
                delay_seconds=_PERSISTENCE_RETRY_DELAY_SECONDS,
                log=log,
                event="transaction_resume_retry",
                operation="load_transaction",
                queue_item_id=queue_item_id,
                worker_id=worker_id,
                error=exc,
                max_attempts=_PERSISTENCE_SAVE_ATTEMPTS,
            )
    raise RuntimeError("Bound transaction load exhausted without a result")


def _log_fresh_attempt_ignored(
    log: logging.Logger, item: QueueItem, *, worker_id: str, reason: str
) -> None:
    log.warning(
        "Fresh attempt flag ignored",
        extra={
            "event": "queue_fresh_attempt_ignored",
            "queue_item_id": item.id,
            "queue_reference": item.reference,
            "transaction_id": item.transaction_id,
            "reason": reason,
            "worker_id": worker_id,
        },
    )


def _transaction_for_queue_item(
    queue: QueueProvider,
    item: QueueItem,
    build_transaction: Callable[[QueueItem], Transaction],
    *,
    transaction_db_path: str | None,
    retry_business_failures: bool,
    worker_id: str,
    log: logging.Logger,
    summary: QueueRunSummary,
    operation_lock: threading.RLock,
) -> tuple[Transaction, int, bool]:
    """Return the attempt's transaction, its revision and whether a consume is owed.

    A consume is owed when a flagged item comes from a custom provider that
    offers ``consume_fresh_attempt``; ``SqliteQueue`` clears the flag in its
    first fenced checkpoint commit instead.
    """
    fresh = bool(getattr(item, "fresh_attempt", False))
    if transaction_db_path is None:
        if fresh:
            _log_fresh_attempt_ignored(
                log, item, worker_id=worker_id, reason="no transaction_db_path"
            )
        transaction = build_transaction(item)
        _seed_transaction_state_from_payload(transaction, item, worker_id=worker_id, log=log)
        transaction.validate_for_execution()
        return transaction, 0, False

    fencing_queue_db_path = _fencing_queue_db_path(queue)
    if fencing_queue_db_path is None and not item.claim_token:
        raise TransactionFenceError(
            f"Queue item {item.id!r} has no claim credential"
        )
    consume_owed = (
        fresh
        and fencing_queue_db_path is None
        and callable(getattr(queue, "consume_fresh_attempt", None))
    )
    honour_fresh = fresh and (fencing_queue_db_path is not None or consume_owed)

    if item.transaction_id:
        # User build errors and SQLite errors stay outside the binding guard:
        # they are classified as on first delivery (a SQLite error schedules a
        # queue retry). Only faults in the bound record or its definition are
        # wrapped as terminal binding errors.
        candidate = build_transaction(item)
        try:
            transaction, revision = _load_bound_transaction_with_retries(
                item.transaction_id,
                db_path=transaction_db_path,
                log=log,
                queue_item_id=item.id,
                worker_id=worker_id,
                clock=_clock_for_queue(queue),
            )
            # A fresh attempt resets business-failed steps for this resume
            # only; the attempt's own outcome keeps the configured policy.
            transaction = _prepare_resumed_transaction(
                transaction,
                candidate.steps,
                retry_business_failures=retry_business_failures or honour_fresh,
                definition_identity=candidate.definition_identity,
            )
        except (
            KeyError,
            SystemException,
            ValueError,
            JsonStateError,
        ) as exc:
            raise _DurableTransactionBindingError(
                f"Queue item {item.id!r} is bound to transaction "
                f"{item.transaction_id!r}, but it cannot be resumed: {exc}"
            ) from exc
    else:
        transaction, revision = _save_initial_queue_transaction(
            queue,
            item,
            build_transaction,
            transaction_db_path=transaction_db_path,
            fencing_queue_db_path=fencing_queue_db_path,
            worker_id=worker_id,
            log=log,
            summary=summary,
            operation_lock=operation_lock,
        )
    if fresh and not honour_fresh:
        _log_fresh_attempt_ignored(
            log,
            item,
            worker_id=worker_id,
            reason="provider has no consume_fresh_attempt",
        )
    return transaction, revision, consume_owed


def _save_initial_queue_transaction(
    queue: QueueProvider,
    item: QueueItem,
    build_transaction: Callable[[QueueItem], Transaction],
    *,
    transaction_db_path: str,
    fencing_queue_db_path: str | None,
    worker_id: str,
    log: logging.Logger,
    summary: QueueRunSummary,
    operation_lock: threading.RLock,
) -> tuple[Transaction, int]:
    """Build, persist and bind a new transaction for an unbound queue item."""
    transaction = build_transaction(item)
    _seed_transaction_state_from_payload(transaction, item, worker_id=worker_id, log=log)
    transaction.validate_for_execution()
    _validate_initial_queue_transaction(transaction)
    with operation_lock:
        revision, error = _save_queue_transaction_with_retries(
            transaction,
            db_path=transaction_db_path,
            queue_db_path=fencing_queue_db_path,
            item=item,
            expected_revision=0,
            initial=True,
            log=log,
            event="transaction_initial_persistence_retry",
            queue_item_id=item.id,
            worker_id=worker_id,
            clock=_clock_for_queue(queue),
        )
        if error is not None:
            if isinstance(error, TransactionFenceError):
                raise error
            summary.persistence_errors += 1
            log.error(
                "Initial transaction persistence failed",
                extra={
                    "event": "transaction_initial_persistence_error",
                    "queue_item_id": item.id,
                    "queue_reference": item.reference,
                    "transaction_id": transaction.id,
                    "transaction_reference": transaction.reference,
                    "worker_id": worker_id,
                },
                exc_info=(type(error), error, error.__traceback__),
            )
            raise _CheckpointError(
                error,
                retry=not isinstance(error, (ExecutionValidationError, JsonStateError)),
            ) from error
        if revision is None:
            raise RuntimeError("Initial fenced transaction save returned no revision")
        if fencing_queue_db_path is None:
            _bind_local_transaction(queue, item, transaction.id)
    item.transaction_id = transaction.id
    return transaction, revision


def _bind_local_transaction(
    queue: QueueProvider, item: QueueItem, transaction_id: str
) -> None:
    """Ask a custom provider to store the binding of a locally saved transaction.

    Lease loss and ``MemoryError`` propagate unchanged. Any other provider
    error schedules a retry whatever its class: the local save already
    succeeded, so the failure is the provider's, not the transaction's.
    """
    try:
        queue.bind_transaction(
            item.id,
            transaction_id,
            claimed_by=item.claimed_by,
            claim_token=item.claim_token,
        )
    except (QueueLeaseLostError, MemoryError):
        raise
    except Exception as error:
        raise _CheckpointError(error, retry=True) from error


def _consume_fresh_attempt(queue: QueueProvider, item: QueueItem) -> None:
    """Ask a custom provider to clear the item's fresh-attempt flag for this claim.

    Lease loss, fence errors and ``MemoryError`` propagate unchanged. Any other
    provider error schedules a retry before any step starts; the steps are
    already persisted pending, so the redelivery resumes the same way.
    """
    # Optional method: not part of the QueueProvider protocol.
    consume = getattr(queue, "consume_fresh_attempt")
    try:
        consume(item.id, claimed_by=item.claimed_by, claim_token=item.claim_token)
    except (QueueLeaseLostError, TransactionFenceError, MemoryError):
        raise
    except Exception as error:
        raise _CheckpointError(error, retry=True) from error


def _seed_transaction_state_from_payload(
    transaction: Transaction,
    item: QueueItem,
    *,
    worker_id: str,
    log: logging.Logger,
) -> None:
    validate_json_object(item.payload, path="queue item payload")
    state_collisions = sorted(set(transaction.state).intersection(item.payload))
    if state_collisions:
        log.warning(
            "Queue item payload overwrote pre-existing transaction state keys",
            extra={
                "event": "queue_payload_state_collision",
                "queue_item_id": item.id,
                "queue_reference": item.reference,
                "transaction_id": transaction.id,
                "transaction_reference": transaction.reference,
                "state_keys": state_collisions,
                "worker_id": worker_id,
            },
        )
    transaction.state = {**transaction.state, **item.payload}


def _validate_initial_queue_transaction(transaction: Transaction) -> None:
    """Reject pre-started transactions before their provisional durable save."""
    validate_definition_identity(
        transaction.definition_identity,
        field="transaction.definition_identity",
        required=True,
    )
    if transaction.status is not Status.PENDING:
        raise ExecutionValidationError(
            "queue transaction.status must be pending before initial binding"
        )
    if transaction.history:
        raise ExecutionValidationError(
            "queue transaction.history must be empty before initial binding"
        )


def _transaction_has_only_business_failures(transaction: Transaction | None) -> bool:
    """Return True when all failed steps ended with business exceptions."""
    if transaction is None:
        return False
    failed = transaction.failed_steps()
    return bool(failed) and all(
        step.exceptions and isinstance(step.exceptions[-1], BusinessException)
        for step in failed
    )


def _strict_transaction_checkpoint(
    *,
    db_path: str,
    queue_db_path: str | None,
    item: QueueItem,
    initial_revision: int,
    worker_id: str,
    log: logging.Logger,
    summary: QueueRunSummary,
    clock: _Clock,
) -> Callable[[Transaction], None]:
    """Return a checkpoint that raises when transaction persistence fails."""

    revision = initial_revision

    def checkpoint(transaction: Transaction) -> None:
        nonlocal revision
        new_revision, error = _save_queue_transaction_with_retries(
            transaction,
            db_path=db_path,
            queue_db_path=queue_db_path,
            item=item,
            expected_revision=revision,
            log=log,
            event="transaction_checkpoint_retry",
            queue_item_id=item.id,
            worker_id=worker_id,
            clock=clock,
        )
        if error is None:
            if new_revision is None:
                raise RuntimeError("Fenced checkpoint returned no revision")
            revision = new_revision
            return
        if isinstance(error, TransactionFenceError):
            raise error
        summary.persistence_errors += 1
        log.error(
            "Transaction checkpoint failed",
            extra={
                "event": "transaction_checkpoint_error",
                "queue_item_id": item.id,
                "queue_reference": item.reference,
                "transaction_id": transaction.id,
                "transaction_reference": transaction.reference,
                "worker_id": worker_id,
            },
            exc_info=(type(error), error, error.__traceback__),
        )
        raise _CheckpointError(
            error,
            retry=(
                not isinstance(error, (ExecutionValidationError, JsonStateError))
                and _checkpoint_failure_allows_queue_retry(
                    transaction,
                    db_path=db_path,
                )
            ),
        ) from error

    return checkpoint


def _checkpoint_failure_allows_queue_retry(transaction: Transaction, *, db_path: str) -> bool:
    """Return False only when the current durable snapshot proves retry is unsafe."""
    try:
        durable = load_transaction(transaction.id, db_path, readonly=False)
    except MemoryError:
        raise
    except Exception:  # noqa: BLE001 - falls back to the in-memory retry guard
        return _in_memory_checkpoint_failure_allows_queue_retry(transaction)

    # A failed checkpoint did not publish the in-memory change that triggered
    # it.  Only use the durable retry guard when the snapshot is exactly the
    # same history; an older snapshot must not decide the new outcome.
    if durable.history != transaction.history:
        return _in_memory_checkpoint_failure_allows_queue_retry(transaction)
    return _transaction_history_allows_queue_retry(durable)


def _in_memory_checkpoint_failure_allows_queue_retry(transaction: Transaction) -> bool:
    """Retry after an unpersisted checkpoint unless it recorded a business failure."""
    if transaction.history and transaction.history[-1].event == HistoryEvent.STEP_FAILED:
        return not _has_business_failed_step(transaction)
    return True


def _transaction_history_allows_queue_retry(transaction: Transaction) -> bool:
    """Apply checkpoint retry policy to one transaction history snapshot."""
    if not transaction.history:
        return True
    last_event = transaction.history[-1].event
    if last_event == HistoryEvent.STEP_SUCCEEDED:
        return False
    if last_event == HistoryEvent.STEP_FAILED:
        return not _has_business_failed_step(transaction)
    return True


def _has_business_failed_step(transaction: Transaction) -> bool:
    return any(
        step.exceptions and isinstance(step.exceptions[-1], BusinessException)
        for step in transaction.failed_steps()
    )


def _save_queue_transaction_with_retries(
    transaction: Transaction,
    *,
    db_path: str,
    queue_db_path: str | None,
    item: QueueItem,
    expected_revision: int,
    log: logging.Logger,
    event: str,
    queue_item_id: str,
    worker_id: str,
    clock: _Clock,
    initial: bool = False,
) -> tuple[int | None, Exception | None]:
    """Save a fenced queue transaction, retrying short-lived SQLite locks."""
    for attempt in range(_PERSISTENCE_SAVE_ATTEMPTS):
        try:
            if queue_db_path is None:
                revision = _save_local_transaction_fenced(
                    transaction,
                    db_path=db_path,
                    queue_item_id=item.id,
                    claim_token=item.claim_token,
                    expected_revision=expected_revision,
                    initial=initial,
                )
            else:
                revision = _save_queue_transaction_fenced(
                    transaction,
                    db_path=db_path,
                    queue_db_path=queue_db_path,
                    queue_item_id=item.id,
                    claimed_by=item.claimed_by,
                    claim_token=item.claim_token,
                    expected_revision=expected_revision,
                    initial=initial,
                )
            return revision, None
        except sqlite3.OperationalError as exc:
            if (
                not is_transient_sqlite_lock(exc)
                or attempt == _PERSISTENCE_SAVE_ATTEMPTS - 1
            ):
                return None, exc
            _sleep_before_sqlite_retry(
                attempt,
                clock=clock,
                delay_seconds=_PERSISTENCE_RETRY_DELAY_SECONDS,
                log=log,
                event=event,
                operation="save_transaction",
                queue_item_id=queue_item_id,
                worker_id=worker_id,
                error=exc,
                max_attempts=_PERSISTENCE_SAVE_ATTEMPTS,
            )
        except MemoryError:
            raise
        except Exception as exc:  # noqa: BLE001 - returned as the fenced-save failure
            return None, exc
    raise RuntimeError("Fenced transaction save exhausted without a result")
