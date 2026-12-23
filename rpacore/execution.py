"""Convenience helpers for explicit transaction execution."""

from __future__ import annotations

import logging
import os
import sqlite3
import time
from collections.abc import Iterable
from contextlib import AbstractContextManager
from typing import Callable

from rpacore._cleanup import _FATAL_SIGNALS, _exit_scope_for_fatal
from rpacore._definition import validate_definition_identity
from rpacore._kernel import (
    _EngineRunKwargs,
    _TransitionSinkError,
    _engine_run_kwargs,
    _validate_transition_args,
)
from rpacore._sqlite_retry import is_transient_sqlite_lock, sqlite_retry_delay
from rpacore._validation import type_error
from rpacore.context import ProcessContext
from rpacore.credentials import CredentialProvider, EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.persistence import save_transaction
from rpacore.transaction import Transaction
from rpacore.transition import ExecutionTransition

_SQLITE_CHECKPOINT_ATTEMPTS = 3
_SQLITE_CHECKPOINT_RETRY_DELAY_SECONDS = 0.05


def execute_transaction(
    transaction: Transaction,
    *,
    config: dict[str, object] | None = None,
    credentials: CredentialProvider | None = None,
    engine: Engine | None = None,
    checkpoint: Callable[[Transaction], None] | None = None,
    transaction_db_path: str | os.PathLike[str] | None = None,
    resource_scope: AbstractContextManager[dict[str, object] | None] | None = None,
    transition_sink: Callable[[ExecutionTransition], None] | None = None,
    transition_state_fields: Iterable[str] = (),
) -> None:
    """Run one transaction with optional strict persistence and runtime resources.

    Pass ``transaction_db_path`` for the common SQLite checkpoint path, or pass
    ``checkpoint`` for custom persistence. Supplying both is rejected so the
    persistence boundary stays explicit.

    A ``resource_scope`` may suppress ordinary execution exceptions by
    returning a truthy value from ``__exit__``; in that case the transaction
    status still records the engine outcome. It cannot suppress a fatal signal
    (``MemoryError``, ``KeyboardInterrupt`` or ``SystemExit``) or an
    ``Exception`` raised by ``transition_sink``: both reach the caller even
    when ``__exit__`` returns a truthy value. If cleanup raises while a fatal
    signal is active, the signal is still the exception raised, with the
    cleanup failure added to it as a note.
    """
    if checkpoint is not None and transaction_db_path is not None:
        raise ValueError("checkpoint and transaction_db_path are mutually exclusive")
    if transaction_db_path is not None:
        validate_definition_identity(
            transaction.definition_identity,
            field="transaction.definition_identity",
            required=True,
        )
    # Materialize once and validate with the raw sink before any side effect.
    fields_tuple = _validate_transition_args(
        transition_sink, transition_state_fields
    )

    runner = engine if engine is not None else Engine()
    run_config = {} if config is None else config
    run_credentials = credentials if credentials is not None else EnvCredentialProvider()
    resolved_checkpoint = checkpoint
    if transaction_db_path is not None:
        db_path = str(transaction_db_path)

        def save(tx: Transaction) -> None:
            _save_transaction_with_retries(
                tx,
                db_path=db_path,
                logger=runner.logger,
            )

        resolved_checkpoint = save
    run_kwargs = _engine_run_kwargs(
        resolved_checkpoint, transition_sink, fields_tuple
    )

    if resource_scope is None:
        ctx = ProcessContext(
            transaction=transaction,
            config=run_config,
            resources={},
            credentials=run_credentials,
        )
        sink_error = _run_engine(runner, ctx, run_kwargs)
        if sink_error is not None:
            raise sink_error
        return

    scope_resources = resource_scope.__enter__()
    try:
        if scope_resources is None:
            resources: dict[str, object] = {}
        elif isinstance(scope_resources, dict):
            resources = dict(scope_resources)
        else:
            raise type_error("resource_scope yield", "dict | None", scope_resources)
        ctx = ProcessContext(
            transaction=transaction,
            config=run_config,
            resources=resources,
            credentials=run_credentials,
        )
        sink_error = _run_engine(runner, ctx, run_kwargs)
    except _FATAL_SIGNALS as signal:
        _exit_scope_for_fatal(resource_scope, signal)
        raise
    except BaseException as exc:
        if not _exit_scope_for_error(resource_scope, exc):
            raise
        return
    if sink_error is None:
        resource_scope.__exit__(None, None, None)
        return
    # A sink error is unsuppressible: ``__exit__`` sees it, but its return
    # value is ignored. It is never a fatal signal, which ``_runner_sink``
    # leaves unwrapped for the fatal clause above.
    _exit_scope_for_error(resource_scope, sink_error)
    raise sink_error


def _exit_scope_for_error(
    scope: AbstractContextManager[object],
    error: BaseException,
) -> bool | None:
    """Exit ``scope`` under a non-fatal error and return what ``__exit__`` returned.

    A different exception from ``__exit__`` replaces ``error``, with ``error``
    as its cause.
    """
    try:
        return scope.__exit__(type(error), error, error.__traceback__)
    except BaseException as cleanup_error:
        if cleanup_error is error:
            raise
        raise cleanup_error from error


def _run_engine(
    runner: Engine,
    ctx: ProcessContext,
    run_kwargs: _EngineRunKwargs,
) -> Exception | None:
    """Run the engine; return the caller's sink exception instead of raising it.

    Returning it lets the caller raise the original object outside any
    ``except`` clause, so no rpacore wrapper enters its context chain.
    """
    try:
        runner.run(ctx, **run_kwargs)
    except _TransitionSinkError as exc:
        return exc.original
    return None


def _save_transaction_with_retries(
    transaction: Transaction,
    *,
    db_path: str,
    logger: logging.Logger,
) -> None:
    for attempt in range(_SQLITE_CHECKPOINT_ATTEMPTS):
        try:
            save_transaction(transaction, db_path=db_path)
            return
        except MemoryError:
            raise
        except sqlite3.OperationalError as exc:
            if (
                not is_transient_sqlite_lock(exc)
                or attempt == _SQLITE_CHECKPOINT_ATTEMPTS - 1
            ):
                raise
            delay_seconds = sqlite_retry_delay(
                attempt,
                base_delay_seconds=_SQLITE_CHECKPOINT_RETRY_DELAY_SECONDS,
            )
            logger.warning(
                "Transaction checkpoint hit transient SQLite lock; retrying",
                extra={
                    "event": "transaction_checkpoint_retry",
                    "transaction_id": transaction.id,
                    "transaction_reference": transaction.reference,
                    "db_path": db_path,
                    "attempt": attempt + 1,
                    "max_attempts": _SQLITE_CHECKPOINT_ATTEMPTS,
                    "delay_seconds": delay_seconds,
                    "error": str(exc),
                },
            )
            time.sleep(delay_seconds)
