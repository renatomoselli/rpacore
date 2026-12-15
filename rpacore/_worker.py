"""Long-running queue worker."""

from __future__ import annotations

import logging
import socket
import threading
from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Callable

from rpacore._kernel import _TransitionSinkError
from rpacore.credentials import CredentialProvider
from rpacore.engine import Engine
from rpacore.logger import get_logger
from rpacore.notify import Notifier
from rpacore.queue import QueueItem, QueueProvider
from rpacore.runner import (
    QueueRunSummary,
    _finish_queue_run,
    _next_item_with_retries,
    _prepare_queue_run,
    _run_one_claimed_item,
)
from rpacore.transaction import Transaction
from rpacore.transition import ExecutionTransition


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
            while True:
                if stop_event is not None and stop_event.is_set():
                    summary.stop_reason = QueueWorkerStopReason.STOP_EVENT
                    break
                item = _next_item_with_retries(
                    queue, worker_id=worker_id, log=log, stop_event=stop_event
                )
                if item is None:
                    wait_event.wait(poll_interval)
                    continue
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
