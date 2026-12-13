"""Private lease heartbeat state and checkpoint enforcement."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Callable

from rpacore.queue import QueueLeaseLostError
from rpacore.transaction import HistoryEvent, Transaction


class _LeaseRenewalError(RuntimeError):
    """Raised when the runner cannot renew a queue lease for an unknown reason."""


@dataclass
class _LeaseHeartbeat:
    """Runner-owned heartbeat state for one claimed queue item."""

    stop_event: threading.Event
    thread: threading.Thread
    operation_lock: threading.RLock = field(default_factory=threading.RLock)
    error: BaseException | None = None

    def raise_if_failed(self) -> None:
        if self.error is not None:
            raise self.error


def _lease_checked_checkpoint(
    heartbeat: _LeaseHeartbeat,
    checkpoint: Callable[[Transaction], None],
) -> Callable[[Transaction], None]:
    """Return a checkpoint that fails before persistence after lease loss."""

    def checked_checkpoint(transaction: Transaction) -> None:
        heartbeat.raise_if_failed()
        with heartbeat.operation_lock:
            heartbeat.raise_if_failed()
            checkpoint(transaction)
        heartbeat.raise_if_failed()

    return checked_checkpoint


def _renewal_failure(item_id: str, error: Exception) -> Exception:
    """Return ``error`` as the recorded failure for a refused renewal."""
    if isinstance(error, (QueueLeaseLostError, MemoryError)):
        return error
    return _LeaseRenewalError(
        f"Queue item {item_id!r} lease renewal failed: {error}"
    )


def _lease_first_checkpoint(
    heartbeat: _LeaseHeartbeat,
    renew: Callable[[], Exception | None],
    save: Callable[[Transaction], None],
    *,
    item_id: str,
) -> Callable[[Transaction], None]:
    """Return the custom-provider checkpoint: confirm the claim, then save."""

    def checkpoint(transaction: Transaction) -> None:
        is_start = bool(transaction.history) and transaction.history[-1].event in (
            HistoryEvent.TRANSACTION_STARTED,
            HistoryEvent.STEP_STARTED,
        )
        if is_start:
            heartbeat.raise_if_failed()
            with heartbeat.operation_lock:
                heartbeat.raise_if_failed()
                error = renew()
            if error is not None:
                failure = _renewal_failure(item_id, error)
                if failure is error:
                    raise failure
                raise failure from error
        save(transaction)
        heartbeat.raise_if_failed()

    return checkpoint


def _lease_only_checkpoint(heartbeat: _LeaseHeartbeat) -> Callable[[Transaction], None]:
    """Return a checkpoint that only enforces lease loss boundaries."""

    def checkpoint(transaction: Transaction) -> None:
        heartbeat.raise_if_failed()

    return checkpoint
