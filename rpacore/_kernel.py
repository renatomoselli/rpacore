"""Private emitter for closed execution-transition facts."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from types import TracebackType
from typing import TypedDict

from rpacore.outcome import OutcomeCategory
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import HistoryEntry, HistoryEvent, Transaction
from rpacore.transition import (
    EXECUTION_TRANSITION_SCHEMA_VERSION,
    ExecutionTransition,
)


_TransitionSink = Callable[[ExecutionTransition], None]


class _TransitionSinkError(Exception):
    """Tag a workflow sink failure so the runner can recognize its origin."""

    def __init__(self, original: Exception) -> None:
        super().__init__(original)
        self.original = original


def _sink_exc_info(
    original: Exception,
) -> tuple[type[Exception], Exception, TracebackType | None]:
    """Return the ``__exit__`` argument triple for a sink exception."""
    return (type(original), original, original.__traceback__)


class _EngineRunKwargs(TypedDict, total=False):
    checkpoint: Callable[[Transaction], None] | None
    transition_sink: _TransitionSink
    transition_state_fields: tuple[str, ...]


def _runner_sink(sink: _TransitionSink) -> _TransitionSink:
    """Wrap a caller sink, tagging non-fatal failures with their origin."""

    def runner_sink(transition: ExecutionTransition) -> None:
        try:
            sink(transition)
        except MemoryError:
            raise
        except Exception as exc:
            raise _TransitionSinkError(exc) from exc

    return runner_sink


def _validate_transition_args(
    sink: _TransitionSink | None,
    transition_state_fields: Iterable[str],
) -> tuple[str, ...]:
    if sink is not None and not callable(sink):
        raise TypeError("transition_sink must be callable or None")
    if isinstance(transition_state_fields, (str, bytes)):
        raise TypeError("transition_state_fields must be an iterable of strings")
    fields = tuple(transition_state_fields)
    if any(not isinstance(field, str) or not field for field in fields):
        raise ValueError("transition_state_fields must contain non-empty strings")
    if len(fields) != len(set(fields)):
        raise ValueError("transition_state_fields must not contain duplicates")
    if fields and sink is None:
        raise ValueError("transition_state_fields requires transition_sink")
    return fields


def _engine_run_kwargs(
    checkpoint: Callable[[Transaction], None] | None,
    sink: _TransitionSink | None,
    fields: tuple[str, ...],
) -> _EngineRunKwargs:
    kwargs: _EngineRunKwargs = {"checkpoint": checkpoint}
    if sink is not None:
        kwargs["transition_sink"] = _runner_sink(sink)
        kwargs["transition_state_fields"] = fields
    return kwargs


class _TransitionEmitter:
    """Append durable history and optionally emit a minimized immutable fact."""

    def __init__(
        self,
        sink: _TransitionSink | None = None,
        *,
        transition_state_fields: Iterable[str] = (),
    ) -> None:
        self._sink = sink
        self._transition_state_fields = _validate_transition_args(
            sink, transition_state_fields
        )

    def append(
        self,
        transaction: Transaction,
        event: HistoryEvent,
        *,
        step: Step | None = None,
        include_checkpoint_state: bool = True,
    ) -> HistoryEntry:
        """Append history, then synchronously publish its immutable transition."""
        entry = transaction.append_history(event, step=step)
        if self._sink is None:
            return entry
        checkpoint_state: dict[str, object] = {}
        if include_checkpoint_state:
            checkpoint_state = {
                field: transaction.state[field]
                for field in self._transition_state_fields
                if field in transaction.state
            }
        self._sink(
            self._build_transition(
                transaction,
                entry,
                transaction_status=transaction.status.value,
                step_status="" if step is None else step.status.value,
                checkpoint_state=checkpoint_state,
            )
        )
        return entry

    def emit_resume_block(self, transaction: Transaction) -> None:
        """Emit the trailing resume block from history without appending."""
        if self._sink is None or not transaction.history:
            return
        if transaction.history[-1].event is not HistoryEvent.TRANSACTION_RESUMED:
            return
        block = [transaction.history[-1]]
        for entry in reversed(transaction.history[:-1]):
            if entry.event is not HistoryEvent.STEP_INTERRUPTED:
                break
            block.append(entry)
        for entry in reversed(block):
            self._sink(
                self._build_transition(
                    transaction,
                    entry,
                    transaction_status=entry.status.value,
                    step_status=(
                        Status.IN_PROGRESS.value
                        if entry.event is HistoryEvent.STEP_INTERRUPTED
                        else ""
                    ),
                    checkpoint_state={},
                )
            )

    def _build_transition(
        self,
        transaction: Transaction,
        entry: HistoryEntry,
        *,
        transaction_status: str,
        step_status: str,
        checkpoint_state: dict[str, object],
    ) -> ExecutionTransition:
        retry_recommended: bool | None = None
        if entry.event is HistoryEvent.TRANSACTION_COMPLETED:
            if transaction.outcome_category is OutcomeCategory.SYSTEM_FAILED:
                retry_recommended = True
            elif transaction.outcome_category in {
                OutcomeCategory.SUCCESSFUL,
                OutcomeCategory.BUSINESS_FAILED,
                OutcomeCategory.VALIDATION_FAILED,
            }:
                retry_recommended = False

        return ExecutionTransition(
            schema_version=EXECUTION_TRANSITION_SCHEMA_VERSION,
            transition_id=f"{transaction.id}:{entry.sequence}",
            sequence=entry.sequence,
            occurred_at=entry.timestamp.isoformat(),
            event=entry.event.value,
            transaction_id=transaction.id,
            transaction_reference=transaction.reference,
            definition_identity=transaction.definition_identity,
            transaction_status=transaction_status,
            execution_pass=entry.retry_number,
            step_name=entry.step_name,
            step_execution_order=entry.step_execution_order,
            step_status=step_status,
            outcome_category=transaction.outcome_category.value,
            failure_code=transaction.failure_code,
            retry_recommended=retry_recommended,
            checkpoint_state=checkpoint_state,
        )
