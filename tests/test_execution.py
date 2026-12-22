"""Tests for public one-off transaction execution helpers."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import pytest

import rpacore.execution as execution_module
from rpacore import (
    BusinessException,
    Engine,
    ExecutionTransition,
    ExecutionValidationError,
    HistoryEvent,
    OutcomeCategory,
    ProcessContext,
    RetryDisposition,
    Step,
    Status,
    SystemException,
    Transaction,
    execute_transaction,
    load_transaction,
)
from rpacore._kernel import _TransitionSinkError
from rpacore.queue import QueueItem
from tests.cleanup_helpers import (
    TEXT_ERROR_TYPES,
    NotFatalText,
    UnreadableCleanup,
    cleanup_notes,
)
from tests.sink_helpers import OldSignatureEngine
from tests.sink_helpers import assert_no_sink_wrapper as _assert_no_sink_wrapper
from tests.worker_helpers import (
    Transaction as _QueueTransaction,
    run_loop,
    run_worker,
    sqlite_queue,
)


class _SuccessStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        ctx.state["done"] = True


class _ResourceStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        ctx.state["resource"] = ctx.resources["session"]
        ctx.resources["mutated"] = True


class _SystemThenSuccessStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        attempts = int(ctx.state.get("attempts", 0)) + 1
        ctx.state["attempts"] = attempts
        if attempts == 1:
            raise SystemException("try again", action=self.name)


class _BusinessFailStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise BusinessException("bad input", action=self.name)


def _transaction(*steps: Step) -> Transaction:
    return Transaction(
        reference="tx",
        steps=list(steps),
        definition_identity="tests.execution/v1",
    )


@contextmanager
def _resource_scope(value: object) -> Iterator[dict[str, object]]:
    yield {"session": value}


class _SignalStep(Step):
    def __init__(self, signal: BaseException) -> None:
        super().__init__("step", 1)
        self._signal = signal

    def execute(self, ctx: ProcessContext) -> None:
        raise self._signal


class _ExitRequest(SystemExit):
    """A SystemExit subclass, to prove the rule matches subclasses."""


class _RecordingScope:
    def __init__(
        self,
        *,
        result: bool = True,
        cleanup: BaseException | None = None,
    ) -> None:
        self.result = result
        self.cleanup = cleanup
        self.seen: list[
            tuple[type[BaseException] | None, BaseException | None, object, bool]
        ] = []

    def __enter__(self) -> dict[str, object]:
        return {}

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> bool:
        self.seen.append(
            (exc_type, exc, tb, tb is (exc.__traceback__ if exc else None))
        )
        if self.cleanup is not None:
            raise self.cleanup
        return self.result


def _run_raising(
    signal: BaseException,
    origin: str,
    scope: _RecordingScope | _BehaviorScope,
) -> None:
    if origin == "step":
        execute_transaction(_transaction(_SignalStep(signal)), resource_scope=scope)
    elif origin == "checkpoint":

        def checkpoint(transaction: Transaction) -> None:
            raise signal

        execute_transaction(
            _transaction(_SuccessStep("step", 1)),
            resource_scope=scope,
            checkpoint=checkpoint,
        )
    elif origin == "sink":

        def sink(fact: ExecutionTransition) -> None:
            raise signal

        execute_transaction(
            _transaction(_SuccessStep("step", 1)),
            resource_scope=scope,
            transition_sink=sink,
        )
    else:
        raise AssertionError(f"unknown origin {origin!r}")


def _fatal_cases(requirement: str, *, include_subclass: bool = False) -> list:
    cases = [
        pytest.param(
            signal_type,
            origin,
            id=f"{requirement}-{origin}-{signal_type.__name__}",
        )
        for origin in ("step", "checkpoint", "sink")
        for signal_type in (MemoryError, KeyboardInterrupt, SystemExit)
    ]
    if include_subclass:
        cases.append(
            pytest.param(
                _ExitRequest,
                "step",
                id=f"{requirement}-step-SystemExit-subclass",
            )
        )
    return cases


def _cleanup_cases() -> list:
    cases = [
        pytest.param(
            signal_type,
            cleanup_kind,
            "step",
            id=f"FSIG-02-{signal_type.__name__}-{cleanup_kind}-cleanup",
        )
        for signal_type in (MemoryError, KeyboardInterrupt, SystemExit)
        for cleanup_kind in ("ordinary", "fatal")
    ]
    cases.append(
        pytest.param(
            MemoryError,
            "ordinary",
            "sink",
            id="FSIG-02-MemoryError-ordinary-cleanup-sink",
        )
    )
    return cases


class _BehaviorScope:
    """Scope whose error exit behaves as one row of the FSIG-07 table."""

    def __init__(self, behavior: str) -> None:
        self.behavior = behavior
        self.seen: list[tuple[type[BaseException] | None, BaseException | None, object]] = []

    def __enter__(self) -> dict[str, object]:
        return {}

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> bool:
        self.seen.append((exc_type, exc, tb))
        if self.behavior == "returns-true":
            return True
        if self.behavior == "returns-false":
            return False
        if self.behavior == "raises-other":
            raise RuntimeError("scope cleanup failed")
        assert exc is not None
        raise exc


_RUNNERS = ("execute_transaction", "run_queue_loop", "run_queue_worker")
_SCOPE_BEHAVIORS = ("returns-true", "returns-false", "raises-other", "reraises")


def _run_signal_through(
    runner: str,
    signal: BaseException,
    scope: _BehaviorScope,
    tmp_path: Path,
) -> None:
    if runner == "execute_transaction":
        execute_transaction(_transaction(_SignalStep(signal)), resource_scope=scope)
        return
    queue = sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="fatal", payload={}))

    def build(item: QueueItem) -> _QueueTransaction:
        return _QueueTransaction(
            reference=item.reference, steps=[_SignalStep(signal)]
        )

    if runner == "run_queue_loop":
        run_loop(queue, build, resource_scope=scope)
    else:
        run_worker(
            queue,
            build,
            resource_scope_factory=lambda: scope,
            release_scope_after_idle=None,
            poll_interval=0.05,
        )


class TestExecuteTransaction:
    def test_transaction_db_path_requires_definition_identity_before_mutation(
        self,
        tmp_path: Path,
    ) -> None:
        db_path = tmp_path / "rpacore.db"
        transaction = Transaction(
            reference="unidentified",
            steps=[_SuccessStep("step", 1)],
        )

        with pytest.raises(
            ExecutionValidationError,
            match="definition_identity must be a non-empty str",
        ):
            execute_transaction(transaction, transaction_db_path=db_path)

        assert transaction.status is Status.PENDING
        assert transaction.history == []
        assert not db_path.exists()

    def test_transaction_db_path_persists_strict_checkpoints(self, tmp_path: Path) -> None:
        db_path = tmp_path / "rpacore.db"
        transaction = _transaction(_SuccessStep("step", 1))

        execute_transaction(transaction, transaction_db_path=db_path)

        loaded = load_transaction(transaction.id, db_path=str(db_path))
        assert loaded.status is Status.SUCCESSFUL
        assert loaded.outcome_category is OutcomeCategory.SUCCESSFUL
        assert loaded.retry_disposition is RetryDisposition.NOT_APPLICABLE
        assert loaded.state == {"done": True}
        assert loaded.steps[0].status is Status.SUCCESSFUL

    def test_transaction_db_path_accepts_string_paths(self, tmp_path: Path) -> None:
        db_path = tmp_path / "rpacore.db"
        transaction = _transaction(_SuccessStep("step", 1))

        execute_transaction(transaction, transaction_db_path=str(db_path))

        assert load_transaction(transaction.id, db_path=str(db_path)).status is Status.SUCCESSFUL

    def test_transaction_db_path_retries_transient_sqlite_locks(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls = 0
        sleeps: list[float] = []
        transaction = _transaction(_SuccessStep("step", 1))

        def _flaky_save_transaction(
            transaction: Transaction,
            db_path: str = "rpacore.db",
        ) -> None:
            nonlocal calls
            calls += 1
            if calls < 3:
                raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(execution_module, "save_transaction", _flaky_save_transaction)
        monkeypatch.setattr(execution_module.time, "sleep", sleeps.append)

        execute_transaction(transaction, transaction_db_path=tmp_path / "rpacore.db")

        assert transaction.status is Status.SUCCESSFUL
        assert calls == 6
        assert sleeps == [0.05, 0.1]

    def test_transaction_db_path_does_not_retry_non_transient_sqlite_errors(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls = 0
        transaction = _transaction(_SuccessStep("step", 1))

        def _fail_save_transaction(
            transaction: Transaction,
            db_path: str = "rpacore.db",
        ) -> None:
            nonlocal calls
            calls += 1
            raise sqlite3.OperationalError("disk I/O error")

        monkeypatch.setattr(execution_module, "save_transaction", _fail_save_transaction)

        with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
            execute_transaction(transaction, transaction_db_path=tmp_path / "rpacore.db")

        assert calls == 1

    def test_transaction_db_path_retries_busy_sqlite_errors_then_propagates(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls = 0
        sleeps: list[float] = []
        transaction = _transaction(_SuccessStep("step", 1))

        def _busy_save_transaction(
            transaction: Transaction,
            db_path: str = "rpacore.db",
        ) -> None:
            nonlocal calls
            calls += 1
            raise sqlite3.OperationalError("database is busy")

        monkeypatch.setattr(execution_module, "save_transaction", _busy_save_transaction)
        monkeypatch.setattr(execution_module.time, "sleep", sleeps.append)

        with pytest.raises(sqlite3.OperationalError, match="database is busy"):
            execute_transaction(transaction, transaction_db_path=tmp_path / "rpacore.db")

        assert calls == 3
        assert sleeps == [0.05, 0.1]

    def test_transaction_db_path_memory_error_propagates_without_retry(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls = 0
        sleeps: list[float] = []
        transaction = _transaction(_SuccessStep("step", 1))
        memory_error = MemoryError("out of memory")

        def _fail_save_transaction(
            transaction: Transaction,
            db_path: str = "rpacore.db",
        ) -> None:
            nonlocal calls
            calls += 1
            raise memory_error

        monkeypatch.setattr(execution_module, "save_transaction", _fail_save_transaction)
        monkeypatch.setattr(execution_module.time, "sleep", sleeps.append)

        with pytest.raises(MemoryError) as exc_info:
            execute_transaction(transaction, transaction_db_path=tmp_path / "rpacore.db")

        assert exc_info.value is memory_error
        assert calls == 1
        assert sleeps == []

    def test_checkpoint_and_transaction_db_path_are_mutually_exclusive(self, tmp_path: Path) -> None:
        transaction = _transaction(_SuccessStep("step", 1))

        with pytest.raises(ValueError, match="mutually exclusive"):
            execute_transaction(
                transaction,
                checkpoint=lambda tx: None,
                transaction_db_path=tmp_path / "rpacore.db",
            )

    def test_custom_checkpoint_still_controls_persistence_boundary(self) -> None:
        transaction = _transaction(_SuccessStep("step", 1))
        statuses: list[Status] = []

        execute_transaction(transaction, checkpoint=lambda tx: statuses.append(tx.status))

        assert statuses[0] is Status.IN_PROGRESS
        assert statuses[-1] is Status.SUCCESSFUL

    def test_omitted_checkpoint_runs_in_memory(self) -> None:
        transaction = _transaction(_SuccessStep("step", 1))

        execute_transaction(transaction)

        assert transaction.status is Status.SUCCESSFUL
        assert transaction.state == {"done": True}

    def test_configured_engine_is_used(self) -> None:
        transaction = _transaction(_SystemThenSuccessStep("flaky", 1))

        execute_transaction(transaction, engine=Engine(max_retries=1))

        assert transaction.status is Status.SUCCESSFUL
        assert transaction.state["attempts"] == 2

    def test_resource_scope_populates_context_resources(self) -> None:
        resource = "browser-session"
        transaction = _transaction(_ResourceStep("step", 1))

        execute_transaction(transaction, resource_scope=_resource_scope(resource))

        assert transaction.status is Status.SUCCESSFUL
        assert transaction.state == {"resource": resource}

    def test_resource_scope_mapping_is_shallow_copied(self) -> None:
        resources = {"session": "shared"}
        transaction = _transaction(_ResourceStep("step", 1))

        @contextmanager
        def _scope() -> Iterator[dict[str, object]]:
            yield resources

        execute_transaction(transaction, resource_scope=_scope())

        assert resources == {"session": "shared"}

    def test_resource_scope_none_preserves_empty_resources(self) -> None:
        seen: list[dict[str, object]] = []

        class _CaptureStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                seen.append(dict(ctx.resources))

        @contextmanager
        def _scope() -> Iterator[None]:
            yield None

        execute_transaction(_transaction(_CaptureStep("step", 1)), resource_scope=_scope())

        assert seen == [{}]

    def test_invalid_resource_scope_yield_raises_before_step_execution(self) -> None:
        ran = False

        class _TrackStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                nonlocal ran
                ran = True

        @contextmanager
        def _scope() -> Iterator[object]:
            yield "invalid"

        with pytest.raises(TypeError) as exc_info:
            execute_transaction(_transaction(_TrackStep("step", 1)), resource_scope=_scope())

        assert str(exc_info.value) == "resource_scope yield expected dict | None; got str value='invalid'"
        assert ran is False

    def test_resource_scope_setup_failure_prevents_step_execution(self) -> None:
        ran = False

        class _TrackStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                nonlocal ran
                ran = True

        @contextmanager
        def _scope() -> Iterator[dict[str, object]]:
            raise RuntimeError("setup failed")
            yield {}

        with pytest.raises(RuntimeError, match="setup failed"):
            execute_transaction(_transaction(_TrackStep("step", 1)), resource_scope=_scope())

        assert ran is False

    def test_resource_scope_cleanup_runs_after_checkpoint_failure(self) -> None:
        events: list[str] = []

        @contextmanager
        def _scope() -> Iterator[dict[str, object]]:
            events.append("setup")
            try:
                yield {}
            finally:
                events.append("cleanup")

        def _fail_checkpoint(transaction: Transaction) -> None:
            raise RuntimeError("checkpoint failed")

        with pytest.raises(RuntimeError, match="checkpoint failed"):
            execute_transaction(
                _transaction(_SuccessStep("step", 1)),
                checkpoint=_fail_checkpoint,
                resource_scope=_scope(),
            )

        assert events == ["setup", "cleanup"]

    def test_resource_scope_cleanup_failure_propagates_after_transaction_outcome(self) -> None:
        transaction = _transaction(_BusinessFailStep("step", 1))

        @contextmanager
        def _scope() -> Iterator[dict[str, object]]:
            try:
                yield {}
            finally:
                raise RuntimeError("cleanup failed")

        with pytest.raises(RuntimeError, match="cleanup failed"):
            execute_transaction(transaction, resource_scope=_scope())

        assert transaction.status is Status.FAILED

    def test_resource_scope_cleanup_failure_chains_original_execution_error(self) -> None:
        @contextmanager
        def _scope() -> Iterator[dict[str, object]]:
            try:
                yield {}
            finally:
                raise RuntimeError("cleanup failed")

        def _fail_checkpoint(transaction: Transaction) -> None:
            raise RuntimeError("checkpoint failed")

        with pytest.raises(RuntimeError, match="cleanup failed") as exc_info:
            execute_transaction(
                _transaction(_SuccessStep("step", 1)),
                checkpoint=_fail_checkpoint,
                resource_scope=_scope(),
            )

        assert isinstance(exc_info.value.__cause__, RuntimeError)
        assert str(exc_info.value.__cause__) == "checkpoint failed"

    def test_resource_scope_can_suppress_execution_validation_error(self) -> None:
        transaction = Transaction(reference="")
        seen: list[type[BaseException] | None] = []

        class _SuppressScope:
            def __enter__(self) -> dict[str, object]:
                return {}

            def __exit__(
                self,
                exc_type: type[BaseException] | None,
                exc: BaseException | None,
                traceback: object,
            ) -> bool:
                seen.append(exc_type)
                return True

        execute_transaction(transaction, resource_scope=_SuppressScope())

        assert seen == [ExecutionValidationError]
        assert transaction.status is Status.FAILED


class TestExecuteTransactionFatalSignals:
    @pytest.mark.parametrize(
        ("signal_type", "origin"),
        _fatal_cases("FSIG-01", include_subclass=True),
    )
    def test_truthy_scope_cannot_swallow_fatal_signal(
        self, signal_type: type[BaseException], origin: str
    ) -> None:
        signal = signal_type("fatal")
        scope = _RecordingScope(result=True)

        with pytest.raises(type(signal)) as excinfo:
            _run_raising(signal, origin, scope)

        assert excinfo.value is signal

    @pytest.mark.parametrize(("signal_type", "cleanup_kind", "origin"), _cleanup_cases())
    def test_cleanup_error_becomes_note_on_fatal_signal(
        self, signal_type: type[BaseException], cleanup_kind: str, origin: str
    ) -> None:
        signal = signal_type("fatal")
        signal.__cause__ = RuntimeError("inner cause")
        cleanup = (
            RuntimeError("scope cleanup failed")
            if cleanup_kind == "ordinary"
            else KeyboardInterrupt("cleanup interrupted")
        )
        scope = _RecordingScope(cleanup=cleanup)
        cause_before = signal.__cause__

        with pytest.raises(type(signal)) as excinfo:
            _run_raising(signal, origin, scope)

        raised = excinfo.value
        assert raised is signal
        assert raised.__cause__ is cause_before
        assert len(scope.seen) == 1
        assert scope.seen[0][0] is type(signal)
        assert scope.seen[0][1] is signal
        notes = [
            note
            for note in getattr(raised, "__notes__", [])
            if note.startswith("resource_scope cleanup also raised")
        ]
        assert len(notes) == 1
        assert type(cleanup).__name__ in notes[0]
        assert str(cleanup) in notes[0]

    @pytest.mark.parametrize(
        ("signal_type", "text_error_type"),
        [
            pytest.param(
                signal_type,
                text_error_type,
                id=(
                    "FSIG-06-execute_transaction-"
                    f"{signal_type.__name__}-{text_error_type.__name__}"
                ),
            )
            for signal_type in (MemoryError, KeyboardInterrupt, SystemExit)
            for text_error_type in TEXT_ERROR_TYPES
        ],
    )
    def test_unreadable_cleanup_text_keeps_fatal_signal(
        self, signal_type: type[BaseException], text_error_type: type[BaseException]
    ) -> None:
        signal = signal_type("fatal")
        scope = _RecordingScope(
            cleanup=UnreadableCleanup(text_error_type("text error"))
        )

        with pytest.raises(signal_type) as excinfo:
            _run_raising(signal, "step", scope)

        raised = excinfo.value
        assert raised is signal
        notes = cleanup_notes(raised)
        assert notes == [
            "resource_scope cleanup also raised "
            "UnreadableCleanup: <exception str() failed>"
        ]

    @pytest.mark.parametrize(
        "signal_type",
        [
            pytest.param(
                signal_type, id=f"FSIG-01-contextmanager-{signal_type.__name__}"
            )
            for signal_type in (MemoryError, KeyboardInterrupt, SystemExit)
        ],
    )
    def test_contextmanager_scope_cannot_swallow_fatal_signal(
        self, signal_type: type[BaseException]
    ) -> None:
        signal = signal_type("fatal")

        @contextmanager
        def scope() -> Iterator[dict[str, object]]:
            try:
                yield {}
            except BaseException:
                pass

        with pytest.raises(type(signal)) as excinfo:
            execute_transaction(_transaction(_SignalStep(signal)), resource_scope=scope())

        assert excinfo.value is signal

    @pytest.mark.parametrize(("signal_type", "origin"), _fatal_cases("FSIG-04"))
    def test_scope_exit_called_once_with_signal(
        self, signal_type: type[BaseException], origin: str
    ) -> None:
        signal = signal_type("fatal")
        scope = _RecordingScope(result=True)

        with pytest.raises(type(signal)):
            _run_raising(signal, origin, scope)

        assert len(scope.seen) == 1
        exc_type, exc, tb, tb_is_exc_tb = scope.seen[0]
        assert exc_type is type(signal)
        assert exc is signal
        assert tb is not None
        assert tb_is_exc_tb

    @pytest.mark.parametrize(
        ("origin", "signal_type"),
        [
            pytest.param(
                origin,
                signal_type,
                id=f"FSIG-03-{origin}-{signal_type.__name__}-reraises",
            )
            for origin in ("step", "checkpoint", "sink")
            for signal_type in (MemoryError, KeyboardInterrupt, SystemExit)
        ],
    )
    def test_scope_reraising_fatal_signal_adds_no_note_or_self_cause(
        self, origin: str, signal_type: type[BaseException]
    ) -> None:
        signal = signal_type("fatal")
        cause = RuntimeError("inner cause")
        signal.__cause__ = cause
        scope = _BehaviorScope("reraises")

        with pytest.raises(signal_type) as excinfo:
            _run_raising(signal, origin, scope)

        raised = excinfo.value
        assert raised is signal
        assert raised.__cause__ is cause
        assert raised.__cause__ is not raised
        assert getattr(raised, "__notes__", []) == []
        assert len(scope.seen) == 1
        assert scope.seen[0][:2] == (type(signal), signal)

    @pytest.mark.parametrize(
        ("behavior", "signal_type"),
        [
            pytest.param(
                behavior,
                signal_type,
                id=f"FSIG-05-step-{signal_type.__name__}-{behavior}",
            )
            for behavior in ("returns-true", "raises-other")
            for signal_type in (MemoryError, KeyboardInterrupt, SystemExit)
        ],
    )
    def test_scope_does_not_change_transaction_state_on_fatal_signal(
        self, behavior: str, signal_type: type[BaseException]
    ) -> None:
        def run_once(scope: _RecordingScope | None) -> tuple:
            signal = signal_type("fatal")
            transaction = _transaction(_SignalStep(signal))
            with pytest.raises(signal_type) as excinfo:
                execute_transaction(transaction, resource_scope=scope)
            assert excinfo.value is signal
            return (
                transaction.status,
                transaction.outcome_category,
                transaction.retry_disposition,
                transaction.failure_code,
                tuple(step.status for step in transaction.steps),
                tuple(
                    (
                        entry.sequence,
                        entry.event,
                        entry.status,
                        entry.retry_number,
                        entry.step_name,
                        entry.step_execution_order,
                    )
                    for entry in transaction.history
                ),
            )

        without_scope = run_once(None)
        scope = (
            _RecordingScope(result=True)
            if behavior == "returns-true"
            else _RecordingScope(cleanup=RuntimeError("scope cleanup failed"))
        )
        with_scope = run_once(scope)

        assert with_scope == without_scope
        assert without_scope[4]
        assert without_scope[5]

    @pytest.mark.parametrize(
        ("runner", "behavior", "signal_type"),
        [
            pytest.param(
                runner,
                behavior,
                signal_type,
                id=f"FSIG-07-{runner}-{behavior}-{signal_type.__name__}",
            )
            for runner in _RUNNERS
            for behavior in _SCOPE_BEHAVIORS
            for signal_type in (MemoryError, KeyboardInterrupt, SystemExit)
        ],
    )
    def test_same_signal_and_notes_in_every_runner(
        self,
        runner: str,
        behavior: str,
        signal_type: type[BaseException],
        tmp_path: Path,
    ) -> None:
        signal = signal_type("fatal")
        scope = _BehaviorScope(behavior)

        with pytest.raises(signal_type) as excinfo:
            _run_signal_through(runner, signal, scope, tmp_path)

        raised = excinfo.value
        assert raised is signal
        assert len(scope.seen) == 1
        assert scope.seen[0][:2] == (type(signal), signal)
        expected_notes = (
            ["resource_scope cleanup also raised RuntimeError: scope cleanup failed"]
            if behavior == "raises-other"
            else []
        )
        assert getattr(raised, "__notes__", []) == expected_notes


class TestExecuteTransactionOrdinaryExceptions:
    @pytest.mark.parametrize(
        "active_type",
        [
            pytest.param(
                active_type, id=f"FSIG-08-{active_type.__name__}-returns-true"
            )
            for active_type in (RuntimeError, NotFatalText)
        ],
    )
    def test_truthy_scope_returns_normally_for_non_fatal_error(
        self, active_type: type[BaseException]
    ) -> None:
        active = active_type("active")
        scope = _RecordingScope(result=True)

        assert _run_raising(active, "checkpoint", scope) is None

        assert len(scope.seen) == 1
        assert scope.seen[0][:2] == (type(active), active)

    @pytest.mark.parametrize(
        ("active_type", "cleanup_type"),
        [
            pytest.param(
                active_type,
                cleanup_type,
                id=f"FSIG-09-{active_type.__name__}-{cleanup_type.__name__}-cleanup",
            )
            for active_type in (RuntimeError, NotFatalText)
            for cleanup_type in (RuntimeError, KeyboardInterrupt)
        ],
    )
    def test_cleanup_error_wins_with_active_as_cause(
        self, active_type: type[BaseException], cleanup_type: type[BaseException]
    ) -> None:
        active = active_type("active")
        cleanup = cleanup_type("cleanup")
        scope = _RecordingScope(cleanup=cleanup)

        with pytest.raises(cleanup_type) as excinfo:
            _run_raising(active, "checkpoint", scope)

        raised = excinfo.value
        assert raised is cleanup
        assert raised.__cause__ is active
        assert raised.__cause__ is not raised

    @pytest.mark.parametrize(
        "case",
        [pytest.param("equal-not-identical", id="FSIG-09-RuntimeError-equal-not-identical")],
    )
    def test_equal_but_distinct_cleanup_error_keeps_active_as_cause(
        self, case: str
    ) -> None:
        active = RuntimeError("same text")
        cleanup = RuntimeError("same text")
        assert cleanup is not active
        scope = _RecordingScope(cleanup=cleanup)

        with pytest.raises(RuntimeError) as excinfo:
            _run_raising(active, "checkpoint", scope)

        raised = excinfo.value
        assert raised is cleanup
        assert raised.__cause__ is active
        assert raised.__cause__ is not raised

    @pytest.mark.parametrize(
        "cleanup_type",
        [
            pytest.param(t, id=f"FSIG-09-sink-{t.__name__}-cleanup")
            for t in (RuntimeError, KeyboardInterrupt)
        ],
    )
    def test_sink_error_with_failing_exit_keeps_sink_as_cause(
        self, cleanup_type: type[BaseException]
    ) -> None:
        boom = RuntimeError("sink failed")
        cleanup = cleanup_type("scope cleanup failed")
        scope = _RecordingScope(cleanup=cleanup)

        with pytest.raises(cleanup_type) as excinfo:
            _run_raising(boom, "sink", scope)

        raised = excinfo.value
        assert raised is cleanup
        assert raised.__cause__ is boom
        assert raised.__cause__ is not raised

    @pytest.mark.parametrize(
        "active_type",
        [
            pytest.param(active_type, id=f"FSIG-10-{active_type.__name__}-reraises")
            for active_type in (RuntimeError, NotFatalText)
        ],
    )
    def test_scope_reraising_active_error_keeps_cause(
        self, active_type: type[BaseException]
    ) -> None:
        active = active_type("active")
        cause = ValueError("inner cause")
        active.__cause__ = cause
        scope = _BehaviorScope("reraises")

        with pytest.raises(active_type) as excinfo:
            _run_raising(active, "checkpoint", scope)

        raised = excinfo.value
        assert raised is active
        assert raised.__cause__ is cause
        assert raised.__cause__ is not raised

    @pytest.mark.parametrize(
        "case", [pytest.param("reraises", id="FSIG-10-sink-reraises")]
    )
    def test_sink_error_reraised_by_scope_keeps_cause(self, case: str) -> None:
        boom = RuntimeError("sink failed")
        cause = ValueError("inner cause")
        boom.__cause__ = cause
        scope = _BehaviorScope("reraises")

        with pytest.raises(RuntimeError) as excinfo:
            _run_raising(boom, "sink", scope)

        raised = excinfo.value
        assert raised is boom
        assert raised.__cause__ is cause
        assert raised.__cause__ is not raised


class TestExecuteTransactionSink:
    @pytest.mark.parametrize(
        ("fields", "expected_terminal_state"),
        [
            pytest.param((), {}, id="SINK-10-forwarding-no-fields"),
            pytest.param(
                ("done",),
                {"done": True},
                id="SINK-10-forwarding-with-selected-field",
            ),
        ],
    )
    def test_execute_transaction_forwards_sink(
        self,
        fields: tuple[str, ...],
        expected_terminal_state: dict[str, object],
    ) -> None:
        facts: list[ExecutionTransition] = []
        transaction = _transaction(
            _SuccessStep("step1", 1), _SuccessStep("step2", 2)
        )

        execute_transaction(
            transaction,
            transition_sink=facts.append,
            transition_state_fields=fields,
        )

        assert transaction.status is Status.SUCCESSFUL
        assert [fact.event for fact in facts] == [
            HistoryEvent.TRANSACTION_STARTED.value,
            HistoryEvent.STEP_STARTED.value,
            HistoryEvent.STEP_SUCCEEDED.value,
            HistoryEvent.STEP_STARTED.value,
            HistoryEvent.STEP_SUCCEEDED.value,
            HistoryEvent.TRANSACTION_COMPLETED.value,
        ]
        assert facts[-1].checkpoint_state == expected_terminal_state

    @pytest.mark.parametrize(
        "case", [pytest.param("scope-plus-sink", id="SINK-10-scope-plus-sink")]
    )
    def test_execute_transaction_forwards_sink_inside_resource_scope(
        self, case: str
    ) -> None:
        facts: list[ExecutionTransition] = []
        transaction = _transaction(_SuccessStep("step", 1))

        execute_transaction(
            transaction,
            resource_scope=_resource_scope("session"),
            transition_sink=facts.append,
            transition_state_fields=("done",),
        )

        assert transaction.status is Status.SUCCESSFUL
        assert [fact.event for fact in facts] == [
            HistoryEvent.TRANSACTION_STARTED.value,
            HistoryEvent.STEP_STARTED.value,
            HistoryEvent.STEP_SUCCEEDED.value,
            HistoryEvent.TRANSACTION_COMPLETED.value,
        ]
        assert facts[-1].checkpoint_state == {"done": True}

    @pytest.mark.parametrize(
        "step_count",
        [
            pytest.param(1, id="SINK-10-one-step-sink-before-save"),
            pytest.param(2, id="SINK-10-two-steps-sink-before-save"),
        ],
    )
    def test_sink_facts_precede_persisting_save(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        step_count: int,
    ) -> None:
        db_path = tmp_path / "rpacore.db"
        transaction = _transaction(
            *[
                _SuccessStep(f"step{index}", index)
                for index in range(1, step_count + 1)
            ]
        )
        events: list[tuple[str, str, int]] = []
        in_memory_at_sink: list[bool] = []

        def sink(fact: ExecutionTransition) -> None:
            events.append(("sink", fact.event, fact.sequence))
            in_memory_at_sink.append(
                fact.sequence
                in {entry.sequence for entry in transaction.history}
            )

        real_save = execution_module.save_transaction

        def recording_save(
            saved_transaction: Transaction,
            db_path: str = "rpacore.db",
        ) -> None:
            last = saved_transaction.history[-1]
            events.append(("save", last.event.value, last.sequence))
            real_save(saved_transaction, db_path=db_path)

        monkeypatch.setattr(execution_module, "save_transaction", recording_save)

        execute_transaction(
            transaction,
            transaction_db_path=db_path,
            transition_sink=sink,
        )

        assert in_memory_at_sink == [True] * len(in_memory_at_sink)
        assert in_memory_at_sink
        sink_positions = {
            sequence: index
            for index, (kind, _event, sequence) in enumerate(events)
            if kind == "sink"
        }
        save_positions: dict[int, int] = {}
        for index, (kind, _event, sequence) in enumerate(events):
            if kind == "save":
                save_positions.setdefault(sequence, index)
        for sequence, sink_index in sink_positions.items():
            assert sequence in save_positions
            assert sink_index < save_positions[sequence]

        loaded = load_transaction(transaction.id, str(db_path))
        assert loaded.status is Status.SUCCESSFUL
        assert [entry.sequence for entry in loaded.history] == [
            entry.sequence for entry in transaction.history
        ]

    @pytest.mark.parametrize(
        "case", [pytest.param("step-started", id="SINK-12")]
    )
    def test_sink_error_on_step_started_skips_persisting_save(
        self, tmp_path: Path, case: str
    ) -> None:
        db_path = tmp_path / "rpacore.db"
        transaction = _transaction(_SuccessStep("step1", 1))
        boom = RuntimeError("sink failed on step_started")

        def sink(fact: ExecutionTransition) -> None:
            if fact.event == HistoryEvent.STEP_STARTED.value:
                raise boom

        with pytest.raises(RuntimeError) as excinfo:
            execute_transaction(
                transaction,
                transaction_db_path=db_path,
                transition_sink=sink,
            )

        assert excinfo.value is boom
        _assert_no_sink_wrapper(excinfo.value)
        loaded = load_transaction(transaction.id, str(db_path))
        assert HistoryEvent.STEP_STARTED not in [
            entry.event for entry in loaded.history
        ]
        assert [entry.event for entry in loaded.history] == [
            HistoryEvent.TRANSACTION_STARTED
        ]

    @pytest.mark.parametrize(
        ("kwargs", "error_type"),
        [
            pytest.param(
                {"transition_sink": object()},
                TypeError,
                id="SINK-13-non-callable-sink",
            ),
            pytest.param(
                {"transition_state_fields": ("done",)},
                ValueError,
                id="SINK-13-fields-without-sink",
            ),
        ],
    )
    def test_invalid_sink_arguments_fail_before_scope_or_mutation(
        self, kwargs: dict[str, object], error_type: type[Exception]
    ) -> None:
        events: list[str] = []

        class _RecordingScope:
            def __enter__(self) -> dict[str, object]:
                events.append("enter")
                return {}

            def __exit__(
                self,
                exc_type: type[BaseException] | None,
                exc: BaseException | None,
                tb: object,
            ) -> bool:
                events.append("exit")
                return False

        transaction = _transaction(_SuccessStep("step", 1))

        with pytest.raises(error_type):
            execute_transaction(
                transaction, resource_scope=_RecordingScope(), **kwargs  # type: ignore[arg-type]
            )

        assert events == []
        assert transaction.status is Status.PENDING
        assert transaction.history == []

    @pytest.mark.parametrize(
        "case",
        [
            pytest.param("suppressing-scope", id="SINK-14-suppressing-scope"),
            pytest.param("failing-exit", id="SINK-14-failing-exit"),
        ],
    )
    def test_sink_error_is_unsuppressible_by_resource_scope(self, case: str) -> None:
        boom = RuntimeError("sink failed")
        cleanup = RuntimeError("cleanup failed")
        seen: list[tuple[type[BaseException] | None, BaseException | None, object, bool]] = []

        class _Scope:
            def __enter__(self) -> dict[str, object]:
                return {}

            def __exit__(
                self,
                exc_type: type[BaseException] | None,
                exc: BaseException | None,
                tb: object,
            ) -> bool:
                seen.append(
                    (exc_type, exc, tb, tb is (exc.__traceback__ if exc else None))
                )
                if case == "failing-exit":
                    raise cleanup
                return True

        def sink(fact: ExecutionTransition) -> None:
            raise boom

        transaction = _transaction(_SuccessStep("step", 1))
        if case == "failing-exit":
            with pytest.raises(RuntimeError, match="cleanup failed") as excinfo:
                execute_transaction(
                    transaction,
                    resource_scope=_Scope(),
                    transition_sink=sink,
                )
            assert excinfo.value is cleanup
            assert excinfo.value.__cause__ is boom
            assert not isinstance(excinfo.value.__cause__, _TransitionSinkError)
            _assert_no_sink_wrapper(excinfo.value)
        else:
            with pytest.raises(RuntimeError, match="sink failed") as excinfo:
                execute_transaction(
                    transaction,
                    resource_scope=_Scope(),
                    transition_sink=sink,
                )
            assert excinfo.value is boom
            _assert_no_sink_wrapper(excinfo.value)

        assert len(seen) == 1
        exc_type, exc, tb, tb_is_exc_tb = seen[0]
        assert exc_type is type(boom)
        assert exc is boom
        assert tb is not None
        assert tb_is_exc_tb

    @pytest.mark.parametrize(
        "case", [pytest.param("contextmanager-reraise", id="SINK-14")]
    )
    def test_sink_error_reraised_by_contextmanager_scope(self, case: str) -> None:
        boom = ValueError("sink failed")

        @contextmanager
        def scope() -> Iterator[dict[str, object]]:
            try:
                yield {}
            finally:
                pass

        def sink(fact: ExecutionTransition) -> None:
            raise boom

        transaction = _transaction(_SuccessStep("step", 1))
        with pytest.raises(ValueError, match="sink failed") as excinfo:
            execute_transaction(
                transaction,
                resource_scope=scope(),
                transition_sink=sink,
            )

        assert excinfo.value is boom
        assert excinfo.value.__cause__ is None
        _assert_no_sink_wrapper(excinfo.value)

    @pytest.mark.parametrize(
        "case", [pytest.param("memory-error-carve-out", id="SINK-14")]
    )
    def test_sink_memory_error_reaches_caller_through_scope(self, case: str) -> None:
        boom = MemoryError("sink out of memory")
        scope = _RecordingScope(result=True)

        def sink(fact: ExecutionTransition) -> None:
            raise boom

        transaction = _transaction(_SuccessStep("step", 1))
        with pytest.raises(MemoryError) as excinfo:
            execute_transaction(
                transaction,
                resource_scope=scope,
                transition_sink=sink,
            )

        assert excinfo.value is boom
        assert scope.seen[0][:2] == (type(boom), boom)

    @pytest.mark.parametrize(
        "kind",
        [
            pytest.param("list", id="SINK-11-list"),
            pytest.param("tuple", id="SINK-11-tuple"),
            pytest.param("generator", id="SINK-11-generator"),
        ],
    )
    def test_state_fields_accept_any_iterable(self, kind: str) -> None:
        facts: list[ExecutionTransition] = []
        transaction = _transaction(_SuccessStep("step", 1))
        transaction.state["seed"] = "present"
        # shortcut: one-shot generator built here so a second iteration would be empty
        fields = {
            "list": ["seed", "done"],
            "tuple": ("seed", "done"),
            "generator": (field for field in ("seed", "done")),
        }[kind]

        execute_transaction(
            transaction,
            transition_sink=facts.append,
            transition_state_fields=fields,
        )

        assert transaction.status is Status.SUCCESSFUL
        assert facts
        for fact in facts:
            assert set(fact.checkpoint_state) <= {"seed", "done"}
            if "seed" in fact.checkpoint_state:
                assert fact.checkpoint_state["seed"] == "present"
            if "done" in fact.checkpoint_state:
                assert fact.checkpoint_state["done"] is True
        assert facts[-1].checkpoint_state == {"seed": "present", "done": True}

    @pytest.mark.parametrize("case", [pytest.param("old-signature", id="SINK-15")])
    def test_old_signature_engine_works_without_sink(self, case: str) -> None:
        transaction = _transaction(_SuccessStep("step", 1))

        execute_transaction(transaction, engine=OldSignatureEngine())

        assert transaction.status is Status.SUCCESSFUL
        assert transaction.state == {"done": True}
