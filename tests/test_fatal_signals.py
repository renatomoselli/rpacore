"""Tests for the cleanup precedence that every runner shares.

A fatal signal always reaches the caller, whatever the resource scope does. The
queue runners keep their own rules for ordinary errors, so the ordinary cases
here cover ``execute_transaction`` only.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

import rpacore.runner as runner_module
from rpacore import ProcessContext, Step, execute_transaction
from rpacore.queue import QueueItem, SqliteQueue
from tests.sink_helpers import assert_no_sink_wrapper
from tests.worker_helpers import (
    NoopStep,
    Transaction,
    run_loop,
    run_worker,
    sqlite_queue,
)

FATAL_SIGNALS = (MemoryError, KeyboardInterrupt, SystemExit)
ORIGINS = ("step", "checkpoint", "sink")
QUEUE_RUNNERS = ("run_queue_loop", "run_queue_worker")
RUNNERS = ("execute_transaction", *QUEUE_RUNNERS)
UNREADABLE_NOTE = (
    "resource_scope cleanup also raised _UnreadableError: <exception str() failed>"
)


class _ExitRequest(SystemExit):
    """A subclass of a fatal signal, which is fatal too."""


class _NotFatal(BaseException):
    """A BaseException that is not a fatal signal."""


class _UnreadableError(RuntimeError):
    """A cleanup error whose ``str()`` raises ``text_error``."""

    def __init__(self, text_error: BaseException) -> None:
        super().__init__("unreadable")
        self._text_error = text_error

    def __str__(self) -> str:
        raise self._text_error


class _Scope:
    """Record every exit, then return ``outcome``, or raise it when it is an error."""

    def __init__(self, outcome: bool | BaseException) -> None:
        self._outcome = outcome
        self.exits: list[tuple[object, object]] = []
        self.got_own_traceback = False

    def __enter__(self) -> dict[str, object]:
        return {}

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.exits.append((exc_type, exc))
        self.got_own_traceback = tb is not None and tb is exc.__traceback__
        if isinstance(self._outcome, BaseException):
            raise self._outcome
        return self._outcome


class _RaisingStep(Step):
    def __init__(self, error: BaseException) -> None:
        super().__init__("step", 1)
        self._error = error

    def execute(self, ctx: ProcessContext) -> None:
        raise self._error


def _transaction(error: BaseException | None, origin: str) -> Transaction:
    raises = error is not None and origin == "step"
    step = _RaisingStep(error) if raises else NoopStep("step", 1)
    return Transaction(reference="run", steps=[step])


def _raiser(error: BaseException) -> Callable[[object], None]:
    def raise_error(_: object) -> None:
        raise error

    return raise_error


def _execute(error: BaseException, origin: str, scope: Any) -> None:
    """Run ``execute_transaction`` with ``error`` raised from ``origin``."""
    options: dict[str, Any] = {}
    if origin == "checkpoint":
        options["checkpoint"] = _raiser(error)
    elif origin == "sink":
        options["transition_sink"] = _raiser(error)
    execute_transaction(_transaction(error, origin), resource_scope=scope, **options)


def _run_through(
    runner: str,
    error: BaseException | None,
    origin: str,
    scope: _Scope,
    tmp_path: Path,
) -> None:
    """Run one transaction through ``runner``; ``origin`` is "step" or "sink".

    With no ``error`` the transaction succeeds.
    """
    if runner == "execute_transaction":
        _execute(error, origin, scope)
        return
    queue = sqlite_queue(tmp_path)
    queue.add(QueueItem(reference="run", payload={}))
    options: dict[str, Any] = {}
    if origin == "sink":
        options["transition_sink"] = _raiser(error)

    def build(item: QueueItem) -> Transaction:
        return _transaction(error, origin)

    if runner == "run_queue_loop":
        run_loop(queue, build, resource_scope=scope, **options)
    else:
        # max_items ends the worker if it ever swallows the error.
        run_worker(
            queue, build, resource_scope_factory=lambda: scope, max_items=1, **options
        )


def _notes(error: BaseException) -> list[str]:
    return getattr(error, "__notes__", [])


def _cases(requirement: str, *axes: tuple[Any, ...]) -> list[Any]:
    """Cross ``axes`` into cases whose ids start with ``requirement``."""
    rows: list[tuple[Any, ...]] = [()]
    for axis in axes:
        rows = [(*row, value) for row in rows for value in axis]
    return [
        pytest.param(
            *row,
            id="-".join(
                [requirement, *(getattr(value, "__name__", str(value)) for value in row)]
            ),
        )
        for row in rows
    ]


class TestFatalSignalInExecuteTransaction:
    @pytest.mark.parametrize(
        ("origin", "signal_type"),
        [
            *_cases("FSIG-01", ORIGINS, FATAL_SIGNALS),
            *_cases("FSIG-01", ("step",), (_ExitRequest,)),
        ],
    )
    def test_truthy_exit_cannot_swallow_signal(
        self, origin: str, signal_type: type[BaseException]
    ) -> None:
        signal = signal_type("fatal")

        with pytest.raises(signal_type) as raised:
            _execute(signal, origin, _Scope(True))

        assert raised.value is signal

    @pytest.mark.parametrize(
        "signal_type", _cases("FSIG-01-contextmanager", FATAL_SIGNALS)
    )
    def test_generator_scope_cannot_swallow_signal(
        self, signal_type: type[BaseException]
    ) -> None:
        signal = signal_type("fatal")

        @contextmanager
        def swallowing_scope() -> Iterator[dict[str, object]]:
            try:
                yield {}
            except BaseException:
                pass

        with pytest.raises(signal_type) as raised:
            _execute(signal, "step", swallowing_scope())

        assert raised.value is signal

    @pytest.mark.parametrize(
        ("origin", "signal_type", "cleanup_type"),
        _cases("FSIG-02", ORIGINS, FATAL_SIGNALS, (RuntimeError, KeyboardInterrupt)),
    )
    def test_cleanup_error_becomes_one_note(
        self,
        origin: str,
        signal_type: type[BaseException],
        cleanup_type: type[BaseException],
    ) -> None:
        signal = signal_type("fatal")
        cause = ValueError("inner cause")
        signal.__cause__ = cause

        with pytest.raises(signal_type) as raised:
            _execute(signal, origin, _Scope(cleanup_type("cleanup failed")))

        assert raised.value is signal
        assert signal.__cause__ is cause
        assert _notes(signal) == [
            f"resource_scope cleanup also raised {cleanup_type.__name__}: cleanup failed"
        ]

    @pytest.mark.parametrize(
        ("origin", "signal_type"), _cases("FSIG-03", ORIGINS, FATAL_SIGNALS)
    )
    def test_reraised_signal_gets_no_note_or_self_cause(
        self, origin: str, signal_type: type[BaseException]
    ) -> None:
        signal = signal_type("fatal")

        with pytest.raises(signal_type) as raised:
            _execute(signal, origin, _Scope(signal))

        assert raised.value is signal
        assert signal.__cause__ is None
        assert _notes(signal) == []

    @pytest.mark.parametrize(
        ("origin", "signal_type", "cleanup"),
        _cases("FSIG-04", ORIGINS, FATAL_SIGNALS, ("returns", "raises")),
    )
    def test_scope_exits_once_with_the_signal(
        self, origin: str, signal_type: type[BaseException], cleanup: str
    ) -> None:
        signal = signal_type("fatal")
        scope = _Scope(True if cleanup == "returns" else RuntimeError("cleanup failed"))

        with pytest.raises(signal_type):
            _execute(signal, origin, scope)

        assert scope.exits == [(signal_type, signal)]
        assert scope.got_own_traceback

    @pytest.mark.parametrize(
        ("signal_type", "cleanup"),
        _cases("FSIG-05", FATAL_SIGNALS, ("returns", "raises")),
    )
    def test_scope_leaves_transaction_state_alone(
        self, signal_type: type[BaseException], cleanup: str
    ) -> None:
        def state_after_run(scope: _Scope | None) -> tuple[object, ...]:
            transaction = _transaction(signal_type("fatal"), "step")
            with pytest.raises(signal_type):
                execute_transaction(transaction, resource_scope=scope)
            return (
                transaction.status,
                transaction.outcome_category,
                transaction.retry_disposition,
                transaction.failure_code,
                [step.status for step in transaction.steps],
                [
                    (entry.sequence, entry.event, entry.status, entry.step_name)
                    for entry in transaction.history
                ],
            )

        scope = _Scope(True if cleanup == "returns" else RuntimeError("cleanup failed"))

        assert state_after_run(scope) == state_after_run(None)


class TestOnePolicyInEveryRunner:
    @pytest.mark.parametrize(
        ("runner", "signal_type", "text_error_type"),
        _cases(
            "FSIG-06", RUNNERS, FATAL_SIGNALS, (RuntimeError, _NotFatal, *FATAL_SIGNALS)
        ),
    )
    def test_unreadable_cleanup_text_keeps_signal(
        self,
        runner: str,
        signal_type: type[BaseException],
        text_error_type: type[BaseException],
        tmp_path: Path,
    ) -> None:
        signal = signal_type("fatal")
        scope = _Scope(_UnreadableError(text_error_type("no text")))

        with pytest.raises(signal_type) as raised:
            _run_through(runner, signal, "step", scope, tmp_path)

        assert raised.value is signal
        assert _notes(signal) == [UNREADABLE_NOTE]

    @pytest.mark.parametrize(
        ("runner", "signal_type", "behavior"),
        _cases(
            "FSIG-07",
            RUNNERS,
            FATAL_SIGNALS,
            ("returns-true", "returns-false", "raises-other", "reraises"),
        ),
    )
    def test_same_signal_and_notes(
        self,
        runner: str,
        signal_type: type[BaseException],
        behavior: str,
        tmp_path: Path,
    ) -> None:
        signal = signal_type("fatal")
        outcomes: dict[str, bool | BaseException] = {
            "returns-true": True,
            "returns-false": False,
            "raises-other": RuntimeError("cleanup failed"),
            "reraises": signal,
        }
        scope = _Scope(outcomes[behavior])

        with pytest.raises(signal_type) as raised:
            _run_through(runner, signal, "step", scope, tmp_path)

        assert raised.value is signal
        assert scope.exits == [(signal_type, signal)]
        assert _notes(signal) == (
            ["resource_scope cleanup also raised RuntimeError: cleanup failed"]
            if behavior == "raises-other"
            else []
        )

    @pytest.mark.parametrize(
        ("runner", "text_error_type"), _cases("FSIG-11", QUEUE_RUNNERS, FATAL_SIGNALS)
    )
    def test_fatal_text_error_outranks_sink_error(
        self, runner: str, text_error_type: type[BaseException], tmp_path: Path
    ) -> None:
        text_error = text_error_type("no text")
        scope = _Scope(_UnreadableError(text_error))

        with pytest.raises(text_error_type) as raised:
            _run_through(runner, ValueError("sink failed"), "sink", scope, tmp_path)

        assert raised.value is text_error

    @pytest.mark.parametrize(
        ("runner", "text_error_type"),
        _cases("FSIG-12", QUEUE_RUNNERS, (RuntimeError, _NotFatal)),
    )
    def test_other_text_error_keeps_sink_error(
        self, runner: str, text_error_type: type[BaseException], tmp_path: Path
    ) -> None:
        sink_error = ValueError("sink failed")
        scope = _Scope(_UnreadableError(text_error_type("no text")))

        with pytest.raises(ValueError) as raised:
            _run_through(runner, sink_error, "sink", scope, tmp_path)

        assert raised.value is sink_error
        assert _notes(sink_error) == [UNREADABLE_NOTE]


class TestFatalSignalWhileHeartbeatStops:
    @pytest.fixture
    def interrupt_heartbeat_stop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> Callable[[BaseException], None]:
        """Raise a given signal as soon as the lease heartbeat has stopped."""
        stop = runner_module._stop_lease_heartbeat

        def install(signal: BaseException) -> None:
            def interrupted_stop(heartbeat: Any) -> None:
                stop(heartbeat)
                raise signal

            monkeypatch.setattr(
                runner_module, "_stop_lease_heartbeat", interrupted_stop
            )

        return install

    @pytest.mark.parametrize(
        ("runner", "signal_type"), _cases("ordinary", QUEUE_RUNNERS, FATAL_SIGNALS)
    )
    def test_signal_outranks_ordinary_error(
        self,
        runner: str,
        signal_type: type[BaseException],
        interrupt_heartbeat_stop: Callable[[BaseException], None],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        signal = signal_type("stop")
        provider_error = RuntimeError("provider down")

        def failing_complete(*args: object, **kwargs: object) -> None:
            raise provider_error

        monkeypatch.setattr(SqliteQueue, "complete", failing_complete)
        interrupt_heartbeat_stop(signal)
        scope = _Scope(True)

        with pytest.raises(signal_type) as raised:
            _run_through(runner, None, "step", scope, tmp_path)

        assert raised.value is signal
        assert signal.__cause__ is provider_error
        assert scope.exits == [(signal_type, signal)]

    @pytest.mark.parametrize(
        ("runner", "signal_type"), _cases("sink", QUEUE_RUNNERS, FATAL_SIGNALS)
    )
    def test_signal_outranks_sink_error_without_the_wrapper(
        self,
        runner: str,
        signal_type: type[BaseException],
        interrupt_heartbeat_stop: Callable[[BaseException], None],
        tmp_path: Path,
    ) -> None:
        signal = signal_type("stop")
        sink_error = ValueError("sink failed")
        interrupt_heartbeat_stop(signal)

        with pytest.raises(signal_type) as raised:
            _run_through(runner, sink_error, "sink", _Scope(True), tmp_path)

        assert raised.value is signal
        assert signal.__cause__ is sink_error
        assert_no_sink_wrapper(signal)

    @pytest.mark.parametrize("runner", QUEUE_RUNNERS)
    def test_first_signal_stays_primary(
        self,
        runner: str,
        interrupt_heartbeat_stop: Callable[[BaseException], None],
        tmp_path: Path,
    ) -> None:
        first = MemoryError("first")
        interrupt_heartbeat_stop(KeyboardInterrupt("second"))

        with pytest.raises(MemoryError) as raised:
            _run_through(runner, first, "step", _Scope(True), tmp_path)

        assert raised.value is first
        assert _notes(first) == [
            "lease heartbeat cleanup also raised KeyboardInterrupt: second"
        ]


class TestOrdinaryErrorInExecuteTransaction:
    @pytest.mark.parametrize(
        "error_type", _cases("FSIG-08", (RuntimeError, _NotFatal))
    )
    def test_truthy_exit_suppresses_error(
        self, error_type: type[BaseException]
    ) -> None:
        error = error_type("active")
        scope = _Scope(True)

        _execute(error, "checkpoint", scope)

        assert scope.exits == [(error_type, error)]

    @pytest.mark.parametrize(
        ("origin", "error_type", "cleanup_type"),
        [
            *_cases(
                "FSIG-09",
                ("checkpoint",),
                (RuntimeError, _NotFatal),
                (RuntimeError, KeyboardInterrupt),
            ),
            *_cases(
                "FSIG-09", ("sink",), (RuntimeError,), (RuntimeError, KeyboardInterrupt)
            ),
        ],
    )
    def test_cleanup_error_replaces_error_as_its_cause(
        self,
        origin: str,
        error_type: type[BaseException],
        cleanup_type: type[BaseException],
    ) -> None:
        # Same text on both, so only identity tells them apart.
        error = error_type("same text")
        cleanup = cleanup_type("same text")

        with pytest.raises(cleanup_type) as raised:
            _execute(error, origin, _Scope(cleanup))

        assert raised.value is cleanup
        assert cleanup.__cause__ is error

    @pytest.mark.parametrize(
        ("origin", "error_type"),
        [
            *_cases("FSIG-10", ("checkpoint",), (RuntimeError, _NotFatal)),
            *_cases("FSIG-10", ("sink",), (RuntimeError,)),
        ],
    )
    def test_reraised_error_keeps_its_cause(
        self, origin: str, error_type: type[BaseException]
    ) -> None:
        error = error_type("active")
        cause = ValueError("inner cause")
        error.__cause__ = cause

        with pytest.raises(error_type) as raised:
            _execute(error, origin, _Scope(error))

        assert raised.value is error
        assert error.__cause__ is cause
