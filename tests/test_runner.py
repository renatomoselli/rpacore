"""Tests for rpacore.runner — QueueRunSummary and after_item callback."""

from __future__ import annotations

import logging
import json
import sqlite3
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import pytest

from rpacore._json_state import JsonStateError
from rpacore._run_notifications import _RunNotifications
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.exceptions import (
    BusinessException,
    DefinitionIdentityError,
    ExecutionValidationError,
    SystemException,
)
from rpacore.persistence import list_transactions, load_transaction, save_transaction
from rpacore.logger import JsonFormatter
from rpacore.queue import (
    QueueAttemptOutcome,
    QueueItem,
    QueueLeaseLostError,
    QueueStatus,
    SqliteQueue,
)
import rpacore.persistence as persistence_module
import rpacore.runner as runner_module
import rpacore.queue as queue_module
import rpacore._sqlite_retry as sqlite_retry_module
from rpacore.runner import QueueRunSummary, run_queue_loop
from rpacore.serialization import serialize_transaction
from rpacore.step import Step
from rpacore.status import Status
from rpacore.transaction import HistoryEvent, Transaction as _Transaction
from tests.cleanup_helpers import (
    TEXT_ERROR_TYPES,
    NotFatalText,
    UnreadableCleanup,
    cleanup_notes,
)


_DEFINITION_IDENTITY = "tests.runner/v1"


@pytest.mark.parametrize("retry_business", [False, True])
@pytest.mark.parametrize("recovers", [False, True])
def test_unresolved_terminal_outcome_queue_delivery_policy(tmp_path, retry_business, recovers):
    class Reject(Step):
        def execute(self, ctx):
            raise BusinessException("rejected", code="test.business")

    class Transient(Step):
        def execute(self, ctx):
            if not recovers or ctx.transaction.retry_count == 0:
                raise SystemException("transient", code="test.system")

    queue = SqliteQueue({
        "db_path": str(tmp_path / "queue.db"), "max_retries": 1, "retry_delay": 0,
    })
    item = QueueItem(reference="outcome-policy", payload={})
    queue.add(item)
    transaction_db = str(tmp_path / "transactions.db")
    summary = run_queue_loop(
        queue=queue, engine=Engine(max_retries=1),
        build_transaction=lambda item: Transaction(
            reference=item.reference, steps=[Reject("reject", 1), Transient("transient", 2)],
        ),
        config={}, credentials=EnvCredentialProvider(), worker_id="outcome-worker",
        transaction_db_path=transaction_db,
        retry_business_failures=retry_business,
    )

    retries = int(retry_business or not recovers)
    assert summary.processed == summary.failed == 1 + retries
    assert summary.completed == summary.transition_unknown == summary.lease_lost == 0
    assert summary.retry_scheduled == retries
    assert summary.terminal_failed == 1
    attempts = queue.list_attempts(item.id)
    assert [attempt.outcome for attempt in attempts] == (
        [QueueAttemptOutcome.RETRY_SCHEDULED] * retries + [QueueAttemptOutcome.FAILED]
    )
    stored_item = queue.get_item(item.id)
    assert stored_item.status is QueueStatus.FAILED
    loaded = load_transaction(stored_item.transaction_id, transaction_db)
    assert loaded.outcome_category is (
        OutcomeCategory.BUSINESS_FAILED if recovers else OutcomeCategory.SYSTEM_FAILED
    )
    assert loaded.retry_disposition is (
        RetryDisposition.NOT_REQUESTED if recovers else RetryDisposition.RETRY_EXHAUSTED
    )
    assert loaded.failure_code == ("test.business" if recovers else "test.system")


class Transaction(_Transaction):
    """Test transaction with the suite's explicit automation identity."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("definition_identity", _DEFINITION_IDENTITY)
        super().__init__(*args, **kwargs)


# ---------------------------------------------------------------------------
# Stubs
# ---------------------------------------------------------------------------

class _FakeQueue:
    """In-memory queue stub that drains a fixed list of items."""

    def __init__(self, items: list[QueueItem]) -> None:
        self._items = list(items)
        self._claim_sequence = 0
        self._clock = _RecordingClock()
        self.completed: list[str] = []
        self.failed: list[str] = []
        self.fail_retries: list[bool] = []
        self.bindings: list[tuple[str, str, str]] = []
        self.renewals: list[tuple[str, str]] = []

    def next_item(self, worker_id: str = "") -> QueueItem | None:
        if not self._items:
            return None
        item = self._items.pop(0)
        self._claim_sequence += 1
        item.claimed_by = worker_id
        item.claim_token = f"test-claim-{self._claim_sequence}"
        return item

    def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        self.completed.append(item_id)

    def bind_transaction(
        self,
        item_id: str,
        transaction_id: str,
        *,
        claimed_by: str,
        claim_token: str,
    ) -> None:
        self.bindings.append((item_id, transaction_id, claimed_by))

    def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        self.renewals.append((item_id, claimed_by))

    def fail(
        self,
        item_id: str,
        *,
        retry: bool = True,
        claimed_by: str,
        claim_token: str,
    ) -> QueueAttemptOutcome:
        self.failed.append(item_id)
        self.fail_retries.append(retry)
        return (
            QueueAttemptOutcome.RETRY_SCHEDULED
            if retry
            else QueueAttemptOutcome.FAILED
        )


class _RecordingSqliteQueue(SqliteQueue):
    """Concrete fenced queue with the observations used by runner unit tests."""

    def __init__(
        self,
        items: list[QueueItem],
        db_path: str,
        *,
        max_retries: int = 0,
    ) -> None:
        super().__init__({"db_path": db_path, "max_retries": max_retries, "retry_delay": 0})
        self.completed: list[str] = []
        self.failed: list[str] = []
        self.fail_retries: list[bool] = []
        self.bindings: list[tuple[str, str, str]] = []
        self.renewals: list[tuple[str, str]] = []
        self._clock = _RecordingClock()
        for item in items:
            self.add(item)

    def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        super().complete(item_id, claimed_by=claimed_by, claim_token=claim_token)
        self.completed.append(item_id)

    def bind_transaction(
        self,
        item_id: str,
        transaction_id: str,
        *,
        claimed_by: str,
        claim_token: str,
    ) -> None:
        super().bind_transaction(
            item_id,
            transaction_id,
            claimed_by=claimed_by,
            claim_token=claim_token,
        )
        self.bindings.append((item_id, transaction_id, claimed_by))

    def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        super().renew_lease(item_id, claimed_by=claimed_by, claim_token=claim_token)
        self.renewals.append((item_id, claimed_by))

    def fail(
        self,
        item_id: str,
        *,
        retry: bool = True,
        claimed_by: str,
        claim_token: str,
    ) -> QueueAttemptOutcome:
        outcome = super().fail(
            item_id,
            retry=retry,
            claimed_by=claimed_by,
            claim_token=claim_token,
        )
        self.failed.append(item_id)
        self.fail_retries.append(retry)
        return outcome


def _item(ref: str) -> QueueItem:
    return QueueItem(id=ref, reference=ref, payload={})


class _SuccessStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        pass


class _BusinessFailStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise BusinessException("bad data", action=self.name)


class _SystemFailStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise SystemException("system down", action=self.name)


class _StateStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        ctx.state[self.name] = "done"


def _make_engine_with(step_cls: type[Step]) -> tuple[Engine, Transaction]:
    """Return (engine, transaction) pre-loaded with one step instance."""
    tx = Transaction(reference="T", steps=[step_cls("step", 1)])
    return Engine(), tx


_CREDS = EnvCredentialProvider()


class _RecordingClock:
    def __init__(self) -> None:
        self.sleeps: list[float] = []

    def now_utc(self) -> datetime:
        return datetime(2026, 7, 27, tzinfo=timezone.utc)

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)


def _run(
    items: list[QueueItem],
    step_cls: type[Step] = _SuccessStep,
    *,
    build_raises: BaseException | None = None,
    after_item=None,
    stop_event: threading.Event | None = None,
    retry_business_failures: bool = False,
    transaction_db_path: str | None = None,
    logger=None,
    resource_scope=None,
    on_finish=None,
) -> tuple[QueueRunSummary, _FakeQueue | _RecordingSqliteQueue]:
    """Run the queue loop with default stubs, forwarding optional runner behavior."""
    queue: _FakeQueue | _RecordingSqliteQueue
    if transaction_db_path is None:
        queue = _FakeQueue(items)
    else:
        queue = _RecordingSqliteQueue(
            items,
            str(Path(tempfile.mkdtemp(prefix="rpacore-runner-test-")) / "queue.db"),
        )

    def _build(item: QueueItem) -> Transaction:
        if build_raises is not None:
            raise build_raises
        return Transaction(reference=item.reference, steps=[step_cls("step", 1)])

    summary = run_queue_loop(
        queue=queue,
        engine=Engine(),
        build_transaction=_build,
        config={},
        credentials=_CREDS,
        worker_id="test-worker",
        after_item=after_item,
        stop_event=stop_event,
        retry_business_failures=retry_business_failures,
        transaction_db_path=transaction_db_path,
        logger=logger,
        resource_scope=resource_scope,
        on_finish=on_finish,
    )
    return summary, queue


_BOUND_RESUME_LOGGER = logging.getLogger("test.runner.bound.resume")


def _persist_bound_item(
    db_path: str, reference: str, steps: list[Step]
) -> tuple[Transaction, QueueItem]:
    """Persist an in-progress transaction and return a queue item bound to it."""
    persisted = Transaction(reference=reference, status=Status.IN_PROGRESS, steps=steps)
    save_transaction(persisted, db_path)
    item = _item(reference)
    item.transaction_id = persisted.id
    return persisted, item


def _bound_resume_setup(
    tmp_path: Path, reference: str, steps: list[Step]
) -> tuple[str, Transaction, QueueItem, _RecordingSqliteQueue]:
    """Return a transaction database, its bound item, and a queue holding the item."""
    db_path = str(tmp_path / "transactions.db")
    persisted, item = _persist_bound_item(db_path, reference, steps)
    queue = _RecordingSqliteQueue([item], str(tmp_path / "queue.db"), max_retries=3)
    return db_path, persisted, item, queue


def _resume_build(
    *step_names: str, executed: list[str] | None = None
) -> Callable[[QueueItem], Transaction]:
    """Return a build_transaction whose steps record their names when executed."""

    class RecordingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            if executed is not None:
                executed.append(self.name)

    def build(queue_item: QueueItem) -> Transaction:
        return Transaction(
            reference=queue_item.reference,
            steps=[RecordingStep(name, index) for index, name in enumerate(step_names, 1)],
        )

    return build


def _patch_resume_load(
    monkeypatch: pytest.MonkeyPatch,
    error_for_call: Callable[[int], Exception | None],
) -> list[object]:
    """Wrap the runner's transaction loader; raise ``error_for_call(n)`` on call n when not None."""
    real_load = runner_module._load_transaction_with_revision
    calls: list[object] = []

    def load(*args: Any, **kwargs: Any) -> tuple[_Transaction, int]:
        calls.append(args)
        error = error_for_call(len(calls))
        if error is not None:
            raise error
        return real_load(*args, **kwargs)

    monkeypatch.setattr(runner_module, "_load_transaction_with_revision", load)
    return calls


def _run_bound_once(
    queue: SqliteQueue,
    build_transaction: Callable[[QueueItem], Transaction],
    db_path: str,
) -> tuple[QueueRunSummary, list[tuple[_Transaction | None, Exception | None]]]:
    """Process one item with transaction persistence; return the after_item outcomes."""
    outcomes: list[tuple[_Transaction | None, Exception | None]] = []
    stop_event = threading.Event()

    def after_item(_item: QueueItem, tx: _Transaction | None, err: Exception | None) -> None:
        outcomes.append((tx, err))
        stop_event.set()

    summary = run_queue_loop(
        queue=queue,
        engine=Engine(),
        build_transaction=build_transaction,
        config={},
        credentials=_CREDS,
        worker_id="test-worker",
        transaction_db_path=db_path,
        logger=_BOUND_RESUME_LOGGER,
        after_item=after_item,
        stop_event=stop_event,
    )
    return summary, outcomes


def _resume_retry_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if record.__dict__.get("event") == "transaction_resume_retry"
    ]


@contextmanager
def _resource_scope(resources: dict[str, object] | None):
    yield resources


class _CleanupRaisingScope:
    """Scope whose error exit raises ``cleanup``."""

    def __init__(self, cleanup: BaseException) -> None:
        self._cleanup = cleanup

    def __enter__(self) -> dict[str, object]:
        return {}

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc is not None:
            raise self._cleanup
        return False


def _run_sink_with_scope(scope: _CleanupRaisingScope, sink) -> None:
    """Run one item whose transition sink raises, inside ``scope``."""
    run_queue_loop(
        queue=_FakeQueue([_item("sink")]),
        engine=Engine(),
        build_transaction=lambda item: Transaction(
            reference=item.reference, steps=[_SuccessStep("step", 1)]
        ),
        config={},
        credentials=_CREDS,
        worker_id="test-worker",
        resource_scope=scope,
        transition_sink=sink,
    )


# ---------------------------------------------------------------------------
# QueueRunSummary counts
# ---------------------------------------------------------------------------

class TestClaimContention:
    @pytest.mark.parametrize("recover", [False, True])
    def test_builtin_claim_retries_have_fixed_budget(self, tmp_path, monkeypatch, caplog, recover):
        queue = _RecordingSqliteQueue([_item("claim")], str(tmp_path / "queue.db"))
        connect = queue_module._connect
        error = sqlite3.OperationalError("database is locked")
        calls = []

        def contended_connect(path):
            calls.append(path)
            if not recover or len(calls) < 3:
                raise error
            return connect(path)

        monkeypatch.setattr(queue_module, "_connect", contended_connect)
        with caplog.at_level(logging.WARNING):
            if recover:
                item = runner_module._next_item_with_retries(
                    queue, worker_id="worker", log=logging.getLogger("test.claim"), stop_event=None,
                )
                assert item.id == "claim"
            else:
                with pytest.raises(sqlite3.OperationalError) as raised:
                    runner_module._next_item_with_retries(
                        queue, worker_id="worker", log=logging.getLogger("test.claim"), stop_event=None,
                    )
                assert raised.value is error
        assert len(calls) == 3
        assert queue._clock.sleeps == [0.05, 0.1]
        retries = [r for r in caplog.records if getattr(r, "event", None) == "queue_claim_retry"]
        assert [r.attempt for r in retries] == [1, 2]
        assert [r.retry_delay_seconds for r in retries] == [0.05, 0.1]
        assert all(r.max_attempts == 3 and r.operation == "next_item" for r in retries)
        assert all(r.worker_id == "worker" and not r.queue_item_id for r in retries)
        assert all("claim_token" not in r.__dict__ and "payload" not in r.__dict__ for r in retries)
        monkeypatch.setattr(queue_module, "_connect", connect)
        assert len(queue.list_attempts("claim")) == int(recover)
        assert queue.get_item("claim").status is (QueueStatus.IN_PROGRESS if recover else QueueStatus.PENDING)

    def test_empty_builtin_queue_does_not_retry(self, tmp_path, monkeypatch):
        queue = _RecordingSqliteQueue([], str(tmp_path / "queue.db"))
        connect = queue_module._connect
        calls = []

        def count_connect(path):
            calls.append(path)
            return connect(path)

        monkeypatch.setattr(queue_module, "_connect", count_connect)
        assert runner_module._next_item_with_retries(
            queue, worker_id="worker", log=logging.getLogger("test.claim"), stop_event=None,
        ) is None
        assert len(calls) == 1
        assert queue._clock.sleeps == []

    def test_stop_during_retry_prevents_another_claim(self, tmp_path, monkeypatch):
        queue = _RecordingSqliteQueue([_item("stop")], str(tmp_path / "queue.db"))
        stop = threading.Event()
        calls = []

        def locked(path):
            calls.append(path)
            raise sqlite3.OperationalError("database is busy")

        monkeypatch.setattr(queue_module, "_connect", locked)
        monkeypatch.setattr(queue._clock, "sleep", lambda seconds: stop.set())
        assert runner_module._next_item_with_retries(
            queue, worker_id="worker", log=logging.getLogger("test.claim"), stop_event=stop,
        ) is None
        assert len(calls) == 1

    @pytest.mark.parametrize("provider", ["custom", "subclass", "instance"])
    def test_overridden_claim_is_not_replayed(self, tmp_path, provider):
        error = sqlite3.OperationalError("database is locked")
        calls = []

        def unsafe_claim(worker_id=""):
            calls.append(worker_id)
            raise error

        class Override(SqliteQueue):
            def next_item(self, worker_id=""):
                return unsafe_claim(worker_id)

        if provider == "custom":
            queue = _FakeQueue([])
            queue.next_item = unsafe_claim
        elif provider == "subclass":
            queue = Override({"db_path": str(tmp_path / "queue.db")})
        else:
            queue = SqliteQueue({"db_path": str(tmp_path / "queue.db")})
            queue.next_item = unsafe_claim
        with pytest.raises(sqlite3.OperationalError) as raised:
            run_queue_loop(queue, Engine(), lambda item: Transaction(item.reference), {}, _CREDS)
        assert raised.value is error
        assert len(calls) == 1

    @pytest.mark.parametrize("error", [sqlite3.OperationalError("disk I/O error"), MemoryError("fatal")])
    def test_nontransient_builtin_claim_errors_are_not_retried(self, tmp_path, monkeypatch, error):
        queue = _RecordingSqliteQueue([_item("error")], str(tmp_path / "queue.db"))
        calls = []

        def fail(path):
            calls.append(path)
            raise error

        monkeypatch.setattr(queue_module, "_connect", fail)
        with pytest.raises(type(error)) as raised:
            run_queue_loop(queue, Engine(), lambda item: Transaction(item.reference), {}, _CREDS)
        assert raised.value is error
        assert len(calls) == 1
        assert queue._clock.sleeps == []

    @pytest.mark.parametrize("completed_before_abort", [0, 1])
    def test_aborted_log_and_final_summary_preserve_claim_counts(self, caplog, completed_before_abort):
        calls = 0
        error = RuntimeError("claim unavailable")

        class FailingQueue(_FakeQueue):
            def next_item(self, worker_id=""):
                nonlocal calls
                calls += 1
                if calls > completed_before_abort:
                    raise error
                return super().next_item(worker_id)

        summaries = []
        with caplog.at_level(logging.INFO), pytest.raises(RuntimeError) as raised:
            run_queue_loop(FailingQueue([_item("first")]), Engine(),
                           lambda item: Transaction(item.reference, steps=[_SuccessStep("step", 1)]),
                           {}, _CREDS, on_finish=summaries.append, logger=logging.getLogger("test.claim.lifecycle"))
        assert raised.value is error
        assert summaries == [QueueRunSummary(processed=completed_before_abort, completed=completed_before_abort)]
        terminal = [r for r in caplog.records if getattr(r, "event", "").startswith("queue_run_")]
        assert len(terminal) == 1
        assert terminal[0].event == "queue_run_aborted" and terminal[0].levelno == logging.ERROR
        assert terminal[0].processed == terminal[0].completed == completed_before_abort
        assert terminal[0].failed == 0

    @pytest.mark.parametrize("error", [KeyboardInterrupt("finish"), GeneratorExit("finish")])
    def test_propagating_finish_error_after_success_emits_abort(self, caplog, error):
        summaries = []

        def finish(summary):
            summaries.append(summary)
            raise error

        with caplog.at_level(logging.INFO), pytest.raises(type(error)) as raised:
            _run([_item("done")], on_finish=finish, logger=logging.getLogger("test.claim.lifecycle"))
        assert raised.value is error
        assert summaries == [QueueRunSummary(processed=1, completed=1)]
        assert [r.event for r in caplog.records if getattr(r, "event", "").startswith("queue_run_")] == ["queue_run_aborted"]

    @pytest.mark.parametrize("finish_type", [SystemExit, KeyboardInterrupt, GeneratorExit])
    def test_finish_error_keeps_body_failure_in_abort_traceback(self, caplog, finish_type):
        body_error = RuntimeError("synthetic body failure")
        finish_error = finish_type("synthetic finish failure")

        class BrokenQueue(_FakeQueue):
            def next_item(self, worker_id=""):
                raise body_error

        def finish(summary):
            raise finish_error

        with caplog.at_level(logging.INFO), pytest.raises(finish_type) as raised:
            run_queue_loop(
                BrokenQueue([]), Engine(), lambda item: Transaction(item.reference), {}, _CREDS,
                logger=logging.getLogger("test.claim.lifecycle"), on_finish=finish,
            )
        assert raised.value is finish_error
        assert finish_error.__context__ is body_error
        terminal = [r for r in caplog.records if getattr(r, "event", "").startswith("queue_run_")]
        assert len(terminal) == 1
        assert terminal[0].event == "queue_run_aborted" and terminal[0].levelno == logging.ERROR
        assert terminal[0].exc_info[1] is finish_error
        trace = json.loads(JsonFormatter().format(terminal[0]))["exception"]["stacktrace"]
        assert "RuntimeError: synthetic body failure" in trace
        assert f"{finish_type.__name__}: synthetic finish failure" in trace

    @pytest.mark.parametrize("fatal_type", [KeyboardInterrupt, MemoryError, SystemExit])
    def test_fatal_body_error_logs_one_abort(self, caplog, fatal_type):
        error = fatal_type("synthetic processing failure")
        with caplog.at_level(logging.INFO), pytest.raises(fatal_type) as raised:
            _run([_item("fatal")], build_raises=error, logger=logging.getLogger("test.claim.lifecycle"))
        assert raised.value is error
        terminal = [r for r in caplog.records if getattr(r, "event", "").startswith("queue_run_")]
        assert len(terminal) == 1
        assert terminal[0].event == "queue_run_aborted" and terminal[0].levelno == logging.ERROR
        assert terminal[0].exc_info[1] is error

    def test_stop_before_first_claim_logs_completion(self, caplog):
        calls = []

        class CountingQueue(_FakeQueue):
            def next_item(self, worker_id=""):
                calls.append(worker_id)
                return super().next_item(worker_id)

        stop = threading.Event()
        stop.set()
        with caplog.at_level(logging.INFO):
            summary = run_queue_loop(
                CountingQueue([_item("pending")]), Engine(), lambda item: Transaction(item.reference), {}, _CREDS,
                logger=logging.getLogger("test.claim.lifecycle"), stop_event=stop,
            )
        assert calls == [] and summary == QueueRunSummary()
        terminal = [r for r in caplog.records if getattr(r, "event", "").startswith("queue_run_")]
        assert len(terminal) == 1
        assert terminal[0].event == "queue_run_completed" and terminal[0].levelno == logging.INFO

    def test_normal_run_inside_callers_exception_handler_logs_completion(self, caplog):
        with caplog.at_level(logging.INFO):
            try:
                raise ValueError("caller handles this")
            except ValueError:
                _run([], logger=logging.getLogger("test.claim.lifecycle"))
        assert [r.event for r in caplog.records if getattr(r, "event", "").startswith("queue_run_")] == ["queue_run_completed"]

    def test_suppressed_claim_failure_logs_normal_completion(self, caplog):
        class FailingQueue(_FakeQueue):
            def next_item(self, worker_id=""):
                raise RuntimeError("suppressed by resource owner")

        @contextmanager
        def scope():
            try:
                yield {}
            except RuntimeError:
                pass

        summaries = []
        with caplog.at_level(logging.INFO):
            result = run_queue_loop(
                FailingQueue([]), Engine(), lambda item: Transaction(item.reference), {}, _CREDS,
                logger=logging.getLogger("test.claim.lifecycle"), resource_scope=scope(), on_finish=summaries.append,
            )
        assert summaries == [result] == [QueueRunSummary()]
        assert [r.event for r in caplog.records if getattr(r, "event", "").startswith("queue_run_")] == ["queue_run_completed"]


class TestQueueRunSummary:
    def test_empty_queue_returns_zero_counts(self) -> None:
        summary, _ = _run([])
        assert summary == QueueRunSummary(processed=0, completed=0, failed=0)

    def test_all_successful(self) -> None:
        summary, queue = _run([_item("a"), _item("b"), _item("c")])
        assert summary.processed == 3
        assert summary.completed == 3
        assert summary.failed == 0
        assert queue.completed == ["a", "b", "c"]
        assert queue.failed == []

    def test_business_fail_counted_as_failed(self) -> None:
        summary, queue = _run(
            [_item("a"), _item("b")],
            step_cls=_BusinessFailStep,
        )
        assert summary.processed == 2
        assert summary.completed == 0
        assert summary.failed == 2
        assert summary.terminal_failed == 2
        assert summary.retry_scheduled == 0
        assert queue.failed == ["a", "b"]
        assert queue.fail_retries == [False, False]

    def test_system_fail_retries_queue_item(self) -> None:
        summary, queue = _run(
            [_item("a"), _item("b")],
            step_cls=_SystemFailStep,
        )
        assert summary.processed == 2
        assert summary.completed == 0
        assert summary.failed == 2
        assert summary.retry_scheduled == 2
        assert summary.terminal_failed == 0
        assert queue.failed == ["a", "b"]
        assert queue.fail_retries == [True, True]

    def test_business_failures_can_use_queue_retry_policy(self) -> None:
        summary, queue = _run(
            [_item("a")],
            step_cls=_BusinessFailStep,
            retry_business_failures=True,
        )
        assert summary.processed == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert summary.retry_scheduled == 1
        assert queue.failed == ["a"]
        assert queue.fail_retries == [True]

    def test_sqlite_queue_reports_terminal_failure_after_retry_budget_is_exhausted(
        self,
        tmp_path,
    ) -> None:
        queue = _RecordingSqliteQueue(
            [_item("a")],
            str(tmp_path / "queue.db"),
            max_retries=0,
        )

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_SystemFailStep("step", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
        )

        assert summary.processed == 1
        assert summary.failed == 1
        assert summary.retry_scheduled == 0
        assert summary.terminal_failed == 1
        assert summary.transition_unknown == 0

    def test_unattested_custom_provider_transition_is_explicitly_unknown(self) -> None:
        class _UnattestedQueue(_FakeQueue):
            def fail(
                self,
                item_id: str,
                *,
                retry: bool = True,
                claimed_by: str,
                claim_token: str,
            ) -> None:
                self.failed.append(item_id)
                self.fail_retries.append(retry)

        queue = _UnattestedQueue([_item("a")])

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_BusinessFailStep("step", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
        )

        assert summary.failed == 1
        assert summary.terminal_failed == 0
        assert summary.retry_scheduled == 0
        assert summary.transition_unknown == 1

    def test_business_retry_policy_reruns_persisted_business_failure(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        attempts = 0

        class _BusinessThenSuccessStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise BusinessException("bad data", action=self.name)

        first = _item("a")
        first_summary, first_queue = _run(
            [first],
            step_cls=_BusinessThenSuccessStep,
            retry_business_failures=True,
            transaction_db_path=db_path,
        )
        retry_item = _item("a")
        retry_item.transaction_id = first_queue.get_item(first.id).transaction_id

        second_summary, second_queue = _run(
            [retry_item],
            step_cls=_BusinessThenSuccessStep,
            retry_business_failures=True,
            transaction_db_path=db_path,
        )

        assert first_summary.failed == 1
        assert first_queue.fail_retries == [True]
        assert second_summary.completed == 1
        assert second_queue.completed == ["a"]
        assert attempts == 2
        assert load_transaction(retry_item.transaction_id, db_path).status is Status.SUCCESSFUL

    def test_build_transaction_error_counted_as_failed(self) -> None:
        summary, queue = _run(
            [_item("x")],
            build_raises=RuntimeError("boom"),
        )
        assert summary.processed == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert queue.failed == ["x"]
        assert queue.fail_retries == [True]

    def test_execution_validation_error_is_terminal_queue_failure(self) -> None:
        queue = _FakeQueue([_item("invalid")])

        def _build_invalid(item: QueueItem) -> Transaction:
            return Transaction(reference=item.reference, steps=[Step("", 1)])

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=_build_invalid,
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
        )

        assert summary.processed == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert queue.failed == ["invalid"]
        assert queue.fail_retries == [False]

    def test_build_transaction_validation_error_is_terminal_queue_failure(self) -> None:
        summary, queue = _run(
            [_item("invalid")],
            build_raises=ExecutionValidationError("invalid transaction wiring"),
        )

        assert summary.failed == 1
        assert queue.failed == ["invalid"]
        assert queue.fail_retries == [False]

    def test_mixed_outcomes(self) -> None:
        queue = _FakeQueue([_item("ok"), _item("bad")])
        calls = 0

        def build(item: QueueItem) -> Transaction:
            nonlocal calls
            calls += 1
            step = _SuccessStep("step", 1) if item.reference == "ok" else _BusinessFailStep("step", 1)
            return Transaction(reference=item.reference, steps=[step])

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id="w",
        )
        assert summary.processed == 2
        assert summary.completed == 1
        assert summary.failed == 1

    def test_mixed_business_and_system_failure_retries_queue_item(self) -> None:
        queue = _FakeQueue([_item("mixed")])

        def build(item: QueueItem) -> Transaction:
            return Transaction(
                reference=item.reference,
                steps=[
                    _BusinessFailStep("validate", 1),
                    _SystemFailStep("submit", 2),
                ],
            )

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id="w",
        )

        assert summary.processed == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert queue.failed == ["mixed"]
        assert queue.fail_retries == [True]

    def test_returns_queue_run_summary_instance(self) -> None:
        summary, _ = _run([])
        assert isinstance(summary, QueueRunSummary)


# ---------------------------------------------------------------------------
# after_item callback
# ---------------------------------------------------------------------------

class TestAfterItem:
    def test_fires_once_per_item(self) -> None:
        calls: list[tuple] = []
        _run(
            [_item("a"), _item("b"), _item("c")],
            after_item=lambda item, tx, err: calls.append((item.id, tx, err)),
        )
        assert len(calls) == 3
        assert [c[0] for c in calls] == ["a", "b", "c"]

    def test_success_path_transaction_set_error_none(self) -> None:
        calls: list[tuple] = []
        _run(
            [_item("ok")],
            after_item=lambda item, tx, err: calls.append((item, tx, err)),
        )
        item, tx, err = calls[0]
        assert tx is not None
        assert tx.status is Status.SUCCESSFUL
        assert err is None

    def test_business_fail_transaction_set_error_none(self) -> None:
        """Business failures are normal paths — error should be None."""
        calls: list[tuple] = []
        _run(
            [_item("bad")],
            step_cls=_BusinessFailStep,
            after_item=lambda item, tx, err: calls.append((item, tx, err)),
        )
        item, tx, err = calls[0]
        assert tx is not None
        assert tx.status is Status.FAILED
        assert err is None

    def test_build_raises_transaction_none_error_set(self) -> None:
        calls: list[tuple] = []
        exc = RuntimeError("build failed")
        _run(
            [_item("crash")],
            build_raises=exc,
            after_item=lambda item, tx, err: calls.append((item, tx, err)),
        )
        item, tx, err = calls[0]
        assert tx is None
        assert err is exc

    def test_not_provided_loop_completes_normally(self) -> None:
        summary, _ = _run([_item("a"), _item("b")])
        assert summary.completed == 2

    def test_callback_exception_does_not_abort_loop(self) -> None:
        """A crashing after_item on a success path does not stop the loop."""
        def _bad_callback(item, tx, err):
            raise RuntimeError("callback crash")

        summary, queue = _run(
            [_item("a"), _item("b"), _item("c")],
            after_item=_bad_callback,
        )
        assert summary.processed == 3
        assert summary.completed == 3
        assert summary.failed == 0
        assert summary.callback_errors == 3
        assert queue.completed == ["a", "b", "c"]
        assert queue.failed == []

    def test_callback_exception_on_success_path_still_completes(self) -> None:
        """If after_item raises for an otherwise-successful item, the item is still
        marked complete in the queue (the automation ran). The error is counted in
        callback_errors so callers can inspect post-processing failures."""
        completed_items: list[str] = []

        def _fail_first(item, tx, err):
            if item.id == "a":
                raise RuntimeError("persist failed")
            completed_items.append(item.id)

        summary, queue = _run(
            [_item("a"), _item("b")],
            after_item=_fail_first,
        )
        assert summary.processed == 2
        assert summary.completed == 2
        assert summary.failed == 0
        assert summary.callback_errors == 1
        assert queue.completed == ["a", "b"]
        assert queue.failed == []
        assert completed_items == ["b"]

    def test_report_generation_exception_on_success_path_still_completes(self, monkeypatch) -> None:
        """Framework post-processing failures must not retry already completed work."""
        errors: list[Exception | None] = []

        def _boom_report(tx: Transaction) -> object:
            raise RuntimeError("report crash")

        monkeypatch.setattr(runner_module, "generate_report", _boom_report)

        summary, queue = _run(
            [_item("a")],
            after_item=lambda item, tx, err: errors.append(err),
        )
        assert summary.processed == 1
        assert summary.completed == 1
        assert summary.failed == 0
        assert summary.callback_errors == 0
        assert queue.completed == ["a"]
        assert queue.failed == []
        assert isinstance(errors[0], RuntimeError)
        assert str(errors[0]) == "report crash"

    def test_report_generation_error_does_not_retry_business_failure(self, monkeypatch) -> None:
        monkeypatch.setattr(
            runner_module,
            "generate_report",
            lambda transaction: (_ for _ in ()).throw(RuntimeError("report crash")),
        )

        summary, queue = _run([_item("a")], step_cls=_BusinessFailStep)

        assert summary.failed == 1
        assert summary.retry_scheduled == 0
        assert summary.terminal_failed == 1
        assert queue.fail_retries == [False]

    def test_report_generation_memory_error_propagates(self, monkeypatch) -> None:
        def _boom_report(tx: Transaction) -> object:
            raise MemoryError("out of memory")

        monkeypatch.setattr(runner_module, "generate_report", _boom_report)

        with pytest.raises(MemoryError, match="out of memory"):
            _run([_item("a")])

    def test_callback_exception_on_failure_path_still_fails(self) -> None:
        """If after_item raises for a failing item, queue.fail() is still called."""
        def _bad_callback(item, tx, err):
            raise RuntimeError("callback crash")

        summary, queue = _run(
            [_item("a"), _item("b")],
            step_cls=_BusinessFailStep,
            after_item=_bad_callback,
        )
        assert summary.processed == 2
        assert summary.completed == 0
        assert summary.failed == 2
        assert summary.callback_errors == 0
        assert queue.failed == ["a", "b"]

    def test_no_callback_errors_when_callback_succeeds(self) -> None:
        summary, _ = _run(
            [_item("a"), _item("b")],
            after_item=lambda item, tx, err: None,
        )
        assert summary.callback_errors == 0

    def test_after_item_memory_error_propagates(self) -> None:
        def _fail_callback(item, tx, err):
            raise MemoryError("out of memory")

        with pytest.raises(MemoryError, match="out of memory"):
            _run([_item("a")], after_item=_fail_callback)

    def test_after_item_runs_after_notification_before_final_transition(self) -> None:
        events: list[str] = []

        class RecordingQueue(_FakeQueue):
            def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                events.append("complete")
                super().complete(item_id, claimed_by=claimed_by, claim_token=claim_token)

        class RecordingNotifier:
            def send(self, report) -> None:
                events.append("notify")

        queue = RecordingQueue([_item("ordered")])

        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_SuccessStep("step", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            notifiers=[RecordingNotifier()],
            after_item=lambda item, tx, err: events.append("after_item"),
        )

        assert events == ["notify", "after_item", "complete"]

    def test_notifier_failure_counted_without_changing_queue_outcome(self) -> None:
        class FailingNotifier:
            def send(self, report) -> None:
                raise RuntimeError("notify failed")

        queue = _FakeQueue([_item("notify-fail")])

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_SuccessStep("step", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            notifiers=[FailingNotifier()],
        )

        assert summary.completed == 1
        assert summary.failed == 0
        assert summary.notification_errors == 1
        assert queue.completed == ["notify-fail"]
        assert queue.failed == []

    def test_after_item_runs_after_failure_notification_before_fail_transition(self) -> None:
        events: list[str] = []

        class RecordingQueue(_FakeQueue):
            def fail(
                self, item_id: str, *, retry: bool = True, claimed_by: str, claim_token: str
            ) -> None:
                events.append("fail")
                super().fail(
                    item_id,
                    retry=retry,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )

        class RecordingNotifier:
            def send(self, report) -> None:
                events.append("notify")

        queue = RecordingQueue([_item("ordered-fail")])

        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_BusinessFailStep("step", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            notifiers=[RecordingNotifier()],
            after_item=lambda item, tx, err: events.append("after_item"),
        )

        assert events == ["notify", "after_item", "fail"]

    def test_after_item_receives_transaction_but_no_resource_mapping(self) -> None:
        callback_args: list[tuple[QueueItem, Transaction | None, Exception | None]] = []

        class _UseResourceStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                assert ctx.resources["session"] == "shared"

        _run(
            [_item("resources")],
            step_cls=_UseResourceStep,
            resource_scope=_resource_scope({"session": "shared"}),
            after_item=lambda item, tx, err: callback_args.append((item, tx, err)),
        )

        item, tx, err = callback_args[0]
        assert item.id == "resources"
        assert tx is not None
        assert tx.status is Status.SUCCESSFUL
        assert err is None


# ---------------------------------------------------------------------------
# runner-managed transaction persistence
# ---------------------------------------------------------------------------

class TestRunnerManagedTransactionPersistence:
    def test_reclaim_during_notification_wait_fences_final_transition(self, tmp_path, monkeypatch):
        now = datetime(2026, 7, 27, tzinfo=timezone.utc)

        class Clock(_RecordingClock):
            def now_utc(self):
                return now

        queue = SqliteQueue({
            "db_path": str(tmp_path / "queue.db"), "lease_timeout": 30, "max_retries": 1, "retry_delay": 0,
        })
        queue._clock = Clock()
        item = _item("notification-lease-loss")
        queue.add(item)
        transaction_db = str(tmp_path / "transactions.db")
        transaction = Transaction(reference=item.reference, steps=[_SuccessStep("step", 1)])
        replacements = []
        waits = []
        sends = []
        # Keep renewal scheduling out of the deterministic clock advance.
        monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 3600.0)

        def wait(seconds):
            nonlocal now
            waits.append(seconds)
            now += timedelta(seconds=31)
            replacement = queue.next_item("worker-b")
            assert replacement is not None
            replacements.append(replacement)

        monkeypatch.setattr("time.sleep", wait)

        class TransientNotifier:
            def send(self, report):
                sends.append(report)
                if len(sends) == 1:
                    raise TimeoutError("synthetic notification timeout")

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: transaction,
            config={},
            credentials=_CREDS,
            worker_id="worker-a",
            notifiers=[TransientNotifier()],
            transaction_db_path=transaction_db,
        )

        assert waits == [1]
        assert len(sends) == 2
        assert summary == QueueRunSummary(processed=1, failed=1, lease_lost=1)
        stored = queue.get_item(item.id)
        assert stored is not None
        assert stored.status is QueueStatus.IN_PROGRESS
        assert stored.claimed_by == "worker-b"
        assert stored.claim_token == replacements[0].claim_token
        assert stored.retry_count == 1
        assert stored.transaction_id == transaction.id
        attempts = queue.list_attempts(item.id)
        assert [attempt.outcome for attempt in attempts] == [QueueAttemptOutcome.LEASE_EXPIRED, None]
        durable = load_transaction(transaction.id, transaction_db)
        assert durable.status is durable.steps[0].status is Status.SUCCESSFUL
        assert durable.retry_count == 0

    @pytest.mark.parametrize("step_cls", [_SuccessStep, _BusinessFailStep])
    @pytest.mark.parametrize("notification_result", ["recovered", "exhausted", "wait_failed"])
    def test_notification_retry_preserves_durable_outcome(
        self, tmp_path, monkeypatch, step_cls, notification_result
    ) -> None:
        queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "max_retries": 0})
        item = _item("notification-retry")
        queue.add(item)
        transaction_db = str(tmp_path / "transactions.db")
        transaction = Transaction(reference=item.reference, steps=[step_cls("step", 1)])
        expected_status = Status.SUCCESSFUL if step_cls is _SuccessStep else Status.FAILED
        checkpoints = []
        waits = []

        def wait(seconds):
            waits.append(seconds)
            if notification_result == "wait_failed":
                raise OSError("synthetic wait failure")

        monkeypatch.setattr("time.sleep", wait)

        class TransientNotifier:
            def send(self, report):
                checkpoint = load_transaction(transaction.id, transaction_db)
                assert checkpoint.status is expected_status
                checkpoints.append(serialize_transaction(checkpoint))
                report.metadata["notification_mutation"] = True
                if notification_result != "recovered" or len(checkpoints) < 2:
                    raise TimeoutError("synthetic notification timeout")

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: transaction,
            config={},
            credentials=_CREDS,
            worker_id="retry-proof",
            notifiers=[TransientNotifier()],
            transaction_db_path=transaction_db,
        )

        expected_attempts = {"recovered": 2, "exhausted": 3, "wait_failed": 1}[notification_result]
        assert len(checkpoints) == expected_attempts
        assert waits == ([1, 2] if notification_result == "exhausted" else [1])
        assert summary.processed == 1
        assert summary.completed == int(step_cls is _SuccessStep)
        assert summary.failed == int(step_cls is _BusinessFailStep)
        assert summary.notification_errors == int(notification_result != "recovered")
        assert summary.persistence_errors == summary.lease_lost == summary.retry_scheduled == 0
        stored = load_transaction(transaction.id, transaction_db)
        assert stored.status is expected_status
        assert stored.steps[0].status is expected_status
        assert stored.retry_count == 0
        assert stored.metadata == {}
        assert all(checkpoint == serialize_transaction(stored) for checkpoint in checkpoints)
        assert serialize_transaction(transaction) == serialize_transaction(stored)
        queued = queue.get_item(item.id)
        assert queued is not None
        assert queued.transaction_id == transaction.id
        assert queued.status is (QueueStatus.SUCCESSFUL if step_cls is _SuccessStep else QueueStatus.FAILED)
        assert queued.retry_count == int(step_cls is _BusinessFailStep)
        attempts = queue.list_attempts(item.id)
        assert len(attempts) == 1
        assert attempts[0].outcome is (
            QueueAttemptOutcome.SUCCESSFUL if step_cls is _SuccessStep else QueueAttemptOutcome.FAILED
        )

    def test_transaction_database_requires_complete_checkpoint_provider(self, tmp_path) -> None:
        queue = _FakeQueue([_item("incomplete-provider")])
        queue.bind_transaction = None  # type: ignore[assignment]
        transaction_db = tmp_path / "transactions.db"
        with pytest.raises(TypeError, match=r"missing: bind_transaction"):
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(reference=item.reference),
                config={},
                credentials=_CREDS,
                transaction_db_path=str(transaction_db),
            )
        assert not transaction_db.exists()
        assert [item.id for item in queue._items] == ["incomplete-provider"]

    def test_successful_transaction_saved_without_after_item(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")

        summary, queue = _run([_item("ok")], transaction_db_path=db_path)

        assert summary == QueueRunSummary(processed=1, completed=1, failed=0)
        assert queue.completed == ["ok"]
        transactions = list_transactions(db_path=db_path)
        assert len(transactions) == 1
        assert transactions[0].reference == "ok"
        assert transactions[0].status is Status.SUCCESSFUL
        assert transactions[0].steps[0].status is Status.SUCCESSFUL

    def test_failed_transaction_saved_without_after_item(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")

        summary, queue = _run(
            [_item("bad")],
            step_cls=_BusinessFailStep,
            transaction_db_path=db_path,
        )

        assert summary == QueueRunSummary(
            processed=1,
            completed=0,
            failed=1,
            terminal_failed=1,
        )
        assert queue.failed == ["bad"]
        transactions = list_transactions(db_path=db_path)
        assert len(transactions) == 1
        assert transactions[0].reference == "bad"
        assert transactions[0].status is Status.FAILED
        assert transactions[0].steps[0].status is Status.FAILED
        assert isinstance(transactions[0].steps[0].exceptions[0], BusinessException)

    def test_callback_failure_does_not_prevent_persistence(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")

        def _bad_callback(item, tx, err):
            raise RuntimeError("callback failed")

        summary, queue = _run(
            [_item("ok")],
            after_item=_bad_callback,
            transaction_db_path=db_path,
        )

        assert summary.callback_errors == 1
        assert summary.persistence_errors == 0
        assert queue.completed == ["ok"]
        transactions = list_transactions(db_path=db_path)
        assert len(transactions) == 1
        assert transactions[0].reference == "ok"

    def test_checkpoint_failure_is_counted_logged_and_prevents_completion(self, monkeypatch, caplog) -> None:
        def _fail_save(
            transaction: Transaction, *, expected_revision: int, **kwargs
        ) -> int:
            if transaction.history:
                raise RuntimeError("sqlite locked")
            return expected_revision + 1

        monkeypatch.setattr(runner_module, "_save_queue_transaction_fenced", _fail_save)
        logger = logging.getLogger("test.runner.persistence")

        with caplog.at_level(logging.ERROR, logger=logger.name):
            summary, queue = _run([_item("ok")], transaction_db_path="broken.db", logger=logger)

        assert summary.persistence_errors == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert queue.completed == []
        assert queue.failed == ["ok"]
        assert queue.fail_retries == [True]
        assert any(
            record.__dict__.get("event") == "transaction_checkpoint_error"
            and record.__dict__.get("queue_item_id") == "ok"
            and record.__dict__.get("transaction_reference") == "ok"
            for record in caplog.records
        )

    def test_transient_sqlite_persistence_failure_is_retried(self, monkeypatch, caplog) -> None:
        attempts: list[str] = []
        logger = logging.getLogger("test.runner.sqlite.retry")

        def _save_after_two_failures(
            transaction: Transaction, *, expected_revision: int, **kwargs
        ) -> int:
            attempts.append(transaction.reference)
            if len(attempts) < 3:
                raise sqlite3.OperationalError("database is locked")
            return expected_revision + 1

        monkeypatch.setattr(
            runner_module,
            "_save_queue_transaction_fenced",
            _save_after_two_failures,
        )
        with caplog.at_level(logging.WARNING, logger=logger.name):
            summary, queue = _run(
                [_item("ok")],
                transaction_db_path="transactions.db",
                logger=logger,
            )

        assert summary.persistence_errors == 0
        assert queue.completed == ["ok"]
        assert attempts == ["ok", "ok", "ok", "ok", "ok", "ok", "ok"]
        assert queue._clock.sleeps == [0.05, 0.1]
        assert [
            record.__dict__.get("retry_delay_seconds")
            for record in caplog.records
            if record.__dict__.get("event") == "transaction_initial_persistence_retry"
        ] == [0.05, 0.1]

    def test_non_transient_sqlite_persistence_failure_is_not_retried(self, monkeypatch) -> None:
        attempts: list[str] = []

        def _fail_with_non_transient_operational_error(
            transaction: Transaction,
            **kwargs,
        ) -> None:
            attempts.append(transaction.reference)
            raise sqlite3.OperationalError("disk I/O error")

        monkeypatch.setattr(
            runner_module,
            "_save_queue_transaction_fenced",
            _fail_with_non_transient_operational_error,
        )
        summary, queue = _run([_item("ok")], transaction_db_path="transactions.db")

        assert summary.persistence_errors == 1
        assert queue.failed == ["ok"]
        assert queue.fail_retries == [True]
        assert attempts == ["ok"]
        assert queue._clock.sleeps == []

    def test_complete_transition_retries_transient_sqlite_lock(self, monkeypatch) -> None:
        class LockedCompleteQueue(_FakeQueue):
            def __init__(self, items: list[QueueItem]) -> None:
                super().__init__(items)
                self.complete_attempts = 0

            def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                self.complete_attempts += 1
                if self.complete_attempts < 3:
                    raise sqlite3.OperationalError("database is locked")
                super().complete(item_id, claimed_by=claimed_by, claim_token=claim_token)

        queue = LockedCompleteQueue([_item("ok")])

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_SuccessStep("step", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
        )

        assert summary.completed == 1
        assert queue.complete_attempts == 3
        assert queue.completed == ["ok"]
        assert queue._clock.sleeps == [0.05, 0.1]

    def test_fail_transition_retries_transient_sqlite_lock(self, monkeypatch) -> None:
        class LockedFailQueue(_FakeQueue):
            def __init__(self, items: list[QueueItem]) -> None:
                super().__init__(items)
                self.fail_attempts = 0

            def fail(
                self, item_id: str, *, retry: bool = True, claimed_by: str, claim_token: str
            ) -> None:
                self.fail_attempts += 1
                if self.fail_attempts < 3:
                    raise sqlite3.OperationalError("database is busy")
                super().fail(
                    item_id,
                    retry=retry,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )

        queue = LockedFailQueue([_item("bad")])

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_SystemFailStep("step", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
        )

        assert summary.failed == 1
        assert queue.fail_attempts == 3
        assert queue.failed == ["bad"]
        assert queue.fail_retries == [True]
        assert queue._clock.sleeps == [0.05, 0.1]

    def test_non_transient_complete_transition_failure_is_loud(self, monkeypatch) -> None:
        class BrokenCompleteQueue(_FakeQueue):
            def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                raise sqlite3.OperationalError("disk I/O error")

        queue = BrokenCompleteQueue([_item("ok")])

        with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_SuccessStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="test-worker",
            )

        assert queue.completed == []
        assert queue._clock.sleeps == []

    def test_heartbeat_memory_error_propagates_to_main_thread(self, monkeypatch) -> None:
        class MemoryErrorRenewQueue(_FakeQueue):
            lease_timeout = 1

            def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                raise MemoryError("heartbeat exhausted memory")

        monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.01)
        queue = MemoryErrorRenewQueue([_item("memory")])

        class _WaitStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                deadline = time.monotonic() + 1
                while time.monotonic() < deadline:
                    time.sleep(0.01)

        with pytest.raises(MemoryError, match="heartbeat exhausted memory"):
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_WaitStep("wait", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="test-worker",
            )

    def test_heartbeat_clock_sleep_memory_error_propagates_to_main_thread(self, monkeypatch) -> None:
        class LockedRenewQueue(_FakeQueue):
            lease_timeout = 1

            def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                raise sqlite3.OperationalError("database is locked")

        class _FatalSleepClock(_RecordingClock):
            def sleep(self, seconds: float) -> None:
                raise MemoryError("clock sleep exhausted memory")

        monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.01)
        queue = LockedRenewQueue([_item("memory")])
        queue._clock = _FatalSleepClock()

        class _WaitStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                deadline = time.monotonic() + 1
                while time.monotonic() < deadline:
                    time.sleep(0.01)

        with pytest.raises(MemoryError, match="clock sleep exhausted memory"):
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_WaitStep("wait", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="test-worker",
            )

    def test_complete_transition_memory_error_propagates(self) -> None:
        class MemoryErrorCompleteQueue(_FakeQueue):
            def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                raise MemoryError("complete exhausted memory")

        with pytest.raises(MemoryError, match="complete exhausted memory"):
            run_queue_loop(
                queue=MemoryErrorCompleteQueue([_item("ok")]),
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_SuccessStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="test-worker",
            )

    def test_fail_transition_memory_error_propagates(self) -> None:
        class MemoryErrorFailQueue(_FakeQueue):
            def fail(
                self, item_id: str, *, retry: bool = True, claimed_by: str, claim_token: str
            ) -> None:
                raise MemoryError("fail exhausted memory")

        with pytest.raises(MemoryError, match="fail exhausted memory"):
            run_queue_loop(
                queue=MemoryErrorFailQueue([_item("bad")]),
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_SystemFailStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="test-worker",
            )

    def test_persistence_memory_error_propagates(self, monkeypatch) -> None:
        def _fail_save(transaction: Transaction, **kwargs) -> None:
            raise MemoryError("out of memory")

        monkeypatch.setattr(runner_module, "_save_queue_transaction_fenced", _fail_save)

        with pytest.raises(MemoryError, match="out of memory"):
            _run([_item("ok")], transaction_db_path="transactions.db")

    def test_checkpoint_failure_visible_to_after_item_and_fails_queue_item(self, monkeypatch) -> None:
        def _fail_save(
            transaction: Transaction, *, expected_revision: int, **kwargs
        ) -> int:
            if transaction.history:
                raise RuntimeError("write failed")
            return expected_revision + 1

        errors: list[Exception | None] = []
        monkeypatch.setattr(runner_module, "_save_queue_transaction_fenced", _fail_save)

        summary, queue = _run(
            [_item("ok")],
            after_item=lambda item, tx, err: errors.append(err),
            transaction_db_path="transactions.db",
        )

        assert summary.persistence_errors == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert queue.completed == []
        assert queue.failed == ["ok"]
        assert queue.fail_retries == [True]
        assert isinstance(errors[0], RuntimeError)
        assert str(errors[0]) == "write failed"

    def test_success_checkpoint_error_retries_when_success_was_not_durable(
        self,
        monkeypatch,
        tmp_path,
    ) -> None:
        db_path = str(tmp_path / "transactions.db")
        real_save_transaction = runner_module._save_queue_transaction_fenced

        def _fail_after_success(transaction: Transaction, **kwargs) -> int:
            if (
                transaction.history
                and transaction.history[-1].event == "step_succeeded"
            ):
                raise RuntimeError("write failed")
            return real_save_transaction(transaction, **kwargs)

        monkeypatch.setattr(
            runner_module,
            "_save_queue_transaction_fenced",
            _fail_after_success,
        )

        summary, queue = _run([_item("ok")], transaction_db_path=db_path)

        assert summary.persistence_errors == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert queue.completed == []
        assert queue.failed == ["ok"]
        assert queue.fail_retries == [True]

    def test_checkpoint_validation_error_fails_without_queue_retry(
        self,
        tmp_path,
    ) -> None:
        queue = SqliteQueue(
            {
                "db_path": str(tmp_path / "queue.db"),
                "max_retries": 3,
            }
        )
        item = QueueItem(reference="invalid-checkpoint", payload={})
        queue.add(item)
        transaction_db = str(tmp_path / "transactions.db")
        executions = 0

        class _InvalidMetadataStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                nonlocal executions
                executions += 1
                ctx.transaction.metadata["client"] = object()

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queue_item: Transaction(
                reference=queue_item.reference,
                steps=[_InvalidMetadataStep("invalid", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            transaction_db_path=transaction_db,
        )

        stored = queue.get_item(item.id)
        assert stored is not None
        assert summary.processed == 1
        assert summary.failed == 1
        assert summary.persistence_errors == 1
        assert executions == 1
        assert stored.status is QueueStatus.FAILED
        assert stored.retry_count == 1
        assert stored.transaction_id
        durable = load_transaction(stored.transaction_id, transaction_db)
        assert durable.status is Status.IN_PROGRESS
        assert durable.steps[0].status is Status.IN_PROGRESS
        assert durable.metadata == {}
        assert durable.history[-1].event is HistoryEvent.STEP_STARTED

    def test_checkpoint_retry_decision_uses_durable_skipped_history(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        tx = Transaction(reference="skip")
        tx.append_history(HistoryEvent.STEP_SKIPPED)
        save_transaction(tx, db_path)

        assert runner_module._checkpoint_failure_allows_queue_retry(tx, db_path=db_path) is True

    def test_checkpoint_retry_decision_uses_newer_in_memory_history(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        tx = Transaction(reference="checkpoint")
        tx.append_history(HistoryEvent.STEP_SUCCEEDED)
        save_transaction(tx, db_path)
        tx.append_history(HistoryEvent.STEP_SUCCEEDED)

        assert runner_module._checkpoint_failure_allows_queue_retry(tx, db_path=db_path) is True

    def test_checkpoint_retry_decision_allows_retry_when_durable_state_unreadable(
        self,
        monkeypatch,
    ) -> None:
        tx = Transaction(reference="ok")
        tx.append_history(HistoryEvent.STEP_SUCCEEDED)

        def fail_load(transaction_id: str, db_path: str) -> Transaction:
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(runner_module, "load_transaction", fail_load)

        assert runner_module._checkpoint_failure_allows_queue_retry(tx, db_path="tx.db") is True

    def test_business_failure_checkpoint_error_fails_without_queue_retry(self, monkeypatch) -> None:
        def _fail_save(
            transaction: Transaction, *, expected_revision: int, **kwargs
        ) -> int:
            if transaction.steps[0].status is Status.FAILED:
                raise RuntimeError("write failed")
            return expected_revision + 1

        errors: list[Exception | None] = []
        monkeypatch.setattr(runner_module, "_save_queue_transaction_fenced", _fail_save)

        summary, queue = _run(
            [_item("bad")],
            step_cls=_BusinessFailStep,
            after_item=lambda item, tx, err: errors.append(err),
            transaction_db_path="transactions.db",
        )

        assert summary.persistence_errors == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert queue.failed == ["bad"]
        assert queue.fail_retries == [False]
        assert isinstance(errors[0], RuntimeError)

    def test_runner_checkpoints_successful_step_before_later_failure(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        queue = _RecordingSqliteQueue(
            [_item("checkpoint")],
            str(tmp_path / "queue.db"),
        )

        def build(item: QueueItem) -> Transaction:
            return Transaction(
                reference=item.reference,
                steps=[_StateStep("first", 1), _SystemFailStep("second", 2)],
            )

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            transaction_db_path=db_path,
        )

        loaded = list_transactions(db_path)[0]
        assert summary.failed == 1
        assert queue.failed == ["checkpoint"]
        assert loaded.steps[0].status is Status.SUCCESSFUL
        assert loaded.steps[1].status is Status.FAILED
        assert loaded.state == {"first": "done"}

    def test_reclaimed_same_label_fences_runner_checkpoint(
        self,
        monkeypatch,
        tmp_path,
    ) -> None:
        queue_db = str(tmp_path / "queue.db")
        transaction_db = str(tmp_path / "transactions.db")
        queue = SqliteQueue(
            {"db_path": queue_db, "lease_timeout": 1, "max_retries": 1, "retry_delay": 0}
        )
        item = QueueItem(reference="same-label-runner", payload={})
        queue.add(item)
        replacement_tokens: list[str] = []
        monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 10.0)

        class ReclaimDuringStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                conn = sqlite3.connect(queue_db)
                try:
                    conn.execute(
                        "UPDATE queue_items SET claimed_at = datetime('now', '-10 seconds') "
                        "WHERE id = ?",
                        (item.id,),
                    )
                    conn.commit()
                finally:
                    conn.close()
                replacement = queue.next_item("shared-worker")
                assert replacement is not None
                replacement_tokens.append(replacement.claim_token)
                ctx.state["stale-write"] = True

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queue_item: Transaction(
                reference=queue_item.reference,
                steps=[ReclaimDuringStep("reclaim", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="shared-worker",
            transaction_db_path=transaction_db,
        )

        stored = queue.get_item(item.id)
        assert stored is not None
        assert summary == QueueRunSummary(processed=1, failed=1, lease_lost=1)
        assert stored.status is QueueStatus.IN_PROGRESS
        assert stored.claim_token == replacement_tokens[0]
        durable = load_transaction(stored.transaction_id, transaction_db)
        assert "stale-write" not in durable.state
        assert durable.steps[0].status is Status.IN_PROGRESS

    def test_initial_transaction_is_persisted_and_bound_before_step_execution(self, monkeypatch, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        events: list[str] = []

        class BindingQueue(_RecordingSqliteQueue):
            def bind_transaction(self, *args, **kwargs) -> None:
                raise AssertionError("persisted initialization must bypass binding overrides")

        item = _item("ordered")
        queue = BindingQueue([item], str(tmp_path / "queue.db"))
        real_save = runner_module._save_queue_transaction_fenced

        def observe_initial(transaction, **kwargs):
            revision = real_save(transaction, **kwargs)
            if kwargs.get("initial"):
                loaded = load_transaction(transaction.id, db_path, readonly=True)
                assert loaded.status is Status.PENDING
                assert loaded.history == []
                assert queue.get_item(item.id).transaction_id == transaction.id
                events.append("bound")
            return revision

        monkeypatch.setattr(runner_module, "_save_queue_transaction_fenced", observe_initial)

        class RecordingStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                assert queue.get_item(item.id).transaction_id == ctx.transaction.id
                events.append("execute")

        summary = run_queue_loop(
            queue=queue, engine=Engine(),
            build_transaction=lambda queue_item: Transaction(
                reference=queue_item.reference, steps=[RecordingStep("record", 1)]),
            config={}, credentials=_CREDS, worker_id="test-worker", transaction_db_path=db_path,
        )
        assert summary.completed == 1
        assert events == ["bound", "execute"]
        assert queue.bindings == []

    def test_initial_persistence_and_binding_share_one_operation_lock(self, tmp_path) -> None:
        class CountingLock:
            def __init__(self) -> None:
                self.acquisitions = 0

            def __enter__(self) -> None:
                self.acquisitions += 1

            def __exit__(self, exc_type, exc_value, traceback) -> None:
                pass

        queue = _RecordingSqliteQueue(
            [_item("initial-operation-lock")],
            str(tmp_path / "queue.db"),
        )
        item = queue.next_item("test-worker")
        assert item is not None
        operation_lock = CountingLock()

        transaction, revision, _consume_owed = runner_module._transaction_for_queue_item(
            queue,
            item,
            lambda queue_item: Transaction(reference=queue_item.reference),
            transaction_db_path=str(tmp_path / "transactions.db"),
            retry_business_failures=False,
            worker_id="test-worker",
            log=logging.getLogger("test.runner.initial-operation-lock"),
            summary=QueueRunSummary(),
            operation_lock=operation_lock,
        )

        assert operation_lock.acquisitions == 1
        assert transaction.id == item.transaction_id
        assert revision == 1

    def test_initial_write_failure_rolls_back_under_operation_lock(self, monkeypatch, tmp_path) -> None:
        import rpacore.persistence as persistence
        lock = threading.RLock()
        real_write = persistence._write_transaction_rows

        def write_then_fail(*args, **kwargs):
            assert lock._is_owned()
            real_write(*args, **kwargs)
            raise RuntimeError("write failed")

        monkeypatch.setattr(persistence, "_write_transaction_rows", write_then_fail)
        transaction_db = str(tmp_path / "transactions.db")
        queue = _RecordingSqliteQueue([_item("write-failure")], str(tmp_path / "queue.db"))
        item = queue.next_item("test-worker")
        summary = QueueRunSummary()
        with pytest.raises(runner_module._CheckpointError, match="write failed"):
            runner_module._transaction_for_queue_item(
                queue, item, lambda item: Transaction(reference=item.reference),
                transaction_db_path=transaction_db, retry_business_failures=False,
                worker_id="test-worker", log=logging.getLogger(__name__),
                summary=summary, operation_lock=lock,
            )
        assert summary.persistence_errors == 1
        assert item.transaction_id == ""
        assert queue.get_item(item.id).transaction_id == ""
        assert list_transactions(transaction_db, readonly=True) == []

    @pytest.mark.parametrize(
        ("case", "expected_error"),
        [
            ("wiring", "transaction.reference"),
            ("state", "transaction.state['client']"),
            ("arguments", "arguments['ids']"),
            ("identity", "definition_identity must be a non-empty str"),
            ("status", "queue transaction.status must be pending"),
            ("history", "queue transaction.history must be empty"),
        ],
    )
    def test_invalid_initial_transaction_fails_without_write_bind_or_retry(
        self,
        tmp_path,
        case: str,
        expected_error: str,
    ) -> None:
        transaction_db = tmp_path / "transactions.db"
        queue = SqliteQueue(
            {
                "db_path": str(tmp_path / "queue.db"),
                "max_retries": 3,
            }
        )
        item = QueueItem(reference=f"invalid-{case}", payload={})
        queue.add(item)
        build_count = 0
        after_items: list[tuple[Transaction | None, Exception | None]] = []

        def build(_: QueueItem) -> Transaction:
            nonlocal build_count
            build_count += 1
            if case == "wiring":
                return Transaction(reference="")
            if case == "identity":
                return _Transaction(reference="unidentified")
            if case == "state":
                return Transaction(
                    reference="invalid-state",
                    state={"client": object()},
                )
            if case == "status":
                transaction = Transaction(reference="invalid-status")
                transaction.status = Status.IN_PROGRESS
                return transaction
            if case == "history":
                transaction = Transaction(reference="invalid-history")
                transaction.append_history(HistoryEvent.TRANSACTION_STARTED)
                return transaction
            return Transaction(
                reference="invalid-arguments",
                steps=[Step("submit", 1, arguments={"ids": (1, 2)})],
            )

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            transaction_db_path=str(transaction_db),
            after_item=lambda _item, transaction, error: after_items.append(
                (transaction, error)
            ),
        )

        stored = queue.get_item(item.id)
        assert stored is not None
        assert summary.processed == 1
        assert summary.failed == 1
        assert summary.persistence_errors == 0
        assert build_count == 1
        assert stored.status is QueueStatus.FAILED
        assert stored.retry_count == 1
        assert stored.transaction_id == ""
        assert transaction_db.exists()
        assert list_transactions(str(transaction_db)) == []
        assert after_items[0][0] is None
        assert expected_error in str(after_items[0][1])

    def test_initial_lease_loss_stops_without_write_or_transition(self, tmp_path) -> None:
        transaction_db = str(tmp_path / "transactions.db")
        queue = _RecordingSqliteQueue([_item("initial-lease-loss")], str(tmp_path / "queue.db"), max_retries=1)
        replacement_tokens = []

        def build(item):
            conn = sqlite3.connect(queue.db_path)
            with conn:
                conn.execute("UPDATE queue_items SET claimed_at = '2000-01-01T00:00:00+00:00'")
            conn.close()
            replacement = queue.next_item("test-worker")
            replacement_tokens.append(replacement.claim_token)
            return Transaction(reference=item.reference, steps=[_SuccessStep("step", 1)])

        summary = run_queue_loop(
            queue, Engine(), build, {}, _CREDS, worker_id="test-worker",
            transaction_db_path=transaction_db,
            after_item=lambda *args: pytest.fail("stale worker must skip callbacks"),
        )
        stored = queue.get_item("initial-lease-loss")
        assert summary == QueueRunSummary(processed=1, failed=1, lease_lost=1)
        assert stored.status is QueueStatus.IN_PROGRESS
        assert stored.claim_token == replacement_tokens[0]
        assert stored.transaction_id == ""
        assert queue.failed == []
        assert list_transactions(transaction_db, readonly=True) == []

    @pytest.mark.parametrize("signal", [MemoryError, KeyboardInterrupt, SystemExit])
    def test_initial_fatal_write_rolls_back_and_joins_heartbeat(self, monkeypatch, tmp_path, signal) -> None:
        import rpacore.persistence as persistence
        real_write = persistence._write_transaction_rows
        heartbeats = []
        real_start = runner_module._start_lease_heartbeat

        def observe_start(*args, **kwargs):
            heartbeat = real_start(*args, **kwargs)
            heartbeats.append(heartbeat)
            return heartbeat

        def write_then_fail(*args, **kwargs):
            real_write(*args, **kwargs)
            raise signal("initial write fatal")

        monkeypatch.setattr(persistence, "_write_transaction_rows", write_then_fail)
        monkeypatch.setattr(runner_module, "_start_lease_heartbeat", observe_start)
        queue = _RecordingSqliteQueue([_item("fatal")], str(tmp_path / "queue.db"))
        db_path = str(tmp_path / "transactions.db")
        with pytest.raises(signal, match="initial write fatal"):
            run_queue_loop(queue, Engine(), lambda item: Transaction(item.reference), {}, _CREDS,
                           worker_id="test-worker", transaction_db_path=db_path)
        assert queue.completed == queue.failed == []
        assert queue.get_item("fatal").transaction_id == ""
        assert list_transactions(db_path, readonly=True) == []
        assert len(heartbeats) == 1
        assert not heartbeats[0].thread.is_alive()

    @pytest.mark.parametrize("invalid_id", ["duplicate", "blank"])
    def test_initial_id_validation_reaches_callback_without_retry_or_mutation(self, tmp_path, invalid_id) -> None:
        db_path = str(tmp_path / "transactions.db")
        existing = Transaction("existing", state={"retained": True}, metadata={"retained": True},
                               steps=[_SuccessStep("retained", 1)])
        save_transaction(existing, db_path)
        before = Path(db_path).read_bytes()
        queue = _RecordingSqliteQueue([_item("invalid-id")], str(tmp_path / "queue.db"), max_retries=3)
        callbacks = []
        executed = []
        class RecordingStep(Step):
            def execute(self, ctx):
                executed.append(True)
        transaction_id = existing.id if invalid_id == "duplicate" else ""
        summary = run_queue_loop(
            queue, Engine(), lambda item: Transaction(item.reference, id=transaction_id,
                                                      steps=[RecordingStep("step", 1)]),
            {}, _CREDS, worker_id="test-worker", transaction_db_path=db_path,
            after_item=lambda item, transaction, error: callbacks.append((item.id, transaction, error)),
        )
        assert summary.terminal_failed == 1
        assert summary.persistence_errors == 1
        assert queue.fail_retries == [False]
        assert queue.get_item("invalid-id").transaction_id == ""
        assert executed == []
        assert len(callbacks) == 1
        item_id, transaction, error = callbacks[0]
        assert item_id == "invalid-id" and transaction is None
        assert isinstance(error, Exception)
        assert isinstance(error.__cause__, ExecutionValidationError)
        assert Path(db_path).read_bytes() == before
        assert serialize_transaction(load_transaction(existing.id, db_path, readonly=True)) == serialize_transaction(existing)
        assert [transaction.id for transaction in list_transactions(db_path, readonly=True)] == [existing.id]

    def test_initial_transaction_persistence_failure_retries_without_binding(
        self,
        monkeypatch,
        tmp_path,
    ) -> None:
        db_path = str(tmp_path / "transactions.db")
        errors: list[Exception | None] = []

        def _fail_initial_save(transaction: Transaction, **kwargs) -> None:
            raise RuntimeError("initial save failed")

        monkeypatch.setattr(
            runner_module,
            "_save_queue_transaction_fenced",
            _fail_initial_save,
        )

        summary, queue = _run(
            [_item("initial-save-fail")],
            transaction_db_path=db_path,
            after_item=lambda item, tx, err: errors.append(err),
        )

        assert summary.failed == 1
        assert summary.persistence_errors == 1
        assert queue.failed == ["initial-save-fail"]
        assert queue.fail_retries == [True]
        assert queue.bindings == []
        assert list_transactions(db_path) == []
        assert errors
        assert "initial save failed" in str(errors[0])

    @pytest.mark.parametrize("recover", [False, True])
    def test_initial_atomic_write_retries_transient_lock_boundedly(self, monkeypatch, tmp_path, recover) -> None:
        import rpacore.persistence as persistence
        real_write = persistence._write_transaction_rows
        attempts = []

        def write_then_lock(*args, **kwargs):
            revision = real_write(*args, **kwargs)
            if not kwargs.get("expected_revision"):
                attempts.append(revision)
                if not recover or len(attempts) < 3:
                    raise sqlite3.OperationalError("database is locked")
            return revision

        monkeypatch.setattr(persistence, "_write_transaction_rows", write_then_lock)
        queue = _RecordingSqliteQueue([_item("initial-lock")], str(tmp_path / "queue.db"))
        db_path = str(tmp_path / "transactions.db")
        summary = run_queue_loop(queue, Engine(), lambda item: Transaction(item.reference), {}, _CREDS,
                                 worker_id="test-worker", transaction_db_path=db_path)
        assert attempts == [1, 1, 1]
        assert queue._clock.sleeps == [0.05, 0.1]
        assert summary.completed == int(recover)
        assert summary.persistence_errors == int(not recover)
        assert bool(queue.get_item("initial-lock").transaction_id) is recover
        assert len(list_transactions(db_path, readonly=True)) == int(recover)
        if not recover:
            assert queue.fail_retries == [True]

    def test_sqlite_retry_helper_logs_shape_and_delay(self, monkeypatch, caplog) -> None:
        clock = _RecordingClock()
        logger = logging.getLogger("test.runner.retry.helper")
        error = sqlite3.OperationalError("database is locked")

        with caplog.at_level(logging.WARNING, logger=logger.name):
            sqlite_retry_module._sleep_before_sqlite_retry(
                2,
                clock=clock,
                delay_seconds=0.25,
                log=logger,
                event="retry_event",
                operation="retry_operation",
                queue_item_id="item-1",
                worker_id="worker-1",
                error=error,
                max_attempts=7,
            )

        assert clock.sleeps == [1.0]
        record = caplog.records[0]
        assert record.__dict__.get("event") == "retry_event"
        assert record.__dict__.get("operation") == "retry_operation"
        assert record.__dict__.get("queue_item_id") == "item-1"
        assert record.__dict__.get("worker_id") == "worker-1"
        assert record.__dict__.get("attempt") == 3
        assert record.__dict__.get("max_attempts") == 7
        assert record.__dict__.get("retry_delay_seconds") == 1.0

    def test_persisted_queue_retry_resumes_same_transaction_and_skips_successful_steps(
        self,
        tmp_path,
    ) -> None:
        db_path = str(tmp_path / "transactions.db")
        item = _item("retry")
        queue = _RecordingSqliteQueue(
            [item],
            str(tmp_path / "queue.db"),
            max_retries=1,
        )
        counts: dict[str, int] = {"first": 0, "second": 0}
        build_calls = 0

        class FirstStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                counts["first"] += 1
                ctx.state["first"] = "done"

        class FailsOnceStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                counts["second"] += 1
                if counts["second"] == 1:
                    raise SystemException("temporary", action=self.name)

        def build(queue_item: QueueItem) -> Transaction:
            nonlocal build_calls
            build_calls += 1
            return Transaction(
                reference=queue_item.reference,
                steps=[FirstStep("first", 1), FailsOnceStep("second", 2)],
            )

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            transaction_db_path=db_path,
        )

        transactions = list_transactions(db_path)
        assert summary.processed == 2
        assert summary.failed == 1
        assert summary.completed == 1
        assert build_calls == 2
        assert len(transactions) == 1
        stored = queue.get_item(item.id)
        assert stored is not None
        assert transactions[0].id == stored.transaction_id
        assert transactions[0].status is Status.SUCCESSFUL
        assert counts == {"first": 1, "second": 2}
        assert queue.fail_retries == [True]
        assert queue.completed == ["retry"]

    @pytest.mark.parametrize("seconds_past_lease", [pytest.param(1, id="INTR-08")])
    def test_queue_redelivery_records_interrupted_step_after_crash(
        self, tmp_path, seconds_past_lease
    ) -> None:
        db_path = str(tmp_path / "transactions.db")
        item = _item("interrupted")
        queue = _RecordingSqliteQueue(
            [item],
            str(tmp_path / "queue.db"),
            max_retries=1,
        )
        now = datetime(2026, 7, 27, tzinfo=timezone.utc)

        class Clock(_RecordingClock):
            def now_utc(self) -> datetime:
                return now

        queue._clock = Clock()
        executions = 0

        class CrashesOnceStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                nonlocal executions
                executions += 1
                if executions == 1:
                    raise KeyboardInterrupt

        def run(worker_id: str) -> QueueRunSummary:
            return run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda queue_item: Transaction(
                    reference=queue_item.reference,
                    steps=[CrashesOnceStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id=worker_id,
                transaction_db_path=db_path,
            )

        with pytest.raises(KeyboardInterrupt):
            run("crashed-worker")

        stored = queue.get_item(item.id)
        assert stored is not None
        assert stored.status is QueueStatus.IN_PROGRESS
        assert stored.claimed_by == "crashed-worker"
        crashed = load_transaction(stored.transaction_id, db_path)
        assert crashed.status is Status.IN_PROGRESS
        assert crashed.steps[0].status is Status.IN_PROGRESS

        # Let the crashed worker's lease expire so the next loop reclaims the item.
        now += timedelta(seconds=queue.lease_timeout + seconds_past_lease)
        summary = run("replacement-worker")

        assert summary == QueueRunSummary(processed=1, completed=1, failed=0)
        assert executions == 2
        loaded = load_transaction(stored.transaction_id, db_path)
        assert loaded.status is Status.SUCCESSFUL
        assert [(entry.event, entry.step_name) for entry in loaded.history] == [
            (HistoryEvent.TRANSACTION_STARTED, ""),
            (HistoryEvent.STEP_STARTED, "step"),
            (HistoryEvent.STEP_INTERRUPTED, "step"),
            (HistoryEvent.TRANSACTION_RESUMED, ""),
            (HistoryEvent.TRANSACTION_STARTED, ""),
            (HistoryEvent.STEP_STARTED, "step"),
            (HistoryEvent.STEP_SUCCEEDED, "step"),
            (HistoryEvent.TRANSACTION_COMPLETED, ""),
        ]

    def test_bound_queue_retry_rejects_definition_identity_mismatch_without_mutation(
        self,
        tmp_path,
    ) -> None:
        db_path = str(tmp_path / "transactions.db")
        persisted_step = Step("step", 1)
        persisted_step.status = Status.IN_PROGRESS
        persisted = Transaction(
            reference="identity-mismatch",
            status=Status.IN_PROGRESS,
            steps=[persisted_step],
        )
        save_transaction(persisted, db_path)
        conn = sqlite3.connect(db_path)
        try:
            revision_before = conn.execute(
                "SELECT revision FROM transactions WHERE id = ?",
                (persisted.id,),
            ).fetchone()[0]
        finally:
            conn.close()

        item = _item("identity-mismatch")
        item.transaction_id = persisted.id
        queue = _RecordingSqliteQueue([item], str(tmp_path / "queue.db"))
        errors: list[Exception | None] = []

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda queue_item: _Transaction(
                reference=queue_item.reference,
                steps=[Step("step", 1)],
                definition_identity="tests.runner/v2",
            ),
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            transaction_db_path=db_path,
            after_item=lambda _item, _transaction, error: errors.append(error),
        )

        loaded = load_transaction(persisted.id, db_path)
        conn = sqlite3.connect(db_path)
        try:
            revision_after = conn.execute(
                "SELECT revision FROM transactions WHERE id = ?",
                (persisted.id,),
            ).fetchone()[0]
        finally:
            conn.close()
        assert summary.failed == 1
        assert summary.terminal_failed == 1
        assert queue.fail_retries == [False]
        assert loaded.status is Status.IN_PROGRESS
        assert loaded.steps[0].status is Status.IN_PROGRESS
        assert loaded.history == []
        assert revision_after == revision_before
        assert isinstance(errors[0], runner_module._DurableTransactionBindingError)
        assert isinstance(errors[0].__cause__, DefinitionIdentityError)

    def test_reclaimed_successful_transaction_completes_without_rerunning_engine(
        self,
        tmp_path,
    ) -> None:
        transaction_db_path = str(tmp_path / "transactions.db")
        step = Step("step", 1)
        step.status = Status.SUCCESSFUL
        transaction = Transaction(
            reference="completed-before-queue-transition",
            status=Status.SUCCESSFUL,
            steps=[step],
        )
        transaction.append_history(
            HistoryEvent.TRANSACTION_STARTED,
            status=Status.IN_PROGRESS,
        )
        transaction.append_history(
            HistoryEvent.TRANSACTION_COMPLETED,
            status=Status.SUCCESSFUL,
        )
        save_transaction(transaction, transaction_db_path)

        item = _item("completed-before-queue-transition")
        item.status = QueueStatus.IN_PROGRESS
        item.claimed_by = "crashed-worker"
        item.claimed_at = datetime(2026, 7, 26, tzinfo=timezone.utc)
        item.claim_token = "expired-claim"
        item.transaction_id = transaction.id
        queue = _RecordingSqliteQueue(
            [item],
            str(tmp_path / "queue.db"),
            max_retries=1,
        )

        class UnexpectedEngine(Engine):
            def run(self, ctx, *, checkpoint=None) -> None:
                raise AssertionError("successful transaction must not rerun the engine")

        summary = run_queue_loop(
            queue=queue,
            engine=UnexpectedEngine(),
            build_transaction=lambda queue_item: Transaction(
                reference=queue_item.reference,
                steps=[Step("step", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="replacement-worker",
            transaction_db_path=transaction_db_path,
        )

        loaded = load_transaction(transaction.id, transaction_db_path)
        assert summary == QueueRunSummary(processed=1, completed=1, failed=0)
        assert queue.completed == [item.id]
        assert [entry.event for entry in loaded.history] == [
            HistoryEvent.TRANSACTION_STARTED,
            HistoryEvent.TRANSACTION_COMPLETED,
        ]

    def test_bound_queue_retry_does_not_reapply_payload_state(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        item = _item("payload")
        item.payload = {"invoice": "payload"}
        queue = _RecordingSqliteQueue(
            [item],
            str(tmp_path / "queue.db"),
            max_retries=1,
        )
        attempts = 0

        class DurableStateStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                ctx.state["invoice"] = "durable"

        class FailsOnceStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise SystemException("temporary", action=self.name)

        def build(queue_item: QueueItem) -> Transaction:
            return Transaction(
                reference=queue_item.reference,
                steps=[DurableStateStep("state", 1), FailsOnceStep("retry", 2)],
            )

        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id="test-worker",
            transaction_db_path=db_path,
        )

        stored = queue.get_item(item.id)
        assert stored is not None
        loaded = load_transaction(stored.transaction_id, db_path)
        assert loaded.state["invoice"] == "durable"

    def test_missing_bound_transaction_fails_loudly_without_replacement(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        item = _item("missing")
        item.transaction_id = "missing-transaction"
        errors: list[Exception | None] = []

        summary, queue = _run(
            [item],
            transaction_db_path=db_path,
            after_item=lambda item, tx, err: errors.append(err),
        )

        assert summary.failed == 1
        assert queue.failed == ["missing"]
        assert queue.fail_retries == [False]
        assert list_transactions(db_path) == []
        assert errors
        assert "missing-transaction" in str(errors[0])

    @pytest.mark.parametrize(
        "locked_attempts",
        [pytest.param(1, id="locked-once"), pytest.param(2, id="locked-twice")],
    )
    def test_bound_resume_lock_retried_in_process_completes_item(
        self, monkeypatch, tmp_path, caplog, locked_attempts
    ) -> None:
        persisted_step = Step("step", 1)
        persisted_step.status = Status.IN_PROGRESS
        db_path, persisted, item, queue = _bound_resume_setup(
            tmp_path, "bound-resume", [persisted_step]
        )
        locked = sqlite3.OperationalError("database is locked")
        load_calls = _patch_resume_load(
            monkeypatch, lambda call: locked if call <= locked_attempts else None
        )
        executed: list[str] = []

        with caplog.at_level(logging.WARNING, logger=_BOUND_RESUME_LOGGER.name):
            summary, outcomes = _run_bound_once(
                queue, _resume_build("step", executed=executed), db_path
            )

        warnings = _resume_retry_records(caplog)
        assert summary.completed == 1
        assert summary.failed == 0
        assert queue.fail_retries == []
        assert queue.completed == ["bound-resume"]
        assert len(load_calls) == locked_attempts + 1
        assert len(warnings) == locked_attempts
        assert all(
            record.levelno == logging.WARNING
            and record.__dict__.get("operation") == "load_transaction"
            for record in warnings
        )
        assert queue._clock.sleeps == [0.05, 0.1][:locked_attempts]
        assert executed == ["step"]
        resumed, error = outcomes[0]
        assert error is None
        assert resumed is not None
        assert resumed.id == persisted.id
        assert queue.get_item(item.id).transaction_id == persisted.id

    def test_bound_resume_exhausted_lock_schedules_queue_retry_and_resumes(
        self, monkeypatch, tmp_path, caplog
    ) -> None:
        succeeded = Step("a", 1)
        succeeded.status = Status.SUCCESSFUL
        db_path, persisted, item, queue = _bound_resume_setup(
            tmp_path, "bound-exhausted", [succeeded, Step("b", 2)]
        )
        before = serialize_transaction(load_transaction(persisted.id, db_path))
        locked_errors: list[sqlite3.OperationalError] = []
        lock_enabled = True

        def locked_while_enabled(_call: int) -> Exception | None:
            if not lock_enabled:
                return None
            locked_errors.append(sqlite3.OperationalError("database is locked"))
            return locked_errors[-1]

        load_calls = _patch_resume_load(monkeypatch, locked_while_enabled)
        executed: list[str] = []
        build = _resume_build("a", "b", executed=executed)

        with caplog.at_level(logging.WARNING, logger=_BOUND_RESUME_LOGGER.name):
            summary, outcomes = _run_bound_once(queue, build, db_path)

        assert summary.failed == 1
        assert queue.failed == ["bound-exhausted"]
        assert queue.fail_retries == [True]
        assert len(load_calls) == 3
        assert len(_resume_retry_records(caplog)) == 2
        error = outcomes[0][1]
        assert error is locked_errors[2]
        assert not isinstance(error, runner_module._DurableTransactionBindingError)
        assert executed == []
        stored = queue.get_item(item.id)
        assert stored is not None
        assert stored.transaction_id == persisted.id
        assert serialize_transaction(load_transaction(persisted.id, db_path)) == before

        lock_enabled = False
        summary, outcomes = _run_bound_once(queue, build, db_path)

        assert summary.completed == 1
        assert queue.completed == ["bound-exhausted"]
        assert queue.fail_retries == [True]
        assert len(load_calls) == 4
        assert executed == ["b"]
        resumed = outcomes[0][0]
        assert resumed is not None
        assert resumed.id == persisted.id
        assert queue.get_item(item.id).transaction_id == persisted.id

    def test_bound_resume_exhausted_lock_records_retry_scheduled_attempt(
        self, monkeypatch, tmp_path
    ) -> None:
        db_path = str(tmp_path / "transactions.db")
        succeeded = Step("a", 1)
        succeeded.status = Status.SUCCESSFUL
        persisted, item = _persist_bound_item(
            db_path, "bound-attempt", [succeeded, Step("b", 2)]
        )
        queue = SqliteQueue({
            "db_path": str(tmp_path / "queue.db"), "max_retries": 3, "retry_delay": 0,
        })
        queue.add(item)
        locked = sqlite3.OperationalError("database is locked")
        lock_enabled = True
        load_calls = _patch_resume_load(
            monkeypatch, lambda _call: locked if lock_enabled else None
        )
        executed: list[str] = []
        build = _resume_build("a", "b", executed=executed)

        summary, _ = _run_bound_once(queue, build, db_path)

        assert summary.failed == 1
        assert summary.retry_scheduled == 1
        assert len(load_calls) == 3
        attempts = queue.list_attempts(item.id)
        assert [attempt.outcome for attempt in attempts] == [
            QueueAttemptOutcome.RETRY_SCHEDULED
        ]
        stored = queue.get_item(item.id)
        assert stored is not None
        assert stored.retry_count == 1
        assert stored.transaction_id == persisted.id

        lock_enabled = False
        summary, _ = _run_bound_once(queue, build, db_path)

        assert summary.completed == 1
        assert executed == ["b"]
        attempts = queue.list_attempts(item.id)
        assert [attempt.outcome for attempt in attempts] == [
            QueueAttemptOutcome.RETRY_SCHEDULED,
            QueueAttemptOutcome.SUCCESSFUL,
        ]
        assert QueueAttemptOutcome.FAILED not in [a.outcome for a in attempts]

    def test_bound_resume_build_value_error_schedules_retry(self, tmp_path) -> None:
        db_path, _, _, queue = _bound_resume_setup(
            tmp_path, "bound-build-value", [Step("step", 1)]
        )
        build_error = ValueError("build boom")

        def build(queue_item: QueueItem) -> Transaction:
            raise build_error

        summary, outcomes = _run_bound_once(queue, build, db_path)

        assert summary.failed == 1
        assert queue.fail_retries == [True]
        assert outcomes[0][0] is None
        assert outcomes[0][1] is build_error

    def test_bound_resume_build_validation_error_fails_terminally(self, tmp_path) -> None:
        db_path, _, _, queue = _bound_resume_setup(
            tmp_path, "bound-build-validation", [Step("step", 1)]
        )
        build_error = ExecutionValidationError("invalid build")

        def build(queue_item: QueueItem) -> Transaction:
            raise build_error

        summary, outcomes = _run_bound_once(queue, build, db_path)

        assert summary.failed == 1
        assert queue.fail_retries == [False]
        assert outcomes[0][1] is build_error

    def test_bound_resume_corrupt_state_json_fails_terminally(
        self, monkeypatch, tmp_path
    ) -> None:
        db_path, persisted, item, queue = _bound_resume_setup(
            tmp_path, "bound-corrupt", [Step("step", 1)]
        )
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                "UPDATE transactions SET state = 'not-json' WHERE id = ?",
                (persisted.id,),
            )
            conn.commit()
        finally:
            conn.close()
        load_calls = _patch_resume_load(monkeypatch, lambda _call: None)

        summary, outcomes = _run_bound_once(queue, _resume_build("step"), db_path)

        assert summary.failed == 1
        assert queue.fail_retries == [False]
        assert len(load_calls) == 1
        assert queue.get_item(item.id).transaction_id == persisted.id
        error = outcomes[0][1]
        assert error is not None
        assert persisted.id in str(error)

    def test_bound_resume_step_mismatch_fails_terminally(self, tmp_path) -> None:
        db_path, persisted, _, queue = _bound_resume_setup(
            tmp_path, "bound-step-mismatch", [Step("a", 1), Step("b", 2)]
        )
        before = serialize_transaction(load_transaction(persisted.id, db_path))

        summary, outcomes = _run_bound_once(queue, _resume_build("a", "c"), db_path)

        assert summary.failed == 1
        assert queue.fail_retries == [False]
        error = outcomes[0][1]
        assert error is not None
        assert persisted.id in str(error)
        assert serialize_transaction(load_transaction(persisted.id, db_path)) == before

    def test_bound_resume_non_transient_sqlite_error_schedules_retry_without_load_retry(
        self, monkeypatch, tmp_path, caplog
    ) -> None:
        self._assert_load_error_schedules_retry_without_load_retry(
            monkeypatch,
            tmp_path,
            caplog,
            sqlite3.OperationalError("disk I/O error"),
        )

    def test_bound_resume_database_error_schedules_retry_without_load_retry(
        self, monkeypatch, tmp_path, caplog
    ) -> None:
        self._assert_load_error_schedules_retry_without_load_retry(
            monkeypatch,
            tmp_path,
            caplog,
            sqlite3.DatabaseError("file is not a database"),
        )

    @staticmethod
    def _assert_load_error_schedules_retry_without_load_retry(
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        load_error: sqlite3.Error,
    ) -> None:
        db_path, persisted, item, queue = _bound_resume_setup(
            tmp_path, "bound-load-error", [Step("step", 1)]
        )
        load_calls = _patch_resume_load(monkeypatch, lambda _call: load_error)

        with caplog.at_level(logging.WARNING, logger=_BOUND_RESUME_LOGGER.name):
            summary, outcomes = _run_bound_once(queue, _resume_build("step"), db_path)

        assert summary.failed == 1
        assert queue.fail_retries == [True]
        assert len(load_calls) == 1
        error = outcomes[0][1]
        assert error is load_error
        assert not isinstance(error, runner_module._DurableTransactionBindingError)
        assert _resume_retry_records(caplog) == []
        stored = queue.get_item(item.id)
        assert stored is not None
        assert stored.transaction_id == persisted.id

    def test_bound_transaction_json_error_has_binding_context(
        self,
        monkeypatch,
        tmp_path,
    ) -> None:
        db_path = str(tmp_path / "transactions.db")
        item = _item("json-resume")
        item.transaction_id = "tx-bound"
        errors: list[Exception | None] = []

        def _fail_resume(*args: object, **kwargs: object) -> None:
            raise JsonStateError("invalid persisted metadata")

        monkeypatch.setattr(runner_module, "_load_transaction_with_revision", _fail_resume)

        summary, queue = _run(
            [item],
            transaction_db_path=db_path,
            after_item=lambda item, tx, err: errors.append(err),
        )

        assert summary.failed == 1
        assert queue.fail_retries == [False]
        assert errors
        assert "tx-bound" in str(errors[0])
        assert "invalid persisted metadata" in str(errors[0])

    def test_invalid_bound_transaction_fails_terminally_and_remains_for_repair(
        self,
        tmp_path,
    ) -> None:
        db_path = str(tmp_path / "transactions.db")
        transaction = Transaction(
            reference="valid-before-corruption",
            steps=[Step("step", 1)],
        )
        save_transaction(transaction, db_path)
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                "UPDATE transactions SET reference = '' WHERE id = ?",
                (transaction.id,),
            )
            conn.commit()
        finally:
            conn.close()
        item = _item("invalid-bound")
        item.transaction_id = transaction.id
        errors: list[Exception | None] = []

        summary, queue = _run(
            [item],
            transaction_db_path=db_path,
            after_item=lambda item, tx, err: errors.append(err),
        )

        assert summary.failed == 1
        assert queue.fail_retries == [False]
        assert item.transaction_id == transaction.id
        assert load_transaction(transaction.id, db_path).reference == ""
        assert errors
        assert "transaction.reference" in str(errors[0])

    def test_default_transaction_db_path_preserves_current_behavior(self, monkeypatch) -> None:
        calls: list[Transaction] = []

        def _record_save(transaction: Transaction, db_path: str = "rpacore.db") -> None:
            calls.append(transaction)

        monkeypatch.setattr(
            runner_module,
            "_save_queue_transaction_fenced",
            _record_save,
        )

        summary, queue = _run([_item("ok")])

        assert summary == QueueRunSummary(processed=1, completed=1, failed=0)
        assert queue.completed == ["ok"]
        assert calls == []

    def test_queue_payload_is_saved_as_transaction_state(self, tmp_path) -> None:
        item = _item("ok")
        item.payload = {"invoice_id": 42}
        db_path = str(tmp_path / "transactions.db")

        summary, queue = _run([item], transaction_db_path=db_path)

        loaded = list_transactions(db_path)[0]
        assert summary.completed == 1
        assert queue.completed == ["ok"]
        assert loaded.reference == "ok"
        assert loaded.state == {"invoice_id": 42}

    def test_resources_are_not_persisted_with_transaction_state(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        transaction_ids: list[str] = []

        class _UseResourceStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                assert "session" in ctx.resources
                ctx.state["done"] = True
                transaction_ids.append(ctx.transaction.id)

        _run(
            [_item("ok")],
            step_cls=_UseResourceStep,
            transaction_db_path=db_path,
            resource_scope=_resource_scope({"session": object()}),
        )

        loaded = load_transaction(transaction_ids[0], db_path)
        assert loaded.state == {"done": True}

    def test_non_json_safe_queue_payload_fails_before_state_seed(self) -> None:
        item = _item("bad")
        item.payload = {"client": object()}
        errors: list[Exception | None] = []

        summary, queue = _run(
            [item],
            after_item=lambda item, tx, err: errors.append(err),
        )

        assert summary.failed == 1
        assert queue.failed == ["bad"]
        assert isinstance(errors[0], TypeError)
        assert "queue item payload['client'] expected JSON value" in str(errors[0])

    def test_non_json_safe_final_state_prevents_queue_completion(self, tmp_path) -> None:
        errors: list[Exception | None] = []

        class _BadStateStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                ctx.state["client"] = object()

        summary, queue = _run(
            [_item("bad-state")],
            step_cls=_BadStateStep,
            transaction_db_path=str(tmp_path / "transactions.db"),
            after_item=lambda item, tx, err: errors.append(err),
        )

        assert summary.completed == 0
        assert summary.failed == 1
        assert summary.persistence_errors == 0
        assert queue.completed == []
        assert queue.failed == ["bad-state"]
        assert queue.fail_retries == [False]
        assert isinstance(errors[0], TypeError)
        assert "transaction.state['client'] expected JSON value" in str(errors[0])

    def test_payload_state_collision_is_logged_at_warning(self, caplog) -> None:
        item = _item("ok")
        item.payload = {"invoice_id": "payload"}
        logger = logging.getLogger("test.runner.payload.collision")
        caplog.set_level(logging.WARNING, logger=logger.name)

        def _build(queue_item: QueueItem) -> Transaction:
            return Transaction(
                reference=queue_item.reference,
                state={"invoice_id": "prebuilt"},
                steps=[_SuccessStep("step", 1)],
            )

        run_queue_loop(
            queue=_FakeQueue([item]),
            engine=Engine(),
            build_transaction=_build,
            config={},
            credentials=_CREDS,
            worker_id="worker",
            logger=logger,
        )

        warnings = [record for record in caplog.records if record.levelno == logging.WARNING]
        assert len(warnings) == 1
        assert warnings[0].event == "queue_payload_state_collision"
        assert warnings[0].state_keys == ["invoice_id"]


# ---------------------------------------------------------------------------
# queue lease heartbeat
# ---------------------------------------------------------------------------

class TestQueueLeaseHeartbeat:
    @pytest.mark.parametrize(
        ("step_cls", "lost_transition"),
        [
            (_SuccessStep, "complete"),
            (_SystemFailStep, "fail"),
        ],
    )
    def test_final_transition_lease_loss_stops_without_claiming_next_item(
        self,
        caplog,
        step_cls: type[Step],
        lost_transition: str,
    ) -> None:
        first = _item(f"transition-lease-loss-{lost_transition}")
        second = _item("unclaimed-after-transition-lease-loss")
        transition_attempts: list[str] = []

        class LeaseLostTransitionQueue(_FakeQueue):
            def complete(
                self,
                item_id: str,
                *,
                claimed_by: str,
                claim_token: str,
            ) -> None:
                if lost_transition == "complete":
                    transition_attempts.append("complete")
                    raise QueueLeaseLostError("claim lost during complete")
                super().complete(
                    item_id,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )

            def fail(
                self,
                item_id: str,
                *,
                retry: bool = True,
                claimed_by: str,
                claim_token: str,
            ) -> QueueAttemptOutcome:
                if lost_transition == "fail":
                    transition_attempts.append("fail")
                    raise QueueLeaseLostError("claim lost during fail")
                return super().fail(
                    item_id,
                    retry=retry,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )

        queue = LeaseLostTransitionQueue([first, second])
        after_item_calls: list[str] = []
        logger = logging.getLogger("test.runner.transition-lease-loss")

        with caplog.at_level(logging.ERROR, logger=logger.name):
            summary = run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[step_cls("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="worker",
                logger=logger,
                after_item=lambda item, tx, error: after_item_calls.append(item.id),
            )

        assert summary == QueueRunSummary(processed=1, failed=1, lease_lost=1)
        assert after_item_calls == [first.id]
        assert transition_attempts == [lost_transition]
        assert queue.completed == []
        assert queue.failed == []
        assert [item.id for item in queue._items] == [second.id]
        assert any(record.__dict__.get("event") == "queue_item_lease_lost" for record in caplog.records)

    def test_heartbeat_waits_one_interval_before_first_renewal(self, monkeypatch) -> None:
        monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 60.0)
        item = _item("deferred-renewal")
        item.claimed_by = "worker"
        item.claim_token = "claim-token"
        queue = _FakeQueue([])

        heartbeat = runner_module._start_lease_heartbeat(
            queue,
            item,
            worker_id="worker",
            log=logging.getLogger("test.runner.heartbeat"),
        )
        runner_module._stop_lease_heartbeat(heartbeat)

        assert queue.renewals == []

    def test_heartbeat_renews_after_first_interval(self, monkeypatch) -> None:
        renewal_completed = threading.Event()
        monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.01)
        item = _item("deferred-renewal")
        item.claimed_by = "worker"
        item.claim_token = "claim-token"

        class RenewalQueue(_FakeQueue):
            def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                super().renew_lease(
                    item_id,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )
                renewal_completed.set()

        queue = RenewalQueue([])
        heartbeat = runner_module._start_lease_heartbeat(
            queue,
            item,
            worker_id="worker",
            log=logging.getLogger("test.runner.heartbeat"),
        )
        assert renewal_completed.wait(timeout=1)
        runner_module._stop_lease_heartbeat(heartbeat)

        assert queue.renewals
        assert queue.renewals[0] == (item.id, "worker")

    def test_checkpoint_serializes_with_heartbeat_renewal(self) -> None:
        checkpoint_entered = threading.Event()
        release_checkpoint = threading.Event()
        renewal_attempted = threading.Event()
        renewal_completed = threading.Event()
        heartbeat = runner_module._LeaseHeartbeat(
            stop_event=threading.Event(),
            thread=threading.Thread(target=lambda: None),
        )

        class _RenewQueue(_FakeQueue):
            def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                renewal_completed.set()
                super().renew_lease(
                    item_id,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )

        def checkpoint(transaction: Transaction) -> None:
            checkpoint_entered.set()
            assert release_checkpoint.wait(timeout=1)

        checked_checkpoint = runner_module._lease_checked_checkpoint(heartbeat, checkpoint)
        checkpoint_thread = threading.Thread(
            target=lambda: checked_checkpoint(Transaction(reference="checkpoint")),
        )
        checkpoint_thread.start()
        assert checkpoint_entered.wait(timeout=1)

        errors: list[Exception | None] = []
        queue = _RenewQueue([])

        def renew() -> None:
            renewal_attempted.set()
            with heartbeat.operation_lock:
                errors.append(
                    runner_module._renew_lease_with_retries(
                        queue,
                        "claimed-item",
                        claimed_by="worker",
                        claim_token="claim-token",
                        log=logging.getLogger("test.runner.heartbeat"),
                        worker_id="worker",
                    )
                )

        renewal_thread = threading.Thread(target=renew)
        renewal_thread.start()
        assert renewal_attempted.wait(timeout=1)
        assert not renewal_completed.wait(timeout=0.1)

        release_checkpoint.set()
        checkpoint_thread.join(timeout=1)
        renewal_thread.join(timeout=1)

        assert not checkpoint_thread.is_alive()
        assert not renewal_thread.is_alive()
        assert errors == [None]
        assert renewal_completed.is_set()

    @pytest.mark.parametrize(
        ("step_cls", "expected_completed", "expected_failed"),
        [
            (_SuccessStep, True, False),
            (_SystemFailStep, False, True),
        ],
    )
    def test_final_transition_serializes_with_heartbeat_renewal(
        self,
        step_cls: type[Step],
        expected_completed: bool,
        expected_failed: bool,
    ) -> None:
        renewal_attempted = threading.Event()
        renewal_completed = threading.Event()
        renewal_threads: list[threading.Thread] = []
        item = _item(f"final-transition-{step_cls.__name__}")
        item.claimed_by = "worker"
        item.claim_token = "claim-token"
        heartbeat = runner_module._LeaseHeartbeat(
            stop_event=threading.Event(),
            thread=threading.Thread(target=lambda: None),
        )

        class TransitionQueue(_FakeQueue):
            def _start_blocked_renewal(self) -> None:
                def renew() -> None:
                    renewal_attempted.set()
                    with heartbeat.operation_lock:
                        runner_module._renew_lease_with_retries(
                            self,
                            item.id,
                            claimed_by=item.claimed_by,
                            claim_token=item.claim_token,
                            log=logging.getLogger("test.runner.final-transition"),
                            worker_id="worker",
                        )
                        renewal_completed.set()

                renewal_thread = threading.Thread(target=renew)
                renewal_threads.append(renewal_thread)
                renewal_thread.start()
                assert renewal_attempted.wait(timeout=1)
                assert not renewal_completed.wait(timeout=0.1)

            def complete(
                self,
                item_id: str,
                *,
                claimed_by: str,
                claim_token: str,
            ) -> None:
                self._start_blocked_renewal()
                super().complete(
                    item_id,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )

            def fail(
                self,
                item_id: str,
                *,
                retry: bool = True,
                claimed_by: str,
                claim_token: str,
            ) -> QueueAttemptOutcome:
                self._start_blocked_renewal()
                return super().fail(
                    item_id,
                    retry=retry,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )

        queue = TransitionQueue([])
        summary = QueueRunSummary()

        assert runner_module._run_claimed_item_with_context(
            queue,
            Engine(),
            lambda queue_item: Transaction(
                reference=queue_item.reference,
                steps=[step_cls("step", 1)],
            ),
            {},
            _CREDS,
            item,
            worker_id="worker",
            notifications=_RunNotifications(
                [],
                worker_id="worker",
                log=logging.getLogger("test.runner.final-transition"),
                run_summary=summary,
                now_utc=runner_module._clock_for_queue(queue).now_utc,
            ),
            log=logging.getLogger("test.runner.final-transition"),
            after_item=None,
            retry_business_failures=False,
            transaction_db_path=None,
            shared_resources={},
            summary=summary,
            heartbeat=heartbeat,
            transition_sink=None,
            transition_state_fields=(),
        )

        assert len(renewal_threads) == 1
        renewal_threads[0].join(timeout=1)
        assert not renewal_threads[0].is_alive()
        assert renewal_completed.is_set()
        assert bool(queue.completed) is expected_completed
        assert bool(queue.failed) is expected_failed

    @pytest.mark.parametrize(
        "fatal_source",
        ["engine", "report", "notifier", "after_item", "transition"],
    )
    def test_each_fatal_exit_source_stops_heartbeat(
        self,
        monkeypatch,
        fatal_source,
    ) -> None:
        captured: list[runner_module._LeaseHeartbeat] = []
        original_start = runner_module._start_lease_heartbeat

        def _capture_start(*args, **kwargs):
            heartbeat = original_start(*args, **kwargs)
            captured.append(heartbeat)
            return heartbeat

        class _SourceStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                if fatal_source == "engine":
                    raise MemoryError("fatal source failure")

        class _SourceQueue(_FakeQueue):
            def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
                if fatal_source == "transition":
                    raise MemoryError("fatal source failure")
                super().complete(item_id, claimed_by=claimed_by, claim_token=claim_token)

        class _SourceNotifier:
            def send(self, report) -> None:
                if fatal_source == "notifier":
                    raise MemoryError("fatal source failure")

        def _generate_report(transaction):
            if fatal_source == "report":
                raise MemoryError("fatal source failure")
            return original_generate_report(transaction)

        def _after_item(item, transaction, error) -> None:
            if fatal_source == "after_item":
                raise MemoryError("fatal source failure")

        original_generate_report = runner_module.generate_report
        monkeypatch.setattr(runner_module, "_start_lease_heartbeat", _capture_start)
        monkeypatch.setattr(runner_module, "generate_report", _generate_report)

        with pytest.raises(MemoryError, match="fatal source failure"):
            run_queue_loop(
                queue=_SourceQueue([_item("fatal")]),
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_SourceStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="worker",
                notifiers=[_SourceNotifier()],
                after_item=_after_item,
            )

        assert len(captured) == 1
        assert captured[0].stop_event.is_set()
        assert not captured[0].thread.is_alive()

    @pytest.mark.parametrize("fatal_type", [MemoryError, KeyboardInterrupt, SystemExit])
    def test_fatal_notifier_exit_stops_heartbeat(self, monkeypatch, fatal_type) -> None:
        captured: list[runner_module._LeaseHeartbeat] = []
        original_start = runner_module._start_lease_heartbeat

        def _capture_start(*args, **kwargs):
            heartbeat = original_start(*args, **kwargs)
            captured.append(heartbeat)
            return heartbeat

        class _FatalNotifier:
            def send(self, report) -> None:
                raise fatal_type("fatal notifier failure")

        monkeypatch.setattr(runner_module, "_start_lease_heartbeat", _capture_start)

        with pytest.raises(fatal_type, match="fatal notifier failure"):
            run_queue_loop(
                queue=_FakeQueue([_item("fatal")]),
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_SuccessStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="worker",
                notifiers=[_FatalNotifier()],
            )

        assert len(captured) == 1
        assert captured[0].stop_event.is_set()
        assert not captured[0].thread.is_alive()

    def test_heartbeat_cleanup_failure_does_not_replace_fatal_exit(self, monkeypatch) -> None:
        original_stop = runner_module._stop_lease_heartbeat

        def _fail_after_stop(heartbeat) -> None:
            original_stop(heartbeat)
            raise RuntimeError("heartbeat cleanup failed")

        class _FatalNotifier:
            def send(self, report) -> None:
                raise MemoryError("original fatal failure")

        monkeypatch.setattr(runner_module, "_stop_lease_heartbeat", _fail_after_stop)

        with pytest.raises(MemoryError, match="original fatal failure") as exc_info:
            run_queue_loop(
                queue=_FakeQueue([_item("fatal")]),
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_SuccessStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="worker",
                notifiers=[_FatalNotifier()],
            )

        assert exc_info.value.__notes__ == [
            "lease heartbeat cleanup also raised RuntimeError: heartbeat cleanup failed"
        ]

    def test_heartbeat_cleanup_failure_propagates_without_active_error(self, monkeypatch) -> None:
        original_stop = runner_module._stop_lease_heartbeat

        def _fail_after_stop(heartbeat) -> None:
            original_stop(heartbeat)
            raise RuntimeError("heartbeat cleanup failed")

        monkeypatch.setattr(runner_module, "_stop_lease_heartbeat", _fail_after_stop)

        with pytest.raises(RuntimeError, match="heartbeat cleanup failed"):
            _run([_item("complete")])

    def test_item_is_reclaimable_after_fatal_notifier_exit(self, tmp_path) -> None:
        db_path = str(tmp_path / "queue.db")
        queue = SqliteQueue({"db_path": db_path, "lease_timeout": 1, "max_retries": 1, "retry_delay": 0})
        queue.add(_item("fatal"))

        class _FatalNotifier:
            def send(self, report) -> None:
                raise MemoryError("fatal notifier failure")

        with pytest.raises(MemoryError, match="fatal notifier failure"):
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_SuccessStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="worker-a",
                notifiers=[_FatalNotifier()],
            )

        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                "UPDATE queue_items SET claimed_at = datetime('now', '-10 seconds') WHERE reference = ?",
                ("fatal",),
            )
            conn.commit()
        finally:
            conn.close()

        reclaimed = queue.next_item("worker-b")
        assert reclaimed is not None
        assert reclaimed.reference == "fatal"
        assert reclaimed.claimed_by == "worker-b"

    def test_long_running_sqlite_item_keeps_lease(self, monkeypatch, tmp_path) -> None:
        db_path = str(tmp_path / "queue.db")
        queue = SqliteQueue({"db_path": db_path, "lease_timeout": 1, "max_retries": 0})
        queue.add(QueueItem(reference="slow", payload={}))
        monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

        class _SlowStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                time.sleep(1.2)

        summary = run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_SlowStep("slow", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker-a",
        )

        stored = queue.list_items()[0]
        assert summary.completed == 1
        assert stored.status is QueueStatus.SUCCESSFUL
        assert queue.next_item("worker-b") is None

    def test_lease_loss_during_running_step_prevents_final_transition(
        self,
        monkeypatch,
        tmp_path,
        caplog,
    ) -> None:
        db_path = str(tmp_path / "queue.db")
        queue = SqliteQueue({"db_path": db_path, "lease_timeout": 30, "max_retries": 0})
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        first = QueueItem(id="a-first", reference="first", payload={}, created_at=base)
        second = QueueItem(
            id="b-second",
            reference="second",
            payload={},
            created_at=base + timedelta(seconds=1),
        )
        queue.add(first)
        queue.add(second)
        monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.01)
        captured_heartbeats: list[runner_module._LeaseHeartbeat] = []
        original_start = runner_module._start_lease_heartbeat

        def _capture_start(*args, **kwargs):
            heartbeat = original_start(*args, **kwargs)
            captured_heartbeats.append(heartbeat)
            return heartbeat

        monkeypatch.setattr(runner_module, "_start_lease_heartbeat", _capture_start)
        started = threading.Event()
        release = threading.Event()
        summaries: list[QueueRunSummary] = []
        errors: list[BaseException] = []
        after_item_calls: list[str] = []

        class _BlockingStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                started.set()
                assert release.wait(timeout=2)

        def _run_worker() -> None:
            try:
                summaries.append(
                    run_queue_loop(
                        queue=queue,
                        engine=Engine(),
                        build_transaction=lambda item: Transaction(
                            reference=item.reference,
                            steps=[_BlockingStep("block", 1)],
                        ),
                        config={},
                        credentials=_CREDS,
                        worker_id="worker-a",
                        logger=logging.getLogger("test.runner.lease"),
                        after_item=lambda item, tx, err: after_item_calls.append(item.id),
                    )
                )
            except BaseException as exc:
                errors.append(exc)

        worker = threading.Thread(target=_run_worker)
        with caplog.at_level(logging.ERROR, logger="test.runner.lease"):
            worker.start()
            assert started.wait(timeout=2)
            conn = sqlite3.connect(db_path)
            try:
                conn.execute(
                    "UPDATE queue_items SET claimed_by = ?, claimed_at = ? WHERE id = ?",
                    ("worker-b", "2026-01-01T00:00:00+00:00", first.id),
                )
                conn.commit()
            finally:
                conn.close()
            deadline = time.monotonic() + 2
            while (
                not captured_heartbeats
                or not isinstance(captured_heartbeats[0].error, QueueLeaseLostError)
            ) and time.monotonic() < deadline:
                time.sleep(0.01)
            assert captured_heartbeats
            assert isinstance(captured_heartbeats[0].error, QueueLeaseLostError)
            release.set()
            worker.join(timeout=2)

        assert not worker.is_alive()
        assert errors == []
        assert summaries == [QueueRunSummary(processed=1, failed=1, lease_lost=1)]
        assert after_item_calls == []
        stored_first = queue.get_item(first.id)
        stored_second = queue.get_item(second.id)
        assert stored_first is not None
        assert stored_first.status is QueueStatus.IN_PROGRESS
        assert stored_first.claimed_by == "worker-b"
        assert stored_second is not None
        assert stored_second.status is QueueStatus.PENDING
        assert any(record.__dict__.get("event") == "queue_item_lease_lost" for record in caplog.records)


# ---------------------------------------------------------------------------
# stop_event
# ---------------------------------------------------------------------------

class TestStopEvent:
    def test_stop_event_set_before_loop_processes_nothing(self) -> None:
        event = threading.Event()
        event.set()
        summary, queue = _run([_item("a"), _item("b"), _item("c")], stop_event=event)
        assert summary.processed == 0
        assert queue.completed == []
        assert queue.failed == []

    def test_stop_event_set_after_n_items_exits_early(self) -> None:
        event = threading.Event()
        calls: list[str] = []

        def _after(item, tx, err):
            calls.append(item.id)
            if len(calls) >= 2:
                event.set()

        summary, queue = _run(
            [_item("a"), _item("b"), _item("c")],
            after_item=_after,
            stop_event=event,
        )
        assert summary.processed == 2
        assert summary.completed == 2
        assert summary.failed == 0
        assert queue.completed == ["a", "b"]
        assert queue.failed == []

    def test_no_stop_event_loop_drains_normally(self) -> None:
        summary, queue = _run([_item("a"), _item("b"), _item("c")])
        assert summary.processed == 3
        assert queue.completed == ["a", "b", "c"]


# ---------------------------------------------------------------------------
# lifecycle hooks
# ---------------------------------------------------------------------------

class TestLifecycleHooks:
    @pytest.mark.parametrize("fatal_type", [MemoryError, KeyboardInterrupt, SystemExit])
    def test_resource_scope_cannot_suppress_fatal_exit(self, fatal_type) -> None:
        class _SuppressingScope:
            def __enter__(self):
                return {}

            def __exit__(self, exc_type, exc_value, traceback):
                return True

        with pytest.raises(fatal_type, match="fatal processing failure"):
            _run(
                [_item("fatal")],
                build_raises=fatal_type("fatal processing failure"),
                resource_scope=_SuppressingScope(),
            )

    def test_resource_scope_cleanup_failure_does_not_replace_fatal_exit(self) -> None:
        class _FailingScope:
            def __enter__(self):
                return {}

            def __exit__(self, exc_type, exc_value, traceback):
                raise RuntimeError("scope cleanup failed")

        with pytest.raises(MemoryError, match="original fatal failure") as exc_info:
            _run(
                [_item("fatal")],
                build_raises=MemoryError("original fatal failure"),
                resource_scope=_FailingScope(),
            )

        assert exc_info.value.__notes__ == [
            "resource_scope cleanup also raised RuntimeError: scope cleanup failed"
        ]

    @pytest.mark.parametrize(
        ("signal_type", "text_error_type"),
        [
            pytest.param(
                signal_type,
                text_error_type,
                id=(
                    f"FSIG-06-run_queue_loop-{signal_type.__name__}-"
                    f"{text_error_type.__name__}"
                ),
            )
            for signal_type in (KeyboardInterrupt, SystemExit)
            for text_error_type in TEXT_ERROR_TYPES
        ],
    )
    def test_unreadable_cleanup_text_keeps_fatal_exit(
        self, signal_type, text_error_type
    ) -> None:
        signal = signal_type("fatal processing failure")
        scope = _CleanupRaisingScope(UnreadableCleanup(text_error_type("text error")))

        with pytest.raises(signal_type) as exc_info:
            _run([_item("fatal")], build_raises=signal, resource_scope=scope)

        assert exc_info.value is signal
        notes = cleanup_notes(signal)
        assert len(notes) == 1
        assert notes[0] == (
        "resource_scope cleanup also raised "
        "UnreadableCleanup: <exception str() failed>"
    )

    @pytest.mark.parametrize(
        "text_error_type",
        [
            pytest.param(t, id=f"FSIG-11-run_queue_loop-{t.__name__}")
            for t in (MemoryError, KeyboardInterrupt, SystemExit)
        ],
    )
    def test_fatal_text_error_outranks_sink_exception(self, text_error_type) -> None:
        sink_error = ValueError("sink boom")
        text_error = text_error_type("text error")
        scope = _CleanupRaisingScope(UnreadableCleanup(text_error))

        def sink(fact) -> None:
            raise sink_error

        with pytest.raises(text_error_type) as exc_info:
            _run_sink_with_scope(scope, sink)

        assert exc_info.value is text_error

    @pytest.mark.parametrize(
        "text_error_type",
        [
            pytest.param(t, id=f"FSIG-12-run_queue_loop-{t.__name__}")
            for t in (RuntimeError, NotFatalText)
        ],
    )
    def test_unreadable_non_fatal_text_keeps_sink_exception(
        self, text_error_type
    ) -> None:
        sink_error = ValueError("sink boom")
        scope = _CleanupRaisingScope(UnreadableCleanup(text_error_type("text error")))

        def sink(fact) -> None:
            raise sink_error

        with pytest.raises(ValueError) as exc_info:
            _run_sink_with_scope(scope, sink)

        assert exc_info.value is sink_error
        notes = cleanup_notes(sink_error)
        assert len(notes) == 1
        assert notes[0] == (
        "resource_scope cleanup also raised "
        "UnreadableCleanup: <exception str() failed>"
    )

    def test_resource_scope_resources_appear_in_every_item_context(self) -> None:
        seen: list[dict[str, object]] = []
        queue = _FakeQueue([_item("a"), _item("b")])

        class _CaptureStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                seen.append(dict(ctx.resources))

        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_CaptureStep("capture", 1)],
            ),
            config={"session_name": "shared"},
            credentials=_CREDS,
            worker_id="worker",
            resource_scope=_resource_scope({"session": "shared"}),
        )

        assert seen == [{"session": "shared"}, {"session": "shared"}]

    def test_item_payload_populates_state_while_resource_scope_populates_resources(self) -> None:
        item = _item("a")
        item.payload = {"value": "item"}
        seen: list[tuple[dict[str, object], dict[str, object]]] = []

        class _CaptureStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                seen.append((dict(ctx.state), dict(ctx.resources)))

        run_queue_loop(
            queue=_FakeQueue([item]),
            engine=Engine(),
            build_transaction=lambda queue_item: Transaction(
                reference=queue_item.reference,
                steps=[_CaptureStep("capture", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            resource_scope=_resource_scope({"value": "resource", "shared_only": True}),
        )

        assert seen == [({"value": "item"}, {"value": "resource", "shared_only": True})]

    def test_item_contexts_receive_independent_resource_dicts(self) -> None:
        seen: list[dict[str, object]] = []
        queue = _FakeQueue([_item("a"), _item("b")])

        class _MutateStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                seen.append(dict(ctx.resources))
                ctx.resources["mutated"] = True

        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=lambda item: Transaction(
                reference=item.reference,
                steps=[_MutateStep("mutate", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            resource_scope=_resource_scope({"shared": True}),
        )

        assert seen == [{"shared": True}, {"shared": True}]

    def test_nested_resource_scope_values_retain_shared_identity(self) -> None:
        resource = {"session_id": "shared"}
        seen: list[object] = []

        class _CaptureStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                seen.append(ctx.resources["resource"])

        _run(
            [_item("a"), _item("b")],
            step_cls=_CaptureStep,
            resource_scope=_resource_scope({"resource": resource}),
        )

        assert seen == [resource, resource]
        assert seen[0] is resource
        assert seen[1] is resource

    def test_resource_scope_none_preserves_payload_only_state_behavior(self) -> None:
        item = _item("a")
        item.payload = {"value": "item"}
        seen: list[tuple[dict[str, object], dict[str, object]]] = []

        class _CaptureStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                seen.append((dict(ctx.state), dict(ctx.resources)))

        run_queue_loop(
            queue=_FakeQueue([item]),
            engine=Engine(),
            build_transaction=lambda queue_item: Transaction(
                reference=queue_item.reference,
                steps=[_CaptureStep("capture", 1)],
            ),
            config={},
            credentials=_CREDS,
            worker_id="worker",
            resource_scope=_resource_scope(None),
        )

        assert seen == [({"value": "item"}, {})]

    def test_resource_scope_setup_exception_propagates_before_processing(self) -> None:
        summaries: list[QueueRunSummary] = []
        next_calls = 0

        class _CountingQueue(_FakeQueue):
            def next_item(self, worker_id: str = "") -> QueueItem | None:
                nonlocal next_calls
                next_calls += 1
                return super().next_item(worker_id)
        queue = _CountingQueue([_item("a")])

        @contextmanager
        def _fail_scope():
            raise RuntimeError("login failed")
            yield {}

        with pytest.raises(RuntimeError, match="login failed"):
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(reference=item.reference),
                config={},
                credentials=_CREDS,
                worker_id="worker",
                resource_scope=_fail_scope(),
                on_finish=lambda summary: summaries.append(summary),
            )

        assert queue.completed == []
        assert queue.failed == []
        assert next_calls == 0
        assert summaries == [QueueRunSummary()]

    def test_invalid_resource_scope_yield_raises_before_processing(self) -> None:
        queue = _FakeQueue([_item("a")])
        summaries: list[QueueRunSummary] = []

        with pytest.raises(TypeError) as exc_info:
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(reference=item.reference),
                config={},
                credentials=_CREDS,
                worker_id="worker",
                resource_scope=_resource_scope("invalid"),  # type: ignore[arg-type]
                on_finish=lambda summary: summaries.append(summary),
            )

        assert str(exc_info.value) == "resource_scope yield expected dict | None; got str value='invalid'"
        assert queue.completed == []
        assert queue.failed == []
        assert summaries == [QueueRunSummary()]

    def test_resource_scope_setup_and_cleanup_happen_once_on_normal_run(self) -> None:
        events: list[str] = []

        @contextmanager
        def _scope():
            events.append("setup")
            try:
                yield {"session": object()}
            finally:
                events.append("cleanup")

        summary, queue = _run([_item("a"), _item("b")], resource_scope=_scope())

        assert summary.processed == 2
        assert queue.completed == ["a", "b"]
        assert events == ["setup", "cleanup"]

    def test_resource_scope_setup_and_cleanup_happen_once_on_empty_queue(self) -> None:
        events: list[str] = []

        @contextmanager
        def _scope():
            events.append("setup")
            try:
                yield {}
            finally:
                events.append("cleanup")

        summary, queue = _run([], resource_scope=_scope())

        assert summary.processed == 0
        assert queue.completed == []
        assert events == ["setup", "cleanup"]

    def test_resource_scope_cleanup_happens_once_after_processing_error(self) -> None:
        events: list[str] = []

        @contextmanager
        def _scope():
            events.append("setup")
            try:
                yield {}
            finally:
                events.append("cleanup")

        summary, queue = _run(
            [_item("a")],
            build_raises=RuntimeError("cannot build"),
            resource_scope=_scope(),
        )

        assert summary.failed == 1
        assert queue.failed == ["a"]
        assert events == ["setup", "cleanup"]

    def test_resource_scope_cleanup_error_propagates_after_queue_outcome(self) -> None:
        summaries: list[QueueRunSummary] = []
        queue = _FakeQueue([_item("a")])

        @contextmanager
        def _scope():
            yield {}
            raise RuntimeError("cleanup failed")

        with pytest.raises(RuntimeError, match="cleanup failed"):
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=lambda item: Transaction(
                    reference=item.reference,
                    steps=[_SuccessStep("step", 1)],
                ),
                config={},
                credentials=_CREDS,
                worker_id="worker",
                resource_scope=_scope(),
                on_finish=lambda summary: summaries.append(summary),
            )

        assert queue.completed == ["a"]
        assert queue.failed == []
        assert summaries == [QueueRunSummary(processed=1, completed=1)]

    def test_on_start_keyword_is_not_accepted(self) -> None:
        with pytest.raises(TypeError, match="on_start"):
            run_queue_loop(
                queue=_FakeQueue([]),
                engine=Engine(),
                build_transaction=lambda item: Transaction(reference=item.reference),
                config={},
                credentials=_CREDS,
                on_start=lambda config: {},  # type: ignore[call-arg]
            )

    def test_on_finish_fires_once_with_final_summary(self) -> None:
        summaries: list[QueueRunSummary] = []

        summary, queue = _run(
            [_item("a"), _item("b")],
            on_finish=lambda final_summary: summaries.append(final_summary),
        )

        assert queue.completed == ["a", "b"]
        assert summaries == [summary]
        assert summaries[0].processed == 2
        assert summaries[0].completed == 2

    def test_on_finish_fires_when_stop_event_is_already_set(self) -> None:
        event = threading.Event()
        event.set()
        summaries: list[QueueRunSummary] = []

        summary, queue = _run(
            [_item("a")],
            stop_event=event,
            on_finish=lambda final_summary: summaries.append(final_summary),
        )

        assert queue.completed == []
        assert summaries == [summary]
        assert summary.processed == 0

    def test_on_finish_fires_when_queue_processing_raises(self) -> None:
        summaries: list[QueueRunSummary] = []

        class _FailingQueue(_FakeQueue):
            def next_item(self, worker_id: str = "") -> QueueItem | None:
                raise RuntimeError("queue unavailable")

        with pytest.raises(RuntimeError, match="queue unavailable"):
            run_queue_loop(
                queue=_FailingQueue([]),
                engine=Engine(),
                build_transaction=lambda item: Transaction(reference=item.reference),
                config={},
                credentials=_CREDS,
                worker_id="worker",
                on_finish=lambda final_summary: summaries.append(final_summary),
            )

        assert len(summaries) == 1
        assert summaries[0] == QueueRunSummary()

    def test_on_finish_exception_is_logged_and_swallowed(self, caplog) -> None:
        logger = logging.getLogger("test.runner.on_finish")

        def _fail_finish(summary: QueueRunSummary) -> None:
            raise RuntimeError("cleanup failed")

        with caplog.at_level(logging.ERROR, logger=logger.name):
            summary, queue = _run(
                [_item("a")],
                logger=logger,
                on_finish=_fail_finish,
            )

        assert summary.completed == 1
        assert summary.lifecycle_errors == 1
        assert queue.completed == ["a"]
        assert any(
            record.__dict__.get("event") == "on_finish_error"
            and record.getMessage() == "on_finish callback raised during lifecycle cleanup"
            for record in caplog.records
        )

    def test_on_finish_memory_error_propagates(self) -> None:
        def _fail_finish(summary: QueueRunSummary) -> None:
            raise MemoryError("out of memory")

        with pytest.raises(MemoryError, match="out of memory"):
            _run([_item("a")], on_finish=_fail_finish)

    def test_on_finish_fatal_does_not_replace_active_fatal_exit(self) -> None:
        def _fail_finish(summary: QueueRunSummary) -> None:
            raise SystemExit("finish fatal failure")

        with pytest.raises(MemoryError, match="processing fatal failure") as exc_info:
            _run(
                [_item("fatal")],
                build_raises=MemoryError("processing fatal failure"),
                on_finish=_fail_finish,
            )

        assert exc_info.value.__notes__ == [
            "on_finish cleanup also raised SystemExit: finish fatal failure"
        ]

    def test_successful_on_finish_does_not_increment_lifecycle_errors(self) -> None:
        summary, _ = _run([_item("a")], on_finish=lambda final_summary: None)

        assert summary.lifecycle_errors == 0

    def test_omitted_hooks_preserve_current_behavior(self) -> None:
        summary, queue = _run([_item("a")])

        assert summary == QueueRunSummary(processed=1, completed=1, failed=0)
        assert queue.completed == ["a"]


_STARTUP_LOGGER = "test.startup.transaction_prepare"


def _startup_tx_queue(tmp_path, reference):
    queue = _RecordingSqliteQueue([_item(reference)], str(tmp_path / "queue.db"))
    return queue, str(tmp_path / "transactions.db")


def _set_future_transaction_schema(transaction_db):
    runner_module._prepare_transaction_database(transaction_db)
    conn = sqlite3.connect(transaction_db)
    try:
        conn.execute(
            "UPDATE rpacore_schema_versions SET version = 13 "
            "WHERE component = 'transactions'"
        )
        conn.commit()
    finally:
        conn.close()


class _StartupPrepareTrace:
    """Fail transaction schema assurance with queued errors, counting attempts."""

    def __init__(self, monkeypatch, errors):
        self.connections: list[sqlite3.Connection] = []
        # Connections opened so far, recorded as each preparation attempt ends.
        self.connections_after_attempt: list[int] = []
        pending = list(errors)
        real_ensure = persistence_module._ensure_schema
        real_connect = persistence_module._connect
        real_prepare = runner_module._prepare_transaction_database

        def flaky_ensure(conn):
            if pending:
                raise pending.pop(0)
            return real_ensure(conn)

        def counting_connect(path, *, readonly=False):
            conn = real_connect(path, readonly=readonly)
            self.connections.append(conn)
            return conn

        def counted_prepare(path):
            try:
                return real_prepare(path)
            finally:
                self.connections_after_attempt.append(len(self.connections))

        monkeypatch.setattr(persistence_module, "_ensure_schema", flaky_ensure)
        monkeypatch.setattr(persistence_module, "_connect", counting_connect)
        monkeypatch.setattr(runner_module, "_prepare_transaction_database", counted_prepare)

    @property
    def attempts(self) -> int:
        return len(self.connections_after_attempt)


def _run_startup(queue, transaction_db, caplog, summaries, *, stop_event=None):
    logger = logging.getLogger(_STARTUP_LOGGER)
    with caplog.at_level(logging.INFO, logger=logger.name):
        return run_queue_loop(
            queue, Engine(),
            lambda item: Transaction(
                reference=item.reference, steps=[_SuccessStep("step", 1)]
            ),
            {}, _CREDS, worker_id="test-worker", logger=logger,
            transaction_db_path=transaction_db, stop_event=stop_event,
            on_finish=summaries.append,
        )


def _records(caplog, event):
    return [r for r in caplog.records if getattr(r, "event", None) == event]


def _run_outcomes(caplog):
    return [
        (r.event, r.levelno)
        for r in caplog.records
        if getattr(r, "event", "").startswith("queue_run_")
    ]


def _assert_connection_closed(conn):
    with pytest.raises(sqlite3.ProgrammingError):
        conn.execute("SELECT 1")


def _assert_never_claimed(queue, reference):
    stored = queue.get_item(reference)
    assert stored.status is QueueStatus.PENDING
    assert stored.retry_count == 0
    assert stored.transaction_id == ""
    assert queue.list_attempts(reference) == []


@pytest.mark.parametrize("failures", [1, 2], ids=["locked-once", "locked-twice"])
def test_startup_transaction_prepare_retries_transient_lock(
    tmp_path, monkeypatch, caplog, failures
):
    queue, transaction_db = _startup_tx_queue(tmp_path, "startup-tx-retry")
    errors = [sqlite3.OperationalError("database is locked") for _ in range(failures)]
    trace = _StartupPrepareTrace(monkeypatch, errors)
    summaries = []
    summary = _run_startup(queue, transaction_db, caplog, summaries)

    assert summary.processed == summary.completed == 1
    assert summary.failed == 0
    assert summaries == [summary]
    # One new connection per attempt, each closed before the next attempt.
    assert trace.connections_after_attempt == list(range(1, failures + 2))
    for conn in trace.connections[: failures + 1]:
        _assert_connection_closed(conn)
    assert queue._clock.sleeps == [0.05, 0.1][:failures]
    warnings = _records(caplog, "transaction_prepare_retry")
    assert len(warnings) == failures
    for attempt, warning in enumerate(warnings, start=1):
        assert warning.levelno == logging.WARNING
        assert warning.name == _STARTUP_LOGGER
        assert warning.operation == "prepare_transaction_database"
        assert warning.worker_id == "test-worker"
        assert warning.queue_item_id == ""
        assert warning.max_attempts == 3
        assert warning.attempt == attempt
        assert warning.retry_delay_seconds == [0.05, 0.1][attempt - 1]
    assert queue.get_item("startup-tx-retry").status is QueueStatus.SUCCESSFUL
    assert len(queue.list_attempts("startup-tx-retry")) == 1


def test_startup_transaction_prepare_exhausted_lock_aborts_run(
    tmp_path, monkeypatch, caplog
):
    queue, transaction_db = _startup_tx_queue(tmp_path, "startup-tx-exhausted")
    errors = [sqlite3.OperationalError("database is locked") for _ in range(3)]
    trace = _StartupPrepareTrace(monkeypatch, errors)
    summaries = []
    with pytest.raises(sqlite3.OperationalError) as raised:
        _run_startup(queue, transaction_db, caplog, summaries)

    assert raised.value is errors[2]
    assert trace.connections_after_attempt == [1, 2, 3]
    for conn in trace.connections:
        _assert_connection_closed(conn)
    warnings = _records(caplog, "transaction_prepare_retry")
    assert [warning.attempt for warning in warnings] == [1, 2]
    assert queue._clock.sleeps == [0.05, 0.1]
    assert _run_outcomes(caplog) == [("queue_run_aborted", logging.ERROR)]
    assert summaries == [QueueRunSummary()]
    _assert_never_claimed(queue, "startup-tx-exhausted")


def test_startup_transaction_prepare_stop_between_attempts_ends_run(
    tmp_path, monkeypatch, caplog
):
    queue, transaction_db = _startup_tx_queue(tmp_path, "startup-tx-stop")
    stop = threading.Event()

    class StopClock(_RecordingClock):
        def sleep(self, seconds: float) -> None:
            super().sleep(seconds)
            stop.set()

    queue._clock = StopClock()
    trace = _StartupPrepareTrace(
        monkeypatch, [sqlite3.OperationalError("database is locked")]
    )
    summaries = []
    summary = _run_startup(queue, transaction_db, caplog, summaries, stop_event=stop)

    assert summary == QueueRunSummary()
    assert trace.attempts == 1
    assert queue._clock.sleeps == [0.05]
    assert len(_records(caplog, "transaction_prepare_retry")) == 1
    assert _run_outcomes(caplog) == [("queue_run_completed", logging.INFO)]
    assert summaries == [QueueRunSummary()]
    _assert_never_claimed(queue, "startup-tx-stop")


_DISK_IO_ERROR = sqlite3.OperationalError("disk I/O error")


@pytest.mark.parametrize(
    ("future_schema", "errors", "expected"),
    [
        (False, [_DISK_IO_ERROR], sqlite3.OperationalError),
        # No injected error: the real compatibility read rejects version 13.
        (True, [], RuntimeError),
    ],
    ids=["disk-io", "future-schema"],
)
def test_startup_transaction_prepare_non_transient_error_is_not_retried(
    tmp_path, monkeypatch, caplog, future_schema, errors, expected
):
    reference = "startup-tx-non-transient"
    queue, transaction_db = _startup_tx_queue(tmp_path, reference)
    before = None
    if future_schema:
        _set_future_transaction_schema(transaction_db)
        before = Path(transaction_db).read_bytes()
    trace = _StartupPrepareTrace(monkeypatch, errors)
    summaries = []
    with pytest.raises(expected) as raised:
        _run_startup(queue, transaction_db, caplog, summaries)

    if future_schema:
        assert "version 13" in str(raised.value)
        assert Path(transaction_db).read_bytes() == before
    else:
        assert raised.value is _DISK_IO_ERROR
    assert trace.attempts == 1
    assert _records(caplog, "transaction_prepare_retry") == []
    assert _run_outcomes(caplog) == [("queue_run_aborted", logging.ERROR)]
    assert summaries == [QueueRunSummary()]
    _assert_never_claimed(queue, reference)


def test_startup_transaction_prepare_first_attempt_runs_when_already_stopped(
    tmp_path, monkeypatch, caplog
):
    queue, transaction_db = _startup_tx_queue(tmp_path, "startup-tx-prestopped")
    _set_future_transaction_schema(transaction_db)
    trace = _StartupPrepareTrace(monkeypatch, [])
    stop = threading.Event()
    stop.set()
    summaries = []
    with pytest.raises(RuntimeError, match="version 13"):
        _run_startup(queue, transaction_db, caplog, summaries, stop_event=stop)

    assert trace.attempts == 1
    assert _records(caplog, "transaction_prepare_retry") == []
    assert summaries == [QueueRunSummary()]
    _assert_never_claimed(queue, "startup-tx-prestopped")
