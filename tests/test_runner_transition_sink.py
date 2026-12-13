"""Tests for transition_sink forwarding in run_queue_loop (P10-187 S3)."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import rpacore.runner as runner_module
from rpacore._json_state import JsonStateError
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.exceptions import ExecutionValidationError
from rpacore.persistence import TransactionFenceError, load_transaction
from rpacore.queue import (
    QueueAttemptOutcome,
    QueueItem,
    QueueLeaseLostError,
    QueueStatus,
    SqliteQueue,
)
from rpacore.runner import QueueRunSummary, run_queue_loop
from rpacore.step import Step
from rpacore.transaction import HistoryEvent, Transaction
from rpacore.transition import ExecutionTransition
from tests.fake_remote_queue import FakeRemoteQueue
from tests.sink_helpers import OldSignatureEngine
from tests.sink_helpers import assert_no_sink_wrapper as _assert_no_sink_wrapper


_IDENTITY = "tests.runner-transition-sink/v1"
_CREDS = EnvCredentialProvider()


class _SuccessStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        ctx.state[self.name] = "done"
        ctx.state["done"] = True


def _item(reference: str, *, payload: dict | None = None) -> QueueItem:
    return QueueItem(id=reference, reference=reference, payload=payload or {})


def _build_success(item: QueueItem) -> Transaction:
    return Transaction(
        reference=item.reference,
        steps=[_SuccessStep("step", 1)],
        definition_identity=_IDENTITY,
    )


def _sqlite_queue(tmp_path: Path, items: list[QueueItem], *, max_retries: int = 1) -> SqliteQueue:
    queue = SqliteQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "max_retries": max_retries,
            "retry_delay": 0,
            "lease_timeout": 30,
        }
    )
    for item in items:
        queue.add(item)
    return queue


class _MutableClock:
    def __init__(self, now: datetime) -> None:
        self._now = now
        self.sleeps: list[float] = []

    def now_utc(self) -> datetime:
        return self._now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


@pytest.mark.parametrize("case", [pytest.param("two", id="SINK-11-queue-generator")])
def test_queue_state_fields_from_one_shot_generator(tmp_path: Path, case: str) -> None:
    facts: list[ExecutionTransition] = []
    queue = _sqlite_queue(
        tmp_path,
        [
            _item("item-one", payload={"seed": "one"}),
            _item("item-two", payload={"seed": "two"}),
        ],
    )

    summary = run_queue_loop(
        queue=queue,
        engine=Engine(),
        build_transaction=_build_success,
        config={},
        credentials=_CREDS,
        worker_id="worker-1",
        transition_sink=facts.append,
        # shortcut: one-shot generator; runner must materialize it once
        transition_state_fields=(field for field in ("seed", "done")),
    )

    assert summary.completed == 2
    by_transaction: dict[str, list[ExecutionTransition]] = {}
    for fact in facts:
        by_transaction.setdefault(fact.transaction_id, []).append(fact)
    assert len(by_transaction) == 2
    terminal_states = [tx_facts[-1].checkpoint_state for tx_facts in by_transaction.values()]
    assert {"seed": "one", "done": True} in terminal_states
    assert {"seed": "two", "done": True} in terminal_states
    for tx_facts in by_transaction.values():
        for fact in tx_facts:
            assert set(fact.checkpoint_state) <= {"seed", "done"}


@pytest.mark.parametrize("case", [pytest.param("scoped", id="SINK-11-scoped-branch")])
def test_sink_forwarded_through_resource_scope_branch(
    tmp_path: Path, case: str
) -> None:
    events: list[str] = []

    @contextmanager
    def scope() -> Iterator[dict[str, object]]:
        events.append("enter")
        try:
            yield {"session": "scoped"}
        finally:
            events.append("exit")

    facts: list[ExecutionTransition] = []
    queue = _sqlite_queue(
        tmp_path,
        [
            _item("scoped-one", payload={"seed": "one"}),
            _item("scoped-two", payload={"seed": "two"}),
        ],
    )
    summary = run_queue_loop(
        queue=queue,
        engine=Engine(),
        build_transaction=_build_success,
        config={},
        credentials=_CREDS,
        worker_id="worker-1",
        transaction_db_path=str(tmp_path / "transactions.db"),
        resource_scope=scope(),
        transition_sink=facts.append,
        # shortcut: one-shot generator; runner must materialize it once
        transition_state_fields=(field for field in ("seed", "done")),
    )

    assert events == ["enter", "exit"]
    assert summary.completed == 2
    by_transaction: dict[str, list[ExecutionTransition]] = {}
    for fact in facts:
        by_transaction.setdefault(fact.transaction_id, []).append(fact)
    assert len(by_transaction) == 2
    terminal_states = [
        tx_facts[-1].checkpoint_state for tx_facts in by_transaction.values()
    ]
    assert {"seed": "one", "done": True} in terminal_states
    assert {"seed": "two", "done": True} in terminal_states


@pytest.mark.parametrize("case", [pytest.param("old", id="SINK-15")])
def test_old_signature_engine_without_sink_through_queue(tmp_path: Path, case: str) -> None:
    queue = _sqlite_queue(tmp_path, [_item("old-signature")])
    summary = run_queue_loop(
        queue=queue,
        engine=OldSignatureEngine(),
        build_transaction=_build_success,
        config={},
        credentials=_CREDS,
        worker_id="worker-1",
    )

    assert summary.completed == 1


@pytest.mark.parametrize("case", [pytest.param("sqlite", id="SINK-20-sqlite")])
def test_sink_precedes_checkpoint_sqlite(tmp_path: Path, case: str) -> None:
    db_path = str(tmp_path / "transactions.db")
    queue = _sqlite_queue(tmp_path, [_item("sink-first")])
    absent_at_sink: list[tuple[int, bool]] = []
    facts: list[ExecutionTransition] = []

    def sink(fact: ExecutionTransition) -> None:
        facts.append(fact)
        loaded = load_transaction(fact.transaction_id, db_path, readonly=True)
        absent_at_sink.append(
            (fact.sequence, fact.sequence not in {e.sequence for e in loaded.history})
        )

    summary = run_queue_loop(
        queue=queue,
        engine=Engine(),
        build_transaction=_build_success,
        config={},
        credentials=_CREDS,
        worker_id="worker-1",
        transaction_db_path=db_path,
        transition_sink=sink,
    )

    assert summary.completed == 1
    assert [event for event, _ in absent_at_sink] == [f.sequence for f in facts]
    assert absent_at_sink
    assert all(absent for _, absent in absent_at_sink)


@pytest.mark.parametrize("case", [pytest.param("remote", id="SINK-20-custom-provider")])
def test_sink_precedes_renew_lease_custom_provider(tmp_path: Path, case: str) -> None:
    events: list[tuple[str, str]] = []

    class _RecordingQueue(FakeRemoteQueue):
        def renew_lease(self, item_id, *, claimed_by, claim_token):
            if threading.current_thread() is threading.main_thread():
                events.append(("renew_lease", ""))
            return super().renew_lease(
                item_id, claimed_by=claimed_by, claim_token=claim_token
            )

    def sink(fact: ExecutionTransition) -> None:
        events.append(("sink", fact.event))

    queue = _RecordingQueue([_item("remote-sink-first")])
    summary = run_queue_loop(
        queue=queue,
        engine=Engine(),
        build_transaction=_build_success,
        config={},
        credentials=_CREDS,
        worker_id="worker-1",
        transaction_db_path=str(tmp_path / "transactions.db"),
        transition_sink=sink,
    )

    assert summary.completed == 1
    assert events == [
        ("sink", HistoryEvent.TRANSACTION_STARTED.value),
        ("renew_lease", ""),
        ("sink", HistoryEvent.STEP_STARTED.value),
        ("renew_lease", ""),
        ("sink", HistoryEvent.STEP_SUCCEEDED.value),
        ("sink", HistoryEvent.TRANSACTION_COMPLETED.value),
    ]


@pytest.mark.parametrize("case", [pytest.param("redelivery", id="SINK-21")])
def test_sink_sequences_contiguous_across_redelivery(tmp_path: Path, case: str) -> None:
    db_path = str(tmp_path / "transactions.db")
    queue = _sqlite_queue(tmp_path, [_item("interrupted")], max_retries=1)
    clock = _MutableClock(datetime(2026, 7, 27, tzinfo=timezone.utc))
    queue._clock = clock  # type: ignore[assignment]
    executions = {"count": 0}

    class _CrashesOnceStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            executions["count"] += 1
            if executions["count"] == 1:
                raise KeyboardInterrupt
            ctx.state["done"] = True

    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[_CrashesOnceStep("step", 1)],
            definition_identity=_IDENTITY,
        )

    facts: list[ExecutionTransition] = []

    def run(worker_id: str):
        return run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id=worker_id,
            transaction_db_path=db_path,
            transition_sink=facts.append,
        )

    with pytest.raises(KeyboardInterrupt):
        run("crashed-worker")

    stored = queue.get_item("interrupted")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS

    clock.advance(queue.lease_timeout + 1)
    summary = run("replacement-worker")

    assert summary.completed == 1
    loaded = load_transaction(stored.transaction_id, db_path, readonly=True)
    last_sequence = loaded.history[-1].sequence
    deduped: dict[str, ExecutionTransition] = {}
    for fact in facts:
        deduped[fact.transition_id] = fact
    assert sorted(f.sequence for f in deduped.values()) == list(
        range(1, last_sequence + 1)
    )
    assert HistoryEvent.STEP_INTERRUPTED.value in [f.event for f in deduped.values()]


@pytest.mark.parametrize("case", [pytest.param("lost-checkpoint", id="SINK-22")])
def test_lost_step_succeeded_fact_replaced_by_step_interrupted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    db_path = str(tmp_path / "transactions.db")
    queue = _sqlite_queue(tmp_path, [_item("lost-checkpoint")], max_retries=1)
    real_save = runner_module._save_queue_transaction_fenced
    failed_once = {"done": False}

    def flaky_save(transaction, **kwargs):
        if (
            not failed_once["done"]
            and transaction.history
            and transaction.history[-1].event is HistoryEvent.STEP_SUCCEEDED
        ):
            failed_once["done"] = True
            raise RuntimeError("checkpoint save failed once")
        return real_save(transaction, **kwargs)

    monkeypatch.setattr(runner_module, "_save_queue_transaction_fenced", flaky_save)
    facts: list[ExecutionTransition] = []

    summary = run_queue_loop(
        queue=queue,
        engine=Engine(),
        build_transaction=_build_success,
        config={},
        credentials=_CREDS,
        worker_id="worker-1",
        transaction_db_path=db_path,
        transition_sink=facts.append,
    )

    assert failed_once["done"] is True
    assert summary.completed == 1
    by_id: dict[str, list[ExecutionTransition]] = {}
    for fact in facts:
        by_id.setdefault(fact.transition_id, []).append(fact)
    repeated = [group for group in by_id.values() if len(group) > 1]
    assert len(repeated) == 1
    group = repeated[0]
    assert [fact.event for fact in group] == [
        HistoryEvent.STEP_SUCCEEDED.value,
        HistoryEvent.STEP_INTERRUPTED.value,
    ]
    loaded = load_transaction(group[0].transaction_id, db_path, readonly=True)
    entry = next(
        e for e in loaded.history if e.sequence == group[0].sequence
    )
    assert entry.event is HistoryEvent.STEP_INTERRUPTED


@pytest.mark.parametrize(
    ("kwargs", "error_type"),
    [
        pytest.param(
            {"transition_sink": object()},
            TypeError,
            id="SINK-29-non-callable-sink",
        ),
        pytest.param(
            {"transition_state_fields": ("done",)},
            ValueError,
            id="SINK-29-fields-without-sink",
        ),
    ],
)
def test_invalid_sink_arguments_fail_before_setup(
    tmp_path: Path, kwargs: dict[str, object], error_type: type[Exception]
) -> None:
    db_path = tmp_path / "transactions.db"
    queue = FakeRemoteQueue([_item("never-claimed")])
    entered: list[str] = []
    finishes: list[object] = []
    builds: list[str] = []

    class _RecordingScope:
        def __enter__(self) -> dict[str, object]:
            entered.append("enter")
            return {}

        def __exit__(self, *args: object) -> bool:
            entered.append("exit")
            return False

    def build(item: QueueItem) -> Transaction:
        builds.append(item.id)
        return _build_success(item)

    with pytest.raises(error_type):
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            transaction_db_path=str(db_path),
            resource_scope=_RecordingScope(),
            on_finish=finishes.append,
            **kwargs,  # type: ignore[arg-type]
        )

    assert not db_path.exists()
    assert entered == []
    assert builds == []
    assert queue.call_count("next_item") == 0
    assert len(finishes) == 1
    stored = queue.get_item("never-claimed")
    assert stored is not None
    assert stored.status is QueueStatus.PENDING


@pytest.mark.parametrize(
    "error_type",
    [
        pytest.param(RuntimeError, id="SINK-23-runtime-error"),
        pytest.param(ExecutionValidationError, id="SINK-23-execution-validation-error"),
        pytest.param(JsonStateError, id="SINK-23-json-state-error"),
        pytest.param(QueueLeaseLostError, id="SINK-23-queue-lease-lost-error"),
        pytest.param(TransactionFenceError, id="SINK-23-transaction-fence-error"),
    ],
)
def test_sink_error_fails_item_for_retry_never_completes(
    tmp_path: Path, error_type: type[Exception]
) -> None:
    queue = _sqlite_queue(tmp_path, [_item("sink-fails")], max_retries=1)
    boom = error_type("sink failed")
    summaries: list[QueueRunSummary] = []

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    with pytest.raises(error_type) as excinfo:
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=_build_success,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            on_finish=summaries.append,
            transition_sink=sink,
        )

    assert excinfo.value is boom
    _assert_no_sink_wrapper(excinfo.value)
    stored = queue.get_item("sink-fails")
    assert stored is not None
    assert stored.status is QueueStatus.PENDING
    assert stored.retry_count == 1
    assert [attempt.outcome for attempt in queue.list_attempts("sink-fails")] == [
        QueueAttemptOutcome.RETRY_SCHEDULED
    ]
    assert len(summaries) == 1
    summary = summaries[0]
    assert (summary.processed, summary.completed, summary.failed) == (1, 0, 1)
    assert summary.retry_scheduled == 1
    assert summary.lease_lost == 0


@pytest.mark.parametrize("case", [pytest.param("after-item", id="SINK-24")])
def test_sink_error_passed_to_after_item(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, case: str
) -> None:
    queue = _sqlite_queue(tmp_path, [_item("after-item-sink")])
    boom = RuntimeError("sink failed")
    after_calls: list[tuple[QueueItem, Transaction | None, Exception | None]] = []
    logger = logging.getLogger("test.runner.sink-24")

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    with caplog.at_level(logging.ERROR, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=_build_success,
                config={},
                credentials=_CREDS,
                worker_id="worker-1",
                logger=logger,
                after_item=lambda item, tx, error: after_calls.append((item, tx, error)),
                transition_sink=sink,
            )

    assert excinfo.value is boom
    _assert_no_sink_wrapper(excinfo.value)
    assert len(after_calls) == 1
    assert after_calls[0][0].id == "after-item-sink"
    assert after_calls[0][2] is boom
    item_errors = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_item_error"
    ]
    assert len(item_errors) == 1
    assert item_errors[0].exc_info is not None
    assert item_errors[0].exc_info[1] is boom


@pytest.mark.parametrize(
    "use_scope",
    [
        pytest.param(False, id="SINK-25-no-scope"),
        pytest.param(True, id="SINK-25-suppressing-scope"),
    ],
)
def test_sink_error_stops_worker_and_claims_no_further_item(
    tmp_path: Path, use_scope: bool
) -> None:
    queue = _sqlite_queue(
        tmp_path,
        [_item("first-item"), _item("second-item")],
        max_retries=1,
    )
    boom = RuntimeError("sink failed on first item")
    builds: list[str] = []
    summaries: list[QueueRunSummary] = []
    exit_calls: list[tuple[object, object, object, bool]] = []

    class _SuppressingScope:
        def __enter__(self) -> dict[str, object]:
            return {}

        def __exit__(self, exc_type, exc, tb) -> bool:
            exit_calls.append((exc_type, exc, tb, tb is exc.__traceback__))
            return True

    def build(item: QueueItem) -> Transaction:
        builds.append(item.id)
        return _build_success(item)

    def sink(fact: ExecutionTransition) -> None:
        if fact.transaction_reference == "first-item":
            raise boom

    scope_kwargs: dict[str, object] = {}
    if use_scope:
        scope_kwargs["resource_scope"] = _SuppressingScope()

    with pytest.raises(RuntimeError) as excinfo:
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=build,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            on_finish=summaries.append,
            transition_sink=sink,
            **scope_kwargs,  # type: ignore[arg-type]
        )

    assert excinfo.value is boom
    _assert_no_sink_wrapper(excinfo.value)
    assert builds == ["first-item"]
    assert len(summaries) == 1
    assert summaries[0].processed == 1
    first = queue.get_item("first-item")
    second = queue.get_item("second-item")
    assert first is not None and second is not None
    assert first.status is QueueStatus.PENDING
    assert first.retry_count == 1
    assert second.status is QueueStatus.PENDING
    assert second.retry_count == 0
    if use_scope:
        assert len(exit_calls) == 1
        exc_type, exc_value, tb, tb_is_exc_tb = exit_calls[0]
        assert exc_type is type(boom)
        assert exc_value is boom
        assert tb is not None
        assert tb_is_exc_tb
    else:
        assert exit_calls == []


@pytest.mark.parametrize(
    "case", [pytest.param("failing-exit", id="SINK-25-failing-scope-exit")]
)
def test_sink_error_with_failing_scope_exit_notes_cleanup_on_original(
    tmp_path: Path, case: str
) -> None:
    queue = _sqlite_queue(tmp_path, [_item("scope-cleanup-item")], max_retries=1)
    boom = RuntimeError("sink failed")
    summaries: list[QueueRunSummary] = []

    class _FailingScope:
        def __enter__(self) -> dict[str, object]:
            return {}

        def __exit__(self, exc_type, exc, tb) -> bool:
            raise RuntimeError("scope cleanup unavailable")

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    with pytest.raises(RuntimeError, match="sink failed") as excinfo:
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=_build_success,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            resource_scope=_FailingScope(),
            on_finish=summaries.append,
            transition_sink=sink,
        )

    assert excinfo.value is boom
    assert excinfo.value.__notes__ == [
        "resource_scope cleanup also raised RuntimeError: "
        "scope cleanup unavailable"
    ]
    _assert_no_sink_wrapper(excinfo.value)
    assert len(summaries) == 1


@pytest.mark.parametrize(
    "case", [pytest.param("fatal-exit", id="SINK-28-fatal-scope-exit")]
)
def test_fatal_scope_exit_after_sink_error_is_not_swallowed(
    tmp_path: Path, case: str
) -> None:
    queue = _sqlite_queue(tmp_path, [_item("scope-fatal-item")], max_retries=1)
    boom = RuntimeError("sink failed")
    interrupt = KeyboardInterrupt()
    summaries: list[QueueRunSummary] = []

    class _InterruptingScope:
        def __enter__(self) -> dict[str, object]:
            return {}

        def __exit__(self, exc_type, exc, tb) -> bool:
            raise interrupt

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    with pytest.raises(KeyboardInterrupt) as excinfo:
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=_build_success,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            resource_scope=_InterruptingScope(),
            on_finish=summaries.append,
            transition_sink=sink,
        )

    assert excinfo.value is interrupt
    assert excinfo.value.__cause__ is boom
    assert getattr(boom, "__notes__", []) == []
    _assert_no_sink_wrapper(excinfo.value)
    assert len(summaries) == 1


@pytest.mark.parametrize("case", [pytest.param("heartbeat", id="SINK-26-heartbeat")])
def test_sink_error_with_heartbeat_lease_loss(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    case: str,
) -> None:
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.01)
    captured: list[runner_module._LeaseHeartbeat] = []
    original_start = runner_module._start_lease_heartbeat

    def capture_start(*args, **kwargs):
        heartbeat = original_start(*args, **kwargs)
        captured.append(heartbeat)
        return heartbeat

    monkeypatch.setattr(runner_module, "_start_lease_heartbeat", capture_start)

    queue = FakeRemoteQueue([_item("heartbeat-lease-lost")])
    boom = RuntimeError("sink failed")
    after_calls: list[str] = []
    summaries: list[QueueRunSummary] = []
    logger = logging.getLogger("test.runner.sink-26-heartbeat")

    def sink(fact: ExecutionTransition) -> None:
        queue.replace_claim("heartbeat-lease-lost", claimed_by="worker-b")
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline and not (
            captured and captured[0].error is not None
        ):
            time.sleep(0.005)
        raise boom

    with caplog.at_level(logging.ERROR, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=_build_success,
                config={},
                credentials=_CREDS,
                worker_id="worker-1",
                logger=logger,
                after_item=lambda item, tx, error: after_calls.append(item.id),
                on_finish=summaries.append,
                transition_sink=sink,
            )

    assert excinfo.value is boom
    _assert_no_sink_wrapper(excinfo.value)
    assert captured
    assert isinstance(captured[0].error, QueueLeaseLostError)
    assert after_calls == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    stored = queue.get_item("heartbeat-lease-lost")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    assert stored.claimed_by == "worker-b"
    assert len(summaries) == 1
    summary = summaries[0]
    assert summary.failed == 1
    assert summary.lease_lost == 1
    assert any(
        record.__dict__.get("event") == "queue_item_lease_lost"
        for record in caplog.records
    )


@pytest.mark.parametrize("case", [pytest.param("fail", id="SINK-26-fail-lease-lost")])
def test_sink_error_with_fail_lease_loss(
    caplog: pytest.LogCaptureFixture, case: str
) -> None:
    queue = FakeRemoteQueue([_item("fail-lease-lost")])
    queue.fail_next("fail", QueueLeaseLostError("claim lost during fail"))
    boom = RuntimeError("sink failed")
    after_calls: list[tuple[QueueItem, Transaction | None, Exception | None]] = []
    summaries: list[QueueRunSummary] = []
    logger = logging.getLogger("test.runner.sink-26-fail")

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    with caplog.at_level(logging.ERROR, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=_build_success,
                config={},
                credentials=_CREDS,
                worker_id="worker-1",
                logger=logger,
                after_item=lambda item, tx, error: after_calls.append((item, tx, error)),
                on_finish=summaries.append,
                transition_sink=sink,
            )

    assert excinfo.value is boom
    _assert_no_sink_wrapper(excinfo.value)
    assert len(after_calls) == 1
    assert after_calls[0][2] is boom
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 1
    stored = queue.get_item("fail-lease-lost")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    assert len(summaries) == 1
    summary = summaries[0]
    assert summary.failed == 1
    assert summary.lease_lost == 1
    assert any(
        record.__dict__.get("event") == "queue_item_lease_lost"
        for record in caplog.records
    )


@pytest.mark.parametrize("case", [pytest.param("fail-error", id="SINK-27")])
def test_sink_error_raised_when_fail_transition_fails(
    caplog: pytest.LogCaptureFixture, case: str
) -> None:
    queue = FakeRemoteQueue([_item("fail-transition-error")])
    queue.fail_next("fail", RuntimeError("provider fail unavailable"))
    boom = RuntimeError("sink failed")
    summaries: list[QueueRunSummary] = []
    logger = logging.getLogger("test.runner.sink-27")

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    with caplog.at_level(logging.ERROR, logger=logger.name):
        with pytest.raises(RuntimeError) as excinfo:
            run_queue_loop(
                queue=queue,
                engine=Engine(),
                build_transaction=_build_success,
                config={},
                credentials=_CREDS,
                worker_id="worker-1",
                logger=logger,
                on_finish=summaries.append,
                transition_sink=sink,
            )

    assert excinfo.value is boom
    _assert_no_sink_wrapper(excinfo.value)
    assert boom.__notes__ == [
        "queue.fail cleanup also raised RuntimeError: provider fail unavailable"
    ]
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 1
    assert len(summaries) == 1
    assert any(
        record.__dict__.get("event") == "queue_item_transition_error"
        for record in caplog.records
    )


@pytest.mark.parametrize(
    "error_type",
    [
        pytest.param(MemoryError, id="SINK-28-memory-error"),
        pytest.param(KeyboardInterrupt, id="SINK-28-keyboard-interrupt"),
        pytest.param(SystemExit, id="SINK-28-system-exit"),
    ],
)
def test_fatal_sink_signals_propagate_unwrapped_without_transition(
    error_type: type[BaseException],
) -> None:
    queue = FakeRemoteQueue([_item("fatal-sink")])
    boom = error_type("sink fatal")
    facts: list[ExecutionTransition] = []
    summaries: list[QueueRunSummary] = []

    def sink(fact: ExecutionTransition) -> None:
        facts.append(fact)
        if fact.event == HistoryEvent.STEP_STARTED.value:
            raise boom

    with pytest.raises(error_type) as excinfo:
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=_build_success,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            on_finish=summaries.append,
            transition_sink=sink,
        )

    assert excinfo.value is boom
    _assert_no_sink_wrapper(excinfo.value)
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    stored = queue.get_item("fatal-sink")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    assert len(summaries) == 1
    expected_events = [
        HistoryEvent.TRANSACTION_STARTED.value,
        HistoryEvent.STEP_STARTED.value,
    ]
    if error_type is MemoryError:
        # The engine's MemoryError handling appends transaction_completed
        # (and checkpoints) before re-raising, as it does for any MemoryError.
        expected_events.append(HistoryEvent.TRANSACTION_COMPLETED.value)
    assert [fact.event for fact in facts] == expected_events


@pytest.mark.parametrize(
    "case", [pytest.param("heartbeat-stop", id="SINK-23-heartbeat-stop-note")]
)
def test_heartbeat_stop_failure_noted_on_sink_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    queue = _sqlite_queue(tmp_path, [_item("heartbeat-stop")])
    boom = RuntimeError("sink failed")

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    def failing_stop(heartbeat: object) -> None:
        raise RuntimeError("heartbeat stop unavailable")

    monkeypatch.setattr(runner_module, "_stop_lease_heartbeat", failing_stop)

    with pytest.raises(RuntimeError, match="sink failed") as excinfo:
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=_build_success,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            transition_sink=sink,
        )

    assert excinfo.value is boom
    assert excinfo.value.__notes__ == [
        "lease heartbeat cleanup also raised RuntimeError: "
        "heartbeat stop unavailable"
    ]
    _assert_no_sink_wrapper(excinfo.value)


@pytest.mark.parametrize(
    "fatal",
    [
        pytest.param(KeyboardInterrupt(), id="SINK-23-on-finish-keyboard-interrupt"),
        pytest.param(MemoryError("finish"), id="SINK-23-on-finish-memory-error"),
    ],
)
def test_fatal_on_finish_signal_supersedes_pending_sink_error(
    tmp_path: Path, fatal: BaseException
) -> None:
    queue = _sqlite_queue(tmp_path, [_item("fatal-finish")], max_retries=1)
    boom = RuntimeError("sink failed")
    summaries: list[QueueRunSummary] = []

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    def on_finish(summary: QueueRunSummary) -> None:
        summaries.append(summary)
        raise fatal

    with pytest.raises(type(fatal)) as excinfo:
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=_build_success,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            on_finish=on_finish,
            transition_sink=sink,
        )

    assert excinfo.value is fatal
    assert excinfo.value.__context__ is boom
    _assert_no_sink_wrapper(excinfo.value)
    assert len(summaries) == 1


@pytest.mark.parametrize(
    "case", [pytest.param("scope-reraise", id="SINK-25-scope-reraise")]
)
def test_scope_reraising_sink_exception_gets_no_cleanup_note(
    tmp_path: Path, case: str
) -> None:
    queue = _sqlite_queue(tmp_path, [_item("scope-reraise-item")], max_retries=1)
    boom = RuntimeError("sink failed")

    class _ReraiseScope:
        def __enter__(self) -> dict[str, object]:
            return {}

        def __exit__(self, exc_type, exc, tb) -> bool:
            raise exc

    def sink(fact: ExecutionTransition) -> None:
        raise boom

    with pytest.raises(RuntimeError, match="sink failed") as excinfo:
        run_queue_loop(
            queue=queue,
            engine=Engine(),
            build_transaction=_build_success,
            config={},
            credentials=_CREDS,
            worker_id="worker-1",
            resource_scope=_ReraiseScope(),
            transition_sink=sink,
        )

    assert excinfo.value is boom
    assert getattr(excinfo.value, "__notes__", []) == []
    _assert_no_sink_wrapper(excinfo.value)
