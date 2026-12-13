"""Tests for transition_sink forwarding in run_queue_loop (P10-187 S3)."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import rpacore.runner as runner_module
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.persistence import load_transaction
from rpacore.queue import QueueItem, QueueStatus, SqliteQueue
from rpacore.runner import run_queue_loop
from rpacore.step import Step
from rpacore.transaction import HistoryEvent, Transaction
from rpacore.transition import ExecutionTransition
from tests.fake_remote_queue import FakeRemoteQueue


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
    class _OldSignatureEngine(Engine):
        def run(self, ctx, *, checkpoint=None) -> None:  # type: ignore[override]
            super().run(ctx, checkpoint=checkpoint)

    queue = _sqlite_queue(tmp_path, [_item("old-signature")])
    summary = run_queue_loop(
        queue=queue,
        engine=_OldSignatureEngine(),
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
