"""Public execution-transition contract and Engine integration tests."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from rpacore import ExecutionTransition
from rpacore._json_state import JsonStateError
from rpacore._kernel import _TransitionEmitter, _TransitionSinkError
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.exceptions import (
    BusinessException,
    ExecutionValidationError,
    SystemException,
)
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.persistence import load_transaction, save_transaction
from rpacore.recovery import resume_transaction
from rpacore.step import Step
from rpacore.status import Status
from rpacore.transaction import HistoryEvent, Transaction


_RECORD_FIELDS = {
    "schema_version",
    "transition_id",
    "sequence",
    "occurred_at",
    "event",
    "transaction_id",
    "transaction_reference",
    "definition_identity",
    "transaction_status",
    "execution_pass",
    "step_name",
    "step_execution_order",
    "step_status",
    "outcome_category",
    "failure_code",
    "retry_recommended",
    "checkpoint_state",
}


class _SetStateStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        ctx.state["public"] = "done"
        ctx.state["secret"] = "must-not-be-emitted"


class _SystemFailureStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise SystemException(
            "sensitive failure text",
            action=self.name,
            code="tests.transition.system_failure",
        )


def _ctx(transaction: Transaction) -> ProcessContext:
    return ProcessContext(
        transaction=transaction,
        config={"config_only": "not-a-transition"},
        resources={"runtime_handle": object()},
    )


def _transaction(*steps: Step) -> Transaction:
    return Transaction(
        reference="transition-test",
        steps=list(steps),
        definition_identity="tests.transition/v1",
        metadata={"metadata_only": "not-a-transition"},
    )


def _assert_no_sink_wrapper(exc: BaseException) -> None:
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        assert not isinstance(current, _TransitionSinkError)
        current = current.__context__


def _normalized(transitions: list[ExecutionTransition]) -> list[dict[str, object]]:
    normalized: list[dict[str, object]] = []
    for transition in transitions:
        record = transition.to_record()
        for field in ("transition_id", "transaction_id", "occurred_at"):
            record.pop(field)
        normalized.append(record)
    return normalized


def test_transition_facts_are_storage_neutral_with_or_without_checkpoint(
    tmp_path: Path,
) -> None:
    persisted_tx = _transaction(_SetStateStep("set-state", 1))
    memory_tx = _transaction(_SetStateStep("set-state", 1))
    persisted: list[ExecutionTransition] = []
    in_memory: list[ExecutionTransition] = []
    database = tmp_path / "transactions.db"

    Engine().run(
        _ctx(persisted_tx),
        transition_sink=persisted.append,
        transition_state_fields=("public",),
        checkpoint=lambda transaction: save_transaction(transaction, str(database)),
    )
    Engine().run(
        _ctx(memory_tx),
        transition_sink=in_memory.append,
        transition_state_fields=("public",),
    )

    assert _normalized(persisted) == _normalized(in_memory)
    assert load_transaction(persisted_tx.id, str(database)).status is Status.SUCCESSFUL
    assert [item.event for item in in_memory] == [
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
        HistoryEvent.TRANSACTION_COMPLETED,
    ]


def test_transition_is_minimized_allowlisted_and_detached_from_mutable_state() -> None:
    transitions: list[ExecutionTransition] = []
    tx = _transaction(_SetStateStep("set-state", 1))
    nested_state = {"items": ["original"]}
    tx.state["nested"] = nested_state
    Engine().run(
        _ctx(tx),
        transition_sink=transitions.append,
        transition_state_fields=("public", "nested", "absent"),
    )

    terminal = transitions[-1]
    record = terminal.to_record()
    expected_state = {
        "nested": {"items": ["original"]},
        "public": "done",
    }
    assert set(record) == _RECORD_FIELDS
    assert record["checkpoint_state"] == expected_state
    assert "absent" not in record["checkpoint_state"]
    serialized = json.dumps(record, sort_keys=True)
    assert "must-not-be-emitted" not in serialized
    assert "metadata_only" not in serialized
    assert "config_only" not in serialized
    assert "runtime_handle" not in serialized
    assert "sensitive failure text" not in serialized
    assert "retry_disposition" not in record

    tx.state["public"] = "mutated-after-emission"
    nested_state["items"].append("mutated-after-emission")
    assert terminal.to_record()["checkpoint_state"] == expected_state
    mutable_view = terminal.checkpoint_state
    mutable_view["public"] = "mutated-decoded-view"
    nested_view = mutable_view["nested"]
    assert isinstance(nested_view, dict)
    nested_items = nested_view["items"]
    assert isinstance(nested_items, list)
    nested_items.append("mutated-decoded-view")
    assert terminal.checkpoint_state == expected_state
    with pytest.raises(FrozenInstanceError):
        terminal.event = "mutated"  # type: ignore[misc]


def test_system_failure_recommends_retry_without_claiming_queue_outcome() -> None:
    transitions: list[ExecutionTransition] = []
    tx = _transaction(_SystemFailureStep("fail", 1))
    Engine(max_retries=0).run(_ctx(tx), transition_sink=transitions.append)

    terminal = transitions[-1].to_record()
    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED
    assert tx.retry_disposition is RetryDisposition.RETRY_EXHAUSTED
    assert terminal["outcome_category"] == OutcomeCategory.SYSTEM_FAILED.value
    assert terminal["failure_code"] == "tests.transition.system_failure"
    assert terminal["retry_recommended"] is True
    assert "retry_disposition" not in terminal


def test_business_validation_interruption_retry_and_skip_facts_are_closed() -> None:
    business: list[ExecutionTransition] = []
    business_tx = _transaction(Step("unused", 1), Step("downstream", 2))
    business_tx.steps[0].execute = lambda ctx: (_ for _ in ()).throw(  # type: ignore[method-assign]
        BusinessException(
            "business", action="unused", halts_remaining_steps=True
        )
    )
    Engine().run(_ctx(business_tx), transition_sink=business.append)
    assert business[-1].retry_recommended is False
    assert [item.event for item in business] == [
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_FAILED,
        HistoryEvent.STEP_SKIPPED,
        HistoryEvent.TRANSACTION_COMPLETED,
    ]

    invalid: list[ExecutionTransition] = []
    invalid_tx = _transaction(Step("same", 1), Step("same", 2))
    with pytest.raises(ExecutionValidationError):
        Engine().run(
            _ctx(invalid_tx),
            transition_sink=invalid.append,
            transition_state_fields=("bad",),
        )
    assert [item.event for item in invalid] == [HistoryEvent.TRANSACTION_COMPLETED]
    assert invalid[0].outcome_category == OutcomeCategory.VALIDATION_FAILED.value
    assert invalid[0].checkpoint_state == {}

    interrupted: list[ExecutionTransition] = []
    interrupted_tx = _transaction(Step("interrupt", 1))
    interrupted_tx.steps[0].execute = lambda ctx: (_ for _ in ()).throw(  # type: ignore[method-assign]
        MemoryError("interrupt")
    )
    with pytest.raises(MemoryError):
        Engine().run(_ctx(interrupted_tx), transition_sink=interrupted.append)
    assert HistoryEvent.STEP_INTERRUPTED in [item.event for item in interrupted]
    assert interrupted[-1].outcome_category == OutcomeCategory.INTERRUPTED.value
    assert interrupted[-1].retry_recommended is None

    calls = 0

    class _FlakyStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise SystemException("temporary", action=self.name)

    retried: list[ExecutionTransition] = []
    Engine(max_retries=1).run(
        _ctx(_transaction(_FlakyStep("flaky", 1))),
        transition_sink=retried.append,
    )
    assert HistoryEvent.RETRY_SCHEDULED in [item.event for item in retried]
    assert retried[-1].transaction_status == Status.SUCCESSFUL.value


def test_no_sink_keeps_ordinary_engine_behavior() -> None:
    tx = _transaction(_SetStateStep("set-state", 1))
    Engine().run(_ctx(tx))
    assert tx.status is Status.SUCCESSFUL
    assert tx.state == {
        "public": "done",
        "secret": "must-not-be-emitted",
    }


def test_transition_options_fail_before_transaction_mutation() -> None:
    cases: list[tuple[dict[str, object], type[Exception], str]] = [
        (
            {"transition_state_fields": ("public",)},
            ValueError,
            "transition_state_fields requires transition_sink",
        ),
        (
            {"transition_sink": object()},
            TypeError,
            "transition_sink must be callable or None",
        ),
        (
            {
                "transition_sink": lambda transition: None,
                "transition_state_fields": "public",
            },
            TypeError,
            "transition_state_fields must be an iterable of strings",
        ),
        (
            {
                "transition_sink": lambda transition: None,
                "transition_state_fields": ("public", "public"),
            },
            ValueError,
            "transition_state_fields must not contain duplicates",
        ),
        (
            {
                "transition_sink": lambda transition: None,
                "transition_state_fields": ("",),
            },
            ValueError,
            "transition_state_fields must contain non-empty strings",
        ),
    ]

    for kwargs, error, message in cases:
        tx = _transaction(_SetStateStep("set-state", 1))
        with pytest.raises(error, match=message):
            Engine().run(_ctx(tx), **kwargs)  # type: ignore[arg-type]
        assert tx.status is Status.PENDING
        assert tx.history == []


def test_transition_sink_precedes_checkpoint_and_checkpoint_failure() -> None:
    effects = 0
    observed: list[tuple[str, str]] = []

    class _EffectStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            nonlocal effects
            effects += 1

    def sink(transition: ExecutionTransition) -> None:
        observed.append(("sink", transition.event))

    def checkpoint(transaction: Transaction) -> None:
        event = transaction.history[-1].event.value
        observed.append(("checkpoint", event))
        if event == HistoryEvent.STEP_STARTED.value:
            raise RuntimeError("checkpoint failed after sink")

    tx = _transaction(_EffectStep("effect", 1))
    with pytest.raises(RuntimeError, match="checkpoint failed after sink"):
        Engine().run(
            _ctx(tx),
            transition_sink=sink,
            checkpoint=checkpoint,
        )

    assert effects == 0
    assert observed == [
        ("sink", HistoryEvent.TRANSACTION_STARTED.value),
        ("checkpoint", HistoryEvent.TRANSACTION_STARTED.value),
        ("sink", HistoryEvent.STEP_STARTED.value),
        ("checkpoint", HistoryEvent.STEP_STARTED.value),
    ]


def test_sink_failure_before_effect_halts_remaining_steps_and_checkpoint() -> None:
    effects = 0
    delivered: list[str] = []
    checkpoints: list[str] = []

    class _EffectStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            nonlocal effects
            effects += 1

    def fail_before_effect(transition: ExecutionTransition) -> None:
        if transition.event == HistoryEvent.STEP_STARTED.value:
            raise RuntimeError("transition unavailable")
        delivered.append(transition.event)

    with pytest.raises(RuntimeError, match="transition unavailable"):
        Engine().run(
            _ctx(_transaction(_EffectStep("effect", 1))),
            transition_sink=fail_before_effect,
            checkpoint=lambda transaction: checkpoints.append(
                transaction.history[-1].event.value
            ),
        )
    assert effects == 0
    assert delivered == [HistoryEvent.TRANSACTION_STARTED.value]
    assert checkpoints == [HistoryEvent.TRANSACTION_STARTED.value]


def test_sink_failure_after_effect_propagates_without_reexecution() -> None:
    effects = 0
    delivered: list[str] = []

    class _EffectStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            nonlocal effects
            effects += 1

    def fail_after_effect(transition: ExecutionTransition) -> None:
        if transition.event == HistoryEvent.STEP_SUCCEEDED.value:
            raise RuntimeError("after-effect transition unavailable")
        delivered.append(transition.event)

    tx = _transaction(_EffectStep("effect", 1))
    with pytest.raises(RuntimeError, match="after-effect transition unavailable"):
        Engine().run(_ctx(tx), transition_sink=fail_after_effect)

    assert effects == 1
    assert tx.status is Status.IN_PROGRESS
    assert tx.steps[0].status is Status.SUCCESSFUL
    assert tx.history[-1].event is HistoryEvent.STEP_SUCCEEDED
    assert delivered == [
        HistoryEvent.TRANSACTION_STARTED.value,
        HistoryEvent.STEP_STARTED.value,
    ]


def test_retry_scheduled_sink_failure_stops_before_retry_pass() -> None:
    calls = 0
    observed: list[str] = []

    class _FlakyStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            nonlocal calls
            calls += 1
            raise SystemException("temporary", action=self.name)

    def fail_on_retry(transition: ExecutionTransition) -> None:
        observed.append(transition.event)
        if transition.event == HistoryEvent.RETRY_SCHEDULED.value:
            raise RuntimeError("retry transition unavailable")

    tx = _transaction(_FlakyStep("flaky", 1))
    with pytest.raises(RuntimeError, match="retry transition unavailable"):
        Engine(max_retries=1).run(_ctx(tx), transition_sink=fail_on_retry)

    assert calls == 1
    assert tx.status is Status.IN_PROGRESS
    assert tx.retry_count == 1
    assert tx.steps[0].status is Status.PENDING
    assert tx.history[-1].event is HistoryEvent.RETRY_SCHEDULED
    assert observed[-1] == HistoryEvent.RETRY_SCHEDULED.value


def test_skipped_step_sink_failure_exposes_exact_partial_state() -> None:
    first = Step("first", 1)
    second = Step("second", 2)
    third = Step("third", 3)
    first.execute = lambda ctx: (_ for _ in ()).throw(  # type: ignore[method-assign]
        BusinessException("stop", action="first", halts_remaining_steps=True)
    )

    def fail_on_skip(transition: ExecutionTransition) -> None:
        if transition.event == HistoryEvent.STEP_SKIPPED.value:
            raise RuntimeError("skip transition unavailable")

    tx = _transaction(first, second, third)
    with pytest.raises(RuntimeError, match="skip transition unavailable"):
        Engine().run(_ctx(tx), transition_sink=fail_on_skip)

    assert tx.status is Status.IN_PROGRESS
    assert [step.status for step in tx.steps] == [
        Status.FAILED,
        Status.SKIPPED,
        Status.PENDING,
    ]
    assert tx.history[-1].event is HistoryEvent.STEP_SKIPPED
    assert tx.history[-1].step_name == "second"


def test_validation_sink_failure_supersedes_validation_error_after_mutation() -> None:
    observed: list[ExecutionTransition] = []
    checkpoints: list[HistoryEvent] = []

    def fail_on_validation(transition: ExecutionTransition) -> None:
        observed.append(transition)
        raise RuntimeError("validation transition unavailable")

    tx = _transaction(Step("same", 1), Step("same", 2))
    with pytest.raises(RuntimeError, match="validation transition unavailable"):
        Engine().run(
            _ctx(tx),
            transition_sink=fail_on_validation,
            checkpoint=lambda transaction: checkpoints.append(
                transaction.history[-1].event
            ),
        )

    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
    assert tx.finished_at is not None
    assert [entry.event for entry in tx.history] == [HistoryEvent.TRANSACTION_COMPLETED]
    assert [transition.event for transition in observed] == [
        HistoryEvent.TRANSACTION_COMPLETED
    ]
    assert checkpoints == []


def test_terminal_sink_failure_keeps_terminal_state_and_skips_checkpoint() -> None:
    observed: list[HistoryEvent] = []
    checkpoints: list[HistoryEvent] = []

    def fail_on_completion(transition: ExecutionTransition) -> None:
        observed.append(HistoryEvent(transition.event))
        if transition.event == HistoryEvent.TRANSACTION_COMPLETED.value:
            raise RuntimeError("terminal transition unavailable")

    tx = _transaction(_SetStateStep("set-state", 1))
    with pytest.raises(RuntimeError, match="terminal transition unavailable"):
        Engine().run(
            _ctx(tx),
            transition_sink=fail_on_completion,
            checkpoint=lambda transaction: checkpoints.append(
                transaction.history[-1].event
            ),
        )

    assert tx.status is Status.SUCCESSFUL
    assert tx.outcome_category is OutcomeCategory.SUCCESSFUL
    assert tx.finished_at is not None
    assert tx.history[-1].event is HistoryEvent.TRANSACTION_COMPLETED
    assert observed[-1] is HistoryEvent.TRANSACTION_COMPLETED
    assert HistoryEvent.TRANSACTION_COMPLETED not in checkpoints
    assert checkpoints[-1] is HistoryEvent.STEP_SUCCEEDED


def _self_containing_list() -> list[object]:
    cyclic: list[object] = []
    cyclic.append(cyclic)
    return cyclic


_SELECTED = "execution_transition.checkpoint_state['f']"


@pytest.mark.parametrize(
    ("make_value", "expected_start"),
    [
        pytest.param(
            threading.Lock, f"{_SELECTED} expected JSON value; got lock", id="lock"
        ),
        pytest.param(
            lambda: {1, 2}, f"{_SELECTED} expected JSON value; got set", id="set"
        ),
        pytest.param(
            _self_containing_list,
            f"{_SELECTED}[0] expected acyclic JSON value",
            id="cycle",
        ),
    ],
)
def test_non_json_selected_state_raises_before_sink(
    make_value: Callable[[], object], expected_start: str
) -> None:
    sink: list[ExecutionTransition] = []
    tx = _transaction(Step("step", 1))
    tx.state["f"] = make_value()
    emitter = _TransitionEmitter(sink.append, transition_state_fields=("f",))

    with pytest.raises(JsonStateError) as excinfo:
        emitter.append(tx, HistoryEvent.TRANSACTION_STARTED)

    assert str(excinfo.value).startswith(expected_start)
    assert sink == []


class _MemoryOnceStep(Step):
    def __init__(self, name: str, execution_order: int) -> None:
        super().__init__(name, execution_order)
        self._calls = 0

    def execute(self, ctx: ProcessContext) -> None:
        self._calls += 1
        if self._calls == 1:
            raise MemoryError("interrupt once")


def _resumed_transaction(
    tmp_path: Path,
    step_statuses: tuple[Status, ...],
    *,
    transaction_status: Status,
    retry_count: int = 0,
) -> Transaction:
    database = tmp_path / "transactions.db"
    steps = [
        _SetStateStep(f"step{index}", index)
        for index in range(1, len(step_statuses) + 1)
    ]
    for step, status in zip(steps, step_statuses, strict=True):
        step.status = status
        if status is Status.FAILED:
            step.exceptions.append(BusinessException("business", action=step.name))
    tx = _transaction(*steps)
    tx.status = transaction_status
    tx.retry_count = retry_count
    tx.append_history(HistoryEvent.TRANSACTION_STARTED)
    save_transaction(tx, str(database))
    fresh_steps = [
        _SetStateStep(step.name, step.execution_order) for step in steps
    ]
    return resume_transaction(
        tx.id,
        fresh_steps,
        db_path=str(database),
        definition_identity=tx.definition_identity,
    )


class TestResumeFacts:
    @pytest.mark.parametrize(
        (
            "step_statuses",
            "transaction_status",
            "retry_count",
            "expected_block",
        ),
        [
            pytest.param(
                (Status.SUCCESSFUL, Status.IN_PROGRESS),
                Status.IN_PROGRESS,
                2,
                [
                    (HistoryEvent.STEP_INTERRUPTED, "step2", 2),
                    (HistoryEvent.TRANSACTION_RESUMED, "", None),
                ],
                id="SINK-01-one-interrupted-step",
            ),
            pytest.param(
                (Status.SUCCESSFUL, Status.IN_PROGRESS, Status.IN_PROGRESS),
                Status.IN_PROGRESS,
                3,
                [
                    (HistoryEvent.STEP_INTERRUPTED, "step2", 2),
                    (HistoryEvent.STEP_INTERRUPTED, "step3", 3),
                    (HistoryEvent.TRANSACTION_RESUMED, "", None),
                ],
                id="SINK-01-two-interrupted-steps",
            ),
            pytest.param(
                (Status.FAILED, Status.PENDING),
                Status.FAILED,
                1,
                [(HistoryEvent.TRANSACTION_RESUMED, "", None)],
                id="SINK-01-failed-no-interrupted-step",
            ),
        ],
    )
    def test_resume_block_emitted_before_transaction_started(
        self,
        tmp_path: Path,
        step_statuses: tuple[Status, ...],
        transaction_status: Status,
        retry_count: int,
        expected_block: list[tuple[HistoryEvent, str, int | None]],
    ) -> None:
        resumed = _resumed_transaction(
            tmp_path,
            step_statuses,
            transaction_status=transaction_status,
            retry_count=retry_count,
        )
        block_entries = list(resumed.history[-len(expected_block) :])
        assert [(entry.event, entry.step_name, entry.step_execution_order) for entry in block_entries] == expected_block

        facts: list[ExecutionTransition] = []
        Engine().run(_ctx(resumed), transition_sink=facts.append)

        assert [
            (fact.event, fact.step_name, fact.step_execution_order)
            for fact in facts[: len(expected_block)]
        ] == [(event.value, name, order) for event, name, order in expected_block]
        assert [fact.sequence for fact in facts[: len(expected_block)]] == [
            entry.sequence for entry in block_entries
        ]
        assert facts[len(expected_block)].event == HistoryEvent.TRANSACTION_STARTED.value

    @pytest.mark.parametrize(
        ("block_index", "step_status"),
        [
            pytest.param(0, Status.IN_PROGRESS.value, id="SINK-02-step-interrupted"),
            pytest.param(1, "", id="SINK-02-transaction-resumed"),
        ],
    )
    def test_resume_fact_fields_match_entry_and_table(
        self,
        tmp_path: Path,
        block_index: int,
        step_status: str,
    ) -> None:
        resumed = _resumed_transaction(
            tmp_path,
            (Status.SUCCESSFUL, Status.IN_PROGRESS),
            transaction_status=Status.IN_PROGRESS,
            retry_count=2,
        )
        resumed.state["public"] = "present"
        # Distinctive pre-run values: emission must read them before the run
        # resets outcome/failure_code, not their post-reset defaults.
        resumed.outcome_category = OutcomeCategory.BUSINESS_FAILED
        resumed.failure_code = "tests.transition.resume_fact"
        outcome_at_run = resumed.outcome_category
        failure_at_run = resumed.failure_code
        entry = resumed.history[-2 + block_index]

        facts: list[ExecutionTransition] = []
        Engine().run(
            _ctx(resumed),
            transition_sink=facts.append,
            transition_state_fields=("public",),
        )

        assert facts[block_index].to_record() == {
            "schema_version": 2,
            "transition_id": f"{resumed.id}:{entry.sequence}",
            "sequence": entry.sequence,
            "occurred_at": entry.timestamp.isoformat(),
            "event": entry.event.value,
            "transaction_id": resumed.id,
            "transaction_reference": resumed.reference,
            "definition_identity": resumed.definition_identity,
            "transaction_status": entry.status.value,
            "execution_pass": entry.retry_number,
            "step_name": entry.step_name,
            "step_execution_order": entry.step_execution_order,
            "step_status": step_status,
            "outcome_category": outcome_at_run.value,
            "failure_code": failure_at_run,
            "retry_recommended": None,
            "checkpoint_state": {},
        }

    @pytest.mark.parametrize("retry_count", [pytest.param(2, id="SINK-03")])
    def test_resume_emission_appends_no_history(
        self, tmp_path: Path, retry_count: int
    ) -> None:
        resumed = _resumed_transaction(
            tmp_path,
            (Status.SUCCESSFUL, Status.IN_PROGRESS),
            transaction_status=Status.IN_PROGRESS,
            retry_count=retry_count,
        )
        before = list(resumed.history)
        database = tmp_path / "transactions.db"
        facts: list[ExecutionTransition] = []

        Engine().run(
            _ctx(resumed),
            transition_sink=facts.append,
            checkpoint=lambda tx: save_transaction(tx, str(database)),
        )

        assert resumed.history[: len(before)] == before
        assert [fact.sequence for fact in facts[:2]] == [
            entry.sequence for entry in before[-2:]
        ]
        assert [fact.event for fact in facts[:2]] == [
            HistoryEvent.STEP_INTERRUPTED.value,
            HistoryEvent.TRANSACTION_RESUMED.value,
        ]
        loaded = load_transaction(resumed.id, str(database))
        assert loaded.history[: len(before)] == before
        loaded_sequences = [entry.sequence for entry in loaded.history]
        for entry in before[-2:]:
            assert loaded_sequences.count(entry.sequence) == 1
        assert len(loaded.history) > len(before)

    @pytest.mark.parametrize(
        "case",
        [
            pytest.param("fresh", id="SINK-04-fresh"),
            pytest.param("completed", id="SINK-04-last-completed"),
            pytest.param(
                "interrupted-then-completed",
                id="SINK-04-interrupted-then-completed",
            ),
        ],
    )
    def test_no_resume_fact_when_last_entry_is_not_transaction_resumed(
        self, case: str
    ) -> None:
        if case == "fresh":
            tx = _transaction(_SetStateStep("step", 1))
        elif case == "completed":
            tx = _transaction(_SetStateStep("step", 1))
            Engine().run(_ctx(tx))
            assert tx.history[-1].event is HistoryEvent.TRANSACTION_COMPLETED
        else:
            tx = _transaction(_MemoryOnceStep("step", 1))
            with pytest.raises(MemoryError):
                Engine().run(_ctx(tx))
            assert tx.history[-1].event is HistoryEvent.TRANSACTION_COMPLETED
            assert HistoryEvent.STEP_INTERRUPTED in [
                entry.event for entry in tx.history
            ]

        facts: list[ExecutionTransition] = []
        Engine().run(_ctx(tx), transition_sink=facts.append)

        events = [fact.event for fact in facts]
        assert HistoryEvent.TRANSACTION_RESUMED.value not in events
        assert HistoryEvent.STEP_INTERRUPTED.value not in events
        assert facts[0].event == HistoryEvent.TRANSACTION_STARTED.value

    @pytest.mark.parametrize(
        "case", [pytest.param("separated-older-interrupted", id="SINK-01")]
    )
    def test_only_trailing_contiguous_resume_block_is_emitted(self, case: str) -> None:
        step = _SetStateStep("step", 1)
        tx = _transaction(step)
        tx.append_history(HistoryEvent.TRANSACTION_STARTED)
        older = tx.append_history(HistoryEvent.STEP_INTERRUPTED, step=step)
        tx.append_history(HistoryEvent.TRANSACTION_COMPLETED)
        trailing = tx.append_history(HistoryEvent.STEP_INTERRUPTED, step=step)
        resumed_entry = tx.append_history(HistoryEvent.TRANSACTION_RESUMED)

        facts: list[ExecutionTransition] = []
        Engine().run(_ctx(tx), transition_sink=facts.append)

        assert [fact.sequence for fact in facts[:2]] == [
            trailing.sequence,
            resumed_entry.sequence,
        ]
        assert older.sequence not in [fact.sequence for fact in facts[:2]]
        assert facts[2].event == HistoryEvent.TRANSACTION_STARTED.value

    @pytest.mark.parametrize(
        "case", [pytest.param("duplicate-step-name", id="SINK-05")]
    )
    def test_resume_facts_precede_validation_failure_completion(
        self, tmp_path: Path, case: str
    ) -> None:
        resumed = _resumed_transaction(
            tmp_path,
            (Status.SUCCESSFUL, Status.IN_PROGRESS),
            transaction_status=Status.IN_PROGRESS,
            retry_count=2,
        )
        block = list(resumed.history[-2:])
        resumed.steps[1].name = resumed.steps[0].name

        facts: list[ExecutionTransition] = []
        with pytest.raises(ExecutionValidationError):
            Engine().run(_ctx(resumed), transition_sink=facts.append)

        assert [fact.event for fact in facts] == [
            HistoryEvent.STEP_INTERRUPTED.value,
            HistoryEvent.TRANSACTION_RESUMED.value,
            HistoryEvent.TRANSACTION_COMPLETED.value,
        ]
        assert [fact.sequence for fact in facts[:2]] == [
            entry.sequence for entry in block
        ]
        assert facts[-1].outcome_category == OutcomeCategory.VALIDATION_FAILED.value

    @pytest.mark.parametrize(
        "case", [pytest.param("save-reload-resume-again", id="SINK-06")]
    )
    def test_resume_after_save_reload_emits_first_resume_block(
        self, tmp_path: Path, case: str
    ) -> None:
        first = _resumed_transaction(
            tmp_path,
            (Status.SUCCESSFUL, Status.IN_PROGRESS),
            transaction_status=Status.IN_PROGRESS,
            retry_count=2,
        )
        first_block = list(first.history[-2:])
        database = tmp_path / "transactions.db"
        save_transaction(first, str(database))
        fresh_steps = [
            _SetStateStep(step.name, step.execution_order) for step in first.steps
        ]
        second = resume_transaction(
            first.id,
            fresh_steps,
            db_path=str(database),
            definition_identity=first.definition_identity,
        )

        assert list(second.history) == list(first.history)

        facts: list[ExecutionTransition] = []
        Engine().run(_ctx(second), transition_sink=facts.append)

        assert [fact.event for fact in facts[:2]] == [
            entry.event.value for entry in first_block
        ]
        assert [fact.sequence for fact in facts[:2]] == [
            entry.sequence for entry in first_block
        ]
        assert [fact.occurred_at for fact in facts[:2]] == [
            entry.timestamp.isoformat() for entry in first_block
        ]
        assert facts[2].event == HistoryEvent.TRANSACTION_STARTED.value

    @pytest.mark.parametrize(
        "case", [pytest.param("raise-on-first-resume-fact", id="SINK-07")]
    )
    def test_sink_failure_on_resume_fact_leaves_transaction_unchanged(
        self, tmp_path: Path, case: str
    ) -> None:
        resumed = _resumed_transaction(
            tmp_path,
            (Status.SUCCESSFUL, Status.IN_PROGRESS),
            transaction_status=Status.IN_PROGRESS,
            retry_count=2,
        )
        before_history = list(resumed.history)
        boom = RuntimeError("sink failed on resume fact")

        def sink(fact: ExecutionTransition) -> None:
            raise boom

        with pytest.raises(RuntimeError) as excinfo:
            Engine().run(_ctx(resumed), transition_sink=sink)

        assert excinfo.value is boom
        _assert_no_sink_wrapper(excinfo.value)
        assert resumed.status is Status.PENDING
        assert resumed.history == before_history
