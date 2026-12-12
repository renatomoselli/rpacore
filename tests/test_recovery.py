"""Tests for rpacore.recovery."""

import pytest

from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.report import generate_report
from rpacore.exceptions import BusinessException, DefinitionIdentityError, SystemException
from rpacore.persistence import load_transaction, save_transaction as _save_transaction
from rpacore.recovery import (
    _prepare_resumed_transaction,
    resume_transaction as _resume_transaction,
)
from rpacore.serialization import serialize_transaction
from rpacore.step import Step
from rpacore.status import Status
from rpacore.transaction import HistoryEvent, Transaction


_DEFINITION_IDENTITY = "tests.recovery/v1"


def save_transaction(transaction: Transaction, db_path: str) -> None:
    if not transaction.definition_identity:
        transaction.definition_identity = _DEFINITION_IDENTITY
    _save_transaction(transaction, db_path)


def resume_transaction(
    tx_id: str,
    steps: list[Step],
    **kwargs: object,
) -> Transaction:
    kwargs.setdefault("definition_identity", _DEFINITION_IDENTITY)
    return _resume_transaction(tx_id, steps, **kwargs)  # type: ignore[arg-type]


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / "test.db")


class _TrackingStep(Step):
    def __init__(self, name: str, execution_order: int, counts: dict[str, int]) -> None:
        super().__init__(name, execution_order)
        self._counts = counts

    def execute(self, ctx: ProcessContext) -> None:
        self._counts[self.name] = self._counts.get(self.name, 0) + 1


class _StoppingBusinessStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise BusinessException(
            "stop", action=self.name, halts_remaining_steps=True
        )


def _save_stopped_transaction(db_path: str) -> Transaction:
    transaction = Transaction(
        reference="stopping-business-failure",
        steps=[
            _StoppingBusinessStep("validate", 1),
            Step("downstream", 2),
        ],
    )
    Engine().run(ProcessContext(transaction=transaction))
    save_transaction(transaction, db_path)
    return transaction


def test_resumed_terminal_outcome_preserves_diagnostics_and_projects_remaining_failure(db_path):
    counts: dict[str, int] = {}

    class Reject(Step):
        def execute(self, ctx):
            raise BusinessException("rejected", code="test.business")

    class Transient(Step):
        def execute(self, ctx):
            if not ctx.state.get("can_recover") or ctx.transaction.retry_count == 0:
                raise SystemException("transient", code="test.system")

    def steps():
        return [_TrackingStep("done", 1, counts), Reject("reject", 2), Transient("transient", 3)]

    tx = Transaction(reference="resume-outcome", steps=steps())
    Engine(max_retries=1).run(ProcessContext(transaction=tx))
    save_transaction(tx, db_path)
    old_record = serialize_transaction(tx)
    old_history = list(tx.history)
    assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED
    resumed = resume_transaction(tx.id, steps(), db_path=db_path)
    resumed.state["can_recover"] = True
    transitions = []
    Engine(max_retries=1).run(
        ProcessContext(transaction=resumed),
        checkpoint=lambda current: save_transaction(current, db_path),
        transition_sink=transitions.append,
    )

    loaded = load_transaction(tx.id, db_path)
    assert loaded.id == resumed.id == tx.id
    assert counts == {"done": 1}
    assert [step.status for step in loaded.steps] == [Status.SUCCESSFUL, Status.FAILED, Status.SUCCESSFUL]
    assert loaded.history[:len(old_history)] == old_history
    assert [exc.retry_number for exc in loaded.steps[2].exceptions] == [0, 1, 0]
    assert serialize_transaction(loaded)["steps"][2]["exceptions"][:2] == old_record["steps"][2]["exceptions"]
    assert serialize_transaction(loaded) == serialize_transaction(resumed)
    assert loaded.outcome_category is OutcomeCategory.BUSINESS_FAILED
    assert loaded.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert loaded.failure_code == "test.business"
    terminal = transitions[-1]
    assert terminal.event == "transaction_completed"
    assert terminal.outcome_category == "business_failed"
    assert terminal.failure_code == "test.business"
    assert terminal.retry_recommended is False
    report = generate_report(loaded)
    assert report.outcome.category is OutcomeCategory.BUSINESS_FAILED
    assert report.outcome.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert report.outcome.failure_code == "test.business"


def test_reload_old_completed_outcome_does_not_reinterpret_resolved_history(db_path):
    business = Step("business", 1)
    business.status = Status.FAILED
    business.exceptions = [BusinessException("rejected", code="test.business")]
    recovered = Step("recovered", 2)
    recovered.status = Status.SUCCESSFUL
    recovered.exceptions = [SystemException("recovered", code="test.system")]
    tx = Transaction(
        reference="old-captured-outcome", status=Status.FAILED, steps=[business, recovered],
        outcome_category=OutcomeCategory.SYSTEM_FAILED,
        retry_disposition=RetryDisposition.RETRY_EXHAUSTED, failure_code="test.system",
    )
    tx.append_history(HistoryEvent.STEP_FAILED, step=business)
    tx.append_history(HistoryEvent.STEP_FAILED, step=recovered)
    tx.append_history(HistoryEvent.STEP_SUCCEEDED, step=recovered)
    tx.append_history(HistoryEvent.TRANSACTION_COMPLETED)
    save_transaction(tx, db_path)

    assert serialize_transaction(load_transaction(tx.id, db_path)) == serialize_transaction(tx)


def test_resume_reruns_only_non_successful_steps(db_path) -> None:
    counts: dict[str, int] = {}

    first = Step("first", 1)
    first.status = Status.SUCCESSFUL
    second = Step("second", 2)
    second.status = Status.FAILED
    second.exceptions.append(SystemException("timeout", action="second"))
    third = Step("third", 3)
    third.status = Status.PENDING

    tx = Transaction(
        reference="REF-001",
        status=Status.FAILED,
        steps=[first, second, third],
    )
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [
            _TrackingStep("first", 1, counts),
            _TrackingStep("second", 2, counts),
            _TrackingStep("third", 3, counts),
        ],
        db_path=db_path,
    )

    assert resumed.status is Status.PENDING
    assert resumed.started_at is None
    assert resumed.finished_at is None
    assert resumed.history[-1].event is HistoryEvent.TRANSACTION_RESUMED
    assert [step.status for step in resumed.steps] == [
        Status.SUCCESSFUL,
        Status.PENDING,
        Status.PENDING,
    ]
    assert len(resumed.steps[1].exceptions) == 1

    Engine().run(ProcessContext(transaction=resumed))

    assert counts == {"second": 1, "third": 1}
    assert resumed.status is Status.SUCCESSFUL


def test_resume_resets_retry_count_for_new_engine_run(db_path) -> None:
    failed = Step("failed", 1)
    failed.status = Status.FAILED
    failed.exceptions.append(SystemException("timeout", action="failed"))
    tx = Transaction(
        reference="REF-001",
        status=Status.FAILED,
        retry_count=3,
        steps=[failed],
    )
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [_TrackingStep("failed", 1, {})],
        db_path=db_path,
    )

    assert resumed.retry_count == 0


def test_load_shows_interrupted_state_before_explicit_resume(db_path) -> None:
    first = Step("first", 1)
    first.status = Status.SUCCESSFUL
    second = Step("second", 2)
    second.status = Status.IN_PROGRESS
    tx = Transaction(
        reference="REF-001",
        status=Status.IN_PROGRESS,
        steps=[first, second],
        state={"first": "done"},
    )
    save_transaction(tx, db_path)

    loaded = load_transaction(tx.id, db_path)

    assert loaded.status is Status.IN_PROGRESS
    assert [step.status for step in loaded.steps] == [
        Status.SUCCESSFUL,
        Status.IN_PROGRESS,
    ]
    assert loaded.state == {"first": "done"}


def test_resume_interrupted_transaction_skips_successful_and_preserves_state(db_path) -> None:
    counts: dict[str, int] = {}
    first = Step("first", 1)
    first.status = Status.SUCCESSFUL
    second = Step("second", 2)
    second.status = Status.IN_PROGRESS
    tx = Transaction(
        reference="REF-001",
        status=Status.IN_PROGRESS,
        steps=[first, second],
        state={"first": "done"},
    )
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [
            _TrackingStep("first", 1, counts),
            _TrackingStep("second", 2, counts),
        ],
        db_path=db_path,
    )

    assert resumed.status is Status.PENDING
    assert resumed.state == {"first": "done"}
    assert [step.status for step in resumed.steps] == [
        Status.SUCCESSFUL,
        Status.PENDING,
    ]

    Engine().run(ProcessContext(transaction=resumed))

    assert counts == {"second": 1}
    assert resumed.state == {"first": "done"}
    assert resumed.status is Status.SUCCESSFUL


def test_resume_interrupted_transaction_preserves_skipped_steps(db_path) -> None:
    counts: dict[str, int] = {}
    skipped = Step("optional", 1)
    skipped.status = Status.SKIPPED
    running = Step("main", 2)
    running.status = Status.IN_PROGRESS
    tx = Transaction(
        reference="REF-001",
        status=Status.IN_PROGRESS,
        steps=[skipped, running],
    )
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [
            _TrackingStep("optional", 1, counts),
            _TrackingStep("main", 2, counts),
        ],
        db_path=db_path,
    )

    assert [step.status for step in resumed.steps] == [
        Status.SKIPPED,
        Status.PENDING,
    ]

    Engine().run(ProcessContext(transaction=resumed))

    assert counts == {"main": 1}


def test_repeated_resume_does_not_duplicate_resume_history(db_path) -> None:
    running = Step("main", 1)
    running.status = Status.IN_PROGRESS
    tx = Transaction(
        reference="REF-001",
        status=Status.IN_PROGRESS,
        steps=[running],
    )
    save_transaction(tx, db_path)

    first = resume_transaction(
        tx.id,
        [_TrackingStep("main", 1, {})],
        db_path=db_path,
    )
    save_transaction(first, db_path)
    second = resume_transaction(
        tx.id,
        [_TrackingStep("main", 1, {})],
        db_path=db_path,
    )

    assert [entry.event for entry in second.history].count(
        HistoryEvent.TRANSACTION_RESUMED
    ) == 1


def test_repeated_resume_preserves_skipped_recovery_decision(db_path) -> None:
    skipped = Step("optional", 1)
    skipped.status = Status.SKIPPED
    running = Step("main", 2)
    running.status = Status.IN_PROGRESS
    tx = Transaction(
        reference="REF-001",
        status=Status.IN_PROGRESS,
        steps=[skipped, running],
    )
    save_transaction(tx, db_path)

    first = resume_transaction(
        tx.id,
        [
            _TrackingStep("optional", 1, {}),
            _TrackingStep("main", 2, {}),
        ],
        db_path=db_path,
    )
    save_transaction(first, db_path)
    second = resume_transaction(
        tx.id,
        [
            _TrackingStep("optional", 1, {}),
            _TrackingStep("main", 2, {}),
        ],
        db_path=db_path,
    )

    assert [step.status for step in second.steps] == [
        Status.SKIPPED,
        Status.PENDING,
    ]


def test_resume_does_not_rerun_business_failed_steps(db_path) -> None:
    counts: dict[str, int] = {}

    failed = Step("failed", 1)
    failed.status = Status.FAILED
    failed.exceptions.append(BusinessException("bad data", action="failed"))
    next_step = Step("next", 2)
    next_step.status = Status.PENDING

    tx = Transaction(
        reference="REF-001",
        status=Status.FAILED,
        steps=[failed, next_step],
    )
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [
            _TrackingStep("failed", 1, counts),
            _TrackingStep("next", 2, counts),
        ],
        db_path=db_path,
    )

    assert resumed.steps[0].status is Status.FAILED
    assert resumed.steps[1].status is Status.PENDING

    Engine().run(ProcessContext(transaction=resumed))

    assert counts == {"next": 1}
    assert resumed.steps[0].status is Status.FAILED
    assert resumed.status is Status.FAILED


def test_resume_preserves_downstream_skip_from_stopping_business_failure(
    db_path,
) -> None:
    transaction = _save_stopped_transaction(db_path)
    counts: dict[str, int] = {}

    resumed = resume_transaction(
        transaction.id,
        [
            _TrackingStep("validate", 1, counts),
            _TrackingStep("downstream", 2, counts),
        ],
        db_path=db_path,
    )

    assert [step.status for step in resumed.steps] == [
        Status.FAILED,
        Status.SKIPPED,
    ]

    Engine().run(ProcessContext(transaction=resumed))

    assert counts == {}
    assert resumed.status is Status.FAILED


def test_resume_does_not_infer_stop_causality_without_skip_history(db_path) -> None:
    failed = Step("validate", 1)
    failed.status = Status.FAILED
    failed.exceptions.append(
        BusinessException(
            "stop", action="validate", halts_remaining_steps=True
        )
    )
    skipped = Step("downstream", 2)
    skipped.status = Status.SKIPPED
    transaction = Transaction(
        reference="manual-skip",
        status=Status.FAILED,
        steps=[failed, skipped],
    )
    save_transaction(transaction, db_path)

    resumed = resume_transaction(
        transaction.id,
        [Step("validate", 1), Step("downstream", 2)],
        db_path=db_path,
    )

    assert [step.status for step in resumed.steps] == [
        Status.FAILED,
        Status.PENDING,
    ]


def test_repeated_resume_preserves_stopping_business_skip(db_path) -> None:
    transaction = _save_stopped_transaction(db_path)

    first = resume_transaction(
        transaction.id,
        [Step("validate", 1), Step("downstream", 2)],
        db_path=db_path,
    )
    save_transaction(first, db_path)
    second = resume_transaction(
        transaction.id,
        [Step("validate", 1), Step("downstream", 2)],
        db_path=db_path,
    )

    assert [step.status for step in second.steps] == [
        Status.FAILED,
        Status.SKIPPED,
    ]


def test_resume_can_retry_business_failed_steps_when_policy_allows_it(db_path) -> None:
    counts: dict[str, int] = {}
    failed = Step("failed", 1)
    failed.status = Status.FAILED
    failed.exceptions.append(BusinessException("bad data", action="failed"))
    tx = Transaction(reference="REF-001", status=Status.FAILED, steps=[failed])
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [_TrackingStep("failed", 1, counts)],
        db_path=db_path,
        retry_business_failures=True,
    )

    assert resumed.steps[0].status is Status.PENDING

    Engine().run(ProcessContext(transaction=resumed))

    assert counts == {"failed": 1}
    assert resumed.status is Status.SUCCESSFUL


def test_business_retry_policy_resets_stopping_failure_and_causal_skip(
    db_path,
) -> None:
    transaction = _save_stopped_transaction(db_path)
    counts: dict[str, int] = {}

    resumed = resume_transaction(
        transaction.id,
        [
            _TrackingStep("validate", 1, counts),
            _TrackingStep("downstream", 2, counts),
        ],
        db_path=db_path,
        retry_business_failures=True,
    )

    assert [step.status for step in resumed.steps] == [
        Status.PENDING,
        Status.PENDING,
    ]

    Engine().run(ProcessContext(transaction=resumed))

    assert counts == {"validate": 1, "downstream": 1}
    assert resumed.status is Status.SUCCESSFUL


def test_resume_successful_transaction_is_effective_no_op(db_path) -> None:
    counts: dict[str, int] = {}

    step = Step("done", 1)
    step.status = Status.SUCCESSFUL
    tx = Transaction(reference="REF-001", status=Status.SUCCESSFUL, steps=[step])
    tx.started_at = tx.created_at
    tx.finished_at = tx.created_at
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [_TrackingStep("done", 1, counts)],
        db_path=db_path,
    )

    assert resumed.status is Status.SUCCESSFUL
    assert resumed.steps[0].status is Status.SUCCESSFUL
    assert resumed.started_at == tx.started_at
    assert resumed.finished_at == tx.finished_at

    Engine().run(ProcessContext(transaction=resumed))

    assert counts == {}
    assert resumed.status is Status.SUCCESSFUL


def test_resume_rejects_missing_identity_without_mutating_persisted_record(db_path) -> None:
    step = Step("running", 1)
    step.status = Status.IN_PROGRESS
    transaction = Transaction(
        reference="identified",
        status=Status.IN_PROGRESS,
        steps=[step],
        definition_identity=_DEFINITION_IDENTITY,
    )
    _save_transaction(transaction, db_path)
    before = serialize_transaction(load_transaction(transaction.id, db_path))

    with pytest.raises(DefinitionIdentityError, match="non-empty str"):
        _resume_transaction(
            transaction.id,
            [Step("running", 1)],
            db_path=db_path,
        )

    assert serialize_transaction(load_transaction(transaction.id, db_path)) == before


def test_resume_rejects_mismatched_identity_without_mutating_persisted_record(
    db_path,
) -> None:
    step = Step("running", 1)
    step.status = Status.IN_PROGRESS
    transaction = Transaction(
        reference="identified",
        status=Status.IN_PROGRESS,
        steps=[step],
        definition_identity=_DEFINITION_IDENTITY,
    )
    _save_transaction(transaction, db_path)
    before = serialize_transaction(load_transaction(transaction.id, db_path))

    with pytest.raises(DefinitionIdentityError, match="does not match"):
        _resume_transaction(
            transaction.id,
            [Step("running", 1)],
            db_path=db_path,
            definition_identity="tests.recovery/v2",
        )

    assert serialize_transaction(load_transaction(transaction.id, db_path)) == before


def test_resume_rejects_unidentified_legacy_record(db_path) -> None:
    step = Step("running", 1)
    step.status = Status.IN_PROGRESS
    transaction = Transaction(
        reference="legacy",
        status=Status.IN_PROGRESS,
        steps=[step],
    )
    _save_transaction(transaction, db_path)

    with pytest.raises(DefinitionIdentityError, match="has no definition identity"):
        _resume_transaction(
            transaction.id,
            [Step("running", 1)],
            db_path=db_path,
            definition_identity=_DEFINITION_IDENTITY,
        )


def test_successful_transaction_is_no_op_without_identity_comparison(db_path) -> None:
    step = Step("done", 1)
    step.status = Status.SUCCESSFUL
    transaction = Transaction(
        reference="done",
        status=Status.SUCCESSFUL,
        steps=[step],
        definition_identity=_DEFINITION_IDENTITY,
    )
    _save_transaction(transaction, db_path)

    resumed = _resume_transaction(
        transaction.id,
        [Step("changed", 99)],
        db_path=db_path,
        definition_identity="different/v2",
    )

    assert resumed.status is Status.SUCCESSFUL
    assert resumed.definition_identity == _DEFINITION_IDENTITY


def test_resume_missing_step_mapping_raises_clear_error(db_path) -> None:
    tx = Transaction(reference="REF-001", steps=[Step("only", 1)])
    save_transaction(tx, db_path)

    with pytest.raises(KeyError, match="Missing recovery step"):
        resume_transaction(tx.id, [], db_path=db_path)


def test_resume_duplicate_step_mapping_raises_clear_error(db_path) -> None:
    tx = Transaction(reference="REF-001", steps=[Step("dup", 1)])
    save_transaction(tx, db_path)

    with pytest.raises(ValueError, match="Duplicate recovery step provided"):
        resume_transaction(
            tx.id,
            [Step("dup", 1), Step("dup", 1)],
            db_path=db_path,
        )


def test_resume_extra_step_mapping_raises_clear_error(db_path) -> None:
    tx = Transaction(reference="REF-001", steps=[Step("persisted", 1)])
    save_transaction(tx, db_path)

    with pytest.raises(KeyError, match="did not match persisted transaction"):
        resume_transaction(
            tx.id,
            [Step("persisted", 1), Step("extra", 2)],
            db_path=db_path,
        )


def test_resume_resets_skipped_steps_to_pending(db_path) -> None:
    counts: dict[str, int] = {}

    skipped = Step("optional", 1)
    skipped.status = Status.SKIPPED
    pending = Step("main", 2)
    pending.status = Status.PENDING

    tx = Transaction(reference="REF-001", status=Status.FAILED, steps=[skipped, pending])
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [
            _TrackingStep("optional", 1, counts),
            _TrackingStep("main", 2, counts),
        ],
        db_path=db_path,
    )

    assert resumed.steps[0].status is Status.PENDING
    assert resumed.steps[1].status is Status.PENDING

    Engine().run(ProcessContext(transaction=resumed))

    assert counts.get("optional", 0) == 1
    assert counts.get("main", 0) == 1
    assert resumed.status is Status.SUCCESSFUL


def test_resume_copies_exception_objects(db_path) -> None:
    failed = Step("failed", 1)
    failed.status = Status.FAILED
    original = SystemException("timeout", action="failed")
    failed.exceptions.append(original)

    tx = Transaction(reference="REF-001", status=Status.FAILED, steps=[failed])
    save_transaction(tx, db_path)

    resumed = resume_transaction(
        tx.id,
        [Step("failed", 1)],
        db_path=db_path,
    )

    recovered = resumed.steps[0].exceptions[0]
    assert recovered is not original
    assert str(recovered) == str(original)
    assert recovered.action == original.action

    recovered.action = "mutated"
    assert original.action == "failed"


class TestResumeInterruptedHistory:
    """Resume records each step persisted ``IN_PROGRESS`` as interrupted."""

    @staticmethod
    def _save(
        db_path: str,
        *step_statuses: Status,
        status: Status = Status.IN_PROGRESS,
        retry_count: int = 0,
        events: tuple[HistoryEvent, ...] = (),
    ) -> Transaction:
        """Persist a transaction with steps ``step1``, ``step2``, ... in these statuses."""
        steps = []
        for order, step_status in enumerate(step_statuses, start=1):
            step = Step(f"step{order}", order)
            step.status = step_status
            if step_status is Status.FAILED:
                step.exceptions.append(SystemException("timeout", action=step.name))
            steps.append(step)
        transaction = Transaction(
            reference="REF-001", status=status, retry_count=retry_count, steps=steps
        )
        for event in events:
            transaction.append_history(event)
        save_transaction(transaction, db_path)
        return transaction

    @staticmethod
    def _resume(
        transaction: Transaction, db_path: str, counts: dict[str, int] | None = None
    ) -> Transaction:
        """Resume with fresh steps that count their executions."""
        counts = {} if counts is None else counts
        steps: list[Step] = [
            _TrackingStep(step.name, step.execution_order, counts)
            for step in transaction.steps
        ]
        return resume_transaction(transaction.id, steps, db_path=db_path)

    @staticmethod
    def _events(transaction: Transaction) -> list[tuple[HistoryEvent, str, int | None]]:
        return [
            (entry.event, entry.step_name, entry.step_execution_order)
            for entry in transaction.history
        ]

    @pytest.mark.parametrize(
        ("step_statuses", "interrupted"),
        [
            pytest.param(
                (Status.SUCCESSFUL, Status.IN_PROGRESS, Status.PENDING),
                [("step2", 2)],
                id="INTR-01",
            ),
            pytest.param(
                (Status.FAILED, Status.SKIPPED, Status.IN_PROGRESS),
                [("step3", 3)],
                id="INTR-01-beside-failed-and-skipped",
            ),
        ],
    )
    def test_resume_appends_step_interrupted_then_transaction_resumed(
        self, db_path, step_statuses, interrupted
    ) -> None:
        tx = self._save(
            db_path, *step_statuses, events=(HistoryEvent.TRANSACTION_STARTED,)
        )

        resumed = self._resume(tx, db_path)

        assert self._events(resumed) == [
            (HistoryEvent.TRANSACTION_STARTED, "", None),
            *((HistoryEvent.STEP_INTERRUPTED, *step) for step in interrupted),
            (HistoryEvent.TRANSACTION_RESUMED, "", None),
        ]

    @pytest.mark.parametrize(
        ("status", "retry_count"),
        [
            pytest.param(Status.IN_PROGRESS, 3, id="INTR-02"),
            pytest.param(Status.FAILED, 1, id="INTR-02-failed-transaction"),
        ],
    )
    def test_step_interrupted_records_persisted_status_and_retry_count(
        self, db_path, status, retry_count
    ) -> None:
        tx = self._save(
            db_path, Status.IN_PROGRESS, status=status, retry_count=retry_count
        )

        resumed = self._resume(tx, db_path)

        assert (resumed.status, resumed.retry_count) == (Status.PENDING, 0)
        assert [
            (entry.event, entry.status, entry.retry_number) for entry in resumed.history
        ] == [
            (HistoryEvent.STEP_INTERRUPTED, status, retry_count),
            (HistoryEvent.TRANSACTION_RESUMED, Status.PENDING, 0),
        ]

    @pytest.mark.parametrize("stored_order", [pytest.param((3, 1, 2), id="INTR-03")])
    def test_resume_appends_interrupted_per_step_in_execution_order(
        self, db_path, stored_order
    ) -> None:
        steps = [Step(f"step{order}", order) for order in stored_order]
        for step in steps:
            step.status = (
                Status.SUCCESSFUL if step.execution_order == 1 else Status.IN_PROGRESS
            )
        tx = Transaction(reference="REF-001", status=Status.IN_PROGRESS, steps=steps)
        save_transaction(tx, db_path)

        resumed = self._resume(tx, db_path)

        assert self._events(resumed) == [
            (HistoryEvent.STEP_INTERRUPTED, "step2", 2),
            (HistoryEvent.STEP_INTERRUPTED, "step3", 3),
            (HistoryEvent.TRANSACTION_RESUMED, "", None),
        ]

    @pytest.mark.parametrize("executed", [pytest.param({"step2": 1}, id="INTR-04")])
    def test_resumed_interrupted_step_runs_again_after_step_interrupted(
        self, db_path, executed
    ) -> None:
        counts: dict[str, int] = {}
        tx = self._save(db_path, Status.SUCCESSFUL, Status.IN_PROGRESS)

        resumed = self._resume(tx, db_path, counts)
        Engine().run(ProcessContext(transaction=resumed))

        assert counts == executed
        assert self._events(resumed) == [
            (HistoryEvent.STEP_INTERRUPTED, "step2", 2),
            (HistoryEvent.TRANSACTION_RESUMED, "", None),
            (HistoryEvent.TRANSACTION_STARTED, "", None),
            (HistoryEvent.STEP_STARTED, "step2", 2),
            (HistoryEvent.STEP_SUCCEEDED, "step2", 2),
            (HistoryEvent.TRANSACTION_COMPLETED, "", None),
        ]

    @pytest.mark.parametrize(
        ("status", "step_statuses", "expected"),
        [
            pytest.param(
                Status.IN_PROGRESS,
                (Status.SUCCESSFUL, Status.SKIPPED, Status.PENDING),
                [HistoryEvent.TRANSACTION_RESUMED],
                id="INTR-05-between-steps",
            ),
            pytest.param(
                Status.FAILED,
                (Status.FAILED, Status.PENDING),
                [HistoryEvent.TRANSACTION_RESUMED],
                id="INTR-05-failed",
            ),
            pytest.param(
                Status.SUCCESSFUL,
                (Status.SUCCESSFUL,),
                [],
                id="INTR-05-successful",
            ),
            # Hand-edited state: a successful transaction stays an exact no-op.
            pytest.param(
                Status.SUCCESSFUL,
                (Status.IN_PROGRESS,),
                [],
                id="INTR-05-successful-in-progress-step",
            ),
        ],
    )
    def test_resume_with_nothing_interrupted_appends_no_step_interrupted(
        self, db_path, status, step_statuses, expected
    ) -> None:
        tx = self._save(db_path, *step_statuses, status=status)

        resumed = self._resume(tx, db_path)

        assert [entry.event for entry in resumed.history] == expected
        if status is Status.SUCCESSFUL:
            assert resumed.status is Status.SUCCESSFUL
            assert [step.status for step in resumed.steps] == list(step_statuses)

    @pytest.mark.parametrize("retry_count", [pytest.param(1, id="INTR-06")])
    def test_second_resume_of_saved_first_resume_appends_nothing(
        self, db_path, retry_count
    ) -> None:
        tx = self._save(db_path, Status.IN_PROGRESS, retry_count=retry_count)

        first = self._resume(tx, db_path)
        save_transaction(first, db_path)
        second = self._resume(tx, db_path)

        assert self._events(second) == [
            (HistoryEvent.STEP_INTERRUPTED, "step1", 1),
            (HistoryEvent.TRANSACTION_RESUMED, "", None),
        ]

    @pytest.mark.parametrize(
        ("step_specs", "resume_kwargs", "exc_type"),
        [
            pytest.param(
                [("step1", 1)],
                {"definition_identity": "tests.recovery/v2"},
                DefinitionIdentityError,
                id="INTR-07-identity-mismatch",
            ),
            pytest.param([], {}, KeyError, id="INTR-07-missing-step"),
            pytest.param(
                [("step1", 1), ("extra", 2)], {}, KeyError, id="INTR-07-extra-step"
            ),
        ],
    )
    def test_resume_that_raises_leaves_history_unchanged(
        self, db_path, step_specs, resume_kwargs, exc_type
    ) -> None:
        tx = self._save(
            db_path, Status.IN_PROGRESS, events=(HistoryEvent.TRANSACTION_STARTED,)
        )
        loaded = load_transaction(tx.id, db_path)
        before = serialize_transaction(loaded)
        steps = [Step(name, order) for name, order in step_specs]
        kwargs = {"definition_identity": _DEFINITION_IDENTITY, **resume_kwargs}

        with pytest.raises(exc_type):
            resume_transaction(tx.id, steps, db_path=db_path, **kwargs)
        # The shared preparation never saves, so also check the object it was
        # given: queue-bound resume must not hold a half-recorded resume either.
        with pytest.raises(exc_type):
            _prepare_resumed_transaction(loaded, steps, **kwargs)

        assert serialize_transaction(load_transaction(tx.id, db_path)) == before
        assert serialize_transaction(loaded) == before

    @pytest.mark.parametrize(
        "persisted_events",
        [
            pytest.param(
                (HistoryEvent.TRANSACTION_STARTED, HistoryEvent.TRANSACTION_RESUMED),
                id="INTR-11",
            )
        ],
    )
    def test_resume_after_transaction_resumed_with_step_still_in_progress(
        self, db_path, persisted_events
    ) -> None:
        tx = self._save(db_path, Status.IN_PROGRESS, events=persisted_events)

        resumed = self._resume(tx, db_path)

        assert [entry.event for entry in resumed.history] == [
            *persisted_events,
            HistoryEvent.STEP_INTERRUPTED,
            HistoryEvent.TRANSACTION_RESUMED,
        ]
