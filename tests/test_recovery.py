"""Tests for rpacore.recovery."""

import pytest

from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.report import generate_report
from rpacore.exceptions import BusinessException, DefinitionIdentityError, SystemException
from rpacore.persistence import load_transaction, save_transaction as _save_transaction
from rpacore.recovery import resume_transaction as _resume_transaction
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
    @pytest.mark.parametrize("retry_count", [pytest.param(2, id="INTR-01")])
    def test_resume_appends_step_interrupted_then_transaction_resumed(
        self, db_path, retry_count
    ) -> None:
        first = Step("first", 1)
        first.status = Status.SUCCESSFUL
        second = Step("second", 2)
        second.status = Status.IN_PROGRESS
        tx = Transaction(
            reference="REF-001",
            status=Status.IN_PROGRESS,
            retry_count=retry_count,
            steps=[first, second],
        )
        tx.append_history(HistoryEvent.TRANSACTION_STARTED)
        tx.append_history(HistoryEvent.STEP_STARTED, step=second)
        save_transaction(tx, db_path)

        resumed = resume_transaction(
            tx.id, [Step("first", 1), Step("second", 2)], db_path=db_path
        )

        interrupted = [
            entry
            for entry in resumed.history
            if entry.event is HistoryEvent.STEP_INTERRUPTED
        ]
        assert [(entry.step_name, entry.step_execution_order) for entry in interrupted] == [
            ("second", 2)
        ]
        assert resumed.history[-2].event is HistoryEvent.STEP_INTERRUPTED
        assert resumed.history[-1].event is HistoryEvent.TRANSACTION_RESUMED

    @pytest.mark.parametrize("retry_count", [pytest.param(3, id="INTR-02")])
    def test_step_interrupted_records_persisted_status_and_retry_count(
        self, db_path, retry_count
    ) -> None:
        running = Step("main", 1)
        running.status = Status.IN_PROGRESS
        tx = Transaction(
            reference="REF-001",
            status=Status.IN_PROGRESS,
            retry_count=retry_count,
            steps=[running],
        )
        save_transaction(tx, db_path)

        resumed = resume_transaction(
            tx.id, [Step("main", 1)], db_path=db_path
        )

        assert resumed.status is Status.PENDING
        assert resumed.retry_count == 0
        entry = resumed.history[-2]
        assert entry.event is HistoryEvent.STEP_INTERRUPTED
        assert entry.status is Status.IN_PROGRESS
        assert entry.retry_number == retry_count

    @pytest.mark.parametrize(
        "expected",
        [pytest.param([("second", 2), ("third", 3)], id="INTR-03")],
    )
    def test_resume_appends_interrupted_per_step_in_execution_order(
        self, db_path, expected
    ) -> None:
        second = Step("second", 2)
        second.status = Status.IN_PROGRESS
        first = Step("first", 1)
        first.status = Status.SUCCESSFUL
        third = Step("third", 3)
        third.status = Status.IN_PROGRESS
        tx = Transaction(
            reference="REF-001",
            status=Status.IN_PROGRESS,
            steps=[third, first, second],
        )
        save_transaction(tx, db_path)

        resumed = resume_transaction(
            tx.id,
            [Step("first", 1), Step("second", 2), Step("third", 3)],
            db_path=db_path,
        )

        interrupted = [
            entry
            for entry in resumed.history
            if entry.event is HistoryEvent.STEP_INTERRUPTED
        ]
        assert [(entry.step_name, entry.step_execution_order) for entry in interrupted] == expected
        assert [entry.event for entry in resumed.history[-3:]] == [
            HistoryEvent.STEP_INTERRUPTED,
            HistoryEvent.STEP_INTERRUPTED,
            HistoryEvent.TRANSACTION_RESUMED,
        ]

    @pytest.mark.parametrize("interrupted_step", [pytest.param("second", id="INTR-04")])
    def test_resumed_interrupted_step_runs_again_after_step_interrupted(
        self, db_path, interrupted_step
    ) -> None:
        counts: dict[str, int] = {}
        first = Step("first", 1)
        first.status = Status.SUCCESSFUL
        second = Step(interrupted_step, 2)
        second.status = Status.IN_PROGRESS
        tx = Transaction(
            reference="REF-001",
            status=Status.IN_PROGRESS,
            steps=[first, second],
        )
        save_transaction(tx, db_path)

        resumed = resume_transaction(
            tx.id,
            [
                _TrackingStep("first", 1, counts),
                _TrackingStep(interrupted_step, 2, counts),
            ],
            db_path=db_path,
        )
        Engine().run(ProcessContext(transaction=resumed))

        assert counts == {interrupted_step: 1}
        interrupted_index = next(
            index
            for index, entry in enumerate(resumed.history)
            if entry.event is HistoryEvent.STEP_INTERRUPTED
            and entry.step_name == interrupted_step
        )
        started_index = next(
            index
            for index, entry in enumerate(resumed.history)
            if entry.event is HistoryEvent.STEP_STARTED
            and entry.step_name == interrupted_step
        )
        assert started_index > interrupted_index

    @pytest.mark.parametrize(
        ("tx_status", "step_statuses"),
        [
            pytest.param(
                Status.IN_PROGRESS,
                (Status.SUCCESSFUL, Status.PENDING),
                id="INTR-05-between-steps",
            ),
            pytest.param(
                Status.FAILED,
                (Status.FAILED, Status.PENDING),
                id="INTR-05-failed",
            ),
            pytest.param(
                Status.SUCCESSFUL,
                (Status.SUCCESSFUL,),
                id="INTR-05-successful",
            ),
            pytest.param(
                Status.SUCCESSFUL,
                (Status.IN_PROGRESS,),
                id="INTR-05-successful-in-progress-step",
            ),
        ],
    )
    def test_resume_without_in_progress_step_appends_no_step_interrupted(
        self, db_path, tx_status, step_statuses
    ) -> None:
        steps = []
        for order, step_status in enumerate(step_statuses, start=1):
            step = Step(f"step{order}", order)
            step.status = step_status
            if step_status is Status.FAILED:
                step.exceptions.append(SystemException("timeout", action=step.name))
            steps.append(step)
        tx = Transaction(
            reference="REF-001", status=tx_status, steps=steps
        )
        save_transaction(tx, db_path)

        resumed = resume_transaction(
            tx.id,
            [Step(step.name, step.execution_order) for step in steps],
            db_path=db_path,
        )

        assert HistoryEvent.STEP_INTERRUPTED not in [
            entry.event for entry in resumed.history
        ]
        if tx_status is Status.SUCCESSFUL:
            assert resumed.status is Status.SUCCESSFUL
            assert [step.status for step in resumed.steps] == list(step_statuses)
            assert resumed.history == []
        else:
            assert resumed.history[-1].event is HistoryEvent.TRANSACTION_RESUMED

    @pytest.mark.parametrize("retry_count", [pytest.param(1, id="INTR-06")])
    def test_second_resume_of_saved_first_resume_appends_nothing(
        self, db_path, retry_count
    ) -> None:
        running = Step("main", 1)
        running.status = Status.IN_PROGRESS
        tx = Transaction(
            reference="REF-001",
            status=Status.IN_PROGRESS,
            retry_count=retry_count,
            steps=[running],
        )
        save_transaction(tx, db_path)

        first = resume_transaction(
            tx.id, [_TrackingStep("main", 1, {})], db_path=db_path
        )
        save_transaction(first, db_path)
        second = resume_transaction(
            tx.id, [_TrackingStep("main", 1, {})], db_path=db_path
        )

        assert [entry.event for entry in second.history].count(
            HistoryEvent.STEP_INTERRUPTED
        ) == 1
        assert [entry.event for entry in second.history].count(
            HistoryEvent.TRANSACTION_RESUMED
        ) == 1
        assert len(second.history) == len(first.history)

    @pytest.mark.parametrize(
        ("step_specs", "resume_kwargs", "exc_type"),
        [
            pytest.param(
                [("main", 1)],
                {"definition_identity": "tests.recovery/v2"},
                DefinitionIdentityError,
                id="INTR-07-identity-mismatch",
            ),
            pytest.param([], {}, KeyError, id="INTR-07-missing-step"),
            pytest.param(
                [("main", 1), ("extra", 2)], {}, KeyError, id="INTR-07-extra-step"
            ),
        ],
    )
    def test_resume_that_raises_leaves_persisted_history_unchanged(
        self, db_path, step_specs, resume_kwargs, exc_type
    ) -> None:
        running = Step("main", 1)
        running.status = Status.IN_PROGRESS
        tx = Transaction(
            reference="REF-001",
            status=Status.IN_PROGRESS,
            steps=[running],
        )
        tx.append_history(HistoryEvent.TRANSACTION_STARTED)
        tx.append_history(HistoryEvent.STEP_STARTED, step=running)
        save_transaction(tx, db_path)
        before = serialize_transaction(load_transaction(tx.id, db_path))

        with pytest.raises(exc_type):
            resume_transaction(
                tx.id,
                [Step(name, order) for name, order in step_specs],
                db_path=db_path,
                **resume_kwargs,
            )

        loaded = load_transaction(tx.id, db_path)
        assert serialize_transaction(loaded) == before
        assert HistoryEvent.STEP_INTERRUPTED not in [
            entry.event for entry in loaded.history
        ]

    @pytest.mark.parametrize(
        "expected_tail",
        [
            pytest.param(
                [HistoryEvent.STEP_INTERRUPTED, HistoryEvent.TRANSACTION_RESUMED],
                id="INTR-11",
            )
        ],
    )
    def test_resume_after_transaction_resumed_with_step_still_in_progress(
        self, db_path, expected_tail
    ) -> None:
        running = Step("main", 1)
        running.status = Status.IN_PROGRESS
        tx = Transaction(
            reference="REF-001",
            status=Status.IN_PROGRESS,
            steps=[running],
        )
        tx.append_history(HistoryEvent.TRANSACTION_STARTED)
        tx.append_history(HistoryEvent.STEP_STARTED, step=running)
        tx.append_history(HistoryEvent.TRANSACTION_RESUMED)
        save_transaction(tx, db_path)

        resumed = resume_transaction(
            tx.id, [Step("main", 1)], db_path=db_path
        )

        assert [entry.event for entry in resumed.history[-2:]] == expected_tail
        assert [entry.event for entry in resumed.history].count(
            HistoryEvent.TRANSACTION_RESUMED
        ) == 2
        assert [entry.event for entry in resumed.history].count(
            HistoryEvent.STEP_INTERRUPTED
        ) == 1
