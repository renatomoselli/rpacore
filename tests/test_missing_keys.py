"""A missing config key fails once, as a validation failure."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from contextlib import closing

import pytest

import rpacore
import rpacore.runner as runner_module
from rpacore._sqlite import TRANSACTION_SCHEMA_VERSION
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.exceptions import (
    BusinessException,
    ConfigurationError,
    ExecutionValidationError,
    SystemException,
)
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.persistence import load_transaction, save_transaction
from rpacore.queue import QueueItem, QueueStatus, SqliteQueue
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import HistoryEvent, Transaction
from tests.fake_remote_queue import FakeRemoteQueue


class _CallStep(Step):
    """Run a function and count how many times the step was executed."""

    def __init__(
        self, name: str, execution_order: int, call: Callable[[ProcessContext], None]
    ) -> None:
        super().__init__(name, execution_order)
        self._call = call
        self.calls = 0

    def execute(self, ctx: ProcessContext) -> None:
        self.calls += 1
        self._call(ctx)


def _raise(exc: BaseException) -> Callable[[ProcessContext], None]:
    def call(ctx: ProcessContext) -> None:
        raise exc

    return call


def _config_step(
    name: str = "config", order: int = 1, key: str = "db_path"
) -> _CallStep:
    return _CallStep(name, order, lambda ctx: ctx.require_config(key, str))


def _events(transitions) -> list[str]:
    return [transition.event for transition in transitions]


class _DisappearingDict(dict[str, object]):
    """A key passes the containment check and is gone on the read."""

    def __contains__(self, key: object) -> bool:
        if super().__contains__(key):
            super().pop(key)
            return True
        return False


# CFG-01: require_config raises ConfigurationError with the message, action and code.
@pytest.mark.parametrize(
    "case,expected_type",
    [
        pytest.param("missing", str, id="CFG-01-missing"),
        pytest.param("removed", str, id="CFG-01-removed-between-check-and-read"),
        pytest.param("removed", None, id="CFG-01-removed-between-check-and-read-untyped"),
    ],
)
def test_CFG_01_require_config_raises_configuration_error(
    case: str, expected_type: type | None
) -> None:
    if case == "missing":
        ctx = ProcessContext(transaction=Transaction(reference="T1"), config={})
    else:
        ctx = ProcessContext(
            transaction=Transaction(reference="T1"),
            config=_DisappearingDict(db_path="queue.db"),
        )

    with pytest.raises(ConfigurationError) as exc_info:
        if expected_type is None:
            ctx.require_config("db_path", action="persist")
        else:
            ctx.require_config("db_path", expected_type, action="persist")

    exc = exc_info.value
    assert str(exc) == "Missing required config key: db_path"
    assert exc.action == "persist"
    assert exc.code == "rpacore.validation.config"
    assert isinstance(exc, SystemException)
    assert not isinstance(exc, ValueError)
    if case == "removed":
        assert isinstance(exc.__cause__, KeyError)


# CFG-03: the class is exported, a SystemException and not a ValueError.
@pytest.mark.parametrize("_case", [0], ids=["CFG-03-export"])
def test_CFG_03_configuration_error_is_public_system_exception(_case: int) -> None:
    assert "ConfigurationError" in rpacore.__all__
    assert rpacore.ConfigurationError is ConfigurationError
    assert issubclass(ConfigurationError, SystemException)
    assert not issubclass(ConfigurationError, ValueError)


# CFG-04: no retry pass and no later step after a config failure.
@pytest.mark.parametrize(
    "max_retries",
    [
        pytest.param(0, id="CFG-04-max-retries-0"),
        pytest.param(2, id="CFG-04-max-retries-2"),
    ],
)
def test_CFG_04_config_failure_does_not_retry(max_retries: int) -> None:
    step = _config_step()
    tx = Transaction(reference="T1", steps=[step])
    transitions = []

    Engine(max_retries=max_retries).run(
        ProcessContext(transaction=tx), transition_sink=transitions.append
    )

    assert step.calls == 1
    assert tx.retry_count == 0
    assert HistoryEvent.RETRY_SCHEDULED not in [entry.event for entry in tx.history]
    assert "retry_scheduled" not in _events(transitions)


@pytest.mark.parametrize("_case", [0], ids=["CFG-04-later-step"])
def test_CFG_04_later_step_does_not_start(_case: int) -> None:
    config = _config_step(order=1)
    later = _CallStep("later", 2, lambda ctx: None)
    tx = Transaction(reference="T1", steps=[config, later])

    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert config.calls == 1
    assert later.calls == 0
    assert later.status is Status.PENDING


@pytest.mark.parametrize(
    "earlier",
    [
        pytest.param("business", id="CFG-04-after-business-failure"),
        pytest.param("success", id="CFG-04-after-success"),
    ],
)
def test_CFG_04_earlier_step_does_not_cause_retry(earlier: str) -> None:
    if earlier == "business":
        first = _CallStep("first", 1, _raise(BusinessException("bad data", action="first")))
    else:
        first = _CallStep("first", 1, lambda ctx: None)
    config = _config_step(order=2)
    tx = Transaction(reference="T1", steps=[first, config])

    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert config.calls == 1
    assert tx.retry_count == 0
    assert HistoryEvent.RETRY_SCHEDULED not in [entry.event for entry in tx.history]


@pytest.mark.parametrize("_case", [0], ids=["CFG-04-second-run-old-retryable"])
def test_CFG_04_second_run_does_not_rerun_config_for_old_retryable_failure(
    _case: int,
) -> None:
    retryable = _CallStep("retryable", 2, _raise(SystemException("transient", action="retryable")))
    tx = Transaction(reference="T1", steps=[retryable])
    Engine(max_retries=0).run(ProcessContext(transaction=tx))
    assert retryable.status is Status.FAILED
    assert retryable.calls == 1

    config = _config_step(order=1)
    tx.steps = [config, retryable]

    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert config.calls == 1
    assert retryable.calls == 1  # only the first run; the second pass stopped at config
    assert tx.retry_count == 0
    assert HistoryEvent.RETRY_SCHEDULED not in [entry.event for entry in tx.history]
    # CFG-05: the config failure wins the terminal cause over the older retryable one.
    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
    assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert tx.failure_code == "rpacore.validation.config"


# CFG-05: the terminal record is validation_failed / not_requested with the code.
@pytest.mark.parametrize(
    "max_retries",
    [
        pytest.param(0, id="CFG-05-max-retries-0"),
        pytest.param(2, id="CFG-05-max-retries-2"),
    ],
)
def test_CFG_05_config_failure_records_validation_outcome(max_retries: int) -> None:
    step = _config_step()
    tx = Transaction(reference="T1", steps=[step])

    Engine(max_retries=max_retries).run(ProcessContext(transaction=tx))

    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
    assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert tx.failure_code == "rpacore.validation.config"


# CFG-02: a wrong type keeps today's message and is a ConfigurationError.
@pytest.mark.parametrize(
    "value,expected_type,expected_message",
    [
        pytest.param(
            "3", int, "max_retries expected int; got str value='3'", id="CFG-02-wrong-type"
        ),
        pytest.param(
            True, int, "max_retries expected int; got bool value=True", id="CFG-02-bool-for-int"
        ),
    ],
)
def test_CFG_02_wrong_type_raises_configuration_error(
    value: object, expected_type: type, expected_message: str
) -> None:
    ctx = ProcessContext(
        transaction=Transaction(reference="T1"), config={"max_retries": value}
    )

    with pytest.raises(ConfigurationError) as exc_info:
        ctx.require_config("max_retries", expected_type, action="configure_engine")

    exc = exc_info.value
    assert str(exc) == expected_message
    assert exc.action == "configure_engine"
    assert exc.code == "rpacore.validation.config"
    assert isinstance(exc.__cause__, TypeError)


# CFG-06: the completed transition of a config failure recommends no retry.
@pytest.mark.parametrize("_case", [0], ids=["CFG-06-no-retry-recommended"])
def test_CFG_06_config_failure_transition_does_not_recommend_retry(_case: int) -> None:
    config = _config_step()
    tx = Transaction(reference="T1", steps=[config])
    transitions = []

    Engine(max_retries=2).run(
        ProcessContext(transaction=tx), transition_sink=transitions.append
    )

    completed = [t for t in transitions if t.event == "transaction_completed"]
    assert len(completed) == 1
    assert completed[0].retry_recommended is False
    assert completed[0].outcome_category == OutcomeCategory.VALIDATION_FAILED.value


class _ApplicationConfigurationError(ConfigurationError):
    """An application's own config failure."""


# CFG-11: an application ConfigurationError applies CFG-04 and CFG-05 with its code.
@pytest.mark.parametrize(
    "code",
    [
        pytest.param("acme.invoice.missing_number", id="CFG-11-subclass-with-code"),
        pytest.param(None, id="CFG-11-subclass-without-code"),
    ],
)
def test_CFG_11_application_configuration_error_uses_its_code(code: str | None) -> None:
    error = _ApplicationConfigurationError("bad setting", action="config")
    if code is not None:
        error = _ApplicationConfigurationError("bad setting", action="config", code=code)
    failing = _CallStep("config", 1, _raise(error))
    later = _CallStep("later", 2, lambda ctx: None)
    tx = Transaction(reference="T1", steps=[failing, later])

    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert failing.calls == 1
    assert later.calls == 0
    assert tx.retry_count == 0
    assert HistoryEvent.RETRY_SCHEDULED not in [entry.event for entry in tx.history]
    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
    assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert tx.failure_code == ("" if code is None else code)


@pytest.mark.parametrize("_case", [0], ids=["CFG-11-subclass-stops-retry-by-class"])
def test_CFG_11_subclass_config_failure_stops_retry_by_class(_case: int) -> None:
    subclass = _CallStep(
        "config",
        2,
        _raise(
            _ApplicationConfigurationError(
                "bad setting", action="config", code="acme.invoice.missing_number"
            )
        ),
    )
    tx = Transaction(reference="T1", steps=[subclass])
    Engine(max_retries=0).run(ProcessContext(transaction=tx))
    assert subclass.calls == 1

    business = _CallStep(
        "business",
        1,
        _raise(BusinessException("bad data", action="business", halts_remaining_steps=True)),
    )
    tx.steps = [business, subclass]
    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert business.calls == 1
    assert subclass.calls == 1
    assert tx.retry_count == 0
    assert HistoryEvent.RETRY_SCHEDULED not in [entry.event for entry in tx.history]
    assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
    assert tx.failure_code == "acme.invoice.missing_number"


# CFG-13: every other failure keeps today's classification, retries and record.
@pytest.mark.parametrize(
    "raised,expected_code",
    [
        pytest.param(
            SystemException("transient", action="work", code="test.system"),
            "test.system",
            id="CFG-13-system-exception",
        ),
        pytest.param(
            KeyError("payload"), "rpacore.system.unexpected", id="CFG-13-key-error"
        ),
        pytest.param(
            ExecutionValidationError("bad wiring"),
            "rpacore.system.unexpected",
            id="CFG-13-execution-validation-error",
        ),
    ],
)
def test_CFG_13_other_failures_keep_todays_behavior(
    raised: BaseException, expected_code: str
) -> None:
    step = _CallStep("work", 1, _raise(raised))
    tx = Transaction(reference="T1", steps=[step])

    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert step.calls == 3
    assert tx.retry_count == 2
    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED
    assert tx.retry_disposition is RetryDisposition.RETRY_EXHAUSTED
    assert tx.failure_code == expected_code


def _fail_first_pass(ctx: ProcessContext) -> None:
    """Fail during the first pass of a run, then succeed in the retry pass."""
    if ctx.transaction.retry_count == 0:
        raise SystemException("transient", action="retryable")


def _old_config_failure() -> tuple[_CallStep, Transaction]:
    """Return a config step and transaction already failed on the missing key."""
    config = _config_step(order=2)
    tx = Transaction(reference="T1", steps=[config])
    Engine(max_retries=0).run(ProcessContext(transaction=tx))
    assert config.calls == 1
    return config, tx


# CFG-14: a second run of the same transaction does not retry because of the old
# config failure, and reruns the config step only when a pass reaches it.
@pytest.mark.parametrize("_case", [0], ids=["CFG-14-old-config-retryable-missing"])
def test_CFG_14_second_run_with_missing_config_starts_no_retry_from_it(_case: int) -> None:
    config, tx = _old_config_failure()

    retryable = _CallStep("retryable", 1, _fail_first_pass)
    tx.steps = [retryable, config]
    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert retryable.calls == 2  # one failed pass, one retry pass
    assert config.calls == 2  # run again by the retry pass that reached it
    assert tx.retry_count == 1  # only the retryable step's pass
    retry_events = [e.event for e in tx.history if e.event is HistoryEvent.RETRY_SCHEDULED]
    assert len(retry_events) == 1
    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
    assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert tx.failure_code == "rpacore.validation.config"


@pytest.mark.parametrize("_case", [0], ids=["CFG-14-old-config-retryable-fixed"])
def test_CFG_14_second_run_with_fixed_config_runs_failed_step_again(_case: int) -> None:
    config, tx = _old_config_failure()
    assert config.status is Status.FAILED

    retryable = _CallStep("retryable", 1, _fail_first_pass)
    tx.steps = [retryable, config]
    Engine(max_retries=2).run(
        ProcessContext(transaction=tx, config={"db_path": "queue.db"})
    )

    assert retryable.calls == 2
    assert config.calls == 2
    assert config.status is Status.SUCCESSFUL
    assert tx.status is Status.SUCCESSFUL
    assert tx.outcome_category is OutcomeCategory.SUCCESSFUL
    assert tx.retry_disposition is RetryDisposition.NOT_APPLICABLE
    assert tx.failure_code == ""


@pytest.mark.parametrize("_case", [0], ids=["CFG-14-old-config-fixed-alone"])
def test_CFG_14_fixed_config_reruns_failed_step_without_a_retry(_case: int) -> None:
    config, tx = _old_config_failure()

    Engine(max_retries=2).run(
        ProcessContext(transaction=tx, config={"db_path": "queue.db"})
    )

    assert config.calls == 2
    assert tx.retry_count == 0
    assert HistoryEvent.RETRY_SCHEDULED not in [entry.event for entry in tx.history]
    assert tx.status is Status.SUCCESSFUL


@pytest.mark.parametrize("_case", [0], ids=["CFG-14-old-config-behind-halting-business"])
def test_CFG_14_old_config_failure_behind_halting_business_starts_no_retry(
    _case: int,
) -> None:
    config, tx = _old_config_failure()

    business = _CallStep(
        "business",
        1,
        _raise(BusinessException("bad data", action="business", halts_remaining_steps=True)),
    )
    tx.steps = [business, config]
    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert business.calls == 1
    assert config.calls == 1  # no pass reached it
    assert tx.retry_count == 0
    assert HistoryEvent.RETRY_SCHEDULED not in [entry.event for entry in tx.history]
    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
    assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert tx.failure_code == "rpacore.validation.config"


# -- Queue items: S3 (CFG-07..10, CFG-12) ------------------------------------

_CREDS = rpacore.EnvCredentialProvider()


def _queue(tmp_path, *, max_retries: int = 2) -> SqliteQueue:
    return SqliteQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "retry_delay": 0,
            "max_retries": max_retries,
        }
    )


def _run_queue(
    runner: str,
    queue,
    build,
    *,
    config: dict[str, object] | None = None,
    retry_business_failures: bool = False,
    transaction_db_path: str | None = None,
    transition_sink=None,
):
    options = {
        "worker_id": "worker",
        "retry_business_failures": retry_business_failures,
        "transaction_db_path": transaction_db_path,
        "transition_sink": transition_sink,
    }
    if runner == "loop":
        return rpacore.run_queue_loop(
            queue, Engine(), build, config or {}, _CREDS, **options
        )
    if runner == "worker":
        return rpacore.run_queue_worker(
            queue,
            Engine(),
            build,
            config or {},
            _CREDS,
            max_items=1,
            poll_interval=0.01,
            **options,
        )
    raise ValueError(f"unknown runner: {runner}")


def _one_config_delivery(
    tmp_path,
    runner: str,
    *,
    retry_business_failures: bool = False,
    with_db: bool = False,
):
    queue = _queue(tmp_path)
    item = QueueItem(reference="job", payload={})
    queue.add(item)
    steps: list[_CallStep] = []

    def build(_item):
        step = _config_step()
        steps.append(step)
        return Transaction(
            reference=_item.reference,
            steps=[step],
            definition_identity="tests.missing-keys/v1",
        )

    tx_db = str(tmp_path / "transactions.db") if with_db else None
    summary = _run_queue(
        runner,
        queue,
        build,
        retry_business_failures=retry_business_failures,
        transaction_db_path=tx_db,
    )
    return queue, item, steps, summary


# CFG-07: a config failure ends the item failed after one delivery.
@pytest.mark.parametrize(
    "runner,with_db",
    [
        pytest.param("loop", False, id="CFG-07-loop-without-db"),
        pytest.param("loop", True, id="CFG-07-loop-with-db"),
        pytest.param("worker", False, id="CFG-07-worker-without-db"),
        pytest.param("worker", True, id="CFG-07-worker-with-db"),
    ],
)
def test_CFG_07_config_failure_is_not_redelivered(
    tmp_path, runner: str, with_db: bool
) -> None:
    queue, item, steps, summary = _one_config_delivery(
        tmp_path, runner, with_db=with_db
    )

    assert sum(step.calls for step in steps) == 1
    assert summary.processed == 1
    assert summary.terminal_failed == 1
    assert summary.retry_scheduled == 0
    assert queue.get_item(item.id).status is QueueStatus.FAILED


# CFG-08: retry_business_failures does not apply to a config failure.
@pytest.mark.parametrize(
    "runner,with_db",
    [
        pytest.param("loop", False, id="CFG-08-loop-without-db"),
        pytest.param("loop", True, id="CFG-08-loop-with-db"),
        pytest.param("worker", False, id="CFG-08-worker-without-db"),
        pytest.param("worker", True, id="CFG-08-worker-with-db"),
    ],
)
def test_CFG_08_retry_business_failures_still_fails_config_without_retry(
    tmp_path, runner: str, with_db: bool
) -> None:
    queue, item, steps, summary = _one_config_delivery(
        tmp_path, runner, retry_business_failures=True, with_db=with_db
    )

    assert sum(step.calls for step in steps) == 1
    assert summary.terminal_failed == 1
    assert summary.retry_scheduled == 0
    assert queue.get_item(item.id).status is QueueStatus.FAILED


@pytest.mark.parametrize("_case", [0], ids=["CFG-07-custom-provider"])
def test_CFG_07_custom_provider_receives_retry_false(tmp_path, _case: int) -> None:
    queue = FakeRemoteQueue(
        [QueueItem(id="custom-job", reference="custom-job", payload={})],
        max_retries=2,
    )
    steps: list[_CallStep] = []

    def build(_item):
        step = _config_step()
        steps.append(step)
        return Transaction(reference=_item.reference, steps=[step])

    summary = rpacore.run_queue_loop(
        queue, Engine(), build, {}, _CREDS, worker_id="worker"
    )

    assert sum(step.calls for step in steps) == 1
    assert summary.terminal_failed == 1
    assert summary.retry_scheduled == 0
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is False
    assert queue.get_item("custom-job").status is QueueStatus.FAILED


# CFG-09: a requeued config failure resumes its transaction after the fix.
@pytest.mark.parametrize(
    "runner",
    [pytest.param("loop", id="CFG-09-requeue-resumes-loop"), pytest.param("worker", id="CFG-09-requeue-resumes-worker")],
)
def test_CFG_09_requeued_config_failure_resumes_and_completes(
    tmp_path, runner: str
) -> None:
    queue = _queue(tmp_path, max_retries=1)
    item = QueueItem(reference="requeue-job", payload={})
    queue.add(item)
    tx_db = str(tmp_path / "transactions.db")
    counters = {"first": 0, "config": 0, "last": 0}

    def build(_item):
        class First(Step):
            def execute(self, ctx):
                counters["first"] += 1

        class Config(Step):
            def execute(self, ctx):
                counters["config"] += 1
                ctx.require_config("db_path", str)

        class Last(Step):
            def execute(self, ctx):
                counters["last"] += 1

        return Transaction(
            reference=_item.reference,
            steps=[First("first", 1), Config("config", 2), Last("last", 3)],
            definition_identity="tests.missing-keys/v1",
        )

    first = _run_queue(runner, queue, build, transaction_db_path=tx_db)
    assert first.terminal_failed == 1
    assert counters == {"first": 1, "config": 1, "last": 0}
    stored = queue.get_item(item.id)
    assert stored.status is QueueStatus.FAILED
    bound_id = stored.transaction_id

    queue.requeue(item.id, reason="config fixed")
    second = _run_queue(
        runner,
        queue,
        build,
        config={"db_path": "queue.db"},
        transaction_db_path=tx_db,
    )

    assert second.completed == 1
    assert counters == {"first": 1, "config": 2, "last": 1}
    stored = queue.get_item(item.id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == bound_id
    assert load_transaction(bound_id, tx_db).status is Status.SUCCESSFUL


# CFG-10: a config failure round-trips with its outcome and code.
@pytest.mark.parametrize("_case", [0], ids=["CFG-10-round-trip"])
def test_CFG_10_config_failure_loads_as_system_exception(tmp_path, _case: int) -> None:
    step = _config_step()
    tx = Transaction(reference="T1", steps=[step])
    Engine(max_retries=2).run(ProcessContext(transaction=tx))
    assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
    db_path = str(tmp_path / "transactions.db")
    save_transaction(tx, db_path)

    loaded = load_transaction(tx.id, db_path)

    assert loaded.outcome_category is OutcomeCategory.VALIDATION_FAILED
    assert loaded.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert loaded.failure_code == "rpacore.validation.config"
    exc = loaded.steps[0].exceptions[-1]
    assert type(exc) is SystemException
    assert exc.code == "rpacore.validation.config"
    assert exc.original_exception_class == "rpacore.exceptions.ConfigurationError"
    with closing(sqlite3.connect(db_path)) as conn:
        version = conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'transactions'"
        ).fetchone()[0]
    assert version == TRANSACTION_SCHEMA_VERSION


# CFG-12: another failure in the same delivery keeps its own retry rule.


@pytest.mark.parametrize("_case", [0], ids=["CFG-12-checkpoint"])
def test_CFG_12_checkpoint_failure_keeps_its_retry_rule(
    tmp_path, monkeypatch, _case: int
) -> None:
    queue = FakeRemoteQueue(
        [QueueItem(id="checkpoint-job", reference="checkpoint-job", payload={})],
        max_retries=0,
    )
    real_save = runner_module._save_local_transaction_fenced

    def failing_save(transaction, **kwargs):
        # The terminal checkpoint is the one that records the config failure;
        # its failure must keep the checkpoint's own retry rule.
        if (
            transaction.history
            and transaction.history[-1].event is HistoryEvent.TRANSACTION_COMPLETED
        ):
            raise RuntimeError("injected checkpoint failure")
        return real_save(transaction, **kwargs)

    monkeypatch.setattr(runner_module, "_save_local_transaction_fenced", failing_save)

    summary = _run_queue(
        "loop",
        queue,
        lambda _item: Transaction(
            reference=_item.reference,
            steps=[_config_step()],
            definition_identity="tests.missing-keys/v1",
        ),
        transaction_db_path=str(tmp_path / "transactions.db"),
    )

    assert summary.persistence_errors == 1
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is True


@pytest.mark.parametrize("_case", [0], ids=["CFG-12-transition-sink"])
def test_CFG_12_transition_sink_failure_keeps_its_retry_rule(
    tmp_path, _case: int
) -> None:
    queue = FakeRemoteQueue(
        [QueueItem(id="sink-job", reference="sink-job", payload={})],
        max_retries=0,
    )

    def sink(fact) -> None:
        if fact.event == HistoryEvent.STEP_FAILED.value:
            raise RuntimeError("injected sink failure")

    with pytest.raises(RuntimeError, match="injected sink failure"):
        _run_queue(
            "loop",
            queue,
            lambda _item: Transaction(
                reference=_item.reference,
                steps=[_config_step()],
                definition_identity="tests.missing-keys/v1",
            ),
            transaction_db_path=str(tmp_path / "transactions.db"),
            transition_sink=sink,
        )

    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is True


@pytest.mark.parametrize("_case", [0], ids=["CFG-12-lease-lost"])
def test_CFG_12_lost_lease_keeps_its_rule(tmp_path, _case: int) -> None:
    item = QueueItem(id="lease-job", reference="lease-job", payload={})
    queue = FakeRemoteQueue([item], max_retries=0)

    def build(claimed):
        class Config(Step):
            def execute(self, ctx):
                queue.replace_claim(claimed.id)
                ctx.require_config("db_path", str)

        return Transaction(
            reference=claimed.reference,
            steps=[Config("config", 1)],
            definition_identity="tests.missing-keys/v1",
        )

    summary = _run_queue(
        "loop",
        queue,
        build,
        transaction_db_path=str(tmp_path / "transactions.db"),
    )

    assert summary.lease_lost == 1
    assert summary.retry_scheduled == 0
    assert summary.terminal_failed == 0
