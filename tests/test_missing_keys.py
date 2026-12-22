"""A missing config key fails once, as a validation failure."""

from __future__ import annotations

import inspect
import sqlite3
import typing
from collections.abc import Callable
from contextlib import closing

import pytest

import rpacore
import rpacore.runner as runner_module
from rpacore._lease import _LeaseRenewalError
from rpacore._sqlite import TRANSACTION_SCHEMA_VERSION
from rpacore.context import ProcessContext, T
from rpacore.engine import Engine
from rpacore.exceptions import (
    BusinessException,
    ConfigurationError,
    ExecutionValidationError,
    SystemException,
)
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.persistence import list_transactions, load_transaction, save_transaction
from rpacore.queue import QueueItem, QueueStatus, SqliteQueue
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import HistoryEvent, Transaction
from tests.fake_remote_queue import FakeRemoteQueue


def _requirement(case_id: str) -> pytest.MarkDecorator:
    """Put ``case_id`` in a single-case test's node id, so ``-v`` prints it."""
    return pytest.mark.parametrize((), [pytest.param(id=case_id)])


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
@_requirement("CFG-03-export")
def test_CFG_03_configuration_error_is_public_system_exception() -> None:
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


@_requirement("CFG-04-later-step")
def test_CFG_04_later_step_does_not_start() -> None:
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


@_requirement("CFG-04-second-run-old-retryable")
def test_CFG_04_second_run_does_not_rerun_config_for_old_retryable_failure() -> None:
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
@_requirement("CFG-06-no-retry-recommended")
def test_CFG_06_config_failure_transition_does_not_recommend_retry() -> None:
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
    code_argument = {} if code is None else {"code": code}
    error = _ApplicationConfigurationError(
        "bad setting", action="config", **code_argument
    )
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


@_requirement("CFG-11-subclass-stops-retry-by-class")
def test_CFG_11_subclass_config_failure_stops_retry_by_class() -> None:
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
@_requirement("CFG-14-old-config-retryable-missing")
def test_CFG_14_second_run_with_missing_config_starts_no_retry_from_it() -> None:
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


@_requirement("CFG-14-old-config-retryable-fixed")
def test_CFG_14_second_run_with_fixed_config_runs_failed_step_again() -> None:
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


@_requirement("CFG-14-old-config-fixed-alone")
def test_CFG_14_fixed_config_reruns_failed_step_without_a_retry() -> None:
    config, tx = _old_config_failure()

    Engine(max_retries=2).run(
        ProcessContext(transaction=tx, config={"db_path": "queue.db"})
    )

    assert config.calls == 2
    assert tx.retry_count == 0
    assert HistoryEvent.RETRY_SCHEDULED not in [entry.event for entry in tx.history]
    assert tx.status is Status.SUCCESSFUL


@_requirement("CFG-14-old-config-behind-halting-business")
def test_CFG_14_old_config_failure_behind_halting_business_starts_no_retry() -> None:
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
    after_item=None,
):
    options = {
        "worker_id": "worker",
        "after_item": after_item,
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


@_requirement("CFG-07-custom-provider")
def test_CFG_07_custom_provider_receives_retry_false(tmp_path) -> None:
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


# CFG-15: an application ConfigurationError from build_transaction is terminal too.
@pytest.mark.parametrize("with_db", [False, True], ids=["without-db", "with-db"])
@pytest.mark.parametrize("runner", ["loop", "worker"], ids=["CFG-15-loop", "CFG-15-worker"])
def test_CFG_15_config_failure_in_build_is_not_redelivered(
    tmp_path, runner: str, with_db: bool
) -> None:
    queue = _queue(tmp_path)
    item = QueueItem(reference="job", payload={})
    queue.add(item)
    builds: list[str] = []

    def build(claimed):
        builds.append(claimed.id)
        raise ConfigurationError("base_url must use https")

    tx_db = str(tmp_path / "transactions.db") if with_db else None
    summary = _run_queue(
        runner,
        queue,
        build,
        retry_business_failures=True,
        transaction_db_path=tx_db,
    )

    assert builds == [item.id]
    assert summary.terminal_failed == 1
    assert summary.retry_scheduled == 0
    assert queue.get_item(item.id).status is QueueStatus.FAILED
    if tx_db is not None:
        assert list_transactions(tx_db) == []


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
@_requirement("CFG-10-round-trip")
def test_CFG_10_config_failure_loads_as_system_exception(tmp_path) -> None:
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


@_requirement("CFG-12-checkpoint")
def test_CFG_12_checkpoint_failure_keeps_its_retry_rule(
    tmp_path, monkeypatch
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


@pytest.mark.parametrize(
    "failing_event",
    [
        pytest.param(HistoryEvent.STEP_FAILED, id="CFG-12-sink-before-outcome"),
        pytest.param(HistoryEvent.TRANSACTION_COMPLETED, id="CFG-12-sink-after-outcome"),
    ],
)
def test_CFG_12_transition_sink_failure_keeps_its_retry_rule(
    tmp_path, failing_event: HistoryEvent
) -> None:
    queue = FakeRemoteQueue(
        [QueueItem(id="sink-job", reference="sink-job", payload={})],
        max_retries=0,
    )

    def sink(fact) -> None:
        if fact.event == failing_event.value:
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


@_requirement("CFG-12-lease-renewal-failed")
def test_CFG_12_lease_renewal_failure_keeps_its_retry_rule(monkeypatch) -> None:
    queue = FakeRemoteQueue(
        [QueueItem(id="renewal-job", reference="renewal-job", payload={})],
        max_retries=0,
    )
    heartbeats = []
    real_start = runner_module._start_lease_heartbeat

    def capture_heartbeat(*args, **kwargs):
        heartbeat = real_start(*args, **kwargs)
        heartbeats.append(heartbeat)
        return heartbeat

    def fail_renewal(item, transaction, error) -> None:
        # The config failure is already recorded when the renewal fails.
        assert transaction.outcome_category is OutcomeCategory.VALIDATION_FAILED
        heartbeats[0].error = _LeaseRenewalError("injected renewal failure")

    monkeypatch.setattr(runner_module, "_start_lease_heartbeat", capture_heartbeat)

    summary = _run_queue(
        "loop",
        queue,
        lambda _item: Transaction(reference=_item.reference, steps=[_config_step()]),
        after_item=fail_renewal,
    )

    assert summary.callback_errors == 0
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is True


@_requirement("CFG-12-lease-lost")
def test_CFG_12_lost_lease_keeps_its_rule(tmp_path) -> None:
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


# -- Caller-classified state: S4 (STATE-01..08) ------------------------------

def _call_state(method: str, ctx: ProcessContext, **kwargs) -> object:
    if method == "require_state":
        return ctx.require_state("invoice_id", str, **kwargs)
    return ctx.optional_state("invoice_id", str, "", **kwargs)


def _state_delivery(
    runner: str, *, retry_business_failures: bool
) -> tuple[FakeRemoteQueue, list[_CallStep], rpacore.QueueRunSummary | rpacore.QueueWorkerSummary]:
    # max_retries=0 keeps one delivery; the retry argument is what the runner decides.
    queue = FakeRemoteQueue(
        [QueueItem(id="state-job", reference="state-job", payload={})], max_retries=0
    )
    steps: list[_CallStep] = []

    def build(_item):
        step = _CallStep(
            "state",
            1,
            lambda ctx: ctx.require_state("invoice_id", str, business_failure=True),
        )
        steps.append(step)
        return Transaction(
            reference=_item.reference,
            steps=[step],
            definition_identity="tests.missing-keys/v1",
        )

    summary = _run_queue(
        runner, queue, build, retry_business_failures=retry_business_failures
    )
    return queue, steps, summary


# STATE-01: without business_failure the failure stays the retryable SystemException.
@pytest.mark.parametrize(
    "method",
    ["require_state", "optional_state"],
    ids=["STATE-01-require-state", "STATE-01-optional-state"],
)
def test_STATE_01_default_failure_is_system_exception_with_empty_code(method: str) -> None:
    state = {} if method == "require_state" else {"invoice_id": 123}
    ctx = ProcessContext(transaction=Transaction(reference="T1", state=state))

    with pytest.raises(SystemException) as exc_info:
        _call_state(method, ctx, action="read")

    exc = exc_info.value
    assert type(exc) is SystemException
    assert exc.code == ""
    assert exc.action == "read"


@pytest.mark.parametrize(
    "method",
    ["require_state", "optional_state"],
    ids=["STATE-01-require-state-retried", "STATE-01-optional-state-retried"],
)
def test_STATE_01_default_failure_is_retried_by_engine(method: str) -> None:
    state = {} if method == "require_state" else {"invoice_id": 123}
    step = _CallStep("state", 1, lambda ctx: _call_state(method, ctx))
    tx = Transaction(reference="T1", steps=[step], state=state)

    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert step.calls == 3
    assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED
    assert tx.retry_disposition is RetryDisposition.RETRY_EXHAUSTED


# STATE-02: require_state with business_failure=True raises BusinessException.
@pytest.mark.parametrize(
    "case,expected_message",
    [
        pytest.param(
            "missing", "Missing required state key: invoice_id", id="STATE-02-missing"
        ),
        pytest.param(
            "wrong-type",
            "invoice_id expected str; got int value=123",
            id="STATE-02-wrong-type",
        ),
    ],
)
def test_STATE_02_require_state_business_failure(
    case: str, expected_message: str
) -> None:
    state = {} if case == "missing" else {"invoice_id": 123}
    ctx = ProcessContext(transaction=Transaction(reference="T1", state=state))

    with pytest.raises(BusinessException) as exc_info:
        ctx.require_state("invoice_id", str, action="load", business_failure=True)

    exc = exc_info.value
    assert str(exc) == expected_message
    assert exc.action == "load"
    assert exc.halts_remaining_steps is False


@_requirement("STATE-02-halt-given")
def test_STATE_02_require_state_business_failure_carries_halt() -> None:
    ctx = ProcessContext(transaction=Transaction(reference="T1"))

    with pytest.raises(BusinessException) as exc_info:
        ctx.require_state(
            "invoice_id", str, business_failure=True, halts_remaining_steps=True
        )

    assert exc_info.value.halts_remaining_steps is True


# STATE-03: optional_state rejects a present wrong-typed value as a business failure.
@_requirement("STATE-03-present-wrong-type")
def test_STATE_03_optional_state_business_failure() -> None:
    ctx = ProcessContext(
        transaction=Transaction(reference="T1", state={"timeout": "30"})
    )

    with pytest.raises(BusinessException) as exc_info:
        ctx.optional_state("timeout", int, 30, action="wait", business_failure=True)

    exc = exc_info.value
    assert str(exc) == "timeout expected int; got str value='30'"
    assert exc.action == "wait"
    assert exc.halts_remaining_steps is False


@_requirement("STATE-03-absent-returns-default")
def test_STATE_03_optional_state_business_failure_absent_returns_default() -> None:
    ctx = ProcessContext(transaction=Transaction(reference="T1"))

    assert (
        ctx.optional_state(
            "timeout", int, 30, business_failure=True, halts_remaining_steps=True
        )
        == 30
    )


@pytest.mark.parametrize(
    "method",
    ["require_state", "optional_state"],
    ids=["STATE-02-present-returns-value", "STATE-03-present-returns-value"],
)
def test_STATE_02_03_business_failure_returns_present_value(method: str) -> None:
    ctx = ProcessContext(
        transaction=Transaction(reference="T1", state={"invoice_id": "INV-1"})
    )

    assert _call_state(method, ctx, business_failure=True) == "INV-1"


@_requirement("STATE-02-key-removed-between-check-and-read")
def test_STATE_02_key_removed_between_check_and_read() -> None:
    ctx = ProcessContext(transaction=Transaction(reference="T1"))
    # Assign after construction: Transaction copies its state dict in __post_init__.
    ctx.transaction.state = _DisappearingDict(invoice_id="INV-1")

    with pytest.raises(BusinessException) as exc_info:
        ctx.require_state("invoice_id", str, business_failure=True)

    assert isinstance(exc_info.value.__cause__, KeyError)


# STATE-04: a halting business failure skips later pending steps.
@_requirement("STATE-04-halt-skips-later")
def test_STATE_04_halt_skips_later_pending_steps() -> None:
    halt = _CallStep(
        "halt",
        1,
        lambda ctx: ctx.require_state(
            "invoice_id", str, business_failure=True, halts_remaining_steps=True
        ),
    )
    later = _CallStep("later", 2, lambda ctx: None)
    tx = Transaction(reference="T1", steps=[halt, later])

    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert halt.calls == 1
    assert later.calls == 0
    assert later.status is Status.SKIPPED
    assert tx.outcome_category is OutcomeCategory.BUSINESS_FAILED


# STATE-05: halts_remaining_steps without business_failure is rejected before lookup.
@pytest.mark.parametrize(
    "method,present",
    [
        pytest.param(
            method, present, id=f"STATE-05-{method}-{'present' if present else 'absent'}"
        )
        for method in ("require_state", "optional_state")
        for present in (False, True)
    ],
)
def test_STATE_05_halt_without_business_failure_raises_value_error(
    method: str, present: bool
) -> None:
    state = {"invoice_id": "123"} if present else {}
    ctx = ProcessContext(transaction=Transaction(reference="T1", state=state))

    with pytest.raises(
        ValueError, match="^halts_remaining_steps requires business_failure=True$"
    ):
        _call_state(method, ctx, halts_remaining_steps=True)


# STATE-06: a non-bool flag is rejected before lookup, naming the argument.
@pytest.mark.parametrize(
    "argument,value,method,present",
    [
        pytest.param(
            argument,
            value,
            method,
            present,
            id=f"STATE-06-{argument}-{method}-{'present' if present else 'absent'}",
        )
        for argument, value in (
            ("business_failure", "yes"),
            ("halts_remaining_steps", 1),
        )
        for method in ("require_state", "optional_state")
        for present in (False, True)
    ],
)
def test_STATE_06_non_bool_flag_raises_type_error(
    argument: str, value: object, method: str, present: bool
) -> None:
    state = {"invoice_id": "123"} if present else {}
    ctx = ProcessContext(transaction=Transaction(reference="T1", state=state))
    kwargs = {argument: value}

    with pytest.raises(TypeError) as exc_info:
        _call_state(method, ctx, **kwargs)

    assert argument in str(exc_info.value)


# STATE-07: a business-classified state failure runs once and records business_failed.
@_requirement("STATE-07-engine-business-once")
def test_STATE_07_engine_runs_business_state_failure_once() -> None:
    step = _CallStep(
        "state",
        1,
        lambda ctx: ctx.require_state("invoice_id", str, business_failure=True),
    )
    tx = Transaction(reference="T1", steps=[step])

    Engine(max_retries=2).run(ProcessContext(transaction=tx))

    assert step.calls == 1
    assert tx.outcome_category is OutcomeCategory.BUSINESS_FAILED
    assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED


@pytest.mark.parametrize("runner", [pytest.param("loop", id="loop"), pytest.param("worker", id="worker")])
@pytest.mark.parametrize("retry_business_failures", [False, True])
def test_STATE_07_queue_retry_matches_business_option(
    runner: str, retry_business_failures: bool
) -> None:
    queue, steps, summary = _state_delivery(
        runner, retry_business_failures=retry_business_failures
    )

    assert sum(step.calls for step in steps) == 1
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is retry_business_failures
    assert summary.failed == 1
    if not retry_business_failures:
        assert summary.terminal_failed == 1
        assert queue.get_item("state-job").status is QueueStatus.FAILED


# STATE-08: every overload and the implementation accept the new arguments.
@_requirement("STATE-08-overloads-accept-new-arguments")
def test_STATE_08_overloads_accept_new_arguments() -> None:
    for method in (ProcessContext.require_state, ProcessContext.optional_state):
        overloads = typing.get_overloads(method)
        assert len(overloads) == 2
        typed, untyped = overloads
        assert typing.get_type_hints(typed)["return"] is T
        assert typing.get_type_hints(untyped)["return"] is object
        assert typing.get_type_hints(method)["return"] is object
        for declared in (*overloads, method):
            signature = inspect.signature(declared)
            for name in ("business_failure", "halts_remaining_steps"):
                parameter = signature.parameters[name]
                assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
                assert parameter.default is False
