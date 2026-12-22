"""A missing config key fails once, as a validation failure."""

from __future__ import annotations

from collections.abc import Callable

import pytest

import rpacore
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.exceptions import (
    BusinessException,
    ConfigurationError,
    ExecutionValidationError,
    SystemException,
)
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import HistoryEvent, Transaction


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
