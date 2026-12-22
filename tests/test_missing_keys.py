"""A missing config key fails once, as a validation failure."""

from __future__ import annotations

from collections.abc import Callable

import pytest

import rpacore
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.exceptions import BusinessException, ConfigurationError, SystemException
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
