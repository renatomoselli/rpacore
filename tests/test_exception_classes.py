"""Durable exception class capture, storage and resume tests."""

from __future__ import annotations

import io
import json
import logging
import sqlite3
import threading
from collections.abc import Callable

import pytest

from rpacore.cli import main
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.exceptions import BusinessException, SystemException
from rpacore.logger import configure_logger
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.persistence import load_transaction, save_transaction
from rpacore.queue import QueueItem, SqliteQueue
from rpacore.recovery import resume_transaction
from rpacore.runner import run_queue_loop
from rpacore.serialization import serialize_transaction
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import Transaction
from tests.test_transaction_schema_v11 import (
    _downgrade_current_db_to_v10,
    _raw_exception_columns,
)


class ApiError(Exception):
    pass


class W(Exception):
    __module__ = 456


class MainBoom(Exception):
    __module__ = "__main__"


class _CallStep(Step):
    """Run a function, so each test names only the failure it raises."""

    def __init__(self, name: str, execution_order: int, call: Callable[[], None]) -> None:
        super().__init__(name, execution_order)
        self._call = call

    def execute(self, ctx: ProcessContext) -> None:
        self._call()


def _step(call: Callable[[], None]) -> Step:
    return _CallStep("a", 1, call)


def _raising(exc: BaseException, *, name: str = "a") -> Step:
    def call() -> None:
        raise exc

    return _CallStep(name, 1, call)


def _raise_from(exc: BaseException, *causes: BaseException) -> None:
    """Raise exc from its causes, nearest first, through real ``raise ... from``."""
    if not causes:
        raise exc
    try:
        _raise_from(*causes)
    except Exception as cause:
        raise exc from cause


def _raise_api_error_from_two_causes() -> None:
    _raise_from(ApiError("boom"), ConnectionResetError("reset"), OSError("disk"))


class VendorBusiness(BusinessException):
    pass


class VendorSystem(SystemException):
    pass


class Bad(Exception):
    def __str__(self) -> str:
        raise RuntimeError("str boom")


class BadCause(Exception):
    @property
    def __cause__(self):
        raise RuntimeError("no cause read")


class _BadQualnameMeta(type):
    def __getattribute__(cls, name):
        if name == "__qualname__":
            raise RuntimeError("no qualname")
        return super().__getattribute__(name)


class BadQualname(Exception, metaclass=_BadQualnameMeta):
    pass


class _NonStringQualnameMeta(type):
    def __getattribute__(cls, name):
        if name == "__qualname__":
            return 123
        return super().__getattribute__(name)


class NonStringQualname(Exception, metaclass=_NonStringQualnameMeta):
    pass


class _BadModuleMeta(type):
    def __getattribute__(cls, name):
        if name == "__module__":
            raise RuntimeError("no module")
        return super().__getattribute__(name)


class BadModuleBusiness(BusinessException, metaclass=_BadModuleMeta):
    pass


class BadCauseBusiness(BusinessException):
    @property
    def __cause__(self):
        raise RuntimeError("no cause read")


class DualFailure(SystemException, BusinessException):
    # Resolve the bases' property/attribute collision so both initializers run.
    halts_remaining_steps = True


def _raise_with_implicit_context() -> None:
    try:
        raise OSError("disk")
    except OSError:
        raise ApiError("boom")


def _raise_with_explicit_then_implicit_cause() -> None:
    try:
        raise OSError("disk")
    except OSError:
        try:
            raise RuntimeError("mid")
        except RuntimeError as exc:
            raise ApiError("top") from exc


def _raise_from_none() -> None:
    try:
        raise OSError("disk")
    except OSError:
        raise ApiError("boom") from None


def _raise_from_hostile_cause() -> None:
    _raise_from(ApiError("top"), BadCause("mid"))


class _Attempts:
    """Fail the first attempts with the given (failure, cause) pairs, then succeed."""

    def __init__(self, *failures: tuple[BaseException, BaseException]) -> None:
        self.count = 0
        self._failures = failures

    def __call__(self) -> None:
        self.count += 1
        if self.count <= len(self._failures):
            _raise_from(*self._failures[self.count - 1])


def _run_threaded(step: Step, db_path: str) -> Transaction:
    tx = Transaction(reference="T1", steps=[step])
    errors: list[BaseException] = []

    def target() -> None:
        try:
            Engine().run(
                ProcessContext(transaction=tx),
                checkpoint=lambda transaction: save_transaction(transaction, db_path),
            )
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=target, daemon=True)
    worker.start()
    worker.join(timeout=10)
    assert not worker.is_alive()
    assert not errors, f"Engine.run raised {errors!r}"
    return tx


def _run(step: Step) -> Transaction:
    tx = Transaction(reference="T1", steps=[step])
    Engine().run(ProcessContext(transaction=tx))
    return tx


def _recorded(tx: Transaction):
    return tx.steps[0].exceptions[-1]


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        pytest.param(KeyError("missing_key"), "builtins.KeyError", id="EXC-01-builtin"),
        pytest.param(
            ApiError("boom"),
            "tests.test_exception_classes.ApiError",
            id="EXC-01-test-module",
        ),
        pytest.param(W("m"), "<unknown>.W", id="EXC-01-unknown-module"),
        pytest.param(MainBoom("boom"), "__main__.MainBoom", id="EXC-01-main-module"),
    ],
)
def test_EXC_01_original_exception_class(exc, expected) -> None:
    recorded = _recorded(_run(_raising(exc)))

    assert recorded.original_exception_class == expected
    assert recorded.cause_exception_classes == ()


def test_EXC_01_original_exception_class_from_local_class() -> None:
    class InnerBoom(Exception):
        pass

    recorded = _recorded(_run(_raising(InnerBoom("boom"))))

    assert "tests.test_exception_classes." in recorded.original_exception_class
    assert "<locals>" in recorded.original_exception_class
    assert recorded.original_exception_class.endswith(".InnerBoom")


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        pytest.param(
            KeyError("missing_key"), "KeyError: 'missing_key'", id="EXC-02-keyerror"
        ),
        pytest.param(
            ApiError("boom"),
            "tests.test_exception_classes.ApiError: boom",
            id="EXC-02-test-module",
        ),
        pytest.param(W("m"), "<unknown>.W: m", id="EXC-02-unknown-module"),
        pytest.param(MainBoom("boom"), "MainBoom: boom", id="EXC-02-main-module"),
        pytest.param(RuntimeError(), "RuntimeError", id="EXC-02-empty-message"),
    ],
)
def test_EXC_02_unexpected_failure_message(exc, expected) -> None:
    recorded = _recorded(_run(_raising(exc)))

    assert str(recorded) == expected


def test_EXC_02_step_failed_log_message() -> None:
    stream = io.StringIO()
    logger = configure_logger(
        name="rpacore.test.exception_classes.log", fmt="json", stream=stream
    )
    tx = Transaction(
        reference="T1", steps=[_raising(KeyError("missing_key"))]
    )
    Engine(logger=logger).run(ProcessContext(transaction=tx))

    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    (failed,) = [record for record in records if record["event"] == "rpacore.step.failed"]
    assert failed["message"] == "Step failed: KeyError: 'missing_key'"


@pytest.mark.parametrize(
    ("step", "expected_original", "expected_message"),
    [
        pytest.param(
            _step(_raise_api_error_from_two_causes),
            "tests.test_exception_classes.ApiError",
            "tests.test_exception_classes.ApiError: boom",
            id="EXC-03-unexpected",
        ),
        pytest.param(
            _step(
                lambda: _raise_from(
                    BusinessException("rule broke", code="acme.rule"),
                    ConnectionResetError("reset"),
                    OSError("disk"),
                )
            ),
            "rpacore.exceptions.BusinessException",
            "rule broke",
            id="EXC-03-business",
        ),
    ],
)
def test_EXC_03_exception_classes_survive_save_and_load(
    tmp_path, step, expected_original, expected_message
) -> None:
    tx = _run(step)
    recorded = _recorded(tx)
    assert recorded.original_exception_class == expected_original
    assert recorded.cause_exception_classes == (
        "builtins.ConnectionResetError",
        "builtins.OSError",
    )
    assert str(recorded) == expected_message

    db_path = str(tmp_path / "tx.db")
    save_transaction(tx, db_path)
    loaded = load_transaction(tx.id, db_path, readonly=True)
    loaded_recorded = _recorded(loaded)

    assert loaded_recorded.original_exception_class == recorded.original_exception_class
    assert loaded_recorded.cause_exception_classes == recorded.cause_exception_classes


@pytest.mark.parametrize(
    "kind",
    [
        pytest.param("with-causes", id="EXC-04-with-causes"),
        pytest.param("without-causes", id="EXC-04-without-causes"),
        pytest.param("legacy", id="EXC-04-legacy"),
    ],
)
def test_EXC_04_transaction_show_human_output(tmp_path, capsys, kind) -> None:
    if kind == "legacy":
        step = Step("a", 1)
        step.status = Status.FAILED
        step.exceptions.append(SystemException("legacy failure"))
        tx = Transaction(reference="T1", steps=[step])
    elif kind == "with-causes":
        tx = _run(_step(_raise_api_error_from_two_causes))
    else:
        tx = _run(_raising(KeyError("missing_key")))

    db_path = str(tmp_path / "tx.db")
    save_transaction(tx, db_path)
    capsys.readouterr()

    assert main(["transaction", "show", "--db", db_path, tx.id]) == 0
    output = capsys.readouterr().out

    if kind == "with-causes":
        assert "class: tests.test_exception_classes.ApiError" in output
        assert "causes: builtins.ConnectionResetError, builtins.OSError" in output
    elif kind == "without-causes":
        assert "class: builtins.KeyError" in output
        assert "causes:" not in output
    else:
        assert "class: (not recorded)" in output
        assert "causes:" not in output


@pytest.mark.parametrize(
    ("step", "expected_causes"),
    [
        pytest.param(
            _step(_raise_api_error_from_two_causes),
            ("builtins.ConnectionResetError", "builtins.OSError"),
            id="EXC-06-explicit-from-chain-of-two",
        ),
        pytest.param(
            _step(_raise_with_implicit_context),
            ("builtins.OSError",),
            id="EXC-06-implicit-context",
        ),
        pytest.param(
            _step(_raise_with_explicit_then_implicit_cause),
            ("builtins.RuntimeError", "builtins.OSError"),
            id="EXC-06-mixed-chain",
        ),
    ],
)
def test_EXC_06_cause_chain_nearest_first(step, expected_causes) -> None:
    recorded = _recorded(_run(step))

    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == expected_causes


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-07"])
def test_EXC_07_raise_from_none_has_no_causes(_exc_id) -> None:
    recorded = _recorded(_run(_step(_raise_from_none)))

    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == ()


@pytest.mark.parametrize(
    "kind",
    [
        pytest.param("self", id="EXC-08-self-cycle"),
        pytest.param("two-node", id="EXC-08-two-node-cycle-to-original"),
        pytest.param("after-two", id="EXC-08-cycle-after-two-distinct-causes"),
    ],
)
def test_EXC_08_cycle_walk_stops_before_repeat(tmp_path, kind) -> None:
    original = ApiError("boom")
    first = RuntimeError("first")
    second = ValueError("second")
    if kind == "self":
        original.__cause__ = original
        expected = ()
    elif kind == "two-node":
        original.__cause__ = first
        first.__cause__ = original
        expected = ("builtins.RuntimeError",)
    else:
        original.__cause__ = first
        first.__cause__ = second
        second.__cause__ = first
        expected = ("builtins.RuntimeError", "builtins.ValueError")

    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_raising(original), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == expected
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert loaded.steps[0].status is Status.FAILED
    assert _recorded(loaded).cause_exception_classes == expected


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-09"])
def test_EXC_09_deep_chain_capped_at_first_16(_exc_id, tmp_path) -> None:
    classes = [RuntimeError, ValueError, TypeError, OSError] * 5
    causes = [cls(f"c{index}") for index, cls in enumerate(classes, start=1)]
    expected = tuple(f"builtins.{cls.__name__}" for cls in classes[:16])

    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(
        _step(lambda: _raise_from(ApiError("top"), *causes)), db_path
    )
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == expected
    assert len(recorded.cause_exception_classes) == 16
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).cause_exception_classes == expected


@pytest.mark.parametrize(
    ("exception_class", "expected_original"),
    [
        pytest.param(
            BusinessException, "rpacore.exceptions.BusinessException", id="EXC-10-business"
        ),
        pytest.param(SystemException, "rpacore.exceptions.SystemException", id="EXC-10-system"),
        pytest.param(
            VendorBusiness,
            "tests.test_exception_classes.VendorBusiness",
            id="EXC-10-business-subclass",
        ),
        pytest.param(
            VendorSystem,
            "tests.test_exception_classes.VendorSystem",
            id="EXC-10-system-subclass",
        ),
    ],
)
def test_EXC_10_framework_exceptions_record_own_class_and_message(
    exception_class, expected_original
) -> None:
    recorded = _recorded(
        _run(_step(lambda: _raise_from(exception_class("rule broke"), OSError("disk"))))
    )

    assert recorded.original_exception_class == expected_original
    assert recorded.cause_exception_classes == ("builtins.OSError",)
    assert str(recorded) == "rule broke"


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-11"])
def test_EXC_11_bad_str_records_placeholder_and_checkpoints(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_raising(Bad("x")), db_path)
    recorded = _recorded(tx)

    assert str(recorded) == "tests.test_exception_classes.Bad: <exception str() failed>"
    assert recorded.original_exception_class == "tests.test_exception_classes.Bad"
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert loaded.steps[0].status is Status.FAILED
    assert str(_recorded(loaded)) == "tests.test_exception_classes.Bad: <exception str() failed>"


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-11"])
def test_EXC_11_keyboard_interrupt_propagates(_exc_id) -> None:
    tx = Transaction(
        reference="T1", steps=[_raising(KeyboardInterrupt("stop"))]
    )
    errors: list[BaseException] = []

    def target() -> None:
        try:
            Engine().run(ProcessContext(transaction=tx))
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=target, daemon=True)
    worker.start()
    worker.join(timeout=10)

    assert not worker.is_alive()
    assert [type(error) for error in errors] == [KeyboardInterrupt]


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-30"])
def test_EXC_30_raising_cause_property_ends_walk(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_step(_raise_from_hostile_cause), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == ("tests.test_exception_classes.BadCause",)
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).cause_exception_classes == (
        "tests.test_exception_classes.BadCause",
    )


@pytest.mark.parametrize(
    ("fmt", "has_stderr"),
    [
        pytest.param("json", True, id="EXC-30-hostile-cause-json-logger"),
        pytest.param("text", True, id="EXC-30-hostile-cause-text-logger"),
        pytest.param("stdlib", True, id="EXC-30-hostile-cause-stdlib-logger"),
        pytest.param("json", False, id="EXC-30-hostile-cause-json-logger-no-stderr"),
        pytest.param("text", False, id="EXC-30-hostile-cause-text-logger-no-stderr"),
    ],
)
def test_EXC_30_hostile_cause_checkpoints_despite_real_logger(
    tmp_path, monkeypatch, fmt, has_stderr
) -> None:
    if not has_stderr:
        # As under pythonw: logging then drops a record it cannot format.
        monkeypatch.setattr("sys.stderr", None)
    db_path = str(tmp_path / "tx.db")
    stream = io.StringIO()
    if fmt == "stdlib":
        logger = logging.Logger("rpacore.test.exception_classes.hostile")
        logger.addHandler(logging.StreamHandler(stream))
    else:
        logger = configure_logger(
            name=f"rpacore.test.exception_classes.hostile.{fmt}", fmt=fmt, stream=stream
        )
    tx = Transaction(reference="T1", steps=[_step(_raise_from_hostile_cause)])
    Engine(logger=logger).run(
        ProcessContext(transaction=tx),
        checkpoint=lambda current: save_transaction(current, db_path),
    )

    assert (
        "Step failed: tests.test_exception_classes.ApiError: top" in stream.getvalue()
    )
    assert tx.steps[0].status is Status.FAILED
    loaded = load_transaction(tx.id, db_path, readonly=True)
    loaded_recorded = _recorded(loaded)
    assert loaded.steps[0].status is Status.FAILED
    assert loaded_recorded.original_exception_class == (
        "tests.test_exception_classes.ApiError"
    )
    assert loaded_recorded.cause_exception_classes == (
        "tests.test_exception_classes.BadCause",
    )


@pytest.mark.parametrize(
    ("step", "error"),
    [
        pytest.param(
            _raising(KeyError("missing_key")), MemoryError("no memory"), id="EXC-30-memory-error"
        ),
        pytest.param(
            _raising(BusinessException("rule broke")),
            RuntimeError("handler down"),
            id="EXC-30-no-traceback-to-drop",
        ),
    ],
)
def test_EXC_30_log_guard_covers_only_traceback_formatting(step, error) -> None:
    class FailingHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if getattr(record, "event", "") == "step_failed":
                raise error

    logger = logging.Logger("rpacore.test.exception_classes.failing")
    logger.addHandler(FailingHandler())

    with pytest.raises(type(error)) as raised:
        Engine(logger=logger).run(
            ProcessContext(transaction=Transaction(reference="T1", steps=[step]))
        )

    assert raised.value is error


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-30"])
def test_EXC_30_raising_qualname_records_unknown(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_raising(BadQualname("boom")), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.<unknown>"
    assert recorded.cause_exception_classes == ()
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).original_exception_class == (
        "tests.test_exception_classes.<unknown>"
    )


def test_EXC_30_non_string_qualname_records_unknown(tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_raising(NonStringQualname("boom")), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.<unknown>"
    assert str(recorded) == "tests.test_exception_classes.<unknown>: boom"

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).original_exception_class == (
        "tests.test_exception_classes.<unknown>"
    )


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-30"])
def test_EXC_30_raising_module_read_records_unknown(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_step(lambda: _raise_from(BadModuleBusiness("module broke"), OSError("disk"))), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "<unknown>.BadModuleBusiness"
    assert recorded.cause_exception_classes == ("builtins.OSError",)
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).original_exception_class == "<unknown>.BadModuleBusiness"
    assert _recorded(loaded).cause_exception_classes == ("builtins.OSError",)


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-30"])
def test_EXC_30_raising_cause_read_on_original_records_no_causes(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_raising(BadCauseBusiness("rule broke")), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.BadCauseBusiness"
    assert recorded.cause_exception_classes == ()
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).cause_exception_classes == ()


def test_EXC_10_dual_category_records_own_class_and_chain() -> None:
    tx = _run(
        _step(
            lambda: _raise_from(
                DualFailure("dual category", code="test.dual"),
                ConnectionResetError("reset"),
                OSError("disk"),
            )
        )
    )
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.DualFailure"
    assert recorded.cause_exception_classes == (
        "builtins.ConnectionResetError",
        "builtins.OSError",
    )
    assert str(recorded) == "dual category"
    assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED


@pytest.mark.parametrize(
    "kind",
    [
        pytest.param("business", id="EXC-12-business"),
        pytest.param("system", id="EXC-12-system"),
        pytest.param("unexpected", id="EXC-12-unexpected"),
    ],
)
def test_EXC_12_failure_fields_unchanged_by_class_recording(kind) -> None:
    if kind == "business":
        step = _raising(BusinessException("rule broke", code="acme.rule"))
        expected = (
            "business",
            "acme.rule",
            OutcomeCategory.BUSINESS_FAILED,
            RetryDisposition.NOT_REQUESTED,
            "acme.rule",
            "",
        )
    elif kind == "system":
        step = _raising(SystemException("io broke", code="acme.io"))
        expected = (
            "system",
            "acme.io",
            OutcomeCategory.SYSTEM_FAILED,
            RetryDisposition.RETRY_EXHAUSTED,
            "acme.io",
            "",
        )
    else:
        step = _raising(KeyError("missing_key"), name="lookup")
        expected = (
            "system",
            "rpacore.system.unexpected",
            OutcomeCategory.SYSTEM_FAILED,
            RetryDisposition.RETRY_EXHAUSTED,
            "rpacore.system.unexpected",
            "lookup",
        )
    category, code, outcome, disposition, failure_code, action = expected
    tx = Transaction(reference="T1", steps=[step])
    Engine(max_retries=0).run(ProcessContext(transaction=tx))
    recorded = _recorded(tx)
    record = serialize_transaction(tx)["steps"][0]["exceptions"][0]

    assert record["type"] == category
    assert recorded.code == code
    assert tx.outcome_category is outcome
    assert tx.retry_disposition is disposition
    assert tx.failure_code == failure_code
    assert recorded.action == action
    assert record["action"] == action
    assert recorded.retry_number == 0
    assert record["retry_number"] == 0


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-18"])
def test_EXC_18_resaving_legacy_exception_keeps_empty_classes(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    step = Step("lookup", 1)
    step.status = Status.FAILED
    step.exceptions.append(
        SystemException("legacy failure", code="acme.old", screenshot_path="shot.png")
    )
    tx = Transaction(id="exc18-tx", reference="T1", status=Status.FAILED, steps=[step])
    save_transaction(tx, db_path)
    _downgrade_current_db_to_v10(db_path)

    loaded = load_transaction(tx.id, db_path, readonly=False)
    legacy = loaded.steps[0].exceptions[0]
    assert legacy.original_exception_class == ""
    assert legacy.cause_exception_classes == ()

    new = SystemException("KeyError: 'missing_key'", code="rpacore.system.unexpected")
    new.original_exception_class = "builtins.KeyError"
    new.cause_exception_classes = ("builtins.OSError",)
    loaded.steps[0].exceptions.append(new)
    save_transaction(loaded, db_path)

    assert _raw_exception_columns(db_path) == [
        ("", "[]"),
        ("builtins.KeyError", '["builtins.OSError"]'),
    ]
    reloaded = load_transaction(tx.id, db_path, readonly=True)
    assert [
        (exc.original_exception_class, exc.cause_exception_classes)
        for exc in reloaded.steps[0].exceptions
    ] == [("", ()), ("builtins.KeyError", ("builtins.OSError",))]


_EXC_19_FAILURES = {
    "EXC-19-fails-once": [
        (ApiError("first"), OSError("disk")),
    ],
    "EXC-19-fails-twice": [
        (ApiError("first"), OSError("disk")),
        (ApiError("second"), ConnectionResetError("reset")),
    ],
}
_EXC_19_CASES = pytest.mark.parametrize(
    "failures", list(_EXC_19_FAILURES.values()), ids=list(_EXC_19_FAILURES)
)


def _assert_every_attempt_preserved(transaction_id, db_path, failures) -> None:
    loaded = load_transaction(transaction_id, db_path, readonly=True)
    assert [
        (exc.original_exception_class, exc.cause_exception_classes, str(exc))
        for exc in loaded.steps[0].exceptions
    ] == [
        (
            "tests.test_exception_classes.ApiError",
            (f"builtins.{type(cause).__name__}",),
            f"tests.test_exception_classes.ApiError: {failure}",
        )
        for failure, cause in failures
    ]
    assert _raw_exception_columns(db_path) == [
        ("tests.test_exception_classes.ApiError", f'["builtins.{type(cause).__name__}"]')
        for _, cause in failures
    ]


@_EXC_19_CASES
def test_EXC_19_resume_transaction_preserves_attempt_classes(tmp_path, failures) -> None:
    db_path = str(tmp_path / "tx.db")
    attempts = _Attempts(*failures)

    def run(transaction: Transaction) -> None:
        Engine(max_retries=0).run(
            ProcessContext(transaction=transaction),
            checkpoint=lambda current: save_transaction(current, db_path),
        )

    tx = Transaction(
        reference="T1",
        steps=[_step(attempts)],
        definition_identity="tests.exception_classes/v1",
    )
    run(tx)
    _assert_every_attempt_preserved(tx.id, db_path, failures[:1])

    run(
        resume_transaction(
            tx.id,
            [_step(attempts)],
            db_path=db_path,
            definition_identity="tests.exception_classes/v1",
        )
    )

    assert attempts.count == 2
    _assert_every_attempt_preserved(tx.id, db_path, failures)


@_EXC_19_CASES
def test_EXC_19_queue_bound_resume_preserves_attempt_classes(tmp_path, failures) -> None:
    transaction_db = str(tmp_path / "transactions.db")
    queue = SqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "max_retries": 1, "retry_delay": 0}
    )
    item = QueueItem(reference="exc19-queue", payload={})
    queue.add(item)
    attempts = _Attempts(*failures)

    def build(queue_item: QueueItem) -> Transaction:
        return Transaction(
            reference=queue_item.reference,
            steps=[_step(attempts)],
            definition_identity="tests.exception_classes/v1",
        )

    summary = run_queue_loop(
        queue=queue,
        engine=Engine(max_retries=0),
        build_transaction=build,
        config={},
        credentials=EnvCredentialProvider(),
        worker_id="test-worker",
        transaction_db_path=transaction_db,
    )

    assert attempts.count == 2
    assert (summary.processed, summary.failed, summary.completed) == (
        2,
        len(failures),
        2 - len(failures),
    )
    stored = queue.get_item(item.id)
    assert stored is not None and stored.transaction_id
    _assert_every_attempt_preserved(stored.transaction_id, transaction_db, failures)


def _save_failed_transaction(db_path: str, *step_names: str) -> Transaction:
    steps = []
    for order, name in enumerate(step_names, start=1):
        recorded = SystemException("KeyError: 'missing_key'", code="rpacore.system.unexpected")
        recorded.original_exception_class = "builtins.KeyError"
        recorded.cause_exception_classes = ("builtins.OSError",)
        step = Step(name, order)
        step.status = Status.FAILED
        step.exceptions.append(recorded)
        steps.append(step)
    tx = Transaction(id="exc26-tx", reference="T1", status=Status.FAILED, steps=steps)
    save_transaction(tx, db_path)
    return tx


def _overwrite_stored_class(db_path: str, step_name: str, column: str, stored: object) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            f"UPDATE exceptions SET {column} = ? "
            "WHERE step_id IN (SELECT id FROM steps WHERE name = ?)",
            (stored, step_name),
        )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("column", "stored", "wording"),
    [
        pytest.param(
            "cause_exception_classes",
            "{}",
            "cause_exception_classes must be a JSON array of strings",
            id="EXC-26-causes-object",
        ),
        pytest.param(
            "cause_exception_classes",
            "[1]",
            "cause_exception_classes must be a JSON array of strings",
            id="EXC-26-causes-non-string",
        ),
        pytest.param(
            "cause_exception_classes",
            '["builtins.OSError", 1]',
            "cause_exception_classes must be a JSON array of strings",
            id="EXC-26-causes-mixed-list",
        ),
        pytest.param(
            "cause_exception_classes",
            '"builtins.OSError"',
            "cause_exception_classes must be a JSON array of strings",
            id="EXC-26-causes-bare-string",
        ),
        pytest.param(
            "cause_exception_classes",
            "null",
            "cause_exception_classes must be a JSON array of strings",
            id="EXC-26-causes-null",
        ),
        pytest.param(
            "cause_exception_classes",
            "not json",
            "Expecting value",
            id="EXC-26-causes-not-json",
        ),
        pytest.param(
            "cause_exception_classes",
            b'["\xff"]',
            "codec can't decode",
            id="EXC-26-causes-invalid-utf8-blob",
        ),
        pytest.param(
            "cause_exception_classes",
            '[["builtins.OSError"]]',
            "cause_exception_classes must be a JSON array of strings",
            id="EXC-26-causes-nested-list",
        ),
        pytest.param(
            "cause_exception_classes",
            "9" * 5000,
            "Exceeds the limit",
            id="EXC-26-causes-oversized-int",
        ),
        pytest.param(
            "original_exception_class",
            b"builtins.KeyError",
            "original_exception_class must be str",
            id="EXC-26-original-blob",
        ),
    ],
)
def test_EXC_26_corrupt_exception_classes_raise_repair_error(
    tmp_path, column, stored, wording
) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _save_failed_transaction(db_path, "lookup")
    _overwrite_stored_class(db_path, "lookup", column, stored)

    with pytest.raises(SystemException) as exc_info:
        load_transaction(tx.id, db_path, readonly=True)

    assert exc_info.value.action == "repair transaction exceptions in the persistence database"
    message = str(exc_info.value)
    assert "exc26-tx" in message
    assert "lookup" in message
    assert wording in message


@pytest.mark.parametrize(
    "decoder_raises",
    [
        pytest.param(False, id="EXC-26-causes-deep-nesting"),
        pytest.param(True, id="EXC-26-causes-recursion-error"),
    ],
)
def test_EXC_26_deeply_nested_causes_raise_repair_error(
    decoder_raises, tmp_path, monkeypatch
) -> None:
    # Whether the JSON decoder raises RecursionError or returns the nested list depends on
    # the interpreter version and platform, so the second case injects the error at the
    # decoder boundary and the first accepts either real outcome.
    nested = "[" * 5000 + "]" * 5000
    db_path = str(tmp_path / "tx.db")
    tx = _save_failed_transaction(db_path, "lookup")
    _overwrite_stored_class(db_path, "lookup", "cause_exception_classes", nested)
    if decoder_raises:
        real_loads = json.loads

        def loads_with_recursion_limit(text, *args, **kwargs):
            if text == nested:
                raise RecursionError("synthetic recursion limit")
            return real_loads(text, *args, **kwargs)

        monkeypatch.setattr("rpacore._transaction_read.json.loads", loads_with_recursion_limit)

    with pytest.raises(SystemException) as exc_info:
        load_transaction(tx.id, db_path, readonly=True)

    assert exc_info.value.action == "repair transaction exceptions in the persistence database"
    message = str(exc_info.value)
    assert message.startswith(
        "Persisted transaction exceptions are invalid for transaction 'exc26-tx' step 'lookup': "
    )
    if decoder_raises:
        assert message.endswith(": synthetic recursion limit")
        assert isinstance(exc_info.value.__cause__, RecursionError)


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-26-causes-decoded-deep-list"])
def test_EXC_26_decoder_returning_deep_list_raises_repair_error(
    _exc_id, tmp_path, monkeypatch
) -> None:
    # The decoder answers with the nested list instead of raising, whatever the interpreter's
    # nesting limit is; the loader must refuse it as not an array of strings.
    deep: list[object] = []
    for _ in range(5000):
        deep = [deep]
    db_path = str(tmp_path / "tx.db")
    tx = _save_failed_transaction(db_path, "lookup")
    _overwrite_stored_class(db_path, "lookup", "cause_exception_classes", "[[]]")
    real_loads = json.loads

    def loads_returning_deep_list(text, *args, **kwargs):
        if text == "[[]]":
            return deep
        return real_loads(text, *args, **kwargs)

    monkeypatch.setattr("rpacore._transaction_read.json.loads", loads_returning_deep_list)

    with pytest.raises(SystemException) as exc_info:
        load_transaction(tx.id, db_path, readonly=True)

    assert exc_info.value.action == "repair transaction exceptions in the persistence database"
    assert str(exc_info.value) == (
        "Persisted transaction exceptions are invalid for transaction 'exc26-tx' step 'lookup': "
        "cause_exception_classes must be a JSON array of strings"
    )
    assert isinstance(exc_info.value.__cause__, TypeError)


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-26-later-step"])
def test_EXC_26_corrupt_later_step_names_that_step(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _save_failed_transaction(db_path, "first", "second")
    _overwrite_stored_class(db_path, "second", "cause_exception_classes", "{}")

    with pytest.raises(SystemException) as exc_info:
        load_transaction(tx.id, db_path, readonly=True)

    assert exc_info.value.action == "repair transaction exceptions in the persistence database"
    assert "step 'second'" in str(exc_info.value)


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-26-valid-json-blob"])
def test_EXC_26_blob_causes_with_valid_json_loads(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _save_failed_transaction(db_path, "lookup")
    _overwrite_stored_class(
        db_path, "lookup", "cause_exception_classes", b'["builtins.OSError"]'
    )

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).cause_exception_classes == ("builtins.OSError",)
