"""Durable exception class capture tests (EXC-01 to EXC-12, EXC-30)."""

from __future__ import annotations

import io
import json
import logging
import sqlite3
import threading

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


class _RaisingStep(Step):
    def __init__(self, name: str, execution_order: int, exc: BaseException) -> None:
        super().__init__(name, execution_order)
        self._exc = exc

    def execute(self, ctx: ProcessContext) -> None:
        raise self._exc


class _ChainedStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        try:
            try:
                raise OSError("disk")
            except OSError as exc:
                raise ConnectionResetError("reset") from exc
        except ConnectionResetError as exc:
            raise ApiError("boom") from exc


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


class _ImplicitStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        try:
            raise OSError("disk")
        except OSError:
            raise ApiError("boom")


class _MixedStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        try:
            raise OSError("disk")
        except OSError:
            try:
                raise RuntimeError("mid")
            except RuntimeError as exc:
                raise ApiError("top") from exc


class _FromNoneStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        try:
            raise OSError("disk")
        except OSError:
            raise ApiError("boom") from None


class _BusinessChainedStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        try:
            raise OSError("disk")
        except OSError as exc:
            try:
                raise ConnectionResetError("reset") from exc
            except ConnectionResetError as caught:
                raise BusinessException("rule broke", code="acme.rule") from caught


class _FrameworkStep(Step):
    def __init__(self, name: str, execution_order: int, kind: str) -> None:
        super().__init__(name, execution_order)
        self._kind = kind

    def execute(self, ctx: ProcessContext) -> None:
        try:
            raise OSError("disk")
        except OSError as exc:
            if self._kind == "business":
                raise BusinessException("rule broke") from exc
            if self._kind == "system":
                raise SystemException("rule broke") from exc
            if self._kind == "business-subclass":
                raise VendorBusiness("rule broke") from exc
            if self._kind == "system-subclass":
                raise VendorSystem("rule broke") from exc
            raise ValueError(f"unknown framework step kind: {self._kind!r}")


class _BadCauseChainStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        try:
            raise BadCause("mid")
        except BadCause as mid:
            raise ApiError("top") from mid


class _BadModuleStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        try:
            raise OSError("disk")
        except OSError as exc:
            raise BadModuleBusiness("module broke") from exc


class _DualStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        try:
            try:
                raise OSError("disk")
            except OSError as exc:
                raise ConnectionResetError("reset") from exc
        except ConnectionResetError as exc:
            raise DualFailure("dual category", code="test.dual") from exc


class _FailOnceChainedStep(Step):
    def __init__(self, name: str, execution_order: int, counter: list[int]) -> None:
        super().__init__(name, execution_order)
        self._counter = counter

    def execute(self, ctx: ProcessContext) -> None:
        self._counter[0] += 1
        if self._counter[0] == 1:
            try:
                raise OSError("disk")
            except OSError as exc:
                raise ApiError("boom") from exc


class _FailTwiceChainedStep(Step):
    def __init__(self, name: str, execution_order: int, counter: list[int]) -> None:
        super().__init__(name, execution_order)
        self._counter = counter

    def execute(self, ctx: ProcessContext) -> None:
        self._counter[0] += 1
        if self._counter[0] == 1:
            try:
                raise OSError("disk")
            except OSError as exc:
                raise ApiError("first") from exc
        try:
            raise ConnectionResetError("reset")
        except ConnectionResetError as exc:
            raise ApiError("second") from exc


_DEEP_CYCLE = (RuntimeError, ValueError, TypeError, OSError)


class _DeepStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        classes = [_DEEP_CYCLE[i % len(_DEEP_CYCLE)] for i in range(20)]
        exc: BaseException = classes[19]("c20")
        for index in range(18, -1, -1):
            try:
                try:
                    raise exc
                except Exception as caught:
                    raise classes[index](f"c{index + 1}") from caught
            except Exception as wrapped:
                exc = wrapped
        try:
            try:
                raise exc
            except Exception as caught:
                raise ApiError("top") from caught
        except ApiError as top:
            exc = top
        raise exc


def _run_threaded(step: Step, db_path: str) -> Transaction:
    tx = Transaction(reference="T1", steps=[step])
    errors: list[BaseException] = []
    # Disabled logger: pytest's capture handler re-raises traceback-format
    # errors for hostile exceptions, outside the capture proven here.
    logger = logging.getLogger("rpacore.test.exception_classes.threaded")

    def target() -> None:
        try:
            Engine(logger=logger).run(
                ProcessContext(transaction=tx),
                checkpoint=lambda transaction: save_transaction(transaction, db_path),
            )
        except BaseException as exc:
            errors.append(exc)

    previous_disabled = logger.disabled
    logger.disabled = True
    try:
        worker = threading.Thread(target=target, daemon=True)
        worker.start()
        worker.join(timeout=10)
        assert not worker.is_alive()
        assert not errors, f"Engine.run raised {errors!r}"
    finally:
        logger.disabled = previous_disabled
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
    recorded = _recorded(_run(_RaisingStep("a", 1, exc)))

    assert recorded.original_exception_class == expected
    assert recorded.cause_exception_classes == ()


def test_EXC_01_original_exception_class_from_local_class() -> None:
    class InnerBoom(Exception):
        pass

    recorded = _recorded(_run(_RaisingStep("a", 1, InnerBoom("boom"))))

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
    recorded = _recorded(_run(_RaisingStep("a", 1, exc)))

    assert str(recorded) == expected


def test_EXC_02_step_failed_log_message() -> None:
    stream = io.StringIO()
    logger = configure_logger(
        name="rpacore.test.exception_classes.log", fmt="json", stream=stream
    )
    tx = Transaction(
        reference="T1", steps=[_RaisingStep("a", 1, KeyError("missing_key"))]
    )
    Engine(logger=logger).run(ProcessContext(transaction=tx))

    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    (failed,) = [record for record in records if record["event"] == "rpacore.step.failed"]
    assert failed["message"] == "Step failed: KeyError: 'missing_key'"


@pytest.mark.parametrize(
    ("step", "expected_original", "expected_message"),
    [
        pytest.param(
            _ChainedStep("a", 1),
            "tests.test_exception_classes.ApiError",
            "tests.test_exception_classes.ApiError: boom",
            id="EXC-03-unexpected",
        ),
        pytest.param(
            _BusinessChainedStep("a", 1),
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
        step = _RaisingStep("a", 1, RuntimeError("unused"))
        step.status = Status.FAILED
        step.exceptions.append(SystemException("legacy failure"))
        tx = Transaction(reference="T1", steps=[step])
    elif kind == "with-causes":
        tx = _run(_ChainedStep("a", 1))
    else:
        tx = _run(_RaisingStep("a", 1, KeyError("missing_key")))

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
            _ChainedStep("a", 1),
            ("builtins.ConnectionResetError", "builtins.OSError"),
            id="EXC-06-explicit-from-chain-of-two",
        ),
        pytest.param(
            _ImplicitStep("a", 1),
            ("builtins.OSError",),
            id="EXC-06-implicit-context",
        ),
        pytest.param(
            _MixedStep("a", 1),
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
    recorded = _recorded(_run(_FromNoneStep("a", 1)))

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
    tx = _run_threaded(_RaisingStep("a", 1, original), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == expected
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert loaded.steps[0].status is Status.FAILED
    assert _recorded(loaded).cause_exception_classes == expected


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-09"])
def test_EXC_09_deep_chain_capped_at_first_16(_exc_id, tmp_path) -> None:
    classes = [_DEEP_CYCLE[i % len(_DEEP_CYCLE)] for i in range(20)]
    expected = tuple(f"builtins.{cls.__name__}" for cls in classes[:16])

    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_DeepStep("a", 1), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == expected
    assert len(recorded.cause_exception_classes) == 16
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).cause_exception_classes == expected


@pytest.mark.parametrize(
    ("kind", "expected_original"),
    [
        pytest.param("business", "rpacore.exceptions.BusinessException", id="EXC-10-business"),
        pytest.param("system", "rpacore.exceptions.SystemException", id="EXC-10-system"),
        pytest.param(
            "business-subclass",
            "tests.test_exception_classes.VendorBusiness",
            id="EXC-10-business-subclass",
        ),
        pytest.param(
            "system-subclass",
            "tests.test_exception_classes.VendorSystem",
            id="EXC-10-system-subclass",
        ),
    ],
)
def test_EXC_10_framework_exceptions_record_own_class_and_message(kind, expected_original) -> None:
    recorded = _recorded(_run(_FrameworkStep("a", 1, kind)))

    assert recorded.original_exception_class == expected_original
    assert recorded.cause_exception_classes == ("builtins.OSError",)
    assert str(recorded) == "rule broke"


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-11"])
def test_EXC_11_bad_str_records_placeholder_and_checkpoints(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_RaisingStep("a", 1, Bad("x")), db_path)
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
        reference="T1", steps=[_RaisingStep("a", 1, KeyboardInterrupt("stop"))]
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
    tx = _run_threaded(_BadCauseChainStep("a", 1), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == ("tests.test_exception_classes.BadCause",)
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).cause_exception_classes == (
        "tests.test_exception_classes.BadCause",
    )


@pytest.mark.parametrize(
    "fmt",
    [
        pytest.param("json", id="EXC-30-hostile-cause-json-logger"),
        pytest.param("text", id="EXC-30-hostile-cause-text-logger"),
    ],
)
def test_EXC_30_hostile_cause_checkpoints_despite_real_logger(tmp_path, fmt) -> None:
    db_path = str(tmp_path / "tx.db")
    stream = io.StringIO()
    logger = configure_logger(
        name=f"rpacore.test.exception_classes.hostile.{fmt}", fmt=fmt, stream=stream
    )
    tx = Transaction(reference="T1", steps=[_BadCauseChainStep("a", 1)])
    Engine(logger=logger).run(
        ProcessContext(transaction=tx),
        checkpoint=lambda current: save_transaction(current, db_path),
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


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-30"])
def test_EXC_30_raising_qualname_records_unknown(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_RaisingStep("a", 1, BadQualname("boom")), db_path)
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
    tx = _run_threaded(_RaisingStep("a", 1, NonStringQualname("boom")), db_path)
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
    tx = _run_threaded(_BadModuleStep("a", 1), db_path)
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
    tx = _run_threaded(_RaisingStep("a", 1, BadCauseBusiness("rule broke")), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "tests.test_exception_classes.BadCauseBusiness"
    assert recorded.cause_exception_classes == ()
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).cause_exception_classes == ()


def test_EXC_10_dual_category_records_own_class_and_chain() -> None:
    tx = Transaction(reference="T1", steps=[_DualStep("a", 1)])
    Engine().run(ProcessContext(transaction=tx))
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
        step = _RaisingStep("a", 1, BusinessException("rule broke", code="acme.rule"))
        expected = (
            "business",
            "acme.rule",
            OutcomeCategory.BUSINESS_FAILED,
            RetryDisposition.NOT_REQUESTED,
            "acme.rule",
            "",
        )
    elif kind == "system":
        step = _RaisingStep("a", 1, SystemException("io broke", code="acme.io"))
        expected = (
            "system",
            "acme.io",
            OutcomeCategory.SYSTEM_FAILED,
            RetryDisposition.RETRY_EXHAUSTED,
            "acme.io",
            "",
        )
    else:
        step = _RaisingStep("lookup", 1, KeyError("missing_key"))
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


def _assert_first_attempt_preserved(loaded: Transaction, db_path: str) -> None:
    assert len(loaded.steps[0].exceptions) == 1
    assert loaded.steps[0].exceptions[0].original_exception_class == (
        "tests.test_exception_classes.ApiError"
    )
    assert loaded.steps[0].exceptions[0].cause_exception_classes == ("builtins.OSError",)
    assert _raw_exception_columns(db_path) == [
        ("tests.test_exception_classes.ApiError", '["builtins.OSError"]')
    ]


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-19"])
def test_EXC_19_resume_transaction_preserves_first_attempt_classes(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    counter = [0]
    tx = Transaction(
        reference="T1",
        steps=[_FailOnceChainedStep("a", 1, counter)],
        definition_identity="tests.exception_classes/v1",
    )
    Engine(max_retries=0).run(
        ProcessContext(transaction=tx),
        checkpoint=lambda current: save_transaction(current, db_path),
    )
    first = tx.steps[0].exceptions[-1]
    assert first.original_exception_class == "tests.test_exception_classes.ApiError"
    assert first.cause_exception_classes == ("builtins.OSError",)

    resumed = resume_transaction(
        tx.id,
        [_FailOnceChainedStep("a", 1, counter)],
        db_path=db_path,
        definition_identity="tests.exception_classes/v1",
    )
    copied = resumed.steps[0].exceptions[0]
    assert copied.original_exception_class == "tests.test_exception_classes.ApiError"
    assert copied.cause_exception_classes == ("builtins.OSError",)

    Engine(max_retries=0).run(
        ProcessContext(transaction=resumed),
        checkpoint=lambda current: save_transaction(current, db_path),
    )

    loaded = load_transaction(tx.id, db_path, readonly=True)
    _assert_first_attempt_preserved(loaded, db_path)


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-19"])
def test_EXC_19_queue_bound_resume_preserves_first_attempt_classes(_exc_id, tmp_path) -> None:
    transaction_db = str(tmp_path / "transactions.db")
    queue = SqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "max_retries": 1, "retry_delay": 0}
    )
    item = QueueItem(reference="exc19-queue", payload={})
    queue.add(item)
    counter = [0]

    def build(queue_item: QueueItem) -> Transaction:
        return Transaction(
            reference=queue_item.reference,
            steps=[_FailOnceChainedStep("a", 1, counter)],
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

    assert summary.processed == 2
    assert summary.failed == 1
    assert summary.completed == 1
    assert counter == [2]
    stored = queue.get_item(item.id)
    assert stored is not None and stored.transaction_id
    loaded = load_transaction(stored.transaction_id, transaction_db, readonly=True)
    _assert_first_attempt_preserved(loaded, transaction_db)


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-19"])
def test_EXC_19_resume_second_failure_preserves_both_attempts(_exc_id, tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    counter = [0]
    tx = Transaction(
        reference="T1",
        steps=[_FailTwiceChainedStep("a", 1, counter)],
        definition_identity="tests.exception_classes/v1",
    )
    Engine(max_retries=0).run(
        ProcessContext(transaction=tx),
        checkpoint=lambda current: save_transaction(current, db_path),
    )

    resumed = resume_transaction(
        tx.id,
        [_FailTwiceChainedStep("a", 1, counter)],
        db_path=db_path,
        definition_identity="tests.exception_classes/v1",
    )
    Engine(max_retries=0).run(
        ProcessContext(transaction=resumed),
        checkpoint=lambda current: save_transaction(current, db_path),
    )

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert [
        (exc.original_exception_class, exc.cause_exception_classes, str(exc))
        for exc in loaded.steps[0].exceptions
    ] == [
        (
            "tests.test_exception_classes.ApiError",
            ("builtins.OSError",),
            "tests.test_exception_classes.ApiError: first",
        ),
        (
            "tests.test_exception_classes.ApiError",
            ("builtins.ConnectionResetError",),
            "tests.test_exception_classes.ApiError: second",
        ),
    ]
    assert _raw_exception_columns(db_path) == [
        ("tests.test_exception_classes.ApiError", '["builtins.OSError"]'),
        ("tests.test_exception_classes.ApiError", '["builtins.ConnectionResetError"]'),
    ]


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-19"])
def test_EXC_19_queue_second_failure_preserves_both_attempts(_exc_id, tmp_path) -> None:
    transaction_db = str(tmp_path / "transactions.db")
    queue = SqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "max_retries": 1, "retry_delay": 0}
    )
    item = QueueItem(reference="exc19-queue-twice", payload={})
    queue.add(item)
    counter = [0]

    def build(queue_item: QueueItem) -> Transaction:
        return Transaction(
            reference=queue_item.reference,
            steps=[_FailTwiceChainedStep("a", 1, counter)],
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

    assert summary.processed == 2
    assert summary.failed == 2
    assert counter == [2]
    stored = queue.get_item(item.id)
    assert stored is not None and stored.transaction_id
    loaded = load_transaction(stored.transaction_id, transaction_db, readonly=True)
    assert [
        (exc.original_exception_class, exc.cause_exception_classes, str(exc))
        for exc in loaded.steps[0].exceptions
    ] == [
        (
            "tests.test_exception_classes.ApiError",
            ("builtins.OSError",),
            "tests.test_exception_classes.ApiError: first",
        ),
        (
            "tests.test_exception_classes.ApiError",
            ("builtins.ConnectionResetError",),
            "tests.test_exception_classes.ApiError: second",
        ),
    ]
    assert _raw_exception_columns(transaction_db) == [
        ("tests.test_exception_classes.ApiError", '["builtins.OSError"]'),
        ("tests.test_exception_classes.ApiError", '["builtins.ConnectionResetError"]'),
    ]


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
            "[" * 5000 + "]" * 5000,
            "maximum recursion depth exceeded",
            id="EXC-26-causes-deep-nesting",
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
    step = Step("lookup", 1)
    step.status = Status.FAILED
    recorded = SystemException("KeyError: 'missing_key'", code="rpacore.system.unexpected")
    recorded.original_exception_class = "builtins.KeyError"
    recorded.cause_exception_classes = ("builtins.OSError",)
    step.exceptions.append(recorded)
    tx = Transaction(id="exc26-tx", reference="T1", status=Status.FAILED, steps=[step])
    save_transaction(tx, db_path)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(f"UPDATE exceptions SET {column} = ?", (stored,))
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(SystemException) as exc_info:
        load_transaction(tx.id, db_path, readonly=True)

    assert exc_info.value.action == "repair transaction exceptions in the persistence database"
    message = str(exc_info.value)
    assert "exc26-tx" in message
    assert "lookup" in message
    assert wording in message


def test_EXC_26_corrupt_later_step_names_that_step(tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    steps = []
    for name, order in (("first", 1), ("second", 2)):
        step = Step(name, order)
        step.status = Status.FAILED
        recorded = SystemException("boom", code="rpacore.system.unexpected")
        recorded.original_exception_class = "builtins.KeyError"
        recorded.cause_exception_classes = ()
        step.exceptions.append(recorded)
        steps.append(step)
    tx = Transaction(id="exc26-later", reference="T1", status=Status.FAILED, steps=steps)
    save_transaction(tx, db_path)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "UPDATE exceptions SET cause_exception_classes = '{}' "
            "WHERE step_id IN (SELECT id FROM steps WHERE name = 'second')"
        )
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(SystemException) as exc_info:
        load_transaction(tx.id, db_path, readonly=True)

    assert exc_info.value.action == "repair transaction exceptions in the persistence database"
    assert "step 'second'" in str(exc_info.value)


def test_EXC_26_blob_causes_with_valid_json_loads(tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    step = Step("lookup", 1)
    step.status = Status.FAILED
    recorded = SystemException("KeyError: 'missing_key'", code="rpacore.system.unexpected")
    recorded.original_exception_class = "builtins.KeyError"
    recorded.cause_exception_classes = ("builtins.OSError",)
    step.exceptions.append(recorded)
    tx = Transaction(id="exc26-blob-ok", reference="T1", status=Status.FAILED, steps=[step])
    save_transaction(tx, db_path)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "UPDATE exceptions SET cause_exception_classes = ?",
            (b'["builtins.OSError"]',),
        )
        conn.commit()
    finally:
        conn.close()

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).cause_exception_classes == ("builtins.OSError",)
