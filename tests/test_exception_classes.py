"""Durable exception class capture tests (EXC-01 to EXC-12, EXC-30)."""

from __future__ import annotations

import io
import json
import logging
import threading

import pytest

from rpacore.cli import main
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.exceptions import BusinessException, SystemException
from rpacore.logger import configure_logger
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.persistence import load_transaction, save_transaction
from rpacore.serialization import serialize_transaction
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import Transaction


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


def test_EXC_07_raise_from_none_has_no_causes() -> None:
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


def test_EXC_09_deep_chain_capped_at_first_16(tmp_path) -> None:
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


def test_EXC_11_bad_str_records_placeholder_and_checkpoints(tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_RaisingStep("a", 1, Bad("x")), db_path)
    recorded = _recorded(tx)

    assert str(recorded) == "tests.test_exception_classes.Bad: <exception str() failed>"
    assert recorded.original_exception_class == "tests.test_exception_classes.Bad"
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert loaded.steps[0].status is Status.FAILED
    assert str(_recorded(loaded)) == "tests.test_exception_classes.Bad: <exception str() failed>"


def test_EXC_11_keyboard_interrupt_propagates() -> None:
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


def test_EXC_30_raising_cause_property_ends_walk(tmp_path) -> None:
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


def test_EXC_30_raising_qualname_records_unknown(tmp_path) -> None:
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


def test_EXC_30_raising_module_read_records_unknown(tmp_path) -> None:
    db_path = str(tmp_path / "tx.db")
    tx = _run_threaded(_BadModuleStep("a", 1), db_path)
    recorded = _recorded(tx)

    assert recorded.original_exception_class == "<unknown>.BadModuleBusiness"
    assert recorded.cause_exception_classes == ("builtins.OSError",)
    assert tx.steps[0].status is Status.FAILED

    loaded = load_transaction(tx.id, db_path, readonly=True)
    assert _recorded(loaded).original_exception_class == "<unknown>.BadModuleBusiness"
    assert _recorded(loaded).cause_exception_classes == ("builtins.OSError",)


def test_EXC_30_raising_cause_read_on_original_records_no_causes(tmp_path) -> None:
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
