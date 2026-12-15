"""Durable exception class capture tests (EXC-01 to EXC-04)."""

from __future__ import annotations

import io
import json

import pytest

from rpacore.cli import main
from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.exceptions import SystemException
from rpacore.logger import configure_logger
from rpacore.persistence import load_transaction, save_transaction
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


def test_EXC_03_exception_classes_survive_save_and_load(tmp_path) -> None:
    tx = _run(_ChainedStep("a", 1))
    recorded = _recorded(tx)
    assert recorded.original_exception_class == "tests.test_exception_classes.ApiError"
    assert recorded.cause_exception_classes == (
        "builtins.ConnectionResetError",
        "builtins.OSError",
    )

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
