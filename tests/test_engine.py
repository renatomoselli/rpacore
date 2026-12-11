"""Tests for rpacore.engine."""

import io
import json
import logging
import sqlite3
import subprocess
import sys
import textwrap
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from rpacore.context import ProcessContext
from rpacore.engine import Engine
from rpacore.exceptions import BusinessException, ExecutionValidationError, SystemException
from rpacore.execution import execute_transaction
from rpacore.logger import configure_logger
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.persistence import load_transaction
from rpacore.step import Step
from rpacore.status import Status
from rpacore.transaction import HistoryEvent, Transaction


def _ctx(tx: Transaction) -> ProcessContext:
    return ProcessContext(transaction=tx)


class SuccessStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        ctx.state[self.name] = "done"


class BusinessFailStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise BusinessException("rule violated", action=self.name)


class StoppingBusinessFailStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise BusinessException(
            "rule violated", action=self.name, halts_remaining_steps=True
        )


class SystemFailStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        raise SystemException("crash", action=self.name)


class SkipStep(Step):
    def execute(self, ctx: ProcessContext) -> None:
        self.status = Status.SKIPPED


@pytest.mark.parametrize("system_first", [False, True])
@pytest.mark.parametrize("retries", [1, 3])
@pytest.mark.parametrize("recovered_status", [Status.SUCCESSFUL, Status.SKIPPED])
def test_terminal_outcome_excludes_recovered_system_failure(
    system_first, retries, recovered_status,
) -> None:
    class Reject(Step):
        def execute(self, ctx):
            raise BusinessException("rejected", code="test.business")

    class Recover(Step):
        def execute(self, ctx):
            if ctx.transaction.retry_count < retries:
                raise SystemException("transient", code="test.system")
            self.status = recovered_status

    business = Reject("business", 2 if system_first else 1)
    system = Recover("system", 1 if system_first else 2)
    tx = Transaction(reference="unresolved", steps=[business, system])
    transitions = []
    Engine(max_retries=retries).run(_ctx(tx), transition_sink=transitions.append)

    assert [business.status, system.status] == [Status.FAILED, recovered_status]
    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.BUSINESS_FAILED
    assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED
    assert tx.failure_code == "test.business"
    assert len(system.exceptions) == retries
    assert transitions[-1].event == "transaction_completed"
    assert transitions[-1].outcome_category == "business_failed"
    assert transitions[-1].failure_code == "test.business"
    assert transitions[-1].retry_recommended is False


def _failed_step(name, order, *exceptions):
    step = Step(name, order)
    step.status = Status.FAILED
    step.exceptions = list(exceptions)
    return step


@pytest.mark.parametrize("system_first", [False, True])
def test_terminal_cause_system_precedes_business_in_either_history_order(system_first):
    class SystemSubclass(SystemException):
        pass

    system = _failed_step("system", 1, SystemSubclass("system", code="test.system"))
    business = _failed_step("business", 2, BusinessException("business", code="test.business"))
    tx = Transaction(reference="mixed", steps=[system, business])
    for step in ([system, business] if system_first else [business, system]):
        tx.append_history(HistoryEvent.STEP_FAILED, step=step)

    assert Engine()._terminal_cause(tx) is system.exceptions[-1]


def test_terminal_outcome_prefers_system_for_dual_category_exception() -> None:
    class DualFailure(SystemException, BusinessException):
        # Resolve the bases' property/attribute collision so both initializers run.
        halts_remaining_steps = True

    class Fail(Step):
        def execute(self, ctx: ProcessContext) -> None:
            raise DualFailure("dual category", code="test.dual")

    tx = Transaction(reference="dual-category", steps=[Fail("fail", 1)])
    transitions = []
    Engine().run(_ctx(tx), transition_sink=transitions.append)

    assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED
    assert tx.retry_disposition is RetryDisposition.RETRY_EXHAUSTED
    assert tx.failure_code == "test.dual"
    assert transitions[-1].retry_recommended is True


@pytest.mark.parametrize("exception_type", [BusinessException, SystemException])
def test_terminal_cause_uses_history_sequence_not_time_or_step_order(exception_type):
    first = _failed_step("first", 3, exception_type("older", code="test.older"))
    latest = _failed_step(
        "latest", 1,
        exception_type("previous pass", code="test.previous"),
        exception_type("latest pass", code="test.latest"),
    )
    tx = Transaction(reference="sequence", steps=[latest, first])
    now = datetime.now(timezone.utc)
    tx.append_history(HistoryEvent.STEP_FAILED, step=latest, timestamp=now)
    tx.append_history(HistoryEvent.STEP_FAILED, step=first, timestamp=now)
    tx.append_history(HistoryEvent.TRANSACTION_RESUMED, timestamp=now)
    tx.append_history(HistoryEvent.STEP_FAILED, step=latest, timestamp=now - timedelta(days=1))
    # Retry zero repeats after resume; physical list order cannot decide the cause.
    tx.history[1], tx.history[-1] = tx.history[-1], tx.history[1]

    assert Engine()._terminal_cause(tx) is latest.exceptions[-1]


class _BusinessSubclass(BusinessException):
    pass


@pytest.mark.parametrize(
    ("old_type", "latest_type"),
    [(SystemException, _BusinessSubclass), (BusinessException, SystemException)],
)
def test_terminal_cause_uses_only_latest_exception_even_with_repeated_retry_number(
    old_type, latest_type,
):
    changed = _failed_step(
        "changed", 1,
        old_type("old", code="test.old", retry_number=0),
        latest_type("latest", retry_number=1),
    )
    other = _failed_step("other", 2, BusinessException("other", code="test.other"))
    tx = Transaction(reference="latest-only", steps=[changed, other])
    tx.append_history(HistoryEvent.STEP_FAILED, step=changed, retry_number=0)
    tx.append_history(HistoryEvent.STEP_FAILED, step=other, retry_number=0)
    tx.append_history(HistoryEvent.STEP_FAILED, step=changed, retry_number=1)
    tx.append_history(HistoryEvent.TRANSACTION_RESUMED)
    tx.append_history(HistoryEvent.STEP_FAILED, step=other, retry_number=0)
    tx.append_history(HistoryEvent.STEP_FAILED, step=changed, retry_number=1)

    assert Engine()._terminal_cause(tx) is changed.exceptions[-1]
    assert changed.exceptions[-1].code == ""


def test_terminal_cause_does_not_match_older_exception_retry_number():
    changed = _failed_step(
        "changed", 1, SystemException("old", retry_number=0),
        BusinessException("latest", code="test.latest", retry_number=1),
    )
    other = _failed_step("other", 2, BusinessException("other", code="test.other"))
    tx = Transaction(reference="latest-retry", steps=[changed, other])
    tx.append_history(HistoryEvent.STEP_FAILED, step=other)
    tx.append_history(HistoryEvent.STEP_FAILED, step=changed, retry_number=0)

    assert Engine()._terminal_cause(tx) is other.exceptions[-1]


@pytest.mark.parametrize("coded_type", [None, BusinessException, SystemException])
def test_terminal_outcome_missing_exception_keeps_empty_system_fallback(monkeypatch, coded_type):
    missing = _failed_step("missing", 1)
    resolved = Step("resolved", 3)
    resolved.status = Status.SUCCESSFUL
    resolved.exceptions = [SystemException("resolved", code="test.resolved")]
    steps = [missing, resolved]
    if coded_type:
        steps.append(_failed_step("coded", 2, coded_type("coded", code="test.coded")))
    tx = Transaction(reference="missing-exception", steps=steps)
    for step in reversed(steps):
        tx.append_history(HistoryEvent.STEP_FAILED, step=step)
    engine = Engine()
    monkeypatch.setattr(engine, "_execute_pass", lambda *args, **kwargs: None)
    engine.run(_ctx(tx))

    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED
    assert tx.retry_disposition is RetryDisposition.RETRY_EXHAUSTED
    assert tx.failure_code == ""


def test_terminal_outcome_unsuccessful_without_failed_steps(monkeypatch):
    tx = Transaction(reference="incomplete", steps=[Step("pending", 1)])
    engine = Engine()
    monkeypatch.setattr(engine, "_execute_pass", lambda *args, **kwargs: None)
    engine.run(_ctx(tx))

    assert tx.status is Status.FAILED
    assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED
    assert tx.retry_disposition is RetryDisposition.RETRY_EXHAUSTED
    assert tx.failure_code == ""


@pytest.mark.parametrize("exception_type", [BusinessException, SystemException])
def test_terminal_cause_missing_history_uses_highest_execution_order_in_winning_category(exception_type):
    first = _failed_step("first", 1, exception_type("first", code="test.first"))
    last = _failed_step("last", 3, exception_type("last"))
    resolved = Step("resolved", 4)
    resolved.status = Status.SKIPPED
    resolved.exceptions = [SystemException("resolved", code="test.resolved")]
    tx = Transaction(reference="no-history", steps=[last, first, resolved])
    tx.append_history(HistoryEvent.STEP_FAILED, step=resolved)
    tx.append_history(HistoryEvent.STEP_FAILED)  # Incomplete identity is not a candidate.

    assert Engine()._terminal_cause(tx) is last.exceptions[-1]


def test_all_recovered_failures_leave_successful_outcome():
    class Recover(Step):
        def execute(self, ctx):
            if ctx.transaction.retry_count == 0:
                raise SystemException("transient", code="test.recovered")

    tx = Transaction(reference="recovered", steps=[Recover("recover", 1)])
    Engine(max_retries=1).run(_ctx(tx))

    assert tx.status is Status.SUCCESSFUL
    assert tx.outcome_category is OutcomeCategory.SUCCESSFUL
    assert tx.retry_disposition is RetryDisposition.NOT_APPLICABLE
    assert tx.failure_code == ""
    assert len(tx.steps[0].exceptions) == 1


def test_terminal_cause_fallback_keeps_system_precedence_without_matching_history():
    system = _failed_step("system", 1, SystemException("system", code="test.system"))
    business = _failed_step("business", 3, BusinessException("business", code="test.business"))
    tx = Transaction(reference="fallback-category", steps=[business, system])
    tx.append_history(HistoryEvent.STEP_FAILED, step=business)

    assert Engine()._terminal_cause(tx) is system.exceptions[-1]


class TestEngineHappyPath:
    def test_all_steps_succeed(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[SuccessStep("a", 1), SuccessStep("b", 2)],
        )
        Engine().run(_ctx(tx))
        assert tx.status is Status.SUCCESSFUL
        assert all(s.status is Status.SUCCESSFUL for s in tx.steps)
        assert tx.outcome_category is OutcomeCategory.SUCCESSFUL
        assert tx.retry_disposition is RetryDisposition.NOT_APPLICABLE
        assert tx.failure_code == ""

    def test_successful_run_records_timestamps_and_history(self) -> None:
        tx = Transaction(reference="T1", steps=[SuccessStep("a", 1)])

        Engine().run(_ctx(tx))

        assert tx.created_at is not None
        assert tx.started_at is not None
        assert tx.finished_at is not None
        assert [entry.event for entry in tx.history] == [
            HistoryEvent.TRANSACTION_STARTED,
            HistoryEvent.STEP_STARTED,
            HistoryEvent.STEP_SUCCEEDED,
            HistoryEvent.TRANSACTION_COMPLETED,
        ]
        assert [entry.sequence for entry in tx.history] == [1, 2, 3, 4]

    def test_context_shared_between_steps(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[SuccessStep("a", 1), SuccessStep("b", 2)],
        )
        ctx = _ctx(tx)
        Engine().run(ctx)
        assert ctx.state == {"a": "done", "b": "done"}

    def test_steps_run_in_execution_order(self) -> None:
        order: list[str] = []

        class TrackStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                order.append(self.name)

        tx = Transaction(
            reference="T1",
            steps=[TrackStep("c", 3), TrackStep("a", 1), TrackStep("b", 2)],
        )
        Engine().run(_ctx(tx))
        assert order == ["a", "b", "c"]

    def test_empty_transaction_succeeds(self) -> None:
        tx = Transaction(reference="T1")
        Engine().run(_ctx(tx))
        assert tx.status is Status.SUCCESSFUL

    def test_default_state_is_empty_dict(self) -> None:
        tx = Transaction(reference="T1", steps=[SuccessStep("a", 1)])
        ctx = _ctx(tx)
        Engine().run(ctx)
        assert tx.status is Status.SUCCESSFUL
        assert "a" in ctx.state

    def test_ordinary_return_marks_step_successful(self) -> None:
        step = SuccessStep("a", 1)
        tx = Transaction(reference="T1", steps=[step])
        Engine().run(_ctx(tx))
        assert step.status is Status.SUCCESSFUL


class TestEngineBusinessException:
    def test_step_marked_failed(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[BusinessFailStep("a", 1)],
        )
        Engine().run(_ctx(tx))
        assert tx.steps[0].status is Status.FAILED

    def test_exception_recorded_on_step(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[BusinessFailStep("a", 1)],
        )
        Engine().run(_ctx(tx))
        assert len(tx.steps[0].exceptions) == 1
        assert isinstance(tx.steps[0].exceptions[0], BusinessException)

    def test_execution_continues_after_business_exception(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[BusinessFailStep("a", 1), SuccessStep("b", 2)],
        )
        Engine().run(_ctx(tx))
        assert tx.steps[0].status is Status.FAILED  # original order
        assert tx.steps[1].status is Status.SUCCESSFUL

    def test_transaction_marked_failed(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[BusinessFailStep("a", 1), SuccessStep("b", 2)],
        )
        Engine().run(_ctx(tx))
        assert tx.status is Status.FAILED
        assert tx.outcome_category is OutcomeCategory.BUSINESS_FAILED
        assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED

    def test_stopping_business_exception_skips_downstream_pending_steps(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[
                StoppingBusinessFailStep("validate", 1),
                SuccessStep("write_output", 2),
            ],
        )

        Engine().run(_ctx(tx))

        assert tx.steps[0].status is Status.FAILED
        assert tx.steps[1].status is Status.SKIPPED
        assert [entry.event for entry in tx.history] == [
            HistoryEvent.TRANSACTION_STARTED,
            HistoryEvent.STEP_STARTED,
            HistoryEvent.STEP_FAILED,
            HistoryEvent.STEP_SKIPPED,
            HistoryEvent.TRANSACTION_COMPLETED,
        ]

    def test_stopping_business_exception_marks_transaction_failed(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[
                StoppingBusinessFailStep("validate", 1),
                SuccessStep("write_output", 2),
            ],
        )

        Engine().run(_ctx(tx))

        assert tx.status is Status.FAILED

    def test_halting_business_exception_does_not_retry_failed_step(self) -> None:
        attempts: list[int] = []

        class StopOnce(Step):
            def execute(self, ctx: ProcessContext) -> None:
                attempts.append(1)
                raise BusinessException(
                    "bad data", action=self.name, halts_remaining_steps=True
                )

        tx = Transaction(reference="T1", steps=[StopOnce("validate", 1)])

        Engine(max_retries=3).run(_ctx(tx))

        assert attempts == [1]
        assert tx.retry_count == 0

    def test_stopping_business_exception_preserves_already_successful_downstream_step(self) -> None:
        successful = SuccessStep("already_done", 2)
        successful.status = Status.SUCCESSFUL
        tx = Transaction(
            reference="T1",
            steps=[StoppingBusinessFailStep("validate", 1), successful],
        )

        Engine().run(_ctx(tx))

        assert successful.status is Status.SUCCESSFUL

    def test_rerun_failed_transaction_resets_skipped_downstream_steps(self) -> None:
        attempts: list[str] = []

        class FailsThenSucceeds(Step):
            def execute(self, ctx: ProcessContext) -> None:
                attempts.append(self.name)
                if len(attempts) == 1:
                    raise BusinessException(
                        "bad data", action=self.name, halts_remaining_steps=True
                    )

        tx = Transaction(
            reference="T1",
            steps=[
                FailsThenSucceeds("validate", 1),
                SuccessStep("write_output", 2),
            ],
        )
        Engine().run(_ctx(tx))
        assert tx.status is Status.FAILED
        assert tx.steps[1].status is Status.SKIPPED

        Engine().run(_ctx(tx))

        assert tx.status is Status.SUCCESSFUL
        assert tx.steps[1].status is Status.SUCCESSFUL


class TestEngineSystemException:
    def test_terminal_cause_ignores_history_without_step_identity(self) -> None:
        tx = Transaction(reference="missing-step-history")
        tx.append_history(HistoryEvent.STEP_FAILED)

        assert Engine()._terminal_cause(tx) is None

    def test_step_marked_failed(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[SystemFailStep("a", 1)],
        )
        Engine().run(_ctx(tx))
        assert tx.steps[0].status is Status.FAILED

    def test_exception_recorded_on_step(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[SystemFailStep("a", 1)],
        )
        Engine().run(_ctx(tx))
        assert len(tx.steps[0].exceptions) == 1
        assert isinstance(tx.steps[0].exceptions[0], SystemException)

    def test_execution_stops_after_system_exception(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[SystemFailStep("a", 1), SuccessStep("b", 2)],
        )
        Engine().run(_ctx(tx))
        assert tx.steps[0].status is Status.FAILED  # original order
        assert tx.steps[1].status is Status.PENDING  # never ran

    def test_transaction_marked_failed(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[SystemFailStep("a", 1), SuccessStep("b", 2)],
        )
        Engine().run(_ctx(tx))
        assert tx.status is Status.FAILED


class TestEngineUnhandledException:
    def test_unhandled_exception_wraps_as_system_exception(self) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                raise ValueError("unexpected")

        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine().run(_ctx(tx))
        assert tx.steps[0].status is Status.FAILED
        assert len(tx.steps[0].exceptions) == 1
        assert isinstance(tx.steps[0].exceptions[0], SystemException)
        assert "unexpected" in str(tx.steps[0].exceptions[0])
        assert tx.steps[0].exceptions[0].code == "rpacore.system.unexpected"
        assert tx.failure_code == "rpacore.system.unexpected"

    def test_unhandled_exception_halts_remaining_steps(self) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                raise TypeError("bad type")

        tx = Transaction(
            reference="T1",
            steps=[BadStep("a", 1), SuccessStep("b", 2)],
        )
        Engine().run(_ctx(tx))
        assert tx.steps[1].status is Status.PENDING

    def test_unhandled_exception_marks_transaction_failed(self) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                raise RuntimeError("boom")

        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine().run(_ctx(tx))
        assert tx.status is Status.FAILED


class TestEngineFailureDiagnostics:
    @staticmethod
    def _failed(stream):
        records = [
            record
            for record in (json.loads(line) for line in stream.getvalue().splitlines())
            if record["event"] == "rpacore.step.failed"
        ]
        assert len(records) == 1
        return records[0]

    @pytest.mark.parametrize(
        ("kind", "type_name", "message"),
        [
            pytest.param("key-error", "KeyError", "'missing_key'", id="key-error"),
            pytest.param("user-class", "PortalTimeout", "timed out", id="user-class"),
        ],
    )
    def test_unexpected_failure_json_log_carries_original_exception(
        self, kind, type_name, message
    ) -> None:
        class PortalTimeout(RuntimeError):
            pass

        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                if kind == "key-error":
                    {}["missing_key"]
                raise PortalTimeout("timed out")

        stream = io.StringIO()
        logger = configure_logger(name="rpacore.test.diag.json", fmt="json", stream=stream)
        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine(logger=logger).run(_ctx(tx))

        failed = self._failed(stream)
        assert failed["severity"] == "error"
        assert failed["exception"]["type"] == type_name
        assert failed["exception"]["message"] == message
        assert "Traceback (most recent call last)" in failed["exception"]["stacktrace"]
        assert "execute" in failed["exception"]["stacktrace"]
        if kind == "key-error":
            # the rendered source line reaches the log alongside the exception line
            assert failed["exception"]["stacktrace"].count("missing_key") >= 2

    def test_unexpected_failure_stacktrace_names_helper_frame(self) -> None:
        def fetch_portal_data() -> None:
            {}["missing_key"]

        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                fetch_portal_data()

        stream = io.StringIO()
        logger = configure_logger(name="rpacore.test.diag.helper", fmt="json", stream=stream)
        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine(logger=logger).run(_ctx(tx))

        stacktrace = self._failed(stream)["exception"]["stacktrace"]
        assert "Traceback (most recent call last)" in stacktrace
        assert "in execute" in stacktrace
        assert "in fetch_portal_data" in stacktrace
        assert stacktrace.index("in execute") < stacktrace.index("in fetch_portal_data")

    @pytest.mark.parametrize(
        "kind", ["key-error", "empty-message"], ids=["key-error", "empty-message"]
    )
    def test_unexpected_failure_text_log_carries_type_and_traceback(self, kind) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                if kind == "key-error":
                    {}["missing_key"]
                raise RuntimeError()

        stream = io.StringIO()
        logger = configure_logger(name="rpacore.test.diag.text", fmt="text", stream=stream)
        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine(logger=logger).run(_ctx(tx))

        text = stream.getvalue()
        assert "Traceback (most recent call last)" in text
        if kind == "key-error":
            assert "KeyError" in text
        else:
            assert "Step failed: " in text
            assert "RuntimeError" in text

    def test_unexpected_wrapper_chains_original_cause(self) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                err = KeyError("missing_key")
                self.raised = err
                raise err

        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine().run(_ctx(tx))

        step = tx.steps[0]
        wrapper = step.exceptions[-1]
        assert wrapper.__cause__ is step.raised
        assert wrapper.__suppress_context__ is True

    def test_unexpected_failure_persisted_and_logged_fields_unchanged(self, tmp_path) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                {}["missing_key"]

        stream = io.StringIO()
        logger = configure_logger(name="rpacore.test.diag.persisted", fmt="json", stream=stream)
        db_path = tmp_path / "rpacore.db"
        tx = Transaction(
            reference="T1",
            steps=[BadStep("a", 1)],
            definition_identity="tests.diag/v1",
        )
        execute_transaction(tx, engine=Engine(logger=logger), transaction_db_path=db_path)

        with closing(sqlite3.connect(db_path)) as conn:
            row = conn.execute(
                "SELECT exception_type, message FROM exceptions"
            ).fetchone()
        assert row == ("system", "'missing_key'")
        wrapper = tx.steps[0].exceptions[-1]
        assert str(wrapper) == "'missing_key'"
        assert wrapper.code == "rpacore.system.unexpected"
        assert wrapper.action == "a"
        assert wrapper.retry_number == 0
        failed = self._failed(stream)
        assert failed["message"] == "Step failed: 'missing_key'"
        assert failed["attributes"]["exception_type"] == "SystemException"

    def test_unexpected_failure_plain_stdlib_log_carries_traceback(self) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                {}["missing_key"]

        stream = io.StringIO()
        logger = logging.getLogger("rpacore.test.diag.stdlib")
        logger.handlers = [logging.StreamHandler(stream)]
        logger.setLevel(logging.ERROR)
        logger.propagate = False
        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine(logger=logger).run(_ctx(tx))

        text = stream.getvalue()
        assert "Step failed: 'missing_key'" in text
        assert "KeyError" in text
        assert "Traceback (most recent call last)" in text

    def test_unexpected_wrapper_preserves_originals_own_cause(self) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                self.inner = ValueError("inner")
                self.outer = RuntimeError("outer")
                raise self.outer from self.inner

        stream = io.StringIO()
        logger = configure_logger(name="rpacore.test.diag.chained", fmt="json", stream=stream)
        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine(logger=logger).run(_ctx(tx))

        step = tx.steps[0]
        wrapper = step.exceptions[-1]
        assert wrapper.__cause__ is step.outer
        assert step.outer.__cause__ is step.inner
        stacktrace = self._failed(stream)["exception"]["stacktrace"]
        assert "RuntimeError" in stacktrace
        assert "ValueError" in stacktrace

    @pytest.mark.parametrize(
        ("kind", "severity", "type_name"),
        [
            pytest.param("business", "warning", "BusinessException", id="business"),
            pytest.param("system", "error", "SystemException", id="system"),
            pytest.param("system-from-cause", "error", "SystemException", id="system-from-cause"),
        ],
    )
    def test_user_raised_failure_logs_without_traceback(
        self, kind, severity, type_name
    ) -> None:
        class BadStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                if kind == "business":
                    raise BusinessException("bad data", action=self.name)
                if kind == "system":
                    raise SystemException("crash", action=self.name)
                cause = KeyError("k")
                self.cause = cause
                raise SystemException("x") from cause

        json_stream = io.StringIO()
        json_logger = configure_logger(
            name="rpacore.test.diag.user-json", fmt="json", stream=json_stream
        )
        tx = Transaction(reference="T1", steps=[BadStep("a", 1)])
        Engine(logger=json_logger).run(_ctx(tx))

        failed = self._failed(json_stream)
        assert failed["severity"] == severity
        assert failed["attributes"]["exception_type"] == type_name
        assert "exception" not in failed

        text_stream = io.StringIO()
        text_logger = configure_logger(
            name="rpacore.test.diag.user-text", fmt="text", stream=text_stream
        )
        Engine(logger=text_logger).run(_ctx(Transaction(reference="T1", steps=[BadStep("a", 1)])))
        assert "Traceback" not in text_stream.getvalue()

        if kind == "system-from-cause":
            assert tx.steps[0].exceptions[-1].__cause__ is tx.steps[0].cause


class TestEngineStateTransitions:
    def test_execution_validation_records_terminal_outcome(self) -> None:
        tx = Transaction(reference="", steps=[SuccessStep("a", 1)])

        with pytest.raises(ExecutionValidationError, match="transaction.reference"):
            Engine().run(_ctx(tx))

        assert tx.status is Status.FAILED
        assert tx.outcome_category is OutcomeCategory.VALIDATION_FAILED
        assert tx.retry_disposition is RetryDisposition.NOT_REQUESTED
        assert tx.failure_code == "rpacore.validation.execution"

    def test_transaction_is_in_progress_during_execution(self) -> None:
        captured: list[Status] = []

        class SpyStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                captured.append(ctx.transaction.status)

        tx = Transaction(reference="T1", steps=[SpyStep("a", 1)])
        Engine().run(_ctx(tx))
        assert captured == [Status.IN_PROGRESS]

    def test_initial_blocked_step_ids_returns_none_for_non_resumed_transaction(self) -> None:
        tx = Transaction(reference="T1")

        result = Engine()._initial_blocked_step_ids(tx)

        assert result is None

    def test_initial_blocked_step_ids_returns_business_failures_for_resumed_transaction(self) -> None:
        business_failed = Step("business", 1)
        business_failed.status = Status.FAILED
        business_failed.exceptions.append(BusinessException("bad data", action="business"))
        system_failed = Step("system", 2)
        system_failed.status = Status.FAILED
        system_failed.exceptions.append(SystemException("timeout", action="system"))
        tx = Transaction(
            reference="T1",
            status=Status.PENDING,
            steps=[business_failed, system_failed],
        )
        tx.append_history(HistoryEvent.TRANSACTION_RESUMED)

        result = Engine()._initial_blocked_step_ids(tx)

        assert result == {id(business_failed)}

    def test_preexisting_skipped_steps_are_reset_before_run(self) -> None:
        order: list[str] = []

        class TrackStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                order.append(self.name)

        s1 = TrackStep("a", 1)
        s2 = TrackStep("b", 2)
        s2.status = Status.SKIPPED
        s3 = TrackStep("c", 3)

        tx = Transaction(reference="T1", steps=[s1, s2, s3])
        Engine().run(_ctx(tx))
        assert order == ["a", "b", "c"]
        assert s2.status is Status.SUCCESSFUL

    def test_successful_steps_not_re_executed(self) -> None:
        order: list[str] = []

        class TrackStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                order.append(self.name)

        s1 = TrackStep("a", 1)
        s1.status = Status.SUCCESSFUL
        s2 = TrackStep("b", 2)

        tx = Transaction(reference="T1", steps=[s1, s2])
        Engine().run(_ctx(tx))
        assert order == ["b"]

    def test_transaction_successful_when_all_skipped(self) -> None:
        s1 = SuccessStep("a", 1)
        s1.status = Status.SKIPPED
        tx = Transaction(reference="T1", steps=[s1])
        Engine().run(_ctx(tx))
        assert tx.status is Status.SUCCESSFUL
        assert s1.status is Status.SUCCESSFUL

    def test_step_can_mark_itself_skipped_during_execute(self) -> None:
        s1 = SkipStep("optional", 1)
        s2 = SuccessStep("followup", 2)

        tx = Transaction(reference="T1", steps=[s1, s2])
        Engine().run(_ctx(tx))

        assert tx.status is Status.SUCCESSFUL
        assert s1.status is Status.SKIPPED
        assert s2.status is Status.SUCCESSFUL

    def test_invalid_transaction_shape_fails_before_step_side_effects(self) -> None:
        effects: list[str] = []

        class TrackStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                effects.append(self.name)

        tx = Transaction(
            reference="T1",
            steps=[TrackStep("duplicate", 1), TrackStep("duplicate", 2)],
        )

        with pytest.raises(ExecutionValidationError, match="step.name must be unique"):
            Engine().run(_ctx(tx))

        assert effects == []
        assert tx.status is Status.FAILED
        assert tx.finished_at is not None
        assert tx.history[-1].event is HistoryEvent.TRANSACTION_COMPLETED
        assert tx.history[-1].status is Status.FAILED


class TestEngineCheckpointing:
    def test_checkpoint_runs_after_each_state_transition(self) -> None:
        checkpoints: list[list[HistoryEvent]] = []

        class AssertStartedCheckpointStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                assert checkpoints[-1][-1] is HistoryEvent.STEP_STARTED
                ctx.state["ran"] = True

        tx = Transaction(reference="T1", steps=[AssertStartedCheckpointStep("a", 1)])

        Engine().run(
            _ctx(tx),
            checkpoint=lambda transaction: checkpoints.append(
                [entry.event for entry in transaction.history]
            ),
        )

        assert [events[-1] for events in checkpoints] == [
            HistoryEvent.TRANSACTION_STARTED,
            HistoryEvent.STEP_STARTED,
            HistoryEvent.STEP_SUCCEEDED,
            HistoryEvent.TRANSACTION_COMPLETED,
        ]

    def test_checkpoint_failure_stops_before_step_code_runs(self) -> None:
        class TrackStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                ctx.state["ran"] = True

        def fail_on_step_started(transaction: Transaction) -> None:
            if transaction.history[-1].event is HistoryEvent.STEP_STARTED:
                raise RuntimeError("checkpoint failed")

        tx = Transaction(reference="T1", steps=[TrackStep("a", 1)])

        with pytest.raises(RuntimeError, match="checkpoint failed"):
            Engine().run(_ctx(tx), checkpoint=fail_on_step_started)

        assert tx.state == {}
        assert tx.status is Status.IN_PROGRESS
        assert tx.steps[0].status is Status.IN_PROGRESS

    def test_checkpoint_validates_durable_state_before_saving(self) -> None:
        calls = 0

        class BadStateStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                ctx.state["client"] = object()

        def checkpoint(transaction: Transaction) -> None:
            nonlocal calls
            calls += 1

        tx = Transaction(reference="T1", steps=[BadStateStep("a", 1)])

        with pytest.raises(TypeError, match="transaction.state\\['client'\\] expected JSON value"):
            Engine().run(_ctx(tx), checkpoint=checkpoint)

        assert calls == 2
        assert tx.steps[0].status is Status.SUCCESSFUL

    def test_preflight_rejects_arguments_before_transaction_mutation(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[Step("invalid", 1, arguments={"ids": (1, 2)})],
        )

        with pytest.raises(TypeError, match=r"arguments\['ids'\]"):
            Engine().run(_ctx(tx))

        assert tx.status is Status.PENDING
        assert tx.steps[0].status is Status.PENDING
        assert tx.history == []

    def test_memory_error_is_not_masked_by_checkpoint_error(self) -> None:
        checkpoints: list[HistoryEvent] = []

        class MemoryFailStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                raise MemoryError("out of memory")

        def fail_checkpoint(transaction: Transaction) -> None:
            checkpoints.append(transaction.history[-1].event)
            if transaction.history[-1].event is HistoryEvent.TRANSACTION_COMPLETED:
                raise RuntimeError("checkpoint failed")

        tx = Transaction(reference="T1", steps=[MemoryFailStep("a", 1)])

        with pytest.raises(MemoryError, match="out of memory"):
            Engine().run(_ctx(tx), checkpoint=fail_checkpoint)

        assert tx.status is Status.FAILED
        assert tx.steps[0].status is Status.FAILED
        assert checkpoints == [
            HistoryEvent.TRANSACTION_STARTED,
            HistoryEvent.STEP_STARTED,
            HistoryEvent.STEP_INTERRUPTED,
            HistoryEvent.TRANSACTION_COMPLETED,
        ]
        assert tx.history[-1].event is HistoryEvent.TRANSACTION_COMPLETED
        assert tx.outcome_category is OutcomeCategory.INTERRUPTED
        assert tx.retry_disposition is RetryDisposition.UNKNOWN

    def test_stopping_business_exception_checkpoints_downstream_skips_as_batch(self) -> None:
        checkpoints: list[list[Status]] = []

        tx = Transaction(
            reference="T1",
            steps=[
                StoppingBusinessFailStep("validate", 1),
                SuccessStep("write", 2),
                SuccessStep("notify", 3),
            ],
        )

        def checkpoint(transaction: Transaction) -> None:
            if transaction.history[-1].event is HistoryEvent.STEP_SKIPPED:
                checkpoints.append([step.status for step in transaction.steps])

        Engine().run(_ctx(tx), checkpoint=checkpoint)

        assert checkpoints == [[Status.FAILED, Status.SKIPPED, Status.SKIPPED]]

    def test_in_memory_run_still_works_without_checkpoint(self) -> None:
        tx = Transaction(reference="T1", steps=[SuccessStep("a", 1)])

        Engine().run(_ctx(tx))

        assert tx.status is Status.SUCCESSFUL
        assert tx.state == {"a": "done"}

    def test_subprocess_exit_after_successful_step_leaves_checkpoint(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        script = textwrap.dedent(
            """
            import os
            import sys

            from rpacore.context import ProcessContext
            from rpacore.engine import Engine
            from rpacore.persistence import save_transaction
            from rpacore.step import Step
            from rpacore.transaction import Transaction

            class FirstStep(Step):
                def execute(self, ctx):
                    ctx.state["first"] = "done"

            class CrashStep(Step):
                def execute(self, ctx):
                    os._exit(7)

            tx = Transaction(
                reference="crash",
                id="crash-tx",
                definition_identity="tests.crash/v1",
                steps=[FirstStep("first", 1), CrashStep("crash", 2)],
            )
            Engine().run(
                ProcessContext(transaction=tx),
                checkpoint=lambda transaction: save_transaction(transaction, sys.argv[1]),
            )
            """
        )

        result = subprocess.run([sys.executable, "-c", script, db_path], check=False)

        assert result.returncode == 7
        loaded = load_transaction("crash-tx", db_path)
        assert loaded.steps[0].status is Status.SUCCESSFUL
        assert loaded.steps[1].status is Status.IN_PROGRESS
        assert loaded.state == {"first": "done"}
        assert HistoryEvent.STEP_SUCCEEDED in [entry.event for entry in loaded.history]

    def test_subprocess_resume_after_crash_does_not_repeat_successful_step(self, tmp_path) -> None:
        db_path = str(tmp_path / "transactions.db")
        log_path = str(tmp_path / "runs.txt")
        first_script = textwrap.dedent(
            """
            import os
            import sys
            from pathlib import Path

            from rpacore.context import ProcessContext
            from rpacore.engine import Engine
            from rpacore.persistence import save_transaction
            from rpacore.step import Step
            from rpacore.transaction import Transaction

            class FirstStep(Step):
                def execute(self, ctx):
                    with Path(sys.argv[2]).open("a", encoding="utf-8") as log:
                        log.write("first\\n")
                    ctx.state["first"] = "done"

            class CrashStep(Step):
                def execute(self, ctx):
                    os._exit(7)

            tx = Transaction(
                reference="crash",
                id="crash-tx",
                definition_identity="tests.crash/v1",
                steps=[FirstStep("first", 1), CrashStep("crash", 2)],
            )
            Engine().run(
                ProcessContext(transaction=tx),
                checkpoint=lambda transaction: save_transaction(transaction, sys.argv[1]),
            )
            """
        )
        resume_script = textwrap.dedent(
            """
            import sys
            from pathlib import Path

            from rpacore.context import ProcessContext
            from rpacore.engine import Engine
            from rpacore.persistence import save_transaction
            from rpacore.recovery import resume_transaction
            from rpacore.step import Step

            class FirstStep(Step):
                def execute(self, ctx):
                    with Path(sys.argv[2]).open("a", encoding="utf-8") as log:
                        log.write("first\\n")
                    ctx.state["first"] = "rerun"

            class CompleteStep(Step):
                def execute(self, ctx):
                    with Path(sys.argv[2]).open("a", encoding="utf-8") as log:
                        log.write("second\\n")
                    ctx.state["second"] = "done"

            tx = resume_transaction(
                "crash-tx",
                [FirstStep("first", 1), CompleteStep("crash", 2)],
                db_path=sys.argv[1],
                definition_identity="tests.crash/v1",
            )
            Engine().run(
                ProcessContext(transaction=tx),
                checkpoint=lambda transaction: save_transaction(transaction, sys.argv[1]),
            )
            """
        )

        first = subprocess.run(
            [sys.executable, "-c", first_script, db_path, log_path],
            check=False,
        )
        assert first.returncode == 7
        assert open(log_path, encoding="utf-8").read().splitlines() == ["first"]

        resumed = subprocess.run(
            [sys.executable, "-c", resume_script, db_path, log_path],
            check=False,
        )

        assert resumed.returncode == 0
        assert open(log_path, encoding="utf-8").read().splitlines() == [
            "first",
            "second",
        ]
        loaded = load_transaction("crash-tx", db_path)
        assert loaded.status is Status.SUCCESSFUL
        assert loaded.state == {"first": "done", "second": "done"}
        first_step_succeeded = [
            entry
            for entry in loaded.history
            if (
                entry.event is HistoryEvent.STEP_SUCCEEDED
                and entry.step_name == "first"
                and entry.step_execution_order == 1
            )
        ]
        first_step_started = [
            entry
            for entry in loaded.history
            if (
                entry.event is HistoryEvent.STEP_STARTED
                and entry.step_name == "first"
                and entry.step_execution_order == 1
            )
        ]
        assert len(first_step_succeeded) == 1
        assert len(first_step_started) == 1


class TestEngineDirectStepExecution:
    def test_timeout_error_raised_by_step_uses_normal_classification(self) -> None:
        class RaisesTimeoutError(Step):
            def execute(self, ctx: ProcessContext) -> None:
                raise TimeoutError("service timeout")

        step = RaisesTimeoutError("service", 1)
        tx = Transaction(reference="T1", steps=[step])

        Engine().run(_ctx(tx))

        assert tx.status is Status.FAILED
        assert isinstance(step.exceptions[0], SystemException)
        assert str(step.exceptions[0]) == "service timeout"
        assert step.exceptions[0].action == "service"

    def test_memory_error_propagates(self) -> None:
        class MemoryFailStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                raise MemoryError("out of memory")

        step = MemoryFailStep("allocate", 1)
        tx = Transaction(reference="T1", steps=[step])

        with pytest.raises(MemoryError, match="out of memory"):
            Engine().run(_ctx(tx))

        assert step.exceptions == []
        assert step.status is Status.FAILED
        assert tx.status is Status.FAILED
        assert tx.finished_at is not None
        assert [entry.event for entry in tx.history] == [
            HistoryEvent.TRANSACTION_STARTED,
            HistoryEvent.STEP_STARTED,
            HistoryEvent.STEP_INTERRUPTED,
            HistoryEvent.TRANSACTION_COMPLETED,
        ]
        assert tx.history[-1].status is Status.FAILED

    def test_screenshot_memory_error_preserves_business_failure_state(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _fail_screenshot(directory: str) -> str:
            raise MemoryError("out of memory")

        step = BusinessFailStep("validate", 1)
        tx = Transaction(reference="T1", steps=[step])
        monkeypatch.setattr("rpacore.engine.capture_screenshot", _fail_screenshot)

        with pytest.raises(MemoryError, match="out of memory"):
            Engine(screenshot_dir="screenshots").run(_ctx(tx))

        assert tx.status is Status.FAILED
        assert tx.finished_at is not None
        assert step.status is Status.FAILED
        assert len(step.exceptions) == 1
        assert isinstance(step.exceptions[0], BusinessException)
        assert tx.history[-1].event is HistoryEvent.TRANSACTION_COMPLETED
        assert tx.history[-1].status is Status.FAILED

    def test_captured_screenshot_is_registered_as_artifact(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _capture_screenshot(directory: str) -> str:
            return "screenshots/shot.png"

        step = BusinessFailStep("validate", 1)
        tx = Transaction(reference="T1", steps=[step])
        monkeypatch.setattr("rpacore.engine.capture_screenshot", _capture_screenshot)

        Engine(screenshot_dir="screenshots").run(_ctx(tx))

        assert step.exceptions[0].screenshot_path == "screenshots/shot.png"
        assert len(tx.artifacts) == 1
        artifact = tx.artifacts[0]
        assert artifact.name == "validate screenshot"
        assert artifact.path == "screenshots/shot.png"
        assert artifact.kind == "screenshot"
        assert artifact.metadata == {
            "step_name": "validate",
            "step_execution_order": 1,
        }

    def test_system_exception_screenshot_is_registered_as_artifact(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def _capture_screenshot(directory: str) -> str:
            return "screenshots/system.png"

        step = SystemFailStep("connect", 1)
        tx = Transaction(reference="T1", steps=[step])
        monkeypatch.setattr("rpacore.engine.capture_screenshot", _capture_screenshot)

        Engine(screenshot_dir="screenshots").run(_ctx(tx))

        assert step.exceptions[0].screenshot_path == "screenshots/system.png"
        assert [(artifact.kind, artifact.path) for artifact in tx.artifacts] == [
            ("screenshot", "screenshots/system.png")
        ]

    def test_generic_exception_screenshot_is_registered_as_artifact(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def _capture_screenshot(directory: str) -> str:
            return "screenshots/generic.png"

        class GenericFailStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                raise RuntimeError("boom")

        step = GenericFailStep("generic", 1)
        tx = Transaction(reference="T1", steps=[step])
        monkeypatch.setattr("rpacore.engine.capture_screenshot", _capture_screenshot)

        Engine(screenshot_dir="screenshots").run(_ctx(tx))

        assert step.exceptions[0].screenshot_path == "screenshots/generic.png"
        assert [(artifact.kind, artifact.path) for artifact in tx.artifacts] == [
            ("screenshot", "screenshots/generic.png")
        ]


class TestEngineRetry:
    def test_default_max_retries_is_zero(self) -> None:
        assert Engine().max_retries == 0

    def test_default_retry_delay_is_zero(self) -> None:
        assert Engine().retry_delay == 0.0

    def test_default_retry_backoff_is_one(self) -> None:
        assert Engine().retry_backoff == 1.0

    def test_negative_max_retries_raises(self) -> None:
        with pytest.raises(ValueError, match="max_retries must be >= 0"):
            Engine(max_retries=-1)

    def test_invalid_max_retries_type_raises(self) -> None:
        with pytest.raises(TypeError, match="max_retries must be an int"):
            Engine(max_retries="1")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="max_retries must be an int"):
            Engine(max_retries=True)  # type: ignore[arg-type]

    def test_invalid_retry_delay_values_raise(self) -> None:
        with pytest.raises(ValueError, match="retry_delay must be >= 0"):
            Engine(retry_delay=-0.1)
        with pytest.raises(ValueError, match="retry_delay must be >= 0"):
            Engine(retry_delay=float("inf"))
        with pytest.raises(ValueError, match="retry_delay must be >= 0"):
            Engine(retry_delay=float("nan"))
        with pytest.raises(TypeError, match="retry_delay must be a number"):
            Engine(retry_delay="0.1")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="retry_delay must be a number"):
            Engine(retry_delay=True)

    def test_invalid_retry_backoff_values_raise(self) -> None:
        with pytest.raises(ValueError, match="retry_backoff must be >= 1"):
            Engine(retry_backoff=0.5)
        with pytest.raises(ValueError, match="retry_backoff must be >= 1"):
            Engine(retry_backoff=float("inf"))
        with pytest.raises(ValueError, match="retry_backoff must be >= 1"):
            Engine(retry_backoff=float("nan"))
        with pytest.raises(TypeError, match="retry_backoff must be a number"):
            Engine(retry_backoff="2")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="retry_backoff must be a number"):
            Engine(retry_backoff=False)

    def test_no_retry_by_default(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[BusinessFailStep("a", 1)],
        )
        Engine().run(_ctx(tx))
        assert tx.retry_count == 0
        assert tx.status is Status.FAILED

    def test_system_exception_step_retried(self) -> None:
        attempts: list[int] = []

        class FlakyStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                attempts.append(1)
                if len(attempts) < 2:
                    raise SystemException("transient", action=self.name)

        tx = Transaction(reference="T1", steps=[FlakyStep("a", 1)])
        Engine(max_retries=1).run(_ctx(tx))
        assert tx.status is Status.SUCCESSFUL
        assert tx.retry_count == 1
        assert len(attempts) == 2
        assert HistoryEvent.RETRY_SCHEDULED in [entry.event for entry in tx.history]

    def test_retry_count_increments_per_pass(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[SystemFailStep("a", 1)],
        )
        Engine(max_retries=3).run(_ctx(tx))
        assert tx.retry_count == 3

    def test_transaction_failed_when_retries_exhausted(self) -> None:
        tx = Transaction(
            reference="T1",
            steps=[SystemFailStep("a", 1)],
        )
        Engine(max_retries=2).run(_ctx(tx))
        assert tx.status is Status.FAILED
        assert tx.outcome_category is OutcomeCategory.SYSTEM_FAILED
        assert tx.retry_disposition is RetryDisposition.RETRY_EXHAUSTED

    def test_successful_steps_not_retried(self) -> None:
        counts: dict[str, int] = {"a": 0, "b": 0}

        class TrackAndFailStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                counts[self.name] += 1
                raise SystemException("fail", action=self.name)

        class TrackStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                counts[self.name] += 1

        tx = Transaction(
            reference="T1",
            steps=[TrackStep("a", 1), TrackAndFailStep("b", 2)],
        )
        Engine(max_retries=1).run(_ctx(tx))
        assert counts["a"] == 1
        assert counts["b"] == 2

    def test_business_exception_not_retried(self) -> None:
        attempts: list[int] = []

        class AlwaysBusinessFail(Step):
            def execute(self, ctx: ProcessContext) -> None:
                attempts.append(1)
                raise BusinessException("rule violated", action=self.name)

        tx = Transaction(reference="T1", steps=[AlwaysBusinessFail("a", 1)])
        Engine(max_retries=3).run(_ctx(tx))
        assert len(attempts) == 1
        assert tx.retry_count == 0
        assert tx.status is Status.FAILED

    def test_mixed_business_and_system_failure_only_retries_system(self) -> None:
        counts: dict[str, int] = {"a": 0, "b": 0}

        class BusinessFail(Step):
            def execute(self, ctx: ProcessContext) -> None:
                counts[self.name] += 1
                raise BusinessException("bad data", action=self.name)

        class SystemFail(Step):
            def execute(self, ctx: ProcessContext) -> None:
                counts[self.name] += 1
                raise SystemException("timeout", action=self.name)

        tx = Transaction(
            reference="T1",
            steps=[BusinessFail("a", 1), SystemFail("b", 2)],
        )
        Engine(max_retries=1).run(_ctx(tx))
        assert counts["a"] == 1  # business fail — not retried
        assert counts["b"] == 2  # system fail — retried once

    def test_pending_steps_blocked_by_system_exception_run_after_retry(self) -> None:
        counts: dict[str, int] = {"a": 0, "b": 0}

        class FlakyStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                counts[self.name] += 1
                if counts[self.name] < 2:
                    raise SystemException("transient", action=self.name)

        class NextStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                counts[self.name] += 1

        tx = Transaction(
            reference="T1",
            steps=[FlakyStep("a", 1), NextStep("b", 2)],
        )
        Engine(max_retries=1).run(_ctx(tx))
        assert tx.status is Status.SUCCESSFUL
        assert counts["a"] == 2
        assert counts["b"] == 1  # ran on retry pass after a succeeded

    def test_unhandled_exception_is_retried(self) -> None:
        attempts: list[int] = []

        class FlakyStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                attempts.append(1)
                if len(attempts) < 2:
                    raise ValueError("unexpected")

        tx = Transaction(reference="T1", steps=[FlakyStep("a", 1)])
        Engine(max_retries=1).run(_ctx(tx))
        assert len(attempts) == 2
        assert tx.status is Status.SUCCESSFUL

    def test_retry_number_set_on_exceptions(self) -> None:
        class AlwaysSystemFail(Step):
            def execute(self, ctx: ProcessContext) -> None:
                raise SystemException("fail", action=self.name)

        tx = Transaction(reference="T1", steps=[AlwaysSystemFail("a", 1)])
        Engine(max_retries=2).run(_ctx(tx))
        assert len(tx.steps[0].exceptions) == 3
        assert tx.steps[0].exceptions[0].retry_number == 0
        assert tx.steps[0].exceptions[1].retry_number == 1
        assert tx.steps[0].exceptions[2].retry_number == 2

    def test_retry_delay_is_respected_before_retry_pass(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sleeps: list[float] = []

        class FlakyStep(Step):
            def execute(self, ctx: ProcessContext) -> None:
                if ctx.transaction.retry_count == 0:
                    raise SystemException("transient", action=self.name)

        monkeypatch.setattr("rpacore.engine.time.sleep", sleeps.append)
        tx = Transaction(reference="T1", steps=[FlakyStep("a", 1)])

        Engine(max_retries=1, retry_delay=0.25).run(_ctx(tx))

        assert sleeps == [0.25]
        assert tx.status is Status.SUCCESSFUL

    def test_retry_backoff_multiplies_delay_per_retry_pass(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sleeps: list[float] = []

        monkeypatch.setattr("rpacore.engine.time.sleep", sleeps.append)
        tx = Transaction(reference="T1", steps=[SystemFailStep("a", 1)])

        Engine(max_retries=3, retry_delay=0.5, retry_backoff=2).run(_ctx(tx))

        assert sleeps == [0.5, 1.0, 2.0]
        assert tx.retry_count == 3

    def test_zero_retry_delay_does_not_sleep(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sleeps: list[float] = []

        monkeypatch.setattr("rpacore.engine.time.sleep", sleeps.append)
        tx = Transaction(reference="T1", steps=[SystemFailStep("a", 1)])

        Engine(max_retries=2, retry_delay=0.0).run(_ctx(tx))

        assert sleeps == []
        assert tx.retry_count == 2
