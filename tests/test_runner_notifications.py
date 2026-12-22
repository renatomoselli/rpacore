"""Runner notification-policy timing and disposition tests."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.exceptions import BusinessException, SystemException
from rpacore.notify import NotificationPolicy, build_notifiers
from rpacore.queue import (
    QueueAttemptOutcome,
    QueueItem,
    QueueLeaseLostError,
    QueueStatus,
    SqliteQueue,
)
from rpacore.runner import run_queue_loop
from rpacore._worker import run_queue_worker
from rpacore.step import Step
from rpacore.transaction import Transaction
from rpacore.transition import ExecutionTransition
from tests.fake_remote_queue import FakeRemoteQueue


_IDENTITY = "tests.runner-notifications/v1"
_CREDS = EnvCredentialProvider()
_T0 = datetime(2026, 7, 27, tzinfo=timezone.utc)


def _requirement(identifier: str):
    return pytest.mark.parametrize("case", [pytest.param(None, id=identifier)])


def _runners(requirement: str):
    return pytest.mark.parametrize(
        "runner_name",
        [
            pytest.param("loop", id=f"{requirement}-loop"),
            pytest.param("worker", id=f"{requirement}-worker"),
        ],
    )


def _policy(notify_on: str):
    return NotificationPolicy(notify_on=notify_on)


class _RecordingNotifier:
    def __init__(
        self,
        events: list[str] | None = None,
        event: str = "notify",
        *,
        notify_on: str | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.events = events
        self.event = event
        self.error = error
        self.reports = []
        if notify_on is not None:
            self.policy = _policy(notify_on)

    def send(self, report) -> None:
        self.reports.append(report)
        if self.events is not None:
            self.events.append(self.event)
        if self.error is not None:
            raise self.error


class _SuccessStep(Step):
    def __init__(self) -> None:
        super().__init__("step", 1)

    def execute(self, ctx: ProcessContext) -> None:
        pass


class _BusinessFailStep(Step):
    def __init__(self) -> None:
        super().__init__("step", 1)

    def execute(self, ctx: ProcessContext) -> None:
        raise BusinessException("rejected", code="test.business")


class _FlakySystemStep(Step):
    def __init__(self, attempts: dict[str, int], failures: int) -> None:
        super().__init__("step", 1)
        self.attempts = attempts
        self.failures = failures

    def execute(self, ctx: ProcessContext) -> None:
        self.attempts[ctx.transaction.reference] = (
            self.attempts.get(ctx.transaction.reference, 0) + 1
        )
        if self.attempts[ctx.transaction.reference] <= self.failures:
            raise SystemException("temporary", code="test.system")


def _build(step_factory: Callable[[], Step]):
    return lambda item: Transaction(
        reference=item.reference,
        steps=[step_factory()],
        definition_identity=_IDENTITY,
    )


def _item(reference: str, *, created_at: datetime = _T0) -> QueueItem:
    return QueueItem(
        id=reference, reference=reference, payload={}, created_at=created_at
    )


class _TransitionQueue(SqliteQueue):
    def __init__(self, config, events: list[str] | None = None) -> None:
        super().__init__(config)
        self.events = events

    def complete(self, item_id: str, *, claimed_by: str, claim_token: str):
        outcome = super().complete(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )
        if self.events is not None:
            self.events.append(f"complete:{item_id}")
        return outcome

    def fail(
        self,
        item_id: str,
        *,
        retry: bool = True,
        claimed_by: str,
        claim_token: str,
    ):
        outcome = super().fail(
            item_id,
            retry=retry,
            claimed_by=claimed_by,
            claim_token=claim_token,
        )
        if self.events is not None:
            self.events.append(f"fail:{item_id}")
        return outcome


def _sqlite_queue(
    tmp_path: Path,
    references: list[str],
    *,
    max_retries: int,
    events: list[str] | None = None,
) -> _TransitionQueue:
    queue = _TransitionQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "max_retries": max_retries,
            "retry_delay": 0,
        },
        events,
    )
    # Equal creation times would be claimed by id, not in the order given.
    for index, reference in enumerate(references):
        queue.add(_item(reference, created_at=_T0 + timedelta(seconds=index)))
    return queue


def _run(
    runner_name: str,
    queue,
    build_transaction,
    *,
    expected_claims: int,
    notifiers,
    after_item=None,
    transition_sink=None,
    transaction_db_path=None,
):
    if runner_name == "worker":
        return run_queue_worker(
            queue,
            Engine(),
            build_transaction,
            {},
            _CREDS,
            worker_id="notification-test",
            notifiers=notifiers,
            after_item=after_item,
            transition_sink=transition_sink,
            transaction_db_path=transaction_db_path,
            max_items=expected_claims,
            poll_interval=0.01,
            max_poll_interval=0.02,
        )
    return run_queue_loop(
        queue,
        Engine(),
        build_transaction,
        {},
        _CREDS,
        worker_id="notification-test",
        notifiers=notifiers,
        after_item=after_item,
        transition_sink=transition_sink,
        transaction_db_path=transaction_db_path,
    )


@_runners("NPL-01")
def test_default_built_notifiers_keep_legacy_reports_and_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, runner_name: str
) -> None:
    events: list[str] = []
    summary_calls: list[object] = []
    queue = _sqlite_queue(
        tmp_path, ["done", "business", "flaky"], max_retries=1, events=events
    )
    notifiers = build_notifiers(
        {
            "notification": {
                "email": {
                    "host": "smtp.invalid",
                    "from_addr": "from@invalid",
                    "to_addrs": ["to@invalid"],
                },
                "webhook": {"url": "https://hooks.invalid/notify"},
            }
        },
        _CREDS,
    )
    for notifier in notifiers:
        name = "email" if type(notifier).__name__ == "EmailNotifier" else "webhook"
        monkeypatch.setattr(
            notifier,
            "send",
            lambda report, name=name: events.append(f"{name}:{report.reference}"),
        )
        monkeypatch.setattr(
            notifier, "send_summary", summary_calls.append, raising=False
        )

    attempts: dict[str, int] = {}

    def build(item: QueueItem) -> Transaction:
        if item.reference == "business":
            return _build(_BusinessFailStep)(item)
        if item.reference == "flaky":
            return _build(lambda: _FlakySystemStep(attempts, failures=1))(item)
        return _build(_SuccessStep)(item)

    summary = _run(
        runner_name,
        queue,
        build,
        expected_claims=4,
        notifiers=notifiers,
        after_item=lambda item, transaction, error: events.append(
            f"after_item:{item.reference}"
        ),
    )

    assert (summary.processed, summary.completed, summary.failed) == (4, 2, 2)
    assert (summary.retry_scheduled, summary.terminal_failed) == (1, 1)
    assert summary_calls == []
    assert events == [
        "email:done",
        "webhook:done",
        "after_item:done",
        "complete:done",
        "email:business",
        "webhook:business",
        "after_item:business",
        "fail:business",
        "email:flaky",
        "webhook:flaky",
        "after_item:flaky",
        "fail:flaky",
        "email:flaky",
        "webhook:flaky",
        "after_item:flaky",
        "complete:flaky",
    ]


@pytest.mark.parametrize(
    ("runner_name", "max_retries"),
    [
        pytest.param("loop", 0, id="NPL-02-terminal-immediate-loop"),
        pytest.param("worker", 0, id="NPL-02-terminal-immediate-worker"),
        pytest.param("loop", 1, id="NPL-02-terminal-after-retry-loop"),
        pytest.param("worker", 1, id="NPL-02-terminal-after-retry-worker"),
    ],
)
def test_failure_notifier_receives_one_terminal_report(
    tmp_path: Path, runner_name: str, max_retries: int
) -> None:
    queue = _sqlite_queue(tmp_path, ["failed"], max_retries=max_retries)
    notifier = _RecordingNotifier(notify_on="failure")
    attempts: dict[str, int] = {}
    build = (
        _build(_BusinessFailStep)
        if max_retries == 0
        else _build(lambda: _FlakySystemStep(attempts, failures=2))
    )

    summary = _run(
        runner_name,
        queue,
        build,
        expected_claims=max_retries + 1,
        notifiers=[notifier],
    )

    assert [report.reference for report in notifier.reports] == ["failed"]
    assert summary.terminal_failed == 1
    assert summary.retry_scheduled == max_retries


@_runners("NPL-02-unattested")
def test_failure_notifier_receives_unattested_custom_provider_failure(
    runner_name: str,
) -> None:
    class UnattestedQueue(FakeRemoteQueue):
        def fail(
            self,
            item_id: str,
            *,
            retry: bool = True,
            claimed_by: str,
            claim_token: str,
        ) -> None:
            super().fail(
                item_id,
                retry=retry,
                claimed_by=claimed_by,
                claim_token=claim_token,
            )

    queue = UnattestedQueue([_item("unattested")], max_retries=0)
    notifier = _RecordingNotifier(notify_on="failure")

    summary = _run(
        runner_name,
        queue,
        _build(_BusinessFailStep),
        expected_claims=1,
        notifiers=[notifier],
    )

    assert [report.reference for report in notifier.reports] == ["unattested"]
    assert summary.transition_unknown == 1


@pytest.mark.parametrize(
    ("runner_name", "scenario", "expected_claims", "always_reports"),
    [
        pytest.param("loop", "completed", 1, 1, id="NPL-03-completed-loop"),
        pytest.param("worker", "completed", 1, 1, id="NPL-03-completed-worker"),
        pytest.param("loop", "retried", 3, 3, id="NPL-03-retried-loop"),
        pytest.param("worker", "retried", 3, 3, id="NPL-03-retried-worker"),
    ],
)
def test_failure_notifier_skips_completion_and_retries(
    tmp_path: Path,
    runner_name: str,
    scenario: str,
    expected_claims: int,
    always_reports: int,
) -> None:
    queue = _sqlite_queue(tmp_path, ["item"], max_retries=2)
    failure = _RecordingNotifier(notify_on="failure")
    always = _RecordingNotifier(notify_on="always")
    attempts: dict[str, int] = {}
    build = (
        _build(_SuccessStep)
        if scenario == "completed"
        else _build(lambda: _FlakySystemStep(attempts, failures=2))
    )

    summary = _run(
        runner_name,
        queue,
        build,
        expected_claims=expected_claims,
        notifiers=[failure, always],
    )

    assert failure.reports == []
    assert len(always.reports) == always_reports
    assert summary.completed == 1
    assert summary.retry_scheduled == expected_claims - 1


@_runners("NPL-06-order")
def test_failure_notification_follows_callback_and_successful_fail(
    tmp_path: Path, runner_name: str
) -> None:
    events: list[str] = []
    queue = _sqlite_queue(tmp_path, ["ordered"], max_retries=0, events=events)
    always = _RecordingNotifier(events, "always", notify_on="always")
    failure = _RecordingNotifier(events, "failure", notify_on="failure")

    summary = _run(
        runner_name,
        queue,
        _build(_BusinessFailStep),
        expected_claims=1,
        notifiers=[always, failure],
        after_item=lambda item, transaction, error: events.append("after_item"),
    )

    assert events == ["always", "after_item", "fail:ordered", "failure"]
    assert summary.terminal_failed == 1


@_requirement("NPL-06-lease-lost")
def test_failure_notifier_skips_confirmed_lease_loss(tmp_path: Path, case) -> None:
    queue = FakeRemoteQueue([_item("lease-lost")], max_retries=0)
    queue.fail_next("fail", QueueLeaseLostError("claim lost"))
    always = _RecordingNotifier()
    failure = _RecordingNotifier(notify_on="failure")

    summary = run_queue_loop(
        queue,
        Engine(),
        _build(_BusinessFailStep),
        {},
        _CREDS,
        worker_id="notification-test",
        notifiers=[always, failure],
    )

    assert len(always.reports) == 1
    assert failure.reports == []
    assert summary.lease_lost == 1


@_requirement("NPL-06-fail-raises")
def test_failure_notifier_skips_raised_fail_transition(case) -> None:
    queue = FakeRemoteQueue([_item("fail-error")], max_retries=0)
    error = RuntimeError("provider fail unavailable")
    queue.fail_next("fail", error)
    always = _RecordingNotifier()
    failure = _RecordingNotifier(notify_on="failure")

    with pytest.raises(RuntimeError) as caught:
        run_queue_loop(
            queue,
            Engine(),
            _build(_BusinessFailStep),
            {},
            _CREDS,
            worker_id="notification-test",
            notifiers=[always, failure],
        )

    assert caught.value is error
    assert len(always.reports) == 1
    assert failure.reports == []


@_requirement("NPL-06-transition-sink")
def test_failure_notification_precedes_transition_sink_error(
    tmp_path: Path, case
) -> None:
    events: list[str] = []
    queue = _sqlite_queue(tmp_path, ["sink"], max_retries=0, events=events)
    always = _RecordingNotifier(events, "always", notify_on="always")
    failure = _RecordingNotifier(events, "failure", notify_on="failure")
    error = RuntimeError("sink failed")

    def sink(fact: ExecutionTransition) -> None:
        raise error

    with pytest.raises(RuntimeError) as caught:
        run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id="notification-test",
            notifiers=[always, failure],
            after_item=lambda item, transaction, error: events.append("after_item"),
            transition_sink=sink,
        )

    assert caught.value is error
    assert events == ["always", "after_item", "fail:sink", "failure"]
    assert len(failure.reports) == 1


@_requirement("NPL-06-notification-error-contained")
def test_failure_notification_error_does_not_change_terminal_outcome(
    tmp_path: Path, case
) -> None:
    queue = _sqlite_queue(tmp_path, ["failed"], max_retries=0)
    notifier = _RecordingNotifier(
        notify_on="failure", error=RuntimeError("notify failed")
    )

    summary = run_queue_loop(
        queue,
        Engine(),
        _build(_BusinessFailStep),
        {},
        _CREDS,
        worker_id="notification-test",
        notifiers=[notifier],
    )

    assert summary.terminal_failed == 1
    assert summary.notification_errors == 1
    assert queue.get_item("failed").status is QueueStatus.FAILED


@_requirement("NPL-06-sink-and-fail-error")
def test_failure_notifier_skips_sink_item_when_fail_also_raises(case) -> None:
    queue = FakeRemoteQueue(
        [_item("sink-fail"), _item("pending")], max_retries=0
    )
    sink_error = RuntimeError("sink failed")
    transition_error = RuntimeError("provider fail unavailable")
    queue.fail_next("fail", transition_error)
    always = _RecordingNotifier()
    failure = _RecordingNotifier(notify_on="failure")

    def sink(fact: ExecutionTransition) -> None:
        raise sink_error

    with pytest.raises(RuntimeError) as caught:
        run_queue_loop(
            queue,
            Engine(),
            _build(_SuccessStep),
            {},
            _CREDS,
            worker_id="notification-test",
            notifiers=[always, failure],
            transition_sink=sink,
        )

    assert caught.value is sink_error
    assert caught.value.__notes__ == [
        "queue.fail cleanup also raised RuntimeError: provider fail unavailable"
    ]
    assert len(always.reports) == 1
    assert failure.reports == []
    assert queue.call_count("next_item") == 1
    assert queue.get_item("pending").status is QueueStatus.PENDING


@pytest.mark.parametrize(
    "fatal_type",
    [
        pytest.param(MemoryError, id="NPL-06-fatal-memory-error"),
        pytest.param(KeyboardInterrupt, id="NPL-06-fatal-keyboard-interrupt"),
        pytest.param(SystemExit, id="NPL-06-fatal-system-exit"),
    ],
)
def test_failure_notification_fatal_signal_preserves_settled_item(
    tmp_path: Path, fatal_type: type[BaseException]
) -> None:
    queue = _sqlite_queue(tmp_path, ["failed"], max_retries=0)
    notifier = _RecordingNotifier(notify_on="failure", error=fatal_type("fatal"))

    with pytest.raises(fatal_type, match="fatal"):
        run_queue_loop(
            queue,
            Engine(),
            _build(_BusinessFailStep),
            {},
            _CREDS,
            worker_id="notification-test",
            notifiers=[notifier],
        )

    assert queue.get_item("failed").status is QueueStatus.FAILED
    assert [attempt.outcome for attempt in queue.list_attempts("failed")] == [
        QueueAttemptOutcome.FAILED
    ]


@pytest.mark.parametrize(
    ("runner_name", "invalid_kind"),
    [
        pytest.param(
            runner,
            invalid_kind,
            id=f"NPL-23-{runner}-{label}",
        )
        for runner in ("loop", "worker")
        for invalid_kind, label in (
            ("wrong-policy", "wrong-policy"),
            ("missing-summary", "missing-send-summary"),
            ("noncallable-summary", "noncallable-send-summary"),
        )
    ],
)
def test_runner_rejects_invalid_notifier_policy_before_storage_or_claim(
    tmp_path: Path, runner_name: str, invalid_kind: str
) -> None:
    queue = FakeRemoteQueue([_item("not-claimed")])
    valid = _RecordingNotifier()
    invalid = _RecordingNotifier()
    invalid.policy = (
        "failure"
        if invalid_kind == "wrong-policy"
        else NotificationPolicy(summary=True)
    )
    if invalid_kind == "noncallable-summary":
        invalid.send_summary = None
    transaction_db = tmp_path / "transactions.db"

    with pytest.raises(TypeError) as caught:
        _run(
            runner_name,
            queue,
            _build(_SuccessStep),
            expected_claims=1,
            notifiers=[valid, invalid],
            transaction_db_path=str(transaction_db),
        )

    assert type(invalid).__name__ in str(caught.value)
    expected = "policy must be" if invalid_kind == "wrong-policy" else "send_summary"
    assert expected in str(caught.value)
    assert not transaction_db.exists()
    assert queue.call_count("next_item") == 0
    assert valid.reports == []
    assert invalid.reports == []
