"""Runner resume of a requeued item's bound transaction (fresh_attempt)."""

import logging
import sqlite3
import threading
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

import rpacore._queue_checkpoint as checkpoint_module
import rpacore.runner as runner_module
from rpacore import (
    BusinessException,
    Engine,
    EnvCredentialProvider,
    QueueItem,
    QueueLeaseLostError,
    QueueStatus,
    SqliteQueue,
    Step,
    SystemException,
    TransactionFenceError,
    load_transaction,
    run_queue_loop,
)
from rpacore.persistence import list_transactions
from rpacore.status import Status
from rpacore.transaction import HistoryEvent
from rpacore.transaction import Transaction as _Transaction
from tests.fake_remote_queue import FakeRemoteQueue


class _Tx(_Transaction):
    """Test transaction with an explicit automation identity, as in test_runner."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("definition_identity", "tests.requeue/v1")
        super().__init__(*args, **kwargs)


class _QueueClock:
    """Controllable queue clock (INTR-08 pattern): advance past the lease."""

    def __init__(self) -> None:
        self.now = datetime(2026, 7, 27, tzinfo=timezone.utc)

    def now_utc(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        pass

    def advance_past_lease(self, queue) -> None:
        self.now += timedelta(seconds=queue.lease_timeout + 1)


def _scenario(
    tmp_path,
    *,
    observer=None,
    max_retries=1,
    retry_delay=None,
    clock=None,
    step2_system=False,
):
    """First run: step1 ok, step2 halting failure, step3 not run."""
    config: dict[str, Any] = {
        "db_path": str(tmp_path / "queue.db"),
        "max_retries": max_retries,
        # Default retry_delay: a checkpoint-failed fresh attempt is
        # rescheduled into the future, so one drain makes one attempt.
    }
    if retry_delay is not None:
        config["retry_delay"] = retry_delay
    queue = SqliteQueue(config)
    if clock is not None:
        queue._clock = clock
    tx_db = str(tmp_path / "transactions.db")
    counters = {"step1": 0, "step2": 0, "step3": 0}
    state = {"fail_step2": True}
    builds: list[str] = []
    delivered_fresh: list[bool] = []
    item = QueueItem(reference="requeue-job", payload={})
    queue.add(item)

    def build(_item):
        delivered_fresh.append(bool(getattr(_item, "fresh_attempt", False)))

        class Step1(Step):
            def execute(self, ctx):
                counters["step1"] += 1

        class Step2(Step):
            def execute(self, ctx):
                counters["step2"] += 1
                if observer is not None:
                    observer(queue, tx_db, item.id)
                if state["fail_step2"]:
                    if step2_system:
                        raise SystemException("temporary failure", action=self.name)
                    raise BusinessException(
                        "bad data", action=self.name, halts_remaining_steps=True
                    )

        class Step3(Step):
            def execute(self, ctx):
                counters["step3"] += 1

        candidate_id = f"candidate-{len(builds) + 1}"
        builds.append(candidate_id)
        return _Tx(
            reference=_item.reference,
            id=candidate_id,
            steps=[Step1("step1", 1), Step2("step2", 2), Step3("step3", 3)],
        )

    first = run_queue_loop(
        queue,
        Engine(),
        build,
        {},
        EnvCredentialProvider(),
        worker_id="worker",
        transaction_db_path=tx_db,
    )
    assert first.terminal_failed == 1
    assert counters == {"step1": 1, "step2": 1, "step3": 0}
    stored = queue.get_item(item.id)
    assert stored.status is QueueStatus.FAILED
    return {
        "queue": queue,
        "item": item,
        "tx_db": tx_db,
        "counters": counters,
        "state": state,
        "builds": builds,
        "delivered_fresh": delivered_fresh,
        "build": build,
        "bound_id": stored.transaction_id,
        "first": first,
    }


def _run_bound(ctx):
    return run_queue_loop(
        ctx["queue"],
        Engine(),
        ctx["build"],
        {},
        EnvCredentialProvider(),
        worker_id="worker",
        transaction_db_path=ctx["tx_db"],
    )


def _again(ctx, *, fail_step2=False):
    ctx["state"]["fail_step2"] = fail_step2
    return _run_bound(ctx)


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-12"])
def test_requeued_run_resumes_bound_transaction_id(tmp_path, _rq_id):
    ctx = _scenario(tmp_path)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")

    _again(ctx)

    assert ctx["builds"][1] != ctx["bound_id"]
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.transaction_id == ctx["bound_id"]
    assert stored.status is QueueStatus.SUCCESSFUL
    transactions = list_transactions(ctx["tx_db"], readonly=True)
    assert [tx.id for tx in transactions] == [ctx["bound_id"]]


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-14"])
def test_fresh_attempt_reruns_failed_and_skipped_steps(tmp_path, _rq_id):
    ctx = _scenario(tmp_path)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")

    summary = _again(ctx)

    assert summary.completed == 1
    # Steps 2 and 3 each ran once in the fresh attempt (step2 total includes
    # its first-attempt failure); the whole run completes under the bound id.
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == ctx["bound_id"]
    loaded = load_transaction(ctx["bound_id"], ctx["tx_db"])
    assert loaded.status is Status.SUCCESSFUL


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-15"])
def test_fresh_attempt_does_not_rerun_successful_step(tmp_path, _rq_id):
    ctx = _scenario(tmp_path)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")

    _again(ctx)

    assert ctx["counters"]["step1"] == 1


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-16"])
def test_fresh_flag_cleared_at_transaction_started_checkpoint(tmp_path, _rq_id):
    observations = []

    def observer(queue, tx_db, item_id):
        stored = queue.get_item(item_id)
        observations.append(
            {
                "fresh_attempt": stored.fresh_attempt,
                "transaction_saved": any(
                    tx.id == stored.transaction_id
                    for tx in list_transactions(tx_db, readonly=True)
                ),
            }
        )

    ctx = _scenario(tmp_path, observer=observer)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")

    _again(ctx)

    # Second step2 execution is the fresh attempt: its transaction_started
    # checkpoint already committed, clearing the flag in that same commit.
    assert observations[1] == {"fresh_attempt": False, "transaction_saved": True}
    assert ctx["queue"].get_item(ctx["item"].id).fresh_attempt is False


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-16"])
def test_failed_first_checkpoint_leaves_fresh_flag_set(tmp_path, monkeypatch, _rq_id):
    ctx = _scenario(tmp_path)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")
    assert ctx["queue"].get_item(ctx["item"].id).fresh_attempt is True

    before = load_transaction(ctx["bound_id"], ctx["tx_db"])

    def failing_write(*args, **kwargs):
        # Runs after the real fenced save executed its claim check and
        # fresh_attempt clear UPDATE, inside the same transaction.
        raise RuntimeError("forced checkpoint failure")

    monkeypatch.setattr(
        checkpoint_module, "_write_fenced_transaction_rows", failing_write
    )

    summary = _again(ctx)

    assert summary.failed == 1
    assert ctx["counters"]["step2"] == 1  # no step ran in the fresh attempt
    assert ctx["queue"].get_item(ctx["item"].id).fresh_attempt is True
    after = load_transaction(ctx["bound_id"], ctx["tx_db"])
    assert after.status is before.status


@contextmanager
def _crashing_fenced_write(monkeypatch, *, step_name=None):
    """Crash (KeyboardInterrupt) inside the fenced save.

    step_name=None crashes on the first fenced write (the fresh attempt's
    transaction_started checkpoint, so the flag clear rolls back with it);
    otherwise crashes once on that step's step_started checkpoint. Yields
    the crashed flag dict.
    """
    original_write = checkpoint_module._write_fenced_transaction_rows
    crashed = {"done": False}

    def crashing_write(conn, transaction, **kwargs):
        last = transaction.history[-1] if transaction.history else None
        if not crashed["done"] and (
            step_name is None
            or (
                last is not None
                and last.event is HistoryEvent.STEP_STARTED
                and last.step_name == step_name
            )
        ):
            crashed["done"] = True
            raise KeyboardInterrupt
        return original_write(conn, transaction, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(
            checkpoint_module, "_write_fenced_transaction_rows", crashing_write
        )
        yield crashed


def _step_statuses(tx):
    return {step.name: step.status for step in tx.steps}


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-13"])
def test_system_failed_bound_step_reruns_on_next_run(tmp_path, _rq_id):
    # max_retries=0: the system failure settles terminally on the first run
    # (fail(retry=True) past a zero budget), leaving a FAILED bound item.
    ctx = _scenario(tmp_path, max_retries=0, step2_system=True)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")

    summary = _again(ctx)

    assert summary.completed == 1
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == ctx["bound_id"]
    assert stored.fresh_attempt is False
    assert load_transaction(ctx["bound_id"], ctx["tx_db"]).status is Status.SUCCESSFUL


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-17"])
def test_crash_before_first_checkpoint_redelivers_with_flag(tmp_path, monkeypatch, _rq_id):
    clock = _QueueClock()
    ctx = _scenario(tmp_path, max_retries=3, retry_delay=0, clock=clock)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")
    assert ctx["queue"].get_item(ctx["item"].id).fresh_attempt is True

    with _crashing_fenced_write(monkeypatch):
        with pytest.raises(KeyboardInterrupt):
            _run_bound(ctx)

    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.IN_PROGRESS
    assert stored.fresh_attempt is True
    assert ctx["counters"] == {"step1": 1, "step2": 1, "step3": 0}

    clock.advance_past_lease(ctx["queue"])
    summary = _again(ctx)

    assert summary.completed == 1
    # Delivered flagged on the crashed attempt and again on redelivery.
    assert ctx["delivered_fresh"] == [False, True, True]
    # Step2 ran exactly once in the redelivery (total 2 incl. first run).
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == ctx["bound_id"]
    assert stored.fresh_attempt is False


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-18"])
def test_crash_before_first_checkpoint_exhausted_budget_ends_failed(
    tmp_path, monkeypatch, _rq_id
):
    clock = _QueueClock()
    ctx = _scenario(tmp_path, retry_delay=0, clock=clock)
    # Business fail(retry=False) increments retry_count to the budget (1 of 1).
    assert ctx["queue"].get_item(ctx["item"].id).retry_count == 1
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed", reset_retries=False)
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.retry_count == 1 and stored.fresh_attempt is True

    with _crashing_fenced_write(monkeypatch):
        with pytest.raises(KeyboardInterrupt):
            _run_bound(ctx)

    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.IN_PROGRESS and stored.fresh_attempt is True
    assert ctx["counters"]["step2"] == 1  # step never ran in the crashed attempt

    clock.advance_past_lease(ctx["queue"])
    summary = _run_bound(ctx)

    # Stale reclaim increments retry_count past the budget (2 > 1): FAILED,
    # no delivery, so build/step never ran and the flag is kept.
    assert summary.processed == 0
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.FAILED
    assert stored.fresh_attempt is True
    assert stored.retry_count == 2
    assert ctx["counters"] == {"step1": 1, "step2": 1, "step3": 0}
    assert ctx["delivered_fresh"] == [False, True]

    # A second requeue (reset) then succeeds in running the step.
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed again")
    summary = _again(ctx)
    assert summary.completed == 1
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL and stored.fresh_attempt is False


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-19"])
def test_crash_after_first_checkpoint_redelivers_unflagged_pending_step(
    tmp_path, monkeypatch, _rq_id
):
    clock = _QueueClock()
    ctx = _scenario(tmp_path, retry_delay=0, clock=clock)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")

    with _crashing_fenced_write(monkeypatch, step_name="step2") as crashed:
        with pytest.raises(KeyboardInterrupt):
            _run_bound(ctx)

    assert crashed["done"] is True
    stored = ctx["queue"].get_item(ctx["item"].id)
    # transaction_started committed (flag cleared); step2 checkpoint rolled back.
    assert stored.status is QueueStatus.IN_PROGRESS
    assert stored.fresh_attempt is False
    assert ctx["counters"] == {"step1": 1, "step2": 1, "step3": 0}
    durable = load_transaction(ctx["bound_id"], ctx["tx_db"])
    assert _step_statuses(durable) == {
        "step1": Status.SUCCESSFUL,
        "step2": Status.PENDING,
        "step3": Status.PENDING,
    }

    clock.advance_past_lease(ctx["queue"])
    summary = _again(ctx)

    assert summary.completed == 1
    assert ctx["delivered_fresh"] == [False, True, False]
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == ctx["bound_id"]


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-20"])
def test_fresh_attempt_business_failure_again_settles_failed(tmp_path, _rq_id):
    ctx = _scenario(tmp_path)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")

    summary = _run_bound(ctx)  # fail_step2 still True: business-fails again

    assert summary.terminal_failed == 1
    # Step2 incremented once in the fresh attempt; step3 never ran.
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 0}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.FAILED
    assert stored.fresh_attempt is False
    assert stored.transaction_id == ctx["bound_id"]
    loaded = load_transaction(ctx["bound_id"], ctx["tx_db"])
    assert loaded.status is Status.FAILED
    assert _step_statuses(loaded) == {
        "step1": Status.SUCCESSFUL,
        "step2": Status.FAILED,
        "step3": Status.SKIPPED,
    }


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-21"])
def test_unflagged_redelivery_business_failure_again_is_terminal(
    tmp_path, monkeypatch, _rq_id
):
    clock = _QueueClock()
    ctx = _scenario(tmp_path, retry_delay=0, clock=clock)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")

    with _crashing_fenced_write(monkeypatch, step_name="step2") as crashed:
        with pytest.raises(KeyboardInterrupt):
            _run_bound(ctx)
    assert crashed["done"] is True

    clock.advance_past_lease(ctx["queue"])
    summary = _run_bound(ctx)  # fail_step2 still True, flag now False

    assert summary.terminal_failed == 1
    assert ctx["delivered_fresh"] == [False, True, False]
    # Step2 ran once in the redelivery and failed again; step3 not run.
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 0}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.FAILED
    assert stored.fresh_attempt is False
    loaded = load_transaction(ctx["bound_id"], ctx["tx_db"])
    assert _step_statuses(loaded) == {
        "step1": Status.SUCCESSFUL,
        "step2": Status.FAILED,
        "step3": Status.SKIPPED,
    }

    # Terminal: a further drain claims nothing and runs no step.
    assert _run_bound(ctx).processed == 0
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 0}


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-22"])
def test_no_transaction_db_ignores_fresh_flag_once(tmp_path, caplog, _rq_id):
    ctx = _scenario(tmp_path)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")
    ctx["state"]["fail_step2"] = False

    with caplog.at_level(logging.WARNING):
        summary = run_queue_loop(
            ctx["queue"],
            Engine(),
            ctx["build"],
            {},
            EnvCredentialProvider(),
            worker_id="worker",
            logger=logging.getLogger("test.requeue"),
        )

    assert summary.completed == 1
    records = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_fresh_attempt_ignored"
    ]
    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.WARNING
    assert record.queue_item_id == ctx["item"].id
    assert record.transaction_id == ctx["bound_id"]
    assert record.reason == "no transaction_db_path"
    assert record.worker_id == "worker"
    assert record.queue_reference == ctx["item"].reference

    # A new transaction ran from scratch as before; the flag is left set and
    # no new transaction was persisted under the bound database.
    assert ctx["counters"] == {"step1": 2, "step2": 2, "step3": 1}
    assert ctx["builds"][-1] != ctx["bound_id"]
    assert [tx.id for tx in list_transactions(ctx["tx_db"], readonly=True)] == [
        ctx["bound_id"]
    ]
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.fresh_attempt is True
    assert ctx["delivered_fresh"] == [False, True]


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-22-unflagged"])
def test_no_transaction_db_unflagged_item_logs_no_ignored_record(
    tmp_path, caplog, _rq_id
):
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db")})
    item = QueueItem(reference="plain-job", payload={})
    queue.add(item)
    ran = []

    def build(_item):
        class OnlyStep(Step):
            def execute(self, ctx):
                ran.append(_item.id)

        return _Tx(
            reference=_item.reference, id="plain-tx", steps=[OnlyStep("only", 1)]
        )

    with caplog.at_level(logging.WARNING):
        summary = run_queue_loop(
            queue,
            Engine(),
            build,
            {},
            EnvCredentialProvider(),
            worker_id="worker",
            logger=logging.getLogger("test.requeue"),
        )

    assert summary.completed == 1
    assert ran == [item.id]
    assert [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_fresh_attempt_ignored"
    ] == []


# -- Custom-provider (fake remote queue) fresh attempts: RQ-24..RQ-28 --------


def _run_fake(queue, build, tx_db, **kwargs):
    return run_queue_loop(
        queue,
        Engine(),
        build,
        {},
        EnvCredentialProvider(),
        worker_id="worker",
        transaction_db_path=tx_db,
        **kwargs,
    )


def _fake_scenario(tmp_path, *, queue_cls=FakeRemoteQueue):
    """First fake run: step1 ok, step2 halting business failure, step3 skipped."""
    tx_db = str(tmp_path / "transactions.db")
    counters = {"step1": 0, "step2": 0, "step3": 0}
    state = {"fail_step2": True}
    delivered_fresh: list[bool] = []
    item = QueueItem(id="fake-requeue-job", reference="fake-requeue-job", payload={})
    queue = queue_cls([item], max_retries=3)

    def build(_item):
        delivered_fresh.append(bool(getattr(_item, "fresh_attempt", False)))

        class Step1(Step):
            def execute(self, ctx):
                counters["step1"] += 1

        class Step2(Step):
            def execute(self, ctx):
                counters["step2"] += 1
                if state["fail_step2"]:
                    raise BusinessException(
                        "bad data", action=self.name, halts_remaining_steps=True
                    )

        class Step3(Step):
            def execute(self, ctx):
                counters["step3"] += 1

        return _Tx(
            reference=_item.reference,
            steps=[Step1("step1", 1), Step2("step2", 2), Step3("step3", 3)],
        )

    first = _run_fake(queue, build, tx_db)
    assert first.terminal_failed == 1
    assert counters == {"step1": 1, "step2": 1, "step3": 0}
    stored = queue.get_item(item.id)
    assert stored.status is QueueStatus.FAILED
    assert stored.transaction_id
    return {
        "queue": queue,
        "item": item,
        "tx_db": tx_db,
        "counters": counters,
        "state": state,
        "build": build,
        "delivered_fresh": delivered_fresh,
        "bound_id": stored.transaction_id,
    }


def _again_fake(ctx, *, fail_step2=False, **kwargs):
    ctx["state"]["fail_step2"] = fail_step2
    return _run_fake(ctx["queue"], ctx["build"], ctx["tx_db"], **kwargs)


def _requeue_fake(queue, item_id) -> None:
    """Stand in for a provider-side requeue of the FAILED stored item."""
    entry = queue._by_id[item_id]
    entry.item.status = QueueStatus.PENDING
    entry.item.fresh_attempt = True
    entry.item.claimed_by = ""
    entry.item.claimed_at = None
    entry.item.claim_token = ""
    entry.item.retry_count = 0
    entry.settled_token = ""
    entry.settled_outcome = None


class _ConsumeObservingQueue(FakeRemoteQueue):
    """Record the local transaction and renewal count when consume is called."""

    def __init__(self, items, **kwargs):
        super().__init__(items, **kwargs)
        self.transaction_db_path: str | None = None
        self.consume_observations: list[dict] = []

    def consume_fresh_attempt(self, item_id, *, claimed_by, claim_token):
        stored = self.get_item(item_id)
        loaded = None
        if stored is not None and stored.transaction_id and self.transaction_db_path:
            loaded = load_transaction(
                stored.transaction_id, self.transaction_db_path, readonly=True
            )
        self.consume_observations.append(
            {
                "claimed_by": claimed_by,
                "claim_token": claim_token,
                "renewals_so_far": self.call_count("renew_lease"),
                "flag_before": stored.fresh_attempt if stored is not None else None,
                "history_events": (
                    [entry.event for entry in loaded.history] if loaded else []
                ),
            }
        )
        return super().consume_fresh_attempt(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-24"])
def test_custom_consume_once_after_transaction_started_save(tmp_path, _rq_id):
    ctx = _fake_scenario(tmp_path, queue_cls=_ConsumeObservingQueue)
    queue = ctx["queue"]
    queue.transaction_db_path = ctx["tx_db"]
    _requeue_fake(queue, ctx["item"].id)
    renewals_before = queue.call_count("renew_lease")

    summary = _again_fake(ctx)

    assert summary.completed == 1
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    assert ctx["delivered_fresh"] == [False, True]
    consume_calls = queue.calls_for("consume_fresh_attempt")
    assert len(consume_calls) == 1
    assert len(queue.consume_observations) == 1
    observation = queue.consume_observations[0]
    # The transaction_started checkpoint was already saved locally...
    assert observation["history_events"][-1] is HistoryEvent.TRANSACTION_STARTED
    assert observation["flag_before"] is True
    # ...and only that checkpoint's renewal had happened: no step_started
    # renewal yet, so no step had started.
    assert observation["renewals_so_far"] == renewals_before + 1
    # The call carried the fresh attempt's claim, not the first run's.
    delivery_tokens = [
        call.claim_token for call in queue.calls_for("next_item") if call.claim_token
    ]
    assert observation["claim_token"] == delivery_tokens[-1]
    assert observation["claim_token"] != delivery_tokens[0]
    assert observation["claimed_by"] == consume_calls[0].claimed_by == "worker"
    stored = queue.get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.fresh_attempt is False
    assert stored.transaction_id == ctx["bound_id"]
    assert queue.overlapping_calls == 0


@pytest.mark.parametrize(
    "applied,expected_fresh",
    [
        pytest.param(False, [False, True, True], id="RQ-25-not-applied"),
        pytest.param(True, [False, True, False], id="RQ-25-applied"),
    ],
)
def test_custom_consume_lost_reply_redelivery(tmp_path, applied, expected_fresh):
    ctx = _fake_scenario(tmp_path)
    queue = ctx["queue"]
    _requeue_fake(queue, ctx["item"].id)
    queue.fail_next(
        "consume_fresh_attempt", RuntimeError("consume reply lost"), applied=applied
    )

    summary = _again_fake(ctx)

    assert summary.processed == 2
    assert summary.retry_scheduled == 1
    assert summary.completed == 1
    assert ctx["delivered_fresh"] == expected_fresh
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    consume_calls = queue.calls_for("consume_fresh_attempt")
    if applied:
        # Applied before the reply was lost: redelivery is unflagged, so
        # consume is not called again; the step runs from persisted pending.
        assert len(consume_calls) == 1
    else:
        # Not applied: redelivery still carries the flag and consumes again
        # under the new claim before the step runs.
        assert len(consume_calls) == 2
        assert consume_calls[0].claim_token != consume_calls[1].claim_token
        delivery_tokens = [
            call.claim_token
            for call in queue.calls_for("next_item")
            if call.claim_token
        ]
        assert consume_calls[1].claim_token == delivery_tokens[-1]
    stored = queue.get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.fresh_attempt is False
    assert stored.transaction_id == ctx["bound_id"]
    assert queue.overlapping_calls == 0


class _NoConsumeFakeQueue(FakeRemoteQueue):
    consume_fresh_attempt = None  # type: ignore[assignment]  # RQ-26 provider without the method


@pytest.mark.parametrize(
    "configured_retry",
    [
        pytest.param(False, id="RQ-26"),
        pytest.param(True, id="RQ-26-configured-retry"),
    ],
)
def test_provider_without_consume_ignores_fresh_flag(
    tmp_path, caplog, configured_retry
):
    ctx = _fake_scenario(tmp_path, queue_cls=_NoConsumeFakeQueue)
    queue = ctx["queue"]
    _requeue_fake(queue, ctx["item"].id)

    stop_event = threading.Event()

    def after_item(_item, _transaction, _error):
        stop_event.set()

    with caplog.at_level(logging.WARNING):
        ctx["state"]["fail_step2"] = True
        summary = _run_fake(
            queue,
            ctx["build"],
            ctx["tx_db"],
            logger=logging.getLogger("test.requeue.fake"),
            retry_business_failures=configured_retry,
            after_item=after_item,
            stop_event=stop_event,
        )

    records = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_fresh_attempt_ignored"
    ]
    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.WARNING
    assert record.queue_item_id == ctx["item"].id
    assert record.queue_reference == ctx["item"].reference
    assert record.transaction_id == ctx["bound_id"]
    assert record.reason == "provider has no consume_fresh_attempt"
    assert record.worker_id == "worker"

    # Resumed with the configured policy: with retry_business_failures off
    # the business-failed step stays failed untouched and settles terminally;
    # with it on, the step re-executes under that policy, fails again, and
    # the item is retry-scheduled. Either way the flag remains, unconsumed.
    # The drain stops after one item so the single-attempt outcome is pinned.
    if configured_retry:
        assert summary.retry_scheduled == 1
    else:
        assert summary.terminal_failed == 1
    assert ctx["counters"] == {
        "step1": 1,
        "step2": 2 if configured_retry else 1,
        "step3": 0,
    }
    assert ctx["delivered_fresh"] == [False, True]
    stored = queue.get_item(ctx["item"].id)
    assert stored.status is (
        QueueStatus.PENDING if configured_retry else QueueStatus.FAILED
    )
    assert stored.fresh_attempt is True
    assert stored.transaction_id == ctx["bound_id"]
    loaded = load_transaction(ctx["bound_id"], ctx["tx_db"])
    assert _step_statuses(loaded) == {
        "step1": Status.SUCCESSFUL,
        "step2": Status.FAILED,
        "step3": Status.SKIPPED,
    }


@pytest.mark.parametrize(
    "error_type",
    [
        pytest.param(QueueLeaseLostError, id="RQ-27-lease-lost"),
        pytest.param(TransactionFenceError, id="RQ-27-fence"),
        pytest.param(MemoryError, id="RQ-27-memory-error"),
        pytest.param(RuntimeError, id="RQ-27-runtime-error"),
    ],
)
def test_custom_consume_error_policy(tmp_path, error_type):
    ctx = _fake_scenario(tmp_path)
    queue = ctx["queue"]
    _requeue_fake(queue, ctx["item"].id)
    queue.clear_calls()
    error = error_type("consume unavailable")
    queue.fail_next("consume_fresh_attempt", error, applied=False)
    stop_event = threading.Event()

    def after_item(_item, _transaction, _error):
        stop_event.set()

    if error_type is MemoryError:
        with pytest.raises(MemoryError) as excinfo:
            _again_fake(ctx, after_item=after_item, stop_event=stop_event)
        assert excinfo.value is error
        summary = None
    else:
        summary = _again_fake(ctx, after_item=after_item, stop_event=stop_event)

    # No step ran in the fresh attempt and consume was called exactly once.
    assert ctx["counters"] == {"step1": 1, "step2": 1, "step3": 0}
    assert queue.call_count("consume_fresh_attempt") == 1
    stored = queue.get_item(ctx["item"].id)
    if error_type is RuntimeError:
        # Wrapped as a checkpoint error: the item is failed with retry.
        assert summary.processed == 1
        assert summary.retry_scheduled == 1
        fail_calls = queue.calls_for("fail")
        assert len(fail_calls) == 1
        assert fail_calls[0].retry is True
        assert stored.status is QueueStatus.PENDING
        assert stored.fresh_attempt is True
    else:
        # Lease/fence (and unwrapped MemoryError): lease-lost path, no settle.
        assert stored.status is QueueStatus.IN_PROGRESS
        assert stored.fresh_attempt is True
        assert queue.call_count("fail") == 0
        assert queue.call_count("complete") == 0
        if summary is not None:
            assert summary.processed == 1
            assert summary.failed == 1
            assert summary.lease_lost == 1
            assert summary.completed == 0
    assert queue.overlapping_calls == 0


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-28"])
def test_sqlite_consume_fresh_attempt_current_claim_and_repeat(tmp_path, _rq_id):
    queue = SqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0, "max_retries": 3}
    )
    item = QueueItem(reference="consume-job", payload={}, fresh_attempt=True)
    queue.add(item)

    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.fresh_attempt is True

    queue.consume_fresh_attempt(
        claimed.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )
    assert queue.get_item(item.id).fresh_attempt is False

    # A repeated call with the same current claim succeeds.
    queue.consume_fresh_attempt(
        claimed.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
    )
    assert queue.get_item(item.id).fresh_attempt is False


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-28-stale-claim"])
def test_sqlite_consume_fresh_attempt_stale_claim_keeps_flag(tmp_path, _rq_id):
    queue = SqliteQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0, "max_retries": 3}
    )
    item = QueueItem(reference="consume-stale-job", payload={}, fresh_attempt=True)
    queue.add(item)

    stale = queue.next_item("worker")
    assert stale is not None and stale.fresh_attempt is True
    queue.fail(
        stale.id,
        retry=True,
        claimed_by=stale.claimed_by,
        claim_token=stale.claim_token,
    )
    current = queue.next_item("worker")
    assert current is not None and current.fresh_attempt is True
    assert current.claim_token != stale.claim_token

    with pytest.raises(QueueLeaseLostError):
        queue.consume_fresh_attempt(
            stale.id, claimed_by=stale.claimed_by, claim_token=stale.claim_token
        )
    assert queue.get_item(item.id).fresh_attempt is True

    # The current token under a different claimant is likewise refused.
    with pytest.raises(QueueLeaseLostError):
        queue.consume_fresh_attempt(
            current.id, claimed_by="other-worker", claim_token=current.claim_token
        )
    assert queue.get_item(item.id).fresh_attempt is True

    queue.consume_fresh_attempt(
        current.id, claimed_by=current.claimed_by, claim_token=current.claim_token
    )
    assert queue.get_item(item.id).fresh_attempt is False


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-24-gate-renewal"])
def test_consume_not_called_when_started_renewal_fails(tmp_path, _rq_id):
    ctx = _fake_scenario(tmp_path)
    queue = ctx["queue"]
    _requeue_fake(queue, ctx["item"].id)
    queue.clear_calls()
    queue.fail_next(
        "renew_lease", QueueLeaseLostError("claim superseded"), applied=False
    )
    stop_event = threading.Event()

    def after_item(_item, _transaction, _error):
        stop_event.set()

    summary = _again_fake(ctx, after_item=after_item, stop_event=stop_event)

    assert queue.call_count("consume_fresh_attempt") == 0
    assert ctx["counters"] == {"step1": 1, "step2": 1, "step3": 0}
    assert summary.lease_lost == 1
    stored = queue.get_item(ctx["item"].id)
    assert stored.status is QueueStatus.IN_PROGRESS
    assert stored.fresh_attempt is True


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-24-gate-save"])
def test_consume_not_called_when_started_save_fails(tmp_path, monkeypatch, _rq_id):
    ctx = _fake_scenario(tmp_path)
    queue = ctx["queue"]
    _requeue_fake(queue, ctx["item"].id)
    queue.clear_calls()
    stop_event = threading.Event()

    def failing_save(*args, **kwargs):
        raise RuntimeError("local checkpoint save failed")

    def after_item(_item, _transaction, _error):
        stop_event.set()

    monkeypatch.setattr(
        runner_module, "_save_local_transaction_fenced", failing_save
    )
    ctx["state"]["fail_step2"] = False
    summary = _run_fake(
        queue,
        ctx["build"],
        ctx["tx_db"],
        after_item=after_item,
        stop_event=stop_event,
    )

    assert queue.call_count("consume_fresh_attempt") == 0
    assert ctx["counters"] == {"step1": 1, "step2": 1, "step3": 0}
    assert summary.retry_scheduled == 1
    stored = queue.get_item(ctx["item"].id)
    assert stored.status is QueueStatus.PENDING
    assert stored.fresh_attempt is True


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-27-applied-memory-error"])
def test_applied_memory_error_redelivers_unflagged_without_reconsume(tmp_path, _rq_id):
    ctx = _fake_scenario(tmp_path)
    queue = ctx["queue"]
    _requeue_fake(queue, ctx["item"].id)
    queue.clear_calls()
    error = MemoryError("consume reply lost after apply")
    queue.fail_next("consume_fresh_attempt", error, applied=True)

    with pytest.raises(MemoryError) as excinfo:
        _again_fake(ctx)
    assert excinfo.value is error
    assert queue.call_count("consume_fresh_attempt") == 1
    assert queue.get_item(ctx["item"].id).fresh_attempt is False

    # The unwrapped error left the claim unsettled; expire it for redelivery.
    queue.expire_claim(ctx["item"].id)
    summary = _again_fake(ctx)

    assert summary.completed == 1
    assert queue.call_count("consume_fresh_attempt") == 1
    assert ctx["delivered_fresh"] == [False, True, False]
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    stored = queue.get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == ctx["bound_id"]
    assert queue.overlapping_calls == 0


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-21-already-successful"])
def test_fresh_flag_on_already_successful_transaction_is_left_behind(tmp_path, _rq_id):
    ctx = _scenario(tmp_path)
    ctx["queue"].requeue(ctx["item"].id, reason="upstream fixed")
    assert _again(ctx).completed == 1
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}

    # Provider-side oddity: a flagged redelivery bound to a SUCCESSFUL tx.
    with closing(sqlite3.connect(ctx["queue"].db_path)) as conn, conn:
        conn.execute(
            "UPDATE queue_items SET status = 'pending', fresh_attempt = 1 WHERE id = ?",
            (ctx["item"].id,),
        )

    summary = _again(ctx)

    assert summary.completed == 1
    assert ctx["counters"] == {"step1": 1, "step2": 2, "step3": 1}
    stored = ctx["queue"].get_item(ctx["item"].id)
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.fresh_attempt is True


def _unbound_fresh_build(counters, delivered_fresh):
    def build(_item):
        delivered_fresh.append(bool(getattr(_item, "fresh_attempt", False)))

        class S1(Step):
            def execute(self, ctx):
                counters["s1"] += 1

        class S2(Step):
            def execute(self, ctx):
                counters["s2"] += 1
                raise BusinessException("bad data", action=self.name)

        class S3(Step):
            def execute(self, ctx):
                counters["s3"] += 1
                raise SystemException("temporary failure", action=self.name)

        return _Tx(
            reference=_item.reference,
            steps=[S1("s1", 1), S2("s2", 2), S3("s3", 3)],
        )

    return build


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-24-unbound"])
def test_flagged_unbound_custom_item_consumed_in_first_attempt(tmp_path, _rq_id):
    item = QueueItem(
        id="unbound-fresh", reference="unbound-fresh", payload={}, fresh_attempt=True
    )
    queue = FakeRemoteQueue([item], max_retries=1)
    counters = {"s1": 0, "s2": 0, "s3": 0}
    delivered_fresh: list[bool] = []

    summary = _run_fake(
        queue,
        _unbound_fresh_build(counters, delivered_fresh),
        str(tmp_path / "transactions.db"),
    )

    # Attempt 1 consumes the flag at its transaction_started checkpoint, so
    # attempt 2 resumes under the configured policy (retry_business_failures
    # off): s2 is not re-run, s3 retries once and the item ends FAILED.
    assert summary.terminal_failed == 1
    assert counters == {"s1": 1, "s2": 1, "s3": 2}
    assert delivered_fresh == [True, False]
    consume_calls = queue.calls_for("consume_fresh_attempt")
    assert len(consume_calls) == 1
    delivery_tokens = [
        call.claim_token for call in queue.calls_for("next_item") if call.claim_token
    ]
    assert consume_calls[0].claim_token == delivery_tokens[0]
    stored = queue.get_item(item.id)
    assert stored.status is QueueStatus.FAILED
    assert stored.fresh_attempt is False
    assert stored.transaction_id


@pytest.mark.parametrize("_rq_id", [0], ids=["RQ-26-unbound"])
def test_flagged_unbound_item_without_consume_logs_ignored_per_attempt(
    tmp_path, caplog, _rq_id
):
    item = QueueItem(
        id="unbound-no-consume",
        reference="unbound-no-consume",
        payload={},
        fresh_attempt=True,
    )
    queue = _NoConsumeFakeQueue([item], max_retries=1)
    counters = {"s1": 0, "s2": 0, "s3": 0}
    delivered_fresh: list[bool] = []

    with caplog.at_level(logging.WARNING):
        summary = _run_fake(
            queue,
            _unbound_fresh_build(counters, delivered_fresh),
            str(tmp_path / "transactions.db"),
            logger=logging.getLogger("test.requeue.fake"),
        )

    assert summary.terminal_failed == 1
    assert counters == {"s1": 1, "s2": 1, "s3": 2}
    assert delivered_fresh == [True, True]
    records = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "queue_fresh_attempt_ignored"
    ]
    assert len(records) == 2
    assert all(
        record.reason == "provider has no consume_fresh_attempt"
        for record in records
    )
    stored = queue.get_item(item.id)
    assert stored.status is QueueStatus.FAILED
    assert stored.fresh_attempt is True
