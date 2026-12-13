"""Runner resume of a requeued item's bound transaction (fresh_attempt)."""

import logging
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

import rpacore._queue_checkpoint as checkpoint_module
from rpacore import (
    BusinessException,
    Engine,
    EnvCredentialProvider,
    QueueItem,
    QueueStatus,
    SqliteQueue,
    Step,
    SystemException,
    load_transaction,
    run_queue_loop,
)
from rpacore.persistence import list_transactions
from rpacore.status import Status
from rpacore.transaction import HistoryEvent
from rpacore.transaction import Transaction as _Transaction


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
