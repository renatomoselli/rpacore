"""Runner resume of a requeued item's bound transaction (fresh_attempt)."""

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
    load_transaction,
    run_queue_loop,
)
from rpacore.persistence import list_transactions
from rpacore.status import Status
from rpacore.transaction import Transaction as _Transaction


class _Tx(_Transaction):
    """Test transaction with an explicit automation identity, as in test_runner."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("definition_identity", "tests.requeue/v1")
        super().__init__(*args, **kwargs)


def _scenario(tmp_path, *, observer=None):
    """First run: step1 ok, step2 halting business failure, step3 skipped."""
    queue = SqliteQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "max_retries": 1,
            # Default retry_delay: a checkpoint-failed fresh attempt is
            # rescheduled into the future, so one drain makes one attempt.
        }
    )
    tx_db = str(tmp_path / "transactions.db")
    counters = {"step1": 0, "step2": 0, "step3": 0}
    state = {"fail_step2": True}
    builds: list[str] = []
    item = QueueItem(reference="requeue-job", payload={})
    queue.add(item)

    def build(_item):
        class Step1(Step):
            def execute(self, ctx):
                counters["step1"] += 1

        class Step2(Step):
            def execute(self, ctx):
                counters["step2"] += 1
                if observer is not None:
                    observer(queue, tx_db, item.id)
                if state["fail_step2"]:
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
        "build": build,
        "bound_id": stored.transaction_id,
        "first": first,
    }


def _again(ctx):
    ctx["state"]["fail_step2"] = False
    return run_queue_loop(
        ctx["queue"],
        Engine(),
        ctx["build"],
        {},
        EnvCredentialProvider(),
        worker_id="worker",
        transaction_db_path=ctx["tx_db"],
    )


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
