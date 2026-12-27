"""Out-of-memory while deciding a retry after a failed checkpoint stops the worker."""

from __future__ import annotations

import sqlite3

import pytest

import rpacore.runner as runner_module
from rpacore import run_queue_worker
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.queue import QueueItem, SqliteQueue
from rpacore.runner import run_queue_loop
from rpacore.step import Step
from rpacore.transaction import HistoryEvent, Transaction
from tests.fake_remote_queue import FakeRemoteQueue


class _RecordingStep(Step):
    def __init__(self, ran: list[str]) -> None:
        super().__init__("work", 1)
        self._ran = ran

    def execute(self, ctx: ProcessContext) -> None:
        self._ran.append(self.name)


def _build(ran: list[str]):
    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[_RecordingStep(ran)],
            definition_identity="tests.checkpoint-memory/v1",
        )

    return build


@pytest.fixture(params=["custom", "sqlite"])
def provider(request, tmp_path):
    """Return the queue, its terminal calls, and how to make the item due again."""
    item = QueueItem(id="A", reference="ref-A", payload={})
    queue_path = tmp_path / "queue.db"
    if request.param == "custom":
        queue = FakeRemoteQueue([item])

        def expire() -> None:
            queue.expire_claim("A")

        save_name = "_save_local_transaction_fenced"
    else:
        queue = SqliteQueue({"db_path": str(queue_path), "retry_delay": 0})
        queue.add(item)

        def expire() -> None:
            conn = sqlite3.connect(queue_path)
            try:
                with conn:
                    conn.execute(
                        "UPDATE queue_items SET claimed_at = ?",
                        ("2000-01-01T00:00:00+00:00",),
                    )
            finally:
                conn.close()

        save_name = "_save_queue_transaction_fenced"

    calls: list[str] = []
    complete, fail = queue.complete, queue.fail

    def record_complete(item_id, **kwargs):
        calls.append("complete")
        return complete(item_id, **kwargs)

    def record_fail(item_id, **kwargs):
        calls.append("fail")
        return fail(item_id, **kwargs)

    queue.complete = record_complete
    queue.fail = record_fail
    return queue, calls, expire, save_name


def _run(runner, queue, ran: list[str], tmp_path):
    kwargs = {}
    if runner is run_queue_worker:
        kwargs = {"max_items": 1, "poll_interval": 0.01}
    return runner(
        queue,
        Engine(),
        _build(ran),
        {},
        EnvCredentialProvider(),
        worker_id="worker-1",
        transaction_db_path=str(tmp_path / "transactions.db"),
        **kwargs,
    )


def _break_checkpoint(
    monkeypatch, save_name: str, reload_error: BaseException, *, later_saves_fail: bool = False
) -> None:
    """Fail the save that publishes the finished step, then fail the reload."""
    save = getattr(runner_module, save_name)
    broken: list[bool] = []

    def failing_save(transaction, **kwargs):
        finished = bool(transaction.history) and (
            transaction.history[-1].event == HistoryEvent.STEP_SUCCEEDED
        )
        if (finished and not broken) or (broken and later_saves_fail):
            broken.append(True)
            raise sqlite3.OperationalError("disk I/O error")
        return save(transaction, **kwargs)

    def failing_load(*args, **kwargs):
        raise reload_error

    monkeypatch.setattr(runner_module, save_name, failing_save)
    monkeypatch.setattr(runner_module, "load_transaction", failing_load)


@pytest.mark.parametrize("runner", [run_queue_loop, run_queue_worker])
def test_memory_error_leaves_the_runner_without_a_queue_call(
    provider, runner, tmp_path, monkeypatch
) -> None:
    queue, calls, _expire, save_name = provider
    error = MemoryError("reload")
    _break_checkpoint(monkeypatch, save_name, error)
    ran: list[str] = []

    with pytest.raises(MemoryError) as raised:
        _run(runner, queue, ran, tmp_path)

    assert raised.value is error
    assert ran == ["work"]
    assert calls == []


@pytest.mark.parametrize(
    ("later_saves_fail", "expected_ran"),
    [(False, ["work"]), (True, ["work", "work"])],
    ids=["interruption-saved", "interruption-not-saved"],
)
def test_reclaimed_item_repeats_the_step_only_if_it_was_never_saved(
    provider, later_saves_fail, expected_ran, tmp_path, monkeypatch
) -> None:
    queue, calls, expire, save_name = provider
    ran: list[str] = []
    with monkeypatch.context() as broken:
        _break_checkpoint(
            broken, save_name, MemoryError("reload"), later_saves_fail=later_saves_fail
        )
        with pytest.raises(MemoryError):
            _run(run_queue_loop, queue, ran, tmp_path)

    expire()
    summary = _run(run_queue_loop, queue, ran, tmp_path)

    assert summary.completed == 1
    assert calls == ["complete"]
    assert ran == expected_ran


def test_other_reload_error_still_decides_the_retry_from_memory(
    provider, tmp_path, monkeypatch
) -> None:
    queue, calls, _expire, save_name = provider
    _break_checkpoint(monkeypatch, save_name, RuntimeError("reload"))
    errors: list[Exception] = []

    summary = run_queue_worker(
        queue,
        Engine(),
        _build([]),
        {},
        EnvCredentialProvider(),
        worker_id="worker-1",
        transaction_db_path=str(tmp_path / "transactions.db"),
        after_item=lambda item, transaction, error: errors.append(error),
        max_items=1,
        poll_interval=0.01,
    )

    assert summary.retry_scheduled == 1
    assert calls == ["fail"]
    assert "disk I/O error" in str(errors[0])
