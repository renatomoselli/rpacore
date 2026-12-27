"""A queue item never finishes on another item's saved transaction."""

from __future__ import annotations

import sqlite3

import pytest

from rpacore.context import ProcessContext
from rpacore.exceptions import SystemException
from rpacore.persistence import (
    iter_transactions,
    list_transactions,
    load_transaction,
    query_transactions,
    save_transaction,
)
from rpacore import run_queue_worker
from rpacore.queue import QueueItem, QueueStatus, SqliteQueue
from rpacore.runner import run_queue_loop
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import Transaction
from tests.fake_remote_queue import FakeRemoteQueue
from tests.runner_helpers import record_transitions, run_runner
from tests.test_persistence import transaction_storage_snapshot


_IDENTITY = "tests.item-ownership/v1"
_TRANSACTION_ID = "shared-transaction"


class _RecordingStep(Step):
    def __init__(self, ran: list[str], *, fails: bool = False) -> None:
        super().__init__("work", 1)
        self._ran = ran
        self._fails = fails

    def execute(self, ctx: ProcessContext) -> None:
        self._ran.append(ctx.transaction.reference)
        if self._fails:
            raise SystemException("boom")


def _build(ran: list[str], *, fails: bool = False):
    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[_RecordingStep(ran, fails=fails)],
            definition_identity=_IDENTITY,
        )

    return build


def _item(item_id, *, transaction_id: str = "") -> QueueItem:
    return QueueItem(
        id=item_id,
        reference=f"ref-{item_id}",
        payload={},
        transaction_id=transaction_id,
    )


def _stored_owner(db_path) -> str:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(
            "SELECT queue_item_id FROM transactions WHERE id = ?", (_TRANSACTION_ID,)
        ).fetchone()[0]
    finally:
        conn.close()


def _set_stored_owner(db_path, owner: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        with conn:
            conn.execute(
                "UPDATE transactions SET queue_item_id = ? WHERE id = ?",
                (owner, _TRANSACTION_ID),
            )
    finally:
        conn.close()


def _save_owned_transaction(db_path, status: Status, *, owner: str) -> None:
    transaction = Transaction(
        reference="ref-A",
        steps=[_RecordingStep([])],
        definition_identity=_IDENTITY,
        id=_TRANSACTION_ID,
    )
    if status is not Status.PENDING:
        transaction.status = status
        transaction.steps[0].status = status
    save_transaction(transaction, str(db_path))
    _set_stored_owner(db_path, owner)


@pytest.fixture(params=["custom", "sqlite-separate", "sqlite-shared"])
def provider(request, tmp_path):
    """Return ``(make_queue, db_path)`` for each supported queue arrangement."""
    db_path = tmp_path / "transactions.db"
    queue_path = db_path if request.param == "sqlite-shared" else tmp_path / "queue.db"

    def make_queue(item: QueueItem):
        if request.param == "custom":
            return FakeRemoteQueue([item])
        queue = SqliteQueue({"db_path": str(queue_path)})
        queue.add(item)
        return queue

    return make_queue, db_path


@pytest.mark.parametrize("runner", [run_queue_loop, run_queue_worker])
@pytest.mark.parametrize(
    "status", [Status.SUCCESSFUL, Status.FAILED, Status.IN_PROGRESS]
)
def test_another_items_transaction_is_refused_and_left_unchanged(
    provider, runner, status
) -> None:
    make_queue, db_path = provider
    _save_owned_transaction(db_path, status, owner="A")
    queue = make_queue(_item("B", transaction_id=_TRANSACTION_ID))
    calls = record_transitions(queue)
    before = transaction_storage_snapshot(str(db_path), _TRANSACTION_ID)
    ran: list[str] = []
    errors: list[Exception] = []

    summary = run_runner(
        runner,
        queue,
        _build(ran),
        db_path,
        after_item=lambda item, transaction, error: errors.append(error),
    )

    assert ran == []
    assert calls == [("fail", False)]
    assert summary.completed == 0
    assert str(errors[0]) == (
        "Queue item 'B' is bound to transaction 'shared-transaction', but it cannot "
        "be resumed: the transaction belongs to queue item 'A'"
    )
    assert transaction_storage_snapshot(str(db_path), _TRANSACTION_ID) == before


def test_integer_item_id_resumes_the_transaction_stored_under_its_text(
    tmp_path
) -> None:
    db_path = tmp_path / "transactions.db"
    _save_owned_transaction(db_path, Status.PENDING, owner="5")
    queue = FakeRemoteQueue([_item(5, transaction_id=_TRANSACTION_ID)])
    calls = record_transitions(queue)
    ran: list[str] = []

    run_runner(run_queue_loop, queue, _build(ran), db_path)

    assert ran == ["ref-A"]
    assert calls == [("complete", None)]


@pytest.mark.parametrize(
    ("status", "expected_ran", "expected_owner"),
    [(Status.PENDING, ["ref-A"], "B"), (Status.SUCCESSFUL, [], "")],
)
def test_transaction_without_an_owner_resumes_as_before(
    provider, status, expected_ran, expected_owner
) -> None:
    make_queue, db_path = provider
    _save_owned_transaction(db_path, status, owner="")
    queue = make_queue(_item("B", transaction_id=_TRANSACTION_ID))
    calls = record_transitions(queue)
    ran: list[str] = []

    run_runner(run_queue_loop, queue, _build(ran), db_path)

    assert ran == expected_ran
    assert calls == [("complete", None)]
    assert _stored_owner(db_path) == expected_owner


def test_requeued_item_resumes_its_own_transaction(tmp_path) -> None:
    db_path = tmp_path / "transactions.db"
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "max_retries": 0})
    queue.add(_item("A"))
    ran: list[str] = []
    run_runner(run_queue_loop, queue, _build(ran, fails=True), db_path)
    failed = queue.list_items(statuses=[QueueStatus.FAILED])[0]

    queue.requeue("A", reason="fixed")
    summary = run_runner(run_queue_loop, queue, _build(ran), db_path)

    assert summary.completed == 1
    assert ran == ["ref-A", "ref-A"]
    assert queue.list_items()[0].transaction_id == failed.transaction_id


def test_public_loads_return_owned_and_unowned_transactions_alike(tmp_path) -> None:
    db_path = str(tmp_path / "transactions.db")
    _save_owned_transaction(db_path, Status.SUCCESSFUL, owner="")

    def results():
        return [
            load_transaction(_TRANSACTION_ID, db_path),
            *list_transactions(db_path),
            *iter_transactions(db_path),
        ], query_transactions(db_path)

    loaded, page = results()
    _set_stored_owner(db_path, "A")
    owned_loaded, owned_page = results()

    assert [(t.id, t.status, t.reference) for t in owned_loaded] == [
        (t.id, t.status, t.reference) for t in loaded
    ]
    assert len(owned_loaded) == 3
    assert owned_page == page
