"""Tests for custom queue providers with local transaction checkpoints."""

from __future__ import annotations

import copy
import sqlite3
import threading
import time

import pytest

import rpacore.runner as runner_module
from rpacore._queue_checkpoint import _save_local_transaction_fenced
from rpacore.context import ProcessContext
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.exceptions import (
    BusinessException,
    ExecutionValidationError,
    SystemException,
)
from rpacore.persistence import list_transactions, load_transaction, save_transaction
from rpacore.queue import QueueItem, QueueLeaseLostError, QueueStatus, SqliteQueue
from rpacore.runner import run_queue_loop
from rpacore.serialization import serialize_transaction
from rpacore.status import Status
from rpacore.step import Step
from rpacore.transaction import HistoryEvent, Transaction
from tests.fake_remote_queue import FakeRemoteQueue
from tests.test_persistence import transaction_storage_snapshot


_IDENTITY = "tests.custom-provider/v1"
_CREDS = EnvCredentialProvider()


class _EffectStep(Step):
    def __init__(
        self,
        name: str,
        order: int,
        effects: list[str],
        *,
        events: list | None = None,
        delay: float = 0.0,
        attempts: dict[str, int] | None = None,
        die_on_first_attempt: bool = False,
        die_after_effect: bool = False,
    ) -> None:
        super().__init__(name, order)
        self._effects = effects
        self._events = events
        self._delay = delay
        self._attempts = attempts
        self._die_on_first_attempt = die_on_first_attempt
        self._die_after_effect = die_after_effect

    def execute(self, ctx: ProcessContext) -> None:
        if self._delay:
            time.sleep(self._delay)
        dies = False
        if self._attempts is not None:
            self._attempts[self.name] = self._attempts.get(self.name, 0) + 1
            dies = self._die_on_first_attempt and self._attempts[self.name] == 1
        if dies and not self._die_after_effect:
            raise KeyboardInterrupt
        self._effects.append(self.name)
        if self._events is not None:
            self._events.append(("step", self.name))
        ctx.state[self.name] = "done"
        if dies and self._die_after_effect:
            raise KeyboardInterrupt


def _item(reference: str, *, transaction_id: str = "") -> QueueItem:
    return QueueItem(
        id=reference,
        reference=reference,
        payload={},
        transaction_id=transaction_id,
    )


def _build(
    effects: list[str],
    *,
    builds: list[str] | None = None,
    events: list | None = None,
    transaction_id: str | None = None,
    step_names: tuple[str, ...] = ("step-1",),
    delay: float = 0.0,
    attempts: dict[str, int] | None = None,
    dying_name: str | None = None,
    after_effect: bool = False,
):
    def build(item: QueueItem) -> Transaction:
        if builds is not None:
            builds.append(item.id)
        return Transaction(
            reference=item.reference,
            steps=[
                _EffectStep(
                    name,
                    index,
                    effects,
                    events=events,
                    delay=delay,
                    attempts=attempts if name == dying_name else None,
                    die_on_first_attempt=name == dying_name,
                    die_after_effect=after_effect if name == dying_name else False,
                )
                for index, name in enumerate(step_names, 1)
            ],
            definition_identity=_IDENTITY,
            **({"id": transaction_id} if transaction_id is not None else {}),
        )

    return build


def _run(queue, build, db_path, **kwargs):
    return run_queue_loop(
        queue=queue,
        engine=Engine(),
        build_transaction=build,
        config={},
        credentials=_CREDS,
        worker_id="worker-1",
        transaction_db_path=str(db_path),
        **kwargs,
    )


def _assert_no_overlap(queue: FakeRemoteQueue) -> None:
    assert queue.overlapping_calls == 0


def _assert_lease_lost_stop(summary, queue: FakeRemoteQueue, after_items: list) -> None:
    assert summary.processed == 1
    assert summary.failed == 1
    assert summary.lease_lost == 1
    assert summary.completed == 0
    assert after_items == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "missing",
    [
        ("next_item",),
        ("bind_transaction",),
        ("renew_lease",),
        ("complete",),
        ("fail",),
        ("next_item", "fail"),
    ],
    ids=[
        "[LCKP-02-missing-next_item]",
        "[LCKP-02-missing-bind_transaction]",
        "[LCKP-02-missing-renew_lease]",
        "[LCKP-02-missing-complete]",
        "[LCKP-02-missing-fail]",
        "[LCKP-02-missing-two]",
    ],
)
def test_LCKP_02_incomplete_provider_is_refused_before_db_or_claim(
    tmp_path, missing
) -> None:
    queue = FakeRemoteQueue([_item("incomplete")])
    for name in missing:
        setattr(queue, name, None)
    builds: list[str] = []
    db_path = tmp_path / "transactions.db"

    with pytest.raises(TypeError) as excinfo:
        _run(queue, _build([], builds=builds), db_path)

    found = set(str(excinfo.value).split("missing:")[1].strip().split(", "))
    assert found == set(missing)
    assert not db_path.exists()
    assert queue.calls == []
    assert builds == []
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-02]")]
)
def test_LCKP_02_provider_without_add_is_accepted(tmp_path, _lckp_case) -> None:
    class _NoAddQueue(FakeRemoteQueue):
        add = None  # type: ignore[assignment]

    queue = _NoAddQueue([_item("no-add")])
    effects: list[str] = []

    summary = _run(queue, _build(effects), tmp_path / "transactions.db")

    assert summary.completed == 1
    assert effects == ["step-1"]
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-01]")]
)
def test_LCKP_01_custom_provider_saves_and_completes(tmp_path, monkeypatch, _lckp_case) -> None:
    real_local_save = runner_module._save_local_transaction_fenced
    local_saves: list[int] = []

    def counting_local_save(transaction, **kwargs):
        local_saves.append(kwargs["expected_revision"])
        return real_local_save(transaction, **kwargs)

    monkeypatch.setattr(runner_module, "_save_local_transaction_fenced", counting_local_save)

    effects: list[str] = []
    queue = FakeRemoteQueue([_item("custom-1")])
    db_path = tmp_path / "transactions.db"

    summary = _run(
        queue,
        _build(effects, step_names=("step-1", "step-2", "step-3")),
        db_path,
    )

    assert summary.completed == 1
    assert summary.failed == 0
    assert effects == ["step-1", "step-2", "step-3"]
    stored = queue.get_item("custom-1")
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL
    loaded = load_transaction(stored.transaction_id, str(db_path), readonly=True)
    assert loaded.status is Status.SUCCESSFUL
    assert loaded.state == {"step-1": "done", "step-2": "done", "step-3": "done"}
    assert [entry.event for entry in loaded.history] == [
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
        HistoryEvent.TRANSACTION_COMPLETED,
    ]
    # One initial save plus one save at every engine checkpoint.
    assert len(local_saves) == len(loaded.history) + 1
    complete_calls = queue.calls_for("complete")
    assert len(complete_calls) == 1
    claim_tokens = {call.claim_token for call in queue.calls_for("next_item")}
    assert complete_calls[0].claim_token in claim_tokens
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-03]")]
)
def test_LCKP_03_pending_row_exists_at_bind_before_first_step(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    events: list = []
    observations: list[dict] = []

    class _ObservingQueue(FakeRemoteQueue):
        def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
            loaded = load_transaction(transaction_id, str(db_path), readonly=True)
            observations.append(
                {
                    "item_id": item_id,
                    "transaction_id": transaction_id,
                    "claimed_by": claimed_by,
                    "claim_token": claim_token,
                    "status": loaded.status,
                    "history": list(loaded.history),
                    "effects_at_bind": list(effects),
                }
            )
            events.append("bind")
            return super().bind_transaction(
                item_id,
                transaction_id,
                claimed_by=claimed_by,
                claim_token=claim_token,
            )

    queue = _ObservingQueue([_item("ordered-bind")])
    summary = _run(queue, _build(effects, events=events), db_path)

    assert summary.completed == 1
    assert len(observations) == 1
    observation = observations[0]
    assert observation["item_id"] == "ordered-bind"
    assert observation["claimed_by"] == "worker-1"
    assert observation["claim_token"]
    assert observation["status"] is Status.PENDING
    assert observation["history"] == []
    assert observation["effects_at_bind"] == []
    assert events[0] == "bind"
    assert events[1] == ("step", "step-1")
    stored = queue.get_item("ordered-bind")
    assert stored is not None
    assert stored.transaction_id == observation["transaction_id"]
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "bound",
    [False, True],
    ids=["[LCKP-08-unbound]", "[LCKP-08-bound]"],
)
def test_LCKP_08_empty_claim_token_stops_without_build_or_save(tmp_path, bound) -> None:
    class _EmptyTokenQueue(FakeRemoteQueue):
        def next_item(self, worker_id: str = ""):
            claimed = super().next_item(worker_id)
            if claimed is not None:
                claimed.claim_token = ""
            return claimed

    db_path = tmp_path / "transactions.db"
    existing = None
    transaction_id = ""
    if bound:
        existing = Transaction(
            reference="bound-empty-token",
            steps=[_EffectStep("step-1", 1, [])],
            definition_identity=_IDENTITY,
        )
        save_transaction(existing, str(db_path))
        transaction_id = existing.id

    queue = _EmptyTokenQueue(
        [_item("empty-token", transaction_id=transaction_id)]
    )
    effects: list[str] = []
    builds: list[str] = []
    after_items: list = []
    summary = _run(
        queue,
        _build(effects, builds=builds),
        db_path,
        after_item=lambda item, tx, err: after_items.append((item, tx, err)),
    )

    assert summary.processed == 1
    assert summary.failed == 1
    assert summary.lease_lost == 1
    assert summary.completed == 0
    assert builds == []
    assert effects == []
    assert after_items == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    assert queue.call_count("bind_transaction") == 0
    stored = queue.get_item("empty-token")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    if bound:
        assert existing is not None
        loaded = load_transaction(transaction_id, str(db_path), readonly=True)
        assert serialize_transaction(loaded) == serialize_transaction(existing)
    else:
        assert list_transactions(str(db_path), readonly=True) == []
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "kind",
    ["sqlite", "subclass"],
    ids=["[LCKP-20-sqlite]", "[LCKP-20-subclass]"],
)
def test_LCKP_20_sqlite_queue_never_uses_local_save_or_bind(tmp_path, monkeypatch, kind) -> None:
    local_calls: list = []

    def unexpected_local_save(*args, **kwargs):
        local_calls.append((args, kwargs))
        raise AssertionError("SqliteQueue must not use the local save")

    monkeypatch.setattr(
        runner_module, "_save_local_transaction_fenced", unexpected_local_save
    )

    renew_threads: list[str] = []
    bind_calls: list[str] = []
    effects: list[str] = []
    queue_path = str(tmp_path / "queue.db")
    config = {
        "db_path": queue_path,
        "lease_timeout": 1,
        "max_retries": 0,
        "retry_delay": 0,
    }
    if kind == "subclass":

        class _SubclassQueue(SqliteQueue):
            def renew_lease(self, item_id, *, claimed_by, claim_token):
                renew_threads.append(threading.current_thread().name)
                return super().renew_lease(
                    item_id, claimed_by=claimed_by, claim_token=claim_token
                )

            def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
                bind_calls.append(item_id)
                return super().bind_transaction(
                    item_id,
                    transaction_id,
                    claimed_by=claimed_by,
                    claim_token=claim_token,
                )

        queue = _SubclassQueue(config)
    else:
        queue = SqliteQueue(config)
        original_renew = SqliteQueue.renew_lease
        original_bind = SqliteQueue.bind_transaction

        def renew(self, item_id, *, claimed_by, claim_token):
            renew_threads.append(threading.current_thread().name)
            return original_renew(
                self, item_id, claimed_by=claimed_by, claim_token=claim_token
            )

        def bind(self, item_id, transaction_id, *, claimed_by, claim_token):
            bind_calls.append(item_id)
            return original_bind(
                self,
                item_id,
                transaction_id,
                claimed_by=claimed_by,
                claim_token=claim_token,
            )

        monkeypatch.setattr(SqliteQueue, "renew_lease", renew)
        monkeypatch.setattr(SqliteQueue, "bind_transaction", bind)

    queue.add(_item("sqlite-path"))

    summary = _run(
        queue,
        _build(effects, delay=1.0),
        tmp_path / "transactions.db",
    )

    assert summary.completed == 1
    assert local_calls == []
    assert bind_calls == []
    # The heartbeat renewed from its own thread; the main thread never did.
    assert renew_threads
    assert threading.main_thread().name not in renew_threads


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-27]")]
)
def test_LCKP_27_initial_id_collision_fails_without_bind_or_steps(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    existing = Transaction(
        id="existing-tx",
        reference="existing",
        steps=[_EffectStep("old-step", 1, [])],
        state={"keep": True},
        definition_identity=_IDENTITY,
    )
    save_transaction(existing, str(db_path))
    before = serialize_transaction(
        load_transaction("existing-tx", str(db_path), readonly=True)
    )

    effects: list[str] = []
    queue = FakeRemoteQueue([_item("collision")])
    after_items: list = []
    summary = _run(
        queue,
        _build(effects, transaction_id="existing-tx"),
        db_path,
        after_item=lambda item, tx, err: after_items.append((item, tx, err)),
    )

    assert effects == []
    assert queue.call_count("bind_transaction") == 0
    assert queue.call_count("complete") == 0
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is False
    assert summary.failed == 1
    assert summary.terminal_failed == 1
    assert summary.persistence_errors == 1
    stored = queue.get_item("collision")
    assert stored is not None
    assert stored.status is QueueStatus.FAILED
    assert stored.transaction_id == ""
    after = serialize_transaction(
        load_transaction("existing-tx", str(db_path), readonly=True)
    )
    assert after == before
    assert len(after_items) == 1
    assert isinstance(after_items[0][2].__cause__, ExecutionValidationError)
    _assert_no_overlap(queue)


def test_fake_remote_queue_copies_items_and_issues_fresh_tokens() -> None:
    original = QueueItem(id="copied", reference="copied", payload={"value": 1})
    queue = FakeRemoteQueue([original])
    original.payload["value"] = 2
    original.transaction_id = "mutated-after-add"

    first = queue.next_item("worker-a")
    assert first is not None
    assert first.payload == {"value": 1}
    assert first.transaction_id == ""
    first.payload["value"] = 99
    first.transaction_id = "mutated-returned-copy"

    stored = queue.get_item("copied")
    assert stored is not None
    assert stored.payload == {"value": 1}
    assert stored.transaction_id == ""

    queue.expire_claim("copied")
    second = queue.next_item("worker-b")
    assert second is not None
    assert second.claim_token != first.claim_token
    _assert_no_overlap(queue)


def test_fake_remote_queue_settled_outcomes_and_replaced_claim() -> None:
    queue = FakeRemoteQueue(
        [_item("settled"), _item("replaced"), _item("retried")],
        max_retries=1,
    )

    settled = queue.next_item("worker-a")
    assert settled is not None
    queue.complete(
        settled.id, claimed_by="worker-a", claim_token=settled.claim_token
    )
    # A repeated completion with the settling token is not an error.
    queue.complete(
        settled.id, claimed_by="worker-a", claim_token=settled.claim_token
    )
    stored_settled = queue.get_item("settled")
    assert stored_settled is not None
    assert stored_settled.status is QueueStatus.SUCCESSFUL

    replaced = queue.next_item("worker-a")
    assert replaced is not None
    replacement = queue.replace_claim("replaced", claimed_by="worker-b")
    assert replacement.claim_token != replaced.claim_token
    with pytest.raises(QueueLeaseLostError):
        queue.renew_lease(
            "replaced", claimed_by="worker-a", claim_token=replaced.claim_token
        )
    queue.renew_lease(
        "replaced", claimed_by="worker-b", claim_token=replacement.claim_token
    )

    retried = queue.next_item("worker-a")
    assert retried is not None
    outcome = queue.fail(
        "retried", retry=True, claimed_by="worker-a", claim_token=retried.claim_token
    )
    assert outcome is not None and outcome.value == "retry_scheduled"
    repeated = queue.fail(
        "retried", retry=True, claimed_by="worker-a", claim_token=retried.claim_token
    )
    assert repeated is outcome
    stored_retried = queue.get_item("retried")
    assert stored_retried is not None
    assert stored_retried.status is QueueStatus.PENDING
    assert stored_retried.retry_count == 1
    _assert_no_overlap(queue)


def test_local_save_rejects_non_delete_journal_mode(tmp_path) -> None:
    db_path = tmp_path / "transactions.db"
    transaction = Transaction(
        reference="wal",
        steps=[_EffectStep("step-1", 1, [])],
        definition_identity=_IDENTITY,
    )
    _save_local_transaction_fenced(
        transaction,
        db_path=str(db_path),
        queue_item_id="wal-item",
        claim_token="token-1",
        expected_revision=0,
        initial=True,
    )
    before = serialize_transaction(
        load_transaction(transaction.id, str(db_path), readonly=True)
    )
    conn = sqlite3.connect(str(db_path))
    try:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal"
    finally:
        conn.close()

    with pytest.raises(RuntimeError, match="rollback journal mode"):
        _save_local_transaction_fenced(
            transaction,
            db_path=str(db_path),
            queue_item_id="wal-item",
            claim_token="token-1",
            expected_revision=1,
        )

    after = serialize_transaction(
        load_transaction(transaction.id, str(db_path), readonly=True)
    )
    assert after == before


def test_fake_remote_queue_fail_next_applied_and_not_applied() -> None:
    queue = FakeRemoteQueue([_item("applied"), _item("not-applied")])
    applied = queue.next_item("worker-a")
    assert applied is not None
    queue.fail_next("bind_transaction", RuntimeError("lost response"), applied=True)
    with pytest.raises(RuntimeError, match="lost response"):
        queue.bind_transaction(
            "applied",
            "tx-applied",
            claimed_by="worker-a",
            claim_token=applied.claim_token,
        )
    stored_applied = queue.get_item("applied")
    assert stored_applied is not None
    assert stored_applied.transaction_id == "tx-applied"

    not_applied = queue.next_item("worker-a")
    assert not_applied is not None
    queue.fail_next("bind_transaction", RuntimeError("lost response"), applied=False)
    with pytest.raises(RuntimeError, match="lost response"):
        queue.bind_transaction(
            "not-applied",
            "tx-not-applied",
            claimed_by="worker-a",
            claim_token=not_applied.claim_token,
        )
    stored_not_applied = queue.get_item("not-applied")
    assert stored_not_applied is not None
    assert stored_not_applied.transaction_id == ""
    _assert_no_overlap(queue)


def test_fake_remote_queue_clear_binding_and_retry_exhaustion() -> None:
    queue = FakeRemoteQueue([_item("restartable"), _item("exhausted")], max_retries=0)
    with pytest.raises(ValueError, match="duplicate"):
        queue.add(_item("restartable"))
    with pytest.raises(KeyError, match="not found"):
        queue.expire_claim("unknown")
    queue.expire_claim("restartable")  # Not in progress: stays claimable.
    assert queue.next_item("worker-a") is not None

    restartable = queue.get_item("restartable")
    assert restartable is not None
    queue.bind_transaction(
        "restartable",
        "tx-1",
        claimed_by="worker-a",
        claim_token=restartable.claim_token,
    )
    queue.clear_binding("restartable")
    stored = queue.get_item("restartable")
    assert stored is not None
    assert stored.transaction_id == ""

    exhausted = queue.next_item("worker-a")
    assert exhausted is not None
    outcome = queue.fail(
        "exhausted", retry=True, claimed_by="worker-a", claim_token=exhausted.claim_token
    )
    assert outcome is not None and outcome.value == "failed"
    stored_exhausted = queue.get_item("exhausted")
    assert stored_exhausted is not None
    assert stored_exhausted.status is QueueStatus.FAILED
    assert stored_exhausted.retry_count == 1
    _assert_no_overlap(queue)


def test_fake_remote_queue_renew_delay_judges_on_arrival_and_detects_overlap() -> None:
    queue = FakeRemoteQueue([_item("delayed")], renew_delay=0.3)
    claimed = queue.next_item("worker-a")
    assert claimed is not None
    errors: list[BaseException] = []

    def renew() -> None:
        try:
            queue.renew_lease(
                "delayed", claimed_by="worker-a", claim_token=claimed.claim_token
            )
        except BaseException as exc:  # surfaced by the assertions below
            errors.append(exc)

    def wait_for_renewals(count: int) -> None:
        deadline = time.monotonic() + 5
        while queue.call_count("renew_lease") < count and time.monotonic() < deadline:
            time.sleep(0.005)
        assert queue.call_count("renew_lease") >= count

    thread = threading.Thread(target=renew)
    thread.start()
    wait_for_renewals(1)
    # Same token while the delayed renewal is in flight: overlap detected.
    queue.renew_lease(
        "delayed", claimed_by="worker-a", claim_token=claimed.claim_token
    )
    assert queue.overlapping_calls == 1
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert errors == []

    # Judged on arrival: replacing the claim during the delay cannot fail
    # the renewal already accepted; the next one is refused.
    thread = threading.Thread(target=renew)
    thread.start()
    wait_for_renewals(3)
    queue.replace_claim("delayed", claimed_by="worker-b")
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert errors == []
    with pytest.raises(QueueLeaseLostError):
        queue.renew_lease(
            "delayed", claimed_by="worker-a", claim_token=claimed.claim_token
        )


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-04]")]
)
def test_LCKP_04_death_inside_step_resumes_same_transaction(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    attempts: dict[str, int] = {}
    queue = FakeRemoteQueue([_item("resume-inside-step")])
    build = _build(
        effects,
        attempts=attempts,
        dying_name="step-2",
        step_names=("step-1", "step-2", "step-3"),
    )

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)

    assert effects == ["step-1"]
    stored = queue.get_item("resume-inside-step")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    transaction_id = stored.transaction_id
    assert transaction_id
    first = load_transaction(transaction_id, str(db_path), readonly=True)
    assert first.status is Status.IN_PROGRESS
    assert [entry.event for entry in first.history] == [
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
        HistoryEvent.STEP_STARTED,
    ]
    assert first.history[-1].step_name == "step-2"

    queue.expire_claim("resume-inside-step")
    summary = _run(queue, build, db_path)

    assert summary.completed == 1
    assert attempts == {"step-2": 2}
    assert effects == ["step-1", "step-2", "step-3"]
    stored = queue.get_item("resume-inside-step")
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == transaction_id
    loaded = load_transaction(transaction_id, str(db_path), readonly=True)
    assert loaded.status is Status.SUCCESSFUL
    interrupted = [
        index
        for index, entry in enumerate(loaded.history)
        if entry.event is HistoryEvent.STEP_INTERRUPTED
    ]
    assert len(interrupted) == 1
    assert loaded.history[interrupted[0]].step_name == "step-2"
    restarts = [
        index
        for index, entry in enumerate(loaded.history)
        if entry.event is HistoryEvent.STEP_STARTED and entry.step_name == "step-2"
    ]
    assert len(restarts) == 2
    assert interrupted[0] < restarts[1]
    assert loaded.state == {"step-1": "done", "step-2": "done", "step-3": "done"}
    resumed = [
        index
        for index, entry in enumerate(loaded.history)
        if entry.event is HistoryEvent.TRANSACTION_RESUMED
    ]
    assert len(resumed) == 1
    assert interrupted[0] < resumed[0] < restarts[1]
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-05]")]
)
def test_LCKP_05_successful_bound_transaction_completes_without_steps(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = FakeRemoteQueue([_item("die-before-complete")])
    build = _build(effects, step_names=("step-1", "step-2", "step-3"))
    queue.fail_next("complete", KeyboardInterrupt, applied=False)

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)

    assert effects == ["step-1", "step-2", "step-3"]
    stored = queue.get_item("die-before-complete")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    transaction_id = stored.transaction_id
    assert transaction_id
    saved = load_transaction(transaction_id, str(db_path), readonly=True)
    assert saved.status is Status.SUCCESSFUL
    before = serialize_transaction(saved)

    queue.expire_claim("die-before-complete")
    summary = _run(queue, build, db_path)

    assert summary.processed == 1
    assert summary.completed == 1
    assert summary.failed == 0
    assert effects == ["step-1", "step-2", "step-3"]
    assert queue.call_count("complete") == 2
    stored = queue.get_item("die-before-complete")
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == transaction_id
    after = serialize_transaction(
        load_transaction(transaction_id, str(db_path), readonly=True)
    )
    assert after == before
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-06]")]
)
def test_LCKP_06_missing_bound_transaction_fails_without_retry(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = FakeRemoteQueue(
        [_item("missing-bound", transaction_id="missing-tx")]
    )

    summary = _run(queue, _build(effects), db_path)

    assert effects == []
    assert list_transactions(str(db_path), readonly=True) == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("bind_transaction") == 0
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is False
    assert summary.failed == 1
    assert summary.terminal_failed == 1
    stored = queue.get_item("missing-bound")
    assert stored is not None
    assert stored.status is QueueStatus.FAILED
    assert stored.transaction_id == "missing-tx"
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-07]")]
)
def test_LCKP_07_cleared_binding_restarts_with_new_transaction(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    attempts: dict[str, int] = {}
    queue = FakeRemoteQueue([_item("restart-after-clear")])
    build = _build(
        effects,
        attempts=attempts,
        dying_name="step-2",
        step_names=("step-1", "step-2", "step-3"),
    )

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)

    assert effects == ["step-1"]
    stored = queue.get_item("restart-after-clear")
    assert stored is not None
    first_id = stored.transaction_id
    assert first_id
    before = serialize_transaction(
        load_transaction(first_id, str(db_path), readonly=True)
    )

    queue.expire_claim("restart-after-clear")
    queue.clear_binding("restart-after-clear")
    summary = _run(queue, build, db_path)

    assert summary.completed == 1
    assert attempts == {"step-2": 2}
    assert effects == ["step-1", "step-1", "step-2", "step-3"]
    stored = queue.get_item("restart-after-clear")
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id != first_id
    after = serialize_transaction(
        load_transaction(first_id, str(db_path), readonly=True)
    )
    assert after == before
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-16]")]
)
def test_LCKP_16_death_before_bind_leaves_pending_and_restarts(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = FakeRemoteQueue([_item("die-before-bind")])
    queue.fail_next("bind_transaction", KeyboardInterrupt(), applied=False)
    build = _build(effects, step_names=("step-1", "step-2"))

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)

    assert effects == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    assert queue.call_count("bind_transaction") == 1
    unbound_id = list_transactions(str(db_path), readonly=True)[0].id
    stored = queue.get_item("die-before-bind")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    assert stored.transaction_id == ""
    unbound = load_transaction(unbound_id, str(db_path), readonly=True)
    assert unbound.status is Status.PENDING
    assert unbound.history == []
    before = serialize_transaction(unbound)

    queue.expire_claim("die-before-bind")
    summary = _run(queue, build, db_path)

    assert summary.completed == 1
    assert effects == ["step-1", "step-2"]
    stored = queue.get_item("die-before-bind")
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id != unbound_id
    after = serialize_transaction(
        load_transaction(unbound_id, str(db_path), readonly=True)
    )
    assert after == before
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-18]")]
)
def test_LCKP_18_lost_bind_response_redelivers_bound_and_runs_once(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = FakeRemoteQueue([_item("lost-bind-response")])
    queue.fail_next(
        "bind_transaction", RuntimeError("lost response"), applied=True
    )

    summary = _run(
        queue,
        _build(effects, step_names=("step-1", "step-2", "step-3")),
        db_path,
    )

    assert summary.processed == 2
    assert summary.completed == 1
    assert summary.retry_scheduled == 1
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is True
    assert effects == ["step-1", "step-2", "step-3"]
    assert queue.call_count("bind_transaction") == 1
    stored_records = list_transactions(str(db_path), readonly=True)
    assert len(stored_records) == 1
    stored = queue.get_item("lost-bind-response")
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id
    assert stored_records[0].id == stored.transaction_id
    loaded = load_transaction(
        stored.transaction_id, str(db_path), readonly=True
    )
    assert loaded.status is Status.SUCCESSFUL
    assert HistoryEvent.STEP_INTERRUPTED not in [
        entry.event for entry in loaded.history
    ]
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-18]")]
)
def test_LCKP_18_death_after_bind_stored_resumes_bound_once(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = FakeRemoteQueue([_item("die-after-bind")])
    queue.fail_next("bind_transaction", KeyboardInterrupt(), applied=True)
    build = _build(effects, step_names=("step-1", "step-2", "step-3"))

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)

    assert effects == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    assert queue.call_count("bind_transaction") == 1
    stored = queue.get_item("die-after-bind")
    assert stored is not None
    bound_id = stored.transaction_id
    assert bound_id
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    assert stored.transaction_id == bound_id
    pending = load_transaction(bound_id, str(db_path), readonly=True)
    assert pending.status is Status.PENDING
    assert pending.history == []

    queue.expire_claim("die-after-bind")
    summary = _run(queue, build, db_path)

    assert summary.completed == 1
    assert effects == ["step-1", "step-2", "step-3"]
    stored = queue.get_item("die-after-bind")
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == bound_id
    loaded = load_transaction(bound_id, str(db_path), readonly=True)
    assert loaded.status is Status.SUCCESSFUL
    assert HistoryEvent.STEP_INTERRUPTED not in [
        entry.event for entry in loaded.history
    ]
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "after_effect",
    [False, True],
    ids=["[LCKP-19-before-effect]", "[LCKP-19-after-effect]"],
)
def test_LCKP_19_death_inside_step_effect_count_after_resume(tmp_path, after_effect) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    attempts: dict[str, int] = {}
    queue = FakeRemoteQueue([_item("effect-window")])
    build = _build(
        effects,
        attempts=attempts,
        dying_name="step-2",
        after_effect=after_effect,
        step_names=("step-1", "step-2"),
    )

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)

    queue.expire_claim("effect-window")
    summary = _run(queue, build, db_path)

    assert summary.completed == 1
    assert attempts == {"step-2": 2}
    assert effects.count("step-2") == (2 if after_effect else 1)
    assert effects == (
        ["step-1", "step-2", "step-2"] if after_effect else ["step-1", "step-2"]
    )
    stored = queue.get_item("effect-window")
    assert stored is not None
    assert stored.transaction_id
    loaded = load_transaction(
        stored.transaction_id, str(db_path), readonly=True
    )
    interrupted = [
        entry for entry in loaded.history
        if entry.event is HistoryEvent.STEP_INTERRUPTED
    ]
    assert len(interrupted) == 1
    assert interrupted[0].step_name == "step-2"
    _assert_no_overlap(queue)


class _MainThreadRenewQueue(FakeRemoteQueue):
    """Refuse the Nth main-thread renewal; heartbeat renewals delegate."""

    def __init__(self, items, *, refuse_on_main_renew=None, refuse_error=None, **kwargs):
        super().__init__(items, **kwargs)
        self.main_renewals = 0
        self.refused_error: Exception | None = None
        self._refuse_on_main_renew = refuse_on_main_renew
        self._refuse_error = refuse_error

    def renew_lease(self, item_id, *, claimed_by, claim_token):
        if threading.current_thread() is threading.main_thread():
            self.main_renewals += 1
            if (
                self._refuse_on_main_renew is not None
                and self.main_renewals == self._refuse_on_main_renew
            ):
                if self._refuse_error is not None:
                    self.refused_error = self._refuse_error()
                else:
                    self.refused_error = QueueLeaseLostError(
                        f"Queue item {item_id!r} lease refused on the main thread"
                    )
                raise self.refused_error
        return super().renew_lease(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )


class _StaleHandoutQueue(FakeRemoteQueue):
    """Hand out one superseded claim copy on the next ``next_item`` call."""

    def __init__(self, items, **kwargs):
        super().__init__(items, **kwargs)
        self.stale_item: QueueItem | None = None

    def next_item(self, worker_id: str = ""):
        if self.stale_item is not None:
            item = self.stale_item
            self.stale_item = None
            return copy.deepcopy(item)
        return super().next_item(worker_id)


def _main_thread_renew_calls(queue: FakeRemoteQueue) -> list:
    return [
        call for call in queue.calls_for("renew_lease")
        if call.thread_name == "MainThread"
    ]


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-09]")]
)
def test_LCKP_09_three_steps_make_four_main_thread_lease_checks(tmp_path, monkeypatch, _lckp_case) -> None:
    captured: list = []
    real_start = runner_module._start_lease_heartbeat

    def capture_start(*args, **kwargs):
        heartbeat = real_start(*args, **kwargs)
        captured.append(heartbeat)
        return heartbeat

    monkeypatch.setattr(runner_module, "_start_lease_heartbeat", capture_start)

    effects: list[str] = []
    queue = FakeRemoteQueue([_item("lease-checks")])
    summary = _run(
        queue,
        _build(effects, step_names=("step-1", "step-2", "step-3")),
        tmp_path / "transactions.db",
    )

    assert summary.completed == 1
    assert effects == ["step-1", "step-2", "step-3"]
    assert len(captured) == 1
    assert captured[0].thread.name == "rpacore-lease-lease-checks"
    assert threading.main_thread().name == "MainThread"
    assert len(_main_thread_renew_calls(queue)) == 4
    for call in queue.calls_for("renew_lease"):
        if call.thread_name != "MainThread":
            assert call.thread_name == captured[0].thread.name
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-09]")]
)
def test_LCKP_09_engine_retry_pass_adds_one_lease_check_per_rerun_step(tmp_path, _lckp_case) -> None:
    attempts: dict[str, int] = {}
    effects: list[str] = []

    class _FlakySystemStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            attempts[self.name] = attempts.get(self.name, 0) + 1
            if self.name == "step-2" and attempts[self.name] == 1:
                raise SystemException("transient step-2 failure", action=self.name)
            effects.append(self.name)
            ctx.state[self.name] = "done"

    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[
                _FlakySystemStep(name, index)
                for index, name in enumerate(("step-1", "step-2", "step-3"), 1)
            ],
            definition_identity=_IDENTITY,
        )

    queue = FakeRemoteQueue([_item("lease-retry")])
    summary = run_queue_loop(
        queue=queue,
        engine=Engine(max_retries=1),
        build_transaction=build,
        config={},
        credentials=_CREDS,
        worker_id="worker-1",
        transaction_db_path=str(tmp_path / "transactions.db"),
    )

    assert summary.completed == 1
    assert attempts == {"step-1": 1, "step-2": 2, "step-3": 1}
    assert effects == ["step-1", "step-2", "step-3"]
    # transaction_started + first pass step_started x2 + retry pass step_started
    # for the re-run step + first step_started for step-3.
    assert len(_main_thread_renew_calls(queue)) == 5
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-09]")]
)
def test_LCKP_09_resumed_item_with_one_step_left_makes_two_main_thread_checks(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    attempts: dict[str, int] = {}
    queue = FakeRemoteQueue([_item("lease-resumed")])
    build = _build(
        effects,
        attempts=attempts,
        dying_name="step-3",
        step_names=("step-1", "step-2", "step-3"),
    )

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)

    assert effects == ["step-1", "step-2"]
    queue.expire_claim("lease-resumed")
    queue.clear_calls()
    summary = _run(queue, build, db_path)

    assert summary.completed == 1
    assert effects == ["step-1", "step-2", "step-3"]
    assert len(_main_thread_renew_calls(queue)) == 2
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "refuse_where",
    [
        pytest.param("bind", id="[LCKP-10-bind]"),
        pytest.param(1, id="[LCKP-10-transaction-started]"),
        pytest.param(2, id="[LCKP-10-first-step-started]"),
        pytest.param(4, id="[LCKP-10-later-step-started]"),
    ],
)
def test_LCKP_10_lease_refused_starts_no_step_and_leaves_checkpoint_unsaved(
    tmp_path, refuse_where
) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = _MainThreadRenewQueue(
        [_item("lease-refused"), _item("second-unclaimed")],
        refuse_on_main_renew=refuse_where if isinstance(refuse_where, int) else None,
    )
    if refuse_where == "bind":
        queue.fail_next(
            "bind_transaction",
            QueueLeaseLostError("claim replaced at bind"),
            applied=False,
        )
    after_items: list = []

    summary = _run(
        queue,
        _build(effects, step_names=("step-1", "step-2", "step-3")),
        db_path,
        after_item=lambda item, tx, err: after_items.append((item, tx, err)),
    )

    assert summary.processed == 1
    assert summary.failed == 1
    assert summary.lease_lost == 1
    assert summary.completed == 0
    assert after_items == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    assert queue.call_count("next_item") == 1
    second = queue.get_item("second-unclaimed")
    assert second is not None
    assert second.status is QueueStatus.PENDING
    assert second.claim_token == ""
    assert second.claimed_by == ""
    stored = queue.get_item("lease-refused")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS

    records = list_transactions(str(db_path), readonly=True)
    assert len(records) == 1
    loaded = load_transaction(records[0].id, str(db_path), readonly=True)
    events = [entry.event for entry in loaded.history]
    if refuse_where == "bind":
        assert queue.main_renewals == 0
        assert stored.transaction_id == ""
        assert effects == []
        assert loaded.status is Status.PENDING
        assert events == []
    elif refuse_where == 1:
        assert queue.main_renewals == 1
        assert stored.transaction_id == loaded.id
        assert effects == []
        assert events == []
    elif refuse_where == 2:
        assert queue.main_renewals == 2
        assert effects == []
        assert events == [HistoryEvent.TRANSACTION_STARTED]
    else:
        assert queue.main_renewals == 4
        assert effects == ["step-1", "step-2"]
        assert events == [
            HistoryEvent.TRANSACTION_STARTED,
            HistoryEvent.STEP_STARTED,
            HistoryEvent.STEP_SUCCEEDED,
            HistoryEvent.STEP_STARTED,
            HistoryEvent.STEP_SUCCEEDED,
        ]
        assert [entry.step_name for entry in loaded.history[-2:]] == ["step-2", "step-2"]
    assert HistoryEvent.TRANSACTION_COMPLETED not in events
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "bind_error",
    [
        pytest.param(RuntimeError("bind transport down"), id="[LCKP-11-bind-runtime]"),
        pytest.param(
            ExecutionValidationError("bind invalid"),
            id="[LCKP-11-bind-validation-error]",
        ),
    ],
)
def test_LCKP_11_bind_ordinary_exception_fails_with_retry(tmp_path, bind_error) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = FakeRemoteQueue([_item("bind-failure")], max_retries=0)
    queue.fail_next("bind_transaction", bind_error, applied=False)
    after_items: list = []

    summary = _run(
        queue,
        _build(effects),
        db_path,
        after_item=lambda item, tx, err: after_items.append((item, tx, err)),
    )

    assert effects == []
    assert summary.processed == 1
    assert summary.failed == 1
    assert summary.terminal_failed == 1
    assert summary.retry_scheduled == 0
    assert summary.persistence_errors == 0
    assert summary.lease_lost == 0
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is True
    assert queue.call_count("complete") == 0
    assert len(after_items) == 1
    assert after_items[0][2] is not None
    assert after_items[0][2].__cause__ is bind_error
    stored = queue.get_item("bind-failure")
    assert stored is not None
    assert stored.status is QueueStatus.FAILED
    assert stored.transaction_id == ""
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-11]")]
)
def test_LCKP_11_lease_check_ordinary_exception_fails_with_retry(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    created: list[RuntimeError] = []

    def make_error() -> RuntimeError:
        error = RuntimeError("renew transport down")
        created.append(error)
        return error

    queue = _MainThreadRenewQueue(
        [_item("lease-check-failure")],
        max_retries=0,
        refuse_on_main_renew=1,
        refuse_error=make_error,
    )
    after_items: list = []

    summary = _run(
        queue,
        _build(effects),
        db_path,
        after_item=lambda item, tx, err: after_items.append((item, tx, err)),
    )

    assert effects == []
    assert queue.main_renewals == 1
    assert summary.processed == 1
    assert summary.failed == 1
    assert summary.terminal_failed == 1
    assert summary.persistence_errors == 0
    assert summary.lease_lost == 0
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is True
    assert queue.call_count("complete") == 0
    assert len(after_items) == 1
    error = after_items[0][2]
    assert isinstance(error, runner_module._LeaseRenewalError)
    assert error.__cause__ is created[0]
    records = list_transactions(str(db_path), readonly=True)
    assert len(records) == 1
    loaded = load_transaction(records[0].id, str(db_path), readonly=True)
    assert [entry.event for entry in loaded.history] == []
    stored = queue.get_item("lease-check-failure")
    assert stored is not None
    assert stored.status is QueueStatus.FAILED
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-10]")]
)
def test_LCKP_10_death_at_lease_check_propagates_without_transition(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = _MainThreadRenewQueue(
        [_item("death-at-check")],
        refuse_on_main_renew=1,
        refuse_error=KeyboardInterrupt,
    )

    with pytest.raises(KeyboardInterrupt):
        _run(queue, _build(effects), db_path)

    assert effects == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    records = list_transactions(str(db_path), readonly=True)
    assert len(records) == 1
    loaded = load_transaction(records[0].id, str(db_path), readonly=True)
    assert [entry.event for entry in loaded.history] == []
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-10]")]
)
def test_LCKP_10_memory_error_at_lease_check_propagates_unwrapped(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = _MainThreadRenewQueue(
        [_item("memory-error-at-check")],
        refuse_on_main_renew=1,
        refuse_error=MemoryError,
    )

    with pytest.raises(MemoryError) as excinfo:
        _run(queue, _build(effects), db_path)

    assert excinfo.value is queue.refused_error
    assert effects == []
    assert queue.call_count("complete") == 0
    assert queue.call_count("fail") == 0
    records = list_transactions(str(db_path), readonly=True)
    assert len(records) == 1
    loaded = load_transaction(records[0].id, str(db_path), readonly=True)
    assert [entry.event for entry in loaded.history] == []
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-11]")]
)
def test_LCKP_11_ordinary_error_at_step_started_fails_with_retry(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    created: list[RuntimeError] = []

    def make_error() -> RuntimeError:
        error = RuntimeError("renew transport down")
        created.append(error)
        return error

    queue = _MainThreadRenewQueue(
        [_item("step-started-check-failure")],
        max_retries=0,
        refuse_on_main_renew=2,
        refuse_error=make_error,
    )
    after_items: list = []

    summary = _run(
        queue,
        _build(effects),
        db_path,
        after_item=lambda item, tx, err: after_items.append((item, tx, err)),
    )

    assert effects == []
    assert summary.failed == 1
    assert summary.terminal_failed == 1
    fail_calls = queue.calls_for("fail")
    assert len(fail_calls) == 1
    assert fail_calls[0].retry is True
    assert queue.call_count("complete") == 0
    assert len(after_items) == 1
    error = after_items[0][2]
    assert isinstance(error, runner_module._LeaseRenewalError)
    assert error.__cause__ is created[0]
    records = list_transactions(str(db_path), readonly=True)
    assert len(records) == 1
    loaded = load_transaction(records[0].id, str(db_path), readonly=True)
    assert [entry.event for entry in loaded.history] == [
        HistoryEvent.TRANSACTION_STARTED
    ]
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-14]")]
)
def test_LCKP_14_stale_worker_resume_leaves_owner_progress_unchanged(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    attempts: dict[str, int] = {}
    holder: dict = {}
    queue = _StaleHandoutQueue([_item("stale-resume")])

    class _OwnerStep2(Step):
        def execute(self, ctx: ProcessContext) -> None:
            attempts[self.name] = attempts.get(self.name, 0) + 1
            if attempts[self.name] == 1:
                raise KeyboardInterrupt
            if "stale_summary" not in holder:
                before = serialize_transaction(
                    load_transaction(ctx.transaction.id, str(db_path), readonly=True)
                )
                queue.stale_item = holder["stale_template"]
                stale_after_items: list = []
                stale_summary = _run(
                    queue,
                    build,
                    db_path,
                    after_item=lambda item, tx, err: stale_after_items.append((item, tx, err)),
                )
                after = serialize_transaction(
                    load_transaction(ctx.transaction.id, str(db_path), readonly=True)
                )
                holder.update(
                    stale_summary=stale_summary,
                    stale_after_items=stale_after_items,
                    before_stale=before,
                    after_stale=after,
                )
            effects.append(self.name)
            ctx.state[self.name] = "done"

    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[
                _EffectStep("step-1", 1, effects),
                _OwnerStep2("step-2", 2),
                _EffectStep("step-3", 3, effects),
            ],
            definition_identity=_IDENTITY,
        )

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)

    assert effects == ["step-1"]
    stored = queue.get_item("stale-resume")
    assert stored is not None
    assert stored.status is QueueStatus.IN_PROGRESS
    transaction_id = stored.transaction_id
    assert transaction_id
    # The superseded claim from the dead first worker, bound item included.
    holder["stale_template"] = stored
    queue.expire_claim("stale-resume")

    summary = _run(queue, build, db_path)

    stale_summary = holder["stale_summary"]
    assert stale_summary.processed == 1
    assert stale_summary.failed == 1
    assert stale_summary.lease_lost == 1
    assert stale_summary.completed == 0
    assert holder["stale_after_items"] == []
    assert holder["before_stale"] == holder["after_stale"]
    assert summary.completed == 1
    assert summary.lease_lost == 0
    assert attempts == {"step-2": 2}
    assert effects == ["step-1", "step-2", "step-3"]
    stored = queue.get_item("stale-resume")
    assert stored is not None
    assert stored.status is QueueStatus.SUCCESSFUL
    assert stored.transaction_id == transaction_id
    loaded = load_transaction(transaction_id, str(db_path), readonly=True)
    assert loaded.status is Status.SUCCESSFUL
    assert loaded.state == {"step-1": "done", "step-2": "done", "step-3": "done"}
    # Exactly the owner's uninterrupted resumed-run history: the stale
    # attempt added no entry.
    assert [entry.event for entry in loaded.history] == [
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_INTERRUPTED,
        HistoryEvent.TRANSACTION_RESUMED,
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
        HistoryEvent.TRANSACTION_COMPLETED,
    ]
    assert [entry.step_name for entry in loaded.history if entry.event is HistoryEvent.STEP_STARTED] == [
        "step-1", "step-2", "step-2", "step-3",
    ]
    _assert_no_overlap(queue)


def _wait_until(predicate, *, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return bool(predicate())


def _capture_heartbeats(monkeypatch) -> list:
    captured: list = []
    real_start = runner_module._start_lease_heartbeat

    def capture_start(*args, **kwargs):
        heartbeat = real_start(*args, **kwargs)
        captured.append(heartbeat)
        return heartbeat

    monkeypatch.setattr(runner_module, "_start_lease_heartbeat", capture_start)
    return captured


class _BlockingEffectStep(Step):
    def __init__(self, name, order, effects, started, release) -> None:
        super().__init__(name, order)
        self._effects = effects
        self._started = started
        self._release = release

    def execute(self, ctx: ProcessContext) -> None:
        self._started.set()
        self._release.wait(timeout=5)
        self._effects.append(self.name)
        ctx.state[self.name] = "done"


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-12]")]
)
def test_LCKP_12_finished_step_is_saved_after_heartbeat_loss(tmp_path, monkeypatch, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    started = threading.Event()
    release = threading.Event()
    captured = _capture_heartbeats(monkeypatch)
    queue = FakeRemoteQueue([_item("lease-lost-after-step")], lease_timeout=0.9)

    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[
                _BlockingEffectStep("step-1", 1, effects, started, release),
                _EffectStep("step-2", 2, effects),
                _EffectStep("step-3", 3, effects),
            ],
            definition_identity=_IDENTITY,
        )

    summaries: list = []
    errors: list[BaseException] = []
    after_items: list = []

    def run_worker() -> None:
        try:
            summaries.append(
                _run(
                    queue,
                    build,
                    db_path,
                    after_item=lambda item, tx, err: after_items.append((item, tx, err)),
                )
            )
        except BaseException as exc:  # surfaced by the assertions below
            errors.append(exc)

    worker = threading.Thread(target=run_worker)
    worker.start()
    try:
        assert started.wait(timeout=5)
        queue.replace_claim("lease-lost-after-step", claimed_by="worker-b")
        assert _wait_until(lambda: bool(captured and captured[0].error is not None), timeout=5)
        assert isinstance(captured[0].error, QueueLeaseLostError)
    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert errors == []
    assert len(summaries) == 1
    summary = summaries[0]
    _assert_lease_lost_stop(summary, queue, after_items)
    assert effects == ["step-1"]

    stored = queue.get_item("lease-lost-after-step")
    assert stored is not None
    transaction_id = stored.transaction_id
    assert transaction_id
    loaded = load_transaction(transaction_id, str(db_path), readonly=True)
    assert [entry.event for entry in loaded.history] == [
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
        HistoryEvent.STEP_SUCCEEDED,
    ]
    assert loaded.history[-1].step_name == "step-1"
    assert loaded.state == {"step-1": "done"}

    queue.expire_claim("lease-lost-after-step")
    summary = _run(queue, build, db_path)

    assert summary.completed == 1
    assert summary.failed == 0
    assert summary.lease_lost == 0
    assert effects == ["step-1", "step-2", "step-3"]
    assert effects.count("step-1") == 1
    loaded = load_transaction(transaction_id, str(db_path), readonly=True)
    assert loaded.status is Status.SUCCESSFUL
    succeeded = [
        entry.step_name
        for entry in loaded.history
        if entry.event is HistoryEvent.STEP_SUCCEEDED
    ]
    assert succeeded == ["step-1", "step-2", "step-3"]
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-13]")]
)
def test_LCKP_13_stale_revision_save_is_rejected_without_changing_record(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    holder: dict = {}

    class _AdvancingStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            other = load_transaction(ctx.transaction.id, str(db_path), readonly=True)
            other.state["other_worker"] = "saved"
            save_transaction(other, str(db_path))
            holder["rows"] = transaction_storage_snapshot(
                str(db_path), ctx.transaction.id
            )
            holder["transaction_id"] = ctx.transaction.id
            effects.append(self.name)
            ctx.state[self.name] = "done"

    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[
                _AdvancingStep("step-1", 1),
                _EffectStep("step-2", 2, effects),
            ],
            definition_identity=_IDENTITY,
        )

    queue = FakeRemoteQueue([_item("stale-revision")])
    after_items: list = []
    summary = _run(
        queue,
        build,
        db_path,
        after_item=lambda item, tx, err: after_items.append((item, tx, err)),
    )

    assert holder["rows"]
    _assert_lease_lost_stop(summary, queue, after_items)
    assert effects == ["step-1"]
    loaded = load_transaction(holder["transaction_id"], str(db_path), readonly=True)
    assert (
        transaction_storage_snapshot(str(db_path), holder["transaction_id"])
        == holder["rows"]
    )
    assert loaded.state == {"other_worker": "saved"}
    assert [entry.event for entry in loaded.history] == [
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
    ]
    assert loaded.steps[0].status is Status.IN_PROGRESS
    _assert_no_overlap(queue)


class _RenewRecordingQueue(FakeRemoteQueue):
    """Record each renewal's start and completion, with its thread."""

    def __init__(self, items, **kwargs) -> None:
        super().__init__(items, **kwargs)
        self._renew_observations_lock = threading.Lock()
        self.renew_starts: list[tuple[float, str]] = []
        self.renew_completions: list[tuple[float, str]] = []

    def renew_lease(self, item_id, *, claimed_by, claim_token):
        thread_name = threading.current_thread().name
        with self._renew_observations_lock:
            self.renew_starts.append((time.monotonic(), thread_name))
        try:
            return super().renew_lease(
                item_id, claimed_by=claimed_by, claim_token=claim_token
            )
        finally:
            with self._renew_observations_lock:
                self.renew_completions.append((time.monotonic(), thread_name))

    def replace_claim_counted(
        self, item_id: str, claimed_by: str, heartbeat_thread_name: str
    ) -> tuple[int, float]:
        """Replace the claim and snapshot judged heartbeat renewals atomically.

        Judged renewals are those logged under the fake lock, so the count
        and the loss time share one instant with the replacement: renewals
        judged afterwards are exactly the post-loss ones, however long the
        calling thread stalls around this method.
        """
        with self._lock:
            judged = len(
                [
                    call
                    for call in self.calls_for("renew_lease")
                    if call.thread_name == heartbeat_thread_name
                ]
            )
            loss_time = time.monotonic()
            self.replace_claim(item_id, claimed_by=claimed_by)
            return judged, loss_time


@pytest.mark.parametrize(
    "renew_delay",
    [
        pytest.param(0.0, id="[LCKP-15-no-delay-between-renewals]"),
        pytest.param(0.3, id="[LCKP-15-delay-in-progress-accepted]"),
    ],
)
def test_LCKP_15_heartbeat_records_loss_with_one_renewal_after_loss(
    tmp_path, monkeypatch, renew_delay
) -> None:
    db_path = tmp_path / "transactions.db"
    item_id = "heartbeat-bound"
    heartbeat_thread_name = f"rpacore-lease-{item_id}"
    interval = 0.3  # lease_timeout 0.9 / 3, via the fake's attribute
    effects: list[str] = []
    started = threading.Event()
    release = threading.Event()
    captured = _capture_heartbeats(monkeypatch)
    queue = _RenewRecordingQueue(
        [_item(item_id)], lease_timeout=0.9, renew_delay=renew_delay
    )

    def heartbeat_starts() -> list[float]:
        return [ts for ts, name in queue.renew_starts if name == heartbeat_thread_name]

    def heartbeat_completions() -> list[float]:
        return [
            ts for ts, name in queue.renew_completions if name == heartbeat_thread_name
        ]

    def heartbeat_calls() -> int:
        return len(
            [
                call
                for call in queue.calls_for("renew_lease")
                if call.thread_name == heartbeat_thread_name
            ]
        )

    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[
                _BlockingEffectStep("step-1", 1, effects, started, release),
                _EffectStep("step-2", 2, effects),
            ],
            definition_identity=_IDENTITY,
        )

    summaries: list = []
    errors: list[BaseException] = []
    after_items: list = []

    def run_worker() -> None:
        try:
            summaries.append(
                _run(
                    queue,
                    build,
                    db_path,
                    after_item=lambda item, tx, err: after_items.append((item, tx, err)),
                )
            )
        except BaseException as exc:  # surfaced by the assertions below
            errors.append(exc)

    worker = threading.Thread(target=run_worker)
    worker.start()
    try:
        assert started.wait(timeout=5)
        if renew_delay > 0:
            # Stage the loss while a renewal is in flight: the fake records
            # the call under its lock when the token is judged, before the
            # delay. Replacing the claim after that record therefore lands
            # (by lock order) after the judgement, during the delay.
            baseline_starts = len(heartbeat_starts())
            assert _wait_until(lambda: len(heartbeat_starts()) > baseline_starts, timeout=5)
            assert _wait_until(lambda: heartbeat_calls() >= len(heartbeat_starts()), timeout=5)
        else:
            # Stage the loss between renewals: a renewal has completed and
            # the next one starts one interval later.
            baseline_completions = len(heartbeat_completions())
            assert _wait_until(
                lambda: len(heartbeat_completions()) > baseline_completions, timeout=5
            )
        judged_at_loss, loss_time = queue.replace_claim_counted(
            item_id, "worker-b", heartbeat_thread_name
        )
        assert _wait_until(lambda: bool(captured and captured[0].error is not None), timeout=5)
        detected_at = time.monotonic()
        assert isinstance(captured[0].error, QueueLeaseLostError)
        # Specified bound (one interval + two renew durations) plus a modest
        # explicit scheduling allowance for the 5ms detection poll.
        bound = interval + 2 * renew_delay + 0.75
        assert detected_at - loss_time <= bound
        judged_after_detection = heartbeat_calls()
        assert judged_after_detection == judged_at_loss + 1
        time.sleep(2 * interval + 0.05)
        assert heartbeat_calls() == judged_after_detection
    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert errors == []
    assert len(summaries) == 1
    summary = summaries[0]
    _assert_lease_lost_stop(summary, queue, after_items)
    assert effects == ["step-1"]


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-12]")]
)
def test_LCKP_12_heartbeat_loss_wins_over_finished_step_save_failure(
    tmp_path, monkeypatch,
    _lckp_case,
) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    started = threading.Event()
    release = threading.Event()
    captured = _capture_heartbeats(monkeypatch)
    queue = FakeRemoteQueue([_item("loss-beats-save-failure")], lease_timeout=0.9)

    def build(item: QueueItem) -> Transaction:
        return Transaction(
            reference=item.reference,
            steps=[
                _BlockingEffectStep("step-1", 1, effects, started, release),
                _EffectStep("step-2", 2, effects),
            ],
            definition_identity=_IDENTITY,
        )

    real_save = runner_module._save_local_transaction_fenced
    save_calls: list[int] = []

    def failing_save(transaction, **kwargs):
        save_calls.append(len(save_calls) + 1)
        if len(save_calls) == 4:  # step_succeeded checkpoint save
            raise RuntimeError("injected save failure")
        return real_save(transaction, **kwargs)

    monkeypatch.setattr(runner_module, "_save_local_transaction_fenced", failing_save)
    summaries: list = []
    errors: list[BaseException] = []
    after_items: list = []

    def run_worker() -> None:
        try:
            summaries.append(
                _run(
                    queue,
                    build,
                    db_path,
                    after_item=lambda item, tx, err: after_items.append((item, tx, err)),
                )
            )
        except BaseException as exc:  # surfaced by the assertions below
            errors.append(exc)

    worker = threading.Thread(target=run_worker)
    worker.start()
    try:
        assert started.wait(timeout=5)
        queue.replace_claim("loss-beats-save-failure", claimed_by="worker-b")
        assert _wait_until(
            lambda: bool(captured and captured[0].error is not None), timeout=5
        )
    finally:
        release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert errors == []
    assert len(summaries) == 1
    _assert_lease_lost_stop(summaries[0], queue, after_items)
    assert summaries[0].persistence_errors == 1
    assert effects == ["step-1"]
    stored = queue.get_item("loss-beats-save-failure")
    assert stored is not None
    loaded = load_transaction(stored.transaction_id, str(db_path), readonly=True)
    assert [entry.event for entry in loaded.history] == [
        HistoryEvent.TRANSACTION_STARTED,
        HistoryEvent.STEP_STARTED,
    ]
    assert loaded.history[-1].step_name == "step-1"


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-13]")]
)
def test_LCKP_13_fence_at_start_checkpoint_after_lease_check_allows(
    tmp_path, monkeypatch,
    _lckp_case,
) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    attempts: dict[str, int] = {}
    queue = FakeRemoteQueue([_item("start-checkpoint-fence")])
    build = _build(
        effects,
        attempts=attempts,
        dying_name="step-2",
        step_names=("step-1", "step-2", "step-3"),
    )

    with pytest.raises(KeyboardInterrupt):
        _run(queue, build, db_path)
    assert effects == ["step-1"]
    stored = queue.get_item("start-checkpoint-fence")
    assert stored is not None
    transaction_id = stored.transaction_id
    assert transaction_id
    queue.expire_claim("start-checkpoint-fence")

    holder: dict = {}
    real_prepare = runner_module._prepare_resumed_transaction

    def advancing_prepare(transaction, candidate_steps, **kwargs):
        other = load_transaction(transaction.id, str(db_path), readonly=True)
        other.state["other_worker"] = "saved"
        save_transaction(other, str(db_path))
        holder["rows"] = transaction_storage_snapshot(str(db_path), transaction.id)
        return real_prepare(transaction, candidate_steps, **kwargs)

    monkeypatch.setattr(
        runner_module, "_prepare_resumed_transaction", advancing_prepare
    )
    after_items: list = []
    summary = _run(
        queue,
        build,
        db_path,
        after_item=lambda item, tx, err: after_items.append((item, tx, err)),
    )

    _assert_lease_lost_stop(summary, queue, after_items)
    assert summary.persistence_errors == 0
    assert effects == ["step-1"]
    assert (
        transaction_storage_snapshot(str(db_path), transaction_id) == holder["rows"]
    )


class _RecordingRetrySqliteQueue(SqliteQueue):
    """SqliteQueue that records completed items and fail() retry values."""

    def __init__(self, db_path) -> None:
        super().__init__(
            {
                "db_path": str(db_path),
                "lease_timeout": 30,
                "max_retries": 0,
                "retry_delay": 0,
            }
        )
        self.completed_items: list[str] = []
        self.fail_retries: list[bool] = []

    def complete(self, item_id, *, claimed_by, claim_token):
        super().complete(item_id, claimed_by=claimed_by, claim_token=claim_token)
        self.completed_items.append(item_id)

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        self.fail_retries.append(retry)
        return outcome


@pytest.mark.parametrize(
    "position,target_save,expected_retry,business",
    [
        pytest.param("first", 1, True, False, id="[LCKP-17-first]"),
        pytest.param(
            "transaction_started", 2, True, False, id="[LCKP-17-transaction-started]"
        ),
        pytest.param("step_started", 3, True, False, id="[LCKP-17-step-started]"),
        pytest.param("step_succeeded", 4, True, False, id="[LCKP-17-step-succeeded]"),
        pytest.param(
            "business_step_failed", 4, False, True, id="[LCKP-17-business-step-failed]"
        ),
        pytest.param(
            "transaction_completed", 5, True, False, id="[LCKP-17-transaction-completed]"
        ),
    ],
)
def test_LCKP_17_save_failure_retry_matches_sqlite_mode(
    tmp_path, monkeypatch, position, target_save, expected_retry, business
) -> None:
    class _BusinessStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            raise BusinessException("bad data", action=self.name)

    def _run_mode(mode: str):
        mode_dir = tmp_path / mode
        mode_dir.mkdir(parents=True, exist_ok=True)
        tx_db_path = mode_dir / "transactions.db"
        effects: list[str] = []

        def build(item: QueueItem) -> Transaction:
            step = (
                _BusinessStep("step-1", 1)
                if business
                else _EffectStep("step-1", 1, effects)
            )
            return Transaction(
                reference=item.reference,
                steps=[step],
                definition_identity=_IDENTITY,
            )

        if mode == "custom":
            queue = FakeRemoteQueue([_item(f"lckp17-{position}")], max_retries=0)
            real_save = runner_module._save_local_transaction_fenced
            seam = "_save_local_transaction_fenced"
        else:
            queue = _RecordingRetrySqliteQueue(mode_dir / "queue.db")
            queue.add(_item(f"lckp17-{position}"))
            real_save = runner_module._save_queue_transaction_fenced
            seam = "_save_queue_transaction_fenced"

        save_calls: list[int] = []

        def failing_save(transaction, **kwargs):
            save_calls.append(len(save_calls) + 1)
            if len(save_calls) == target_save:
                raise RuntimeError("injected save failure")
            return real_save(transaction, **kwargs)

        monkeypatch.setattr(runner_module, seam, failing_save)
        summary = _run(queue, build, tx_db_path)

        assert save_calls == list(range(1, target_save + 1))
        if mode == "custom":
            fail_retries = [call.retry for call in queue.calls_for("fail")]
            complete_count = queue.call_count("complete")
            _assert_no_overlap(queue)
        else:
            fail_retries = list(queue.fail_retries)
            complete_count = len(queue.completed_items)
        return summary, fail_retries, complete_count

    sqlite_summary, sqlite_fail_retries, sqlite_completes = _run_mode("sqlite")
    custom_summary, custom_fail_retries, custom_completes = _run_mode("custom")

    assert sqlite_fail_retries == [expected_retry]
    assert custom_fail_retries == sqlite_fail_retries
    assert sqlite_completes == 0
    assert custom_completes == 0
    for summary in (sqlite_summary, custom_summary):
        assert summary.processed == 1
        assert summary.completed == 0
        assert summary.failed == 1
        assert summary.persistence_errors == 1
        assert summary.lease_lost == 0


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-17]")]
)
def test_LCKP_17_landed_step_save_reported_failed_retries_in_neither_mode(
    tmp_path, monkeypatch,
    _lckp_case,
) -> None:
    def _run_mode(mode: str):
        mode_dir = tmp_path / mode
        mode_dir.mkdir(parents=True, exist_ok=True)
        tx_db_path = mode_dir / "transactions.db"
        effects: list[str] = []

        def build(item: QueueItem) -> Transaction:
            return Transaction(
                reference=item.reference,
                steps=[_EffectStep("step-1", 1, effects)],
                definition_identity=_IDENTITY,
            )

        if mode == "custom":
            queue = FakeRemoteQueue([_item("lckp17-landed")], max_retries=0)
            real_save = runner_module._save_local_transaction_fenced
            seam = "_save_local_transaction_fenced"
        else:
            queue = _RecordingRetrySqliteQueue(mode_dir / "queue.db")
            queue.add(_item("lckp17-landed"))
            real_save = runner_module._save_queue_transaction_fenced
            seam = "_save_queue_transaction_fenced"

        save_calls: list[int] = []

        def landed_then_failing_save(transaction, **kwargs):
            save_calls.append(len(save_calls) + 1)
            result = real_save(transaction, **kwargs)
            if len(save_calls) == 4:  # step_succeeded checkpoint save landed
                raise RuntimeError("failure reported after the save landed")
            return result

        monkeypatch.setattr(runner_module, seam, landed_then_failing_save)
        summary = _run(queue, build, tx_db_path)

        if mode == "custom":
            fail_retries = [call.retry for call in queue.calls_for("fail")]
            complete_count = queue.call_count("complete")
            _assert_no_overlap(queue)
        else:
            fail_retries = list(queue.fail_retries)
            complete_count = len(queue.completed_items)
        return summary, fail_retries, complete_count

    sqlite_summary, sqlite_fail_retries, sqlite_completes = _run_mode("sqlite")
    custom_summary, custom_fail_retries, custom_completes = _run_mode("custom")

    assert sqlite_fail_retries == [False]
    assert custom_fail_retries == sqlite_fail_retries
    assert sqlite_completes == 0
    assert custom_completes == 0
    for summary in (sqlite_summary, custom_summary):
        assert summary.failed == 1
        assert summary.persistence_errors == 1
        assert summary.lease_lost == 0


@pytest.mark.parametrize(
    "lease_timeout,expected",
    [
        pytest.param("missing", 10.0, id="[LCKP-23-interval-missing]"),
        pytest.param(None, 10.0, id="[LCKP-23-interval-none]"),
        pytest.param(True, 10.0, id="[LCKP-23-interval-bool]"),
        pytest.param(0, 10.0, id="[LCKP-23-interval-zero]"),
        pytest.param(-5, 10.0, id="[LCKP-23-interval-negative]"),
        pytest.param("30", 10.0, id="[LCKP-23-interval-text]"),
        pytest.param(0.9, 0.3, id="[LCKP-23-interval-third]"),
        pytest.param(0.15, 0.1, id="[LCKP-23-interval-floor]"),
        pytest.param(30, 10.0, id="[LCKP-23-interval-at-cap]"),
        pytest.param(90, 10.0, id="[LCKP-23-interval-capped]"),
    ],
)
def test_LCKP_23_lease_renewal_interval_rule(lease_timeout, expected) -> None:
    class _QueueStub:
        pass

    queue = _QueueStub()
    if lease_timeout != "missing":
        queue.lease_timeout = lease_timeout  # type: ignore[attr-defined]
    assert runner_module._lease_renewal_interval(queue) == expected


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-22]")]
)
def test_LCKP_22_complete_ordinary_error_ends_loop_without_next_claim(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = FakeRemoteQueue([_item("complete-fails"), _item("second-pending")])
    queue.fail_next("complete", RuntimeError("complete transport down"), applied=False)

    with pytest.raises(RuntimeError, match="complete transport down"):
        _run(queue, _build(effects), db_path)

    assert effects == ["step-1"]
    assert queue.call_count("next_item") == 1
    second = queue.get_item("second-pending")
    assert second is not None
    assert second.status is QueueStatus.PENDING
    assert second.claim_token == ""
    _assert_no_overlap(queue)


@pytest.mark.parametrize(
    "_lckp_case", [pytest.param(None, id="[LCKP-22]")]
)
def test_LCKP_22_fail_ordinary_error_ends_loop_without_next_claim(tmp_path, _lckp_case) -> None:
    db_path = tmp_path / "transactions.db"
    effects: list[str] = []
    queue = FakeRemoteQueue(
        [
            _item("fail-fails", transaction_id="missing-tx"),
            _item("second-pending"),
        ]
    )
    queue.fail_next("fail", RuntimeError("fail transport down"), applied=False)

    with pytest.raises(RuntimeError, match="fail transport down"):
        _run(queue, _build(effects), db_path)

    assert effects == []
    assert queue.call_count("next_item") == 1
    second = queue.get_item("second-pending")
    assert second is not None
    assert second.status is QueueStatus.PENDING
    assert second.claim_token == ""
    _assert_no_overlap(queue)
