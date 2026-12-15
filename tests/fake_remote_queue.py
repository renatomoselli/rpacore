"""In-memory remote queue for runner tests.

Models a queue the runner cannot commit together with: it stores its own
copy of each item, hands a fresh claim token per delivery, and keeps the
transaction binding in the store. The token is judged when a call arrives;
``renew_delay`` (a slow response) comes after that judgement.
"""

from __future__ import annotations

import copy
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable

from rpacore.queue import (
    QueueAttemptOutcome,
    QueueItem,
    QueueLeaseLostError,
    QueueStatus,
)


@dataclass(frozen=True)
class FakeRemoteQueueCall:
    """One observed provider call."""

    method: str
    item_id: str
    claim_token: str
    claimed_by: str
    thread_name: str
    retry: bool | None = None


@dataclass(frozen=True)
class _FailNext:
    error: BaseException
    applied: bool


@dataclass
class _StoredItem:
    item: QueueItem
    settled_token: str = ""
    settled_outcome: QueueAttemptOutcome | None = None


_PROVIDER_METHODS = (
    "next_item",
    "bind_transaction",
    "renew_lease",
    "complete",
    "fail",
    "consume_fresh_attempt",
)


class FakeRemoteQueue:
    """In-memory ``QueueProvider`` with remote-queue claim semantics."""

    def __init__(
        self,
        items: Iterable[QueueItem] | None = None,
        *,
        max_retries: int = 3,
        lease_timeout: float = 30,
        renew_delay: float = 0.0,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        self.max_retries = max_retries
        self.lease_timeout = lease_timeout
        self.renew_delay = renew_delay
        self._lock = threading.RLock()
        self._items: list[_StoredItem] = []
        self._by_id: dict[str, _StoredItem] = {}
        self._fail_next: dict[str, list[_FailNext]] = {}
        self._active_by_token: dict[str, int] = {}
        self.calls: list[FakeRemoteQueueCall] = []
        self.overlapping_calls = 0
        with self._lock:
            for item in items or []:
                self._insert_locked(item)

    # -- observations ----------------------------------------------------

    def calls_for(self, method: str) -> list[FakeRemoteQueueCall]:
        with self._lock:
            return [call for call in self.calls if call.method == method]

    def call_count(self, method: str) -> int:
        return len(self.calls_for(method))

    def clear_calls(self) -> None:
        with self._lock:
            self.calls.clear()
            self.overlapping_calls = 0

    def get_item(self, item_id: str) -> QueueItem | None:
        """Return a copy of the stored item, or None if unknown."""
        with self._lock:
            entry = self._by_id.get(item_id)
            return copy.deepcopy(entry.item) if entry is not None else None

    def list_items(self) -> list[QueueItem]:
        """Return copies of stored items in the order they were added."""
        with self._lock:
            return [copy.deepcopy(entry.item) for entry in self._items]

    # -- controls (not logged, not counted as overlapping calls) ---------

    def fail_next(self, method: str, error: BaseException, applied: bool = False) -> None:
        """Make the next call to ``method`` raise ``error``.

        With ``applied=True`` the call's change is stored first, modelling a
        response lost after the store committed.
        """
        if method not in _PROVIDER_METHODS:
            raise ValueError(f"unknown provider method {method!r}")
        with self._lock:
            self._fail_next.setdefault(method, []).append(
                _FailNext(error=error, applied=applied)
            )

    def expire_claim(self, item_id: str) -> None:
        """End the current claim; the item is pending again, binding kept."""
        with self._lock:
            entry = self._must_find_locked(item_id)
            if entry.item.status is not QueueStatus.IN_PROGRESS:
                return
            entry.item.status = QueueStatus.PENDING
            entry.item.claimed_by = ""
            entry.item.claimed_at = None
            entry.item.claim_token = ""
            entry.settled_token = ""
            entry.settled_outcome = None

    def replace_claim(self, item_id: str, claimed_by: str | None = None) -> QueueItem:
        """Claim the item for another worker; the old token is refused."""
        with self._lock:
            entry = self._must_find_locked(item_id)
            entry.item.status = QueueStatus.IN_PROGRESS
            if claimed_by is not None:
                entry.item.claimed_by = claimed_by
            entry.item.claimed_at = datetime.now(timezone.utc)
            entry.item.claim_token = uuid.uuid4().hex
            entry.settled_token = ""
            entry.settled_outcome = None
            return copy.deepcopy(entry.item)

    def clear_binding(self, item_id: str) -> None:
        """Drop the stored binding; the next delivery restarts the item."""
        with self._lock:
            self._must_find_locked(item_id).item.transaction_id = ""

    # -- QueueProvider -----------------------------------------------------

    def add(self, item: QueueItem) -> None:
        with self._lock:
            self._insert_locked(item)

    def _insert_locked(self, item: QueueItem) -> None:
        if item.id in self._by_id:
            raise ValueError(f"duplicate queue item id {item.id!r}")
        stored = copy.deepcopy(item)
        stored.status = QueueStatus.PENDING
        stored.claimed_by = ""
        stored.claimed_at = None
        stored.claim_token = ""
        entry = _StoredItem(item=stored)
        self._items.append(entry)
        self._by_id[item.id] = entry

    def next_item(self, worker_id: str = "") -> QueueItem | None:
        claim_token = ""
        try:
            with self._lock:
                fail = self._pop_fail_locked("next_item")
                entry = next(
                    (
                        candidate
                        for candidate in self._items
                        if candidate.item.status is QueueStatus.PENDING
                    ),
                    None,
                )
                if entry is None:
                    self.calls.append(
                        FakeRemoteQueueCall(
                            method="next_item",
                            item_id="",
                            claim_token="",
                            claimed_by=worker_id,
                            thread_name=threading.current_thread().name,
                        )
                    )
                    if fail is not None:
                        raise fail.error
                    return None
                if fail is not None and not fail.applied:
                    claim_token = uuid.uuid4().hex
                    self._begin_locked("next_item", entry.item.id, claim_token, worker_id)
                    raise fail.error
                claim_token = uuid.uuid4().hex
                entry.item.status = QueueStatus.IN_PROGRESS
                entry.item.claimed_by = worker_id
                entry.item.claimed_at = datetime.now(timezone.utc)
                entry.item.claim_token = claim_token
                entry.settled_token = ""
                entry.settled_outcome = None
                self._begin_locked("next_item", entry.item.id, claim_token, worker_id)
                result = copy.deepcopy(entry.item)
                if fail is not None:
                    raise fail.error
                return result
        finally:
            self._end(claim_token)

    def has_due_item(self) -> bool:
        with self._lock:
            self.calls.append(
                FakeRemoteQueueCall(
                    method="has_due_item",
                    item_id="",
                    claim_token="",
                    claimed_by="",
                    thread_name=threading.current_thread().name,
                )
            )
            return any(
                entry.item.status is QueueStatus.PENDING for entry in self._items
            )

    def next_due_at(self) -> datetime | None:
        with self._lock:
            self.calls.append(
                FakeRemoteQueueCall(
                    method="next_due_at",
                    item_id="",
                    claim_token="",
                    claimed_by="",
                    thread_name=threading.current_thread().name,
                )
            )
            pending = [
                entry.item
                for entry in self._items
                if entry.item.status is QueueStatus.PENDING
            ]
            # The fake delivers pending items regardless of available_at
            # (like has_due_item/next_item), so any pending item is due now.
            if pending:
                return datetime.now(timezone.utc)
            return None

    def bind_transaction(
        self,
        item_id: str,
        transaction_id: str,
        *,
        claimed_by: str,
        claim_token: str,
    ) -> None:
        try:
            with self._lock:
                entry, fail, is_current, _settled = self._judge_locked(
                    "bind_transaction", item_id, claim_token, claimed_by
                )
                error: BaseException | None = None
                if fail is not None:
                    if fail.applied and is_current and entry is not None:
                        entry.item.transaction_id = transaction_id
                    error = fail.error
                elif not is_current:
                    error = self._lease_lost(item_id, claimed_by)
                elif entry is not None:
                    entry.item.transaction_id = transaction_id
            if error is not None:
                raise error
        finally:
            self._end(claim_token)

    def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        try:
            with self._lock:
                entry, fail, is_current, _settled = self._judge_locked(
                    "renew_lease", item_id, claim_token, claimed_by
                )
                delay = float(self.renew_delay or 0)
                error: BaseException | None = None
                if fail is not None:
                    if fail.applied and is_current and entry is not None:
                        entry.item.claimed_at = datetime.now(timezone.utc)
                    error = fail.error
                elif not is_current:
                    error = self._lease_lost(item_id, claimed_by)
                elif entry is not None:
                    entry.item.claimed_at = datetime.now(timezone.utc)
            # The token was judged on arrival; the slow response comes after.
            if delay > 0:
                time.sleep(delay)
            if error is not None:
                raise error
        finally:
            self._end(claim_token)

    def consume_fresh_attempt(
        self, item_id: str, *, claimed_by: str, claim_token: str
    ) -> None:
        try:
            with self._lock:
                entry, fail, is_current, _settled = self._judge_locked(
                    "consume_fresh_attempt", item_id, claim_token, claimed_by
                )
                error: BaseException | None = None
                if fail is not None:
                    if fail.applied and is_current and entry is not None:
                        entry.item.fresh_attempt = False
                    error = fail.error
                elif not is_current:
                    error = self._lease_lost(item_id, claimed_by)
                elif entry is not None:
                    entry.item.fresh_attempt = False
            if error is not None:
                raise error
        finally:
            self._end(claim_token)

    def complete(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
        try:
            with self._lock:
                entry, fail, is_current, settled = self._judge_locked(
                    "complete", item_id, claim_token, claimed_by
                )
                error: BaseException | None = None
                if fail is not None:
                    if fail.applied and is_current and entry is not None:
                        self._apply_complete_locked(entry, claim_token)
                    error = fail.error
                elif settled is QueueAttemptOutcome.SUCCESSFUL:
                    pass  # Repeated completion returns the stored outcome.
                elif not is_current:
                    error = self._lease_lost(item_id, claimed_by)
                elif entry is not None:
                    self._apply_complete_locked(entry, claim_token)
            if error is not None:
                raise error
        finally:
            self._end(claim_token)

    def fail(
        self,
        item_id: str,
        *,
        retry: bool = True,
        claimed_by: str,
        claim_token: str,
    ) -> QueueAttemptOutcome:
        try:
            with self._lock:
                entry, fail, is_current, settled = self._judge_locked(
                    "fail", item_id, claim_token, claimed_by, retry=retry
                )
                error: BaseException | None = None
                outcome: QueueAttemptOutcome | None = None
                if fail is not None:
                    if fail.applied and is_current and entry is not None:
                        outcome = self._apply_fail_locked(entry, claim_token, retry)
                    error = fail.error
                elif settled is not None and settled is not QueueAttemptOutcome.SUCCESSFUL:
                    outcome = settled  # Repeated failure returns the stored outcome.
                elif not is_current:
                    error = self._lease_lost(item_id, claimed_by)
                elif entry is not None:
                    outcome = self._apply_fail_locked(entry, claim_token, retry)
            if error is not None:
                raise error
            assert outcome is not None
            return outcome
        finally:
            self._end(claim_token)

    # -- internals (all ``_locked`` helpers require ``self._lock``) --------

    def _must_find_locked(self, item_id: str) -> _StoredItem:
        entry = self._by_id.get(item_id)
        if entry is None:
            raise KeyError(f"queue item not found: {item_id!r}")
        return entry

    def _pop_fail_locked(self, method: str) -> _FailNext | None:
        pending = self._fail_next.get(method)
        if not pending:
            return None
        return pending.pop(0)

    def _begin_locked(
        self, method: str, item_id: str, claim_token: str, claimed_by: str, retry: bool | None = None
    ) -> None:
        if claim_token:
            if self._active_by_token.get(claim_token, 0) > 0:
                self.overlapping_calls += 1
            self._active_by_token[claim_token] = (
                self._active_by_token.get(claim_token, 0) + 1
            )
        self.calls.append(
            FakeRemoteQueueCall(
                method=method,
                item_id=item_id,
                claim_token=claim_token,
                claimed_by=claimed_by,
                thread_name=threading.current_thread().name,
                retry=retry,
            )
        )

    def _end(self, claim_token: str) -> None:
        if not claim_token:
            return
        with self._lock:
            remaining = self._active_by_token.get(claim_token, 0) - 1
            if remaining > 0:
                self._active_by_token[claim_token] = remaining
            else:
                self._active_by_token.pop(claim_token, None)

    def _judge_locked(
        self,
        method: str,
        item_id: str,
        claim_token: str,
        claimed_by: str,
        retry: bool | None = None,
    ) -> tuple[_StoredItem | None, _FailNext | None, bool, QueueAttemptOutcome | None]:
        self._begin_locked(method, item_id, claim_token, claimed_by, retry=retry)
        entry = self._by_id.get(item_id)
        fail = self._pop_fail_locked(method)
        is_current = bool(
            entry is not None
            and claim_token
            and entry.item.claim_token == claim_token
            and entry.item.claimed_by == claimed_by
            and entry.item.status is QueueStatus.IN_PROGRESS
        )
        settled = (
            entry.settled_outcome
            if entry is not None
            and claim_token
            and entry.settled_token == claim_token
            else None
        )
        return entry, fail, is_current, settled

    @staticmethod
    def _lease_lost(item_id: str, claimed_by: str) -> QueueLeaseLostError:
        return QueueLeaseLostError(
            f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
        )

    @staticmethod
    def _apply_complete_locked(entry: _StoredItem, claim_token: str) -> None:
        entry.item.status = QueueStatus.SUCCESSFUL
        entry.item.claimed_at = None
        entry.item.claim_token = ""
        entry.settled_token = claim_token
        entry.settled_outcome = QueueAttemptOutcome.SUCCESSFUL

    def _apply_fail_locked(
        self, entry: _StoredItem, claim_token: str, retry: bool
    ) -> QueueAttemptOutcome:
        entry.item.retry_count += 1
        if retry and entry.item.retry_count <= self.max_retries:
            entry.item.status = QueueStatus.PENDING
            entry.item.claimed_by = ""
            outcome = QueueAttemptOutcome.RETRY_SCHEDULED
        else:
            entry.item.status = QueueStatus.FAILED
            outcome = QueueAttemptOutcome.FAILED
        entry.item.claimed_at = None
        entry.item.claim_token = ""
        entry.settled_token = claim_token
        entry.settled_outcome = outcome
        return outcome


class NoProbeQueue:
    """Delegate to a ``FakeRemoteQueue`` without exposing either due probe.

    ``has_due_item`` and ``next_due_at`` are absent, so
    ``callable(getattr(queue, name, None))`` is False for both — the shape a
    pre-probe custom provider presents to the worker and the conformance kit.

    ``consume_fresh_attempt`` is exposed only when
    ``expose_consume_fresh_attempt`` is set: by default the wrapper presents
    exactly the surface the kit's fresh-attempt cases skip, as the original
    wrapper in ``test_testing_kit.py`` did. Pass ``clock`` (or assign
    ``_clock`` afterwards) so ``_clock_for_queue`` picks an injected clock.
    """

    def __init__(
        self,
        inner: FakeRemoteQueue | None = None,
        *,
        clock=None,
        expose_consume_fresh_attempt: bool = False,
    ) -> None:
        self._inner = inner if inner is not None else FakeRemoteQueue()
        if clock is not None:
            self._clock = clock
        if expose_consume_fresh_attempt:
            self.consume_fresh_attempt = self._inner.consume_fresh_attempt

    @property
    def lease_timeout(self):
        return self._inner.lease_timeout

    @lease_timeout.setter
    def lease_timeout(self, value) -> None:
        self._inner.lease_timeout = value

    @property
    def max_retries(self):
        return self._inner.max_retries

    @max_retries.setter
    def max_retries(self, value) -> None:
        self._inner.max_retries = value

    @property
    def renew_delay(self):
        return self._inner.renew_delay

    @renew_delay.setter
    def renew_delay(self, value) -> None:
        self._inner.renew_delay = value

    # -- observations / helpers (not provider calls on the wrapper itself) --

    def calls_for(self, method: str):
        return self._inner.calls_for(method)

    def call_count(self, method: str) -> int:
        return self._inner.call_count(method)

    def clear_calls(self) -> None:
        self._inner.clear_calls()

    def get_item(self, item_id: str):
        return self._inner.get_item(item_id)

    def list_items(self):
        return self._inner.list_items()

    # -- QueueProvider -----------------------------------------------------

    def add(self, item):
        return self._inner.add(item)

    def next_item(self, worker_id: str = ""):
        return self._inner.next_item(worker_id)

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        return self._inner.bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )

    def renew_lease(self, item_id, *, claimed_by, claim_token):
        return self._inner.renew_lease(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )

    def complete(self, item_id, *, claimed_by, claim_token):
        return self._inner.complete(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        return self._inner.fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )

    # -- controls (delegated, not logged as wrapper calls) ------------------

    def fail_next(self, method, error, applied=False):
        return self._inner.fail_next(method, error, applied=applied)

    def expire_claim(self, item_id):
        return self._inner.expire_claim(item_id)

    def replace_claim(self, item_id, claimed_by=None):
        return self._inner.replace_claim(item_id, claimed_by=claimed_by)

    def clear_binding(self, item_id):
        return self._inner.clear_binding(item_id)
