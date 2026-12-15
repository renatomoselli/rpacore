"""Tests for the queue-provider conformance kit (``rpacore/testing.py``)."""

from __future__ import annotations

import ast
import re
import subprocess
import sys
import uuid
from datetime import datetime, timezone, tzinfo
from pathlib import Path

import pytest

from rpacore.queue import (
    QueueAttemptOutcome,
    QueueItem,
    QueueLeaseLostError,
    QueueStatus,
    SqliteQueue,
)
from rpacore.testing import check_queue_provider
from tests.fake_remote_queue import FakeRemoteQueue

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _requirement(case_id: str):
    """Put ``case_id`` in a single-case test's node id, so ``-v`` prints it."""
    return pytest.mark.parametrize("_pck_case", [pytest.param(None, id=f"[{case_id}]")])


def _kit_failure(make_provider, **kwargs) -> str:
    """Run the kit, which must fail, and return its message."""
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(make_provider, **kwargs)
    return str(excinfo.value)


def _single_obligation_line(message: str, obligation: str) -> str:
    """Assert ``message`` reports only ``obligation`` and return that line."""
    lines = message.splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith(f"{obligation}:")
    return lines[1]


class _RecordingFactory:
    def __init__(self, make):
        self._make = make
        self.calls = 0
        self.instances: list = []

    def __call__(self):
        self.calls += 1
        provider = self._make()
        self.instances.append(provider)
        return provider


class _NoProbeQueue:
    """Delegate to an inner ``FakeRemoteQueue`` without exposing ``has_due_item``."""

    def __init__(self, inner=None) -> None:
        self._inner = inner if inner is not None else FakeRemoteQueue()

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


@_requirement("PCK-01")
def test_PCK_01_correct_provider_passes_and_factory_call_count(_pck_case) -> None:
    factory = _RecordingFactory(lambda: FakeRemoteQueue())

    assert check_queue_provider(factory) is None

    # One call for the `methods` check plus one per case that runs
    # (18 always cases - 8 through binding-per-item, 4 stale-claim-refused,
    # 3 settle, 3 repeat-settle - plus 5 fresh-attempt, 5 due-probe and
    # 5 due-time; the fake has all three optional methods).
    assert factory.calls == 1 + 33
    assert len({id(instance) for instance in factory.instances}) == factory.calls


@_requirement("PCK-04-fake-with-probe-passes")
def test_PCK_04_fake_with_probe_passes(_pck_case) -> None:
    factory = _RecordingFactory(lambda: FakeRemoteQueue())

    assert check_queue_provider(factory) is None

    assert (
        sum(len(instance.calls_for("has_due_item")) for instance in factory.instances)
        == 5
    )
    assert (
        sum(len(instance.calls_for("next_due_at")) for instance in factory.instances)
        == 5
    )
    # The methods-check instance never probes; each due-probe instance probes
    # once. The due-time cases trail the due-probe cases, so the due-probe
    # instances are now [-10:-5] and the due-time ones are [-5:].
    assert factory.instances[0].calls_for("has_due_item") == []
    assert [
        len(instance.calls_for("has_due_item"))
        for instance in factory.instances[-10:-5]
    ] == [1, 1, 1, 1, 1]
    assert [
        len(instance.calls_for("next_due_at")) for instance in factory.instances[-5:]
    ] == [1, 1, 1, 1, 1]
    probe_call = factory.instances[-6].calls_for("has_due_item")[0]
    assert probe_call.item_id == probe_call.claim_token == probe_call.claimed_by == ""


@_requirement("PCK-04-probe-with-local-false")
def test_PCK_04_probe_runs_with_local_checkpoints_false(_pck_case) -> None:
    factory = _RecordingFactory(lambda: FakeRemoteQueue())

    assert check_queue_provider(factory, local_checkpoints=False) is None

    assert (
        sum(len(instance.calls_for("has_due_item")) for instance in factory.instances)
        == 5
    )


@_requirement("PCK-01-max-retries")
def test_PCK_01_correct_provider_with_one_retry_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: FakeRemoteQueue(max_retries=1)) is None


def _is_current_claim(queue, item_id, claimed_by, claim_token) -> bool:
    """True when ``claim_token``/``claimed_by`` match the item's stored current claim."""
    stored = queue.get_item(item_id)
    return (
        stored is not None
        and stored.status is QueueStatus.IN_PROGRESS
        and stored.claimed_by == claimed_by
        and stored.claim_token == claim_token
    )


class _TwoObligationDefectsQueue(FakeRemoteQueue):
    """`renew_lease` always raises QueueLeaseLostError; `bind_transaction` stores nothing."""

    def renew_lease(self, item_id, *, claimed_by, claim_token):
        raise QueueLeaseLostError(
            f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
        )

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        # Stores nothing for a current claim; a superseded claim still
        # gets QueueLeaseLostError from the fake, so only binding-kept fails.
        if _is_current_claim(self, item_id, claimed_by, claim_token):
            return None
        return super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )


@_requirement("PCK-02")
def test_PCK_02_two_defects_reported_in_case_order_with_count(_pck_case) -> None:
    lines = _kit_failure(lambda: _NoProbeQueue(_TwoObligationDefectsQueue())).splitlines()

    assert lines[0] == "queue provider broke 2 conformance obligation(s):"
    assert len(lines) == 3
    assert lines[1].startswith("renew-current:")
    assert "current claim" in lines[1]
    assert lines[2].startswith("binding-kept:")
    assert "bound, then redelivered" in lines[2]
    assert "binding replaced" in lines[2]
    assert lines[2].index("bound, then redelivered") < lines[2].index("binding replaced")


class _NoRenewLeaseQueue(FakeRemoteQueue):
    renew_lease = None  # type: ignore[assignment]  # PCK-05 defect: method deliberately missing


class _NoRenewLeaseOrFailQueue(FakeRemoteQueue):
    renew_lease = None  # type: ignore[assignment]  # PCK-05 defect: method deliberately missing
    fail = None  # type: ignore[assignment]  # PCK-05 defect: method deliberately missing


@pytest.mark.parametrize(
    "queue_cls,missing",
    [
        pytest.param(_NoRenewLeaseQueue, ("renew_lease",), id="[PCK-05-one-missing]"),
        pytest.param(
            _NoRenewLeaseOrFailQueue,
            ("renew_lease", "fail"),
            id="[PCK-05-two-missing]",
        ),
    ],
)
def test_PCK_05_missing_methods_fail_methods_only(queue_cls, missing) -> None:
    factory = _RecordingFactory(lambda: queue_cls())

    message = _kit_failure(factory)
    line = _single_obligation_line(message, "methods")
    for name in missing:
        assert name in line
    assert factory.calls == 1


class _ReturnsItemOnEmptyQueue(FakeRemoteQueue):
    """Returns an item nobody added, only while nothing was ever added."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._ever_added = False

    def add(self, item) -> None:
        self._ever_added = True
        return super().add(item)

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is None and not self._ever_added:
            return QueueItem(
                reference="rpacore-conformance-bogus", payload={"conformance": 999}
            )
        return item


@_requirement("PCK-07-empty-queue")
def test_PCK_07_item_on_empty_queue_fails_claim(_pck_case) -> None:
    message = _kit_failure(lambda: _ReturnsItemOnEmptyQueue())
    line = _single_obligation_line(message, "claim")
    assert "empty queue" in line


class _WrongPayloadQueue(FakeRemoteQueue):
    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None:
            item.payload = {}
        return item


class _LeftoverTransactionQueue(FakeRemoteQueue):
    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None:
            item.transaction_id = "leftover"
        return item


class _EmptyClaimTokenQueue(FakeRemoteQueue):
    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None:
            item.claim_token = ""
        return item


class _WrongIdQueue(FakeRemoteQueue):
    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None:
            item.id = "another-id"
        return item


class _WrongReferenceQueue(FakeRemoteQueue):
    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None:
            item.reference = "another-reference"
        return item


class _NonStringClaimTokenQueue(FakeRemoteQueue):
    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None:
            item.claim_token = 123  # type: ignore[assignment]  # PCK-07 defect: non-string token
        return item


class _SameObjectPayloadQueue(FakeRemoteQueue):
    """Stores and returns the same object, clearing its payload on delivery."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._stored: QueueItem | None = None

    def add(self, item) -> None:
        self._stored = item

    def next_item(self, worker_id: str = ""):
        if self._stored is None:
            return None
        item = self._stored
        self._stored = None
        item.payload = {}
        item.claim_token = "same-object-token"
        return item


@pytest.mark.parametrize(
    "queue_cls",
    [
        pytest.param(_WrongPayloadQueue, id="[PCK-07-payload]"),
        pytest.param(_LeftoverTransactionQueue, id="[PCK-07-transaction]"),
        pytest.param(_EmptyClaimTokenQueue, id="[PCK-07-token]"),
        pytest.param(_WrongIdQueue, id="[PCK-07-id]"),
        pytest.param(_WrongReferenceQueue, id="[PCK-07-reference]"),
        pytest.param(_NonStringClaimTokenQueue, id="[PCK-07-token-non-string]"),
        pytest.param(_SameObjectPayloadQueue, id="[PCK-07-same-object-payload]"),
    ],
)
def test_PCK_07_bad_first_delivery_fails_claim(queue_cls) -> None:
    message = _kit_failure(lambda: queue_cls())
    line = _single_obligation_line(message, "claim")
    assert "first delivery" in line
    assert "empty queue" not in line


class _NeverDeliversQueue(FakeRemoteQueue):
    def next_item(self, worker_id: str = ""):
        return None


@_requirement("PCK-07-never-delivers")
def test_PCK_07_never_delivers_gives_only_claim_line(_pck_case) -> None:
    message = _kit_failure(lambda: _NeverDeliversQueue())
    line = _single_obligation_line(message, "claim")
    # Every case that claims meets the same missing delivery; it is reported once.
    assert line == "claim: first delivery: next_item returned None for a pending item"


class _HandsOutClaimedItemQueue(FakeRemoteQueue):
    """With no pending item, hands out the first in-progress item under a new token."""

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None:
            return item
        for stored in self.list_items():
            if stored.status is QueueStatus.IN_PROGRESS:
                stored.claim_token = uuid.uuid4().hex
                stored.claimed_by = worker_id
                return stored
        return None


@_requirement("PCK-08")
def test_PCK_08_claimed_item_handed_out_fails_exclusive_claim(_pck_case) -> None:
    message = _kit_failure(lambda: _HandsOutClaimedItemQueue())
    line = _single_obligation_line(message, "exclusive-claim")
    assert "claimed item" in line


class _HandsClaimedToSameWorkerQueue(FakeRemoteQueue):
    """With no pending item, hands a claimed item back only to its claiming worker."""

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None:
            return item
        for stored in self.list_items():
            if (
                stored.status is QueueStatus.IN_PROGRESS
                and stored.claimed_by == worker_id
            ):
                return stored
        return None


@_requirement("PCK-08-same-worker")
def test_PCK_08_claimed_item_handed_to_same_worker_fails_exclusive_claim(
    _pck_case,
) -> None:
    message = _kit_failure(lambda: _HandsClaimedToSameWorkerQueue())
    line = _single_obligation_line(message, "exclusive-claim")
    assert "claimed item" in line


class _RenewLeaseLostQueue(FakeRemoteQueue):
    # PCK-10 defect: renew_lease always raises QueueLeaseLostError.
    # Its test runs it through a wrapper without has_due_item, since the
    # due-probe claimed-item case also renews.

    def renew_lease(self, item_id, *, claimed_by, claim_token):
        raise QueueLeaseLostError(
            f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
        )


@_requirement("PCK-10")
def test_PCK_10_renew_lease_on_current_claim_fails_renew_current(_pck_case) -> None:
    message = _kit_failure(lambda: _NoProbeQueue(_RenewLeaseLostQueue()))
    line = _single_obligation_line(message, "renew-current")
    assert "current claim" in line
    assert "QueueLeaseLostError" in line


class _RenewRaisesRuntimeErrorQueue(FakeRemoteQueue):
    def renew_lease(self, item_id, *, claimed_by, claim_token):
        # Only a current claim raises, so the stale-renew case still sees
        # QueueLeaseLostError and only renew-current fails.
        if _is_current_claim(self, item_id, claimed_by, claim_token):
            raise RuntimeError("boom\nwith\tlines")
        return super().renew_lease(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )


@_requirement("PCK-10-runtime-error")
def test_PCK_10_renew_runtime_error_named_not_unexpected(_pck_case) -> None:
    message = _kit_failure(lambda: _NoProbeQueue(_RenewRaisesRuntimeErrorQueue()))
    line = _single_obligation_line(message, "renew-current")
    assert "current claim" in line
    assert "renew_lease raised RuntimeError" in line
    assert "boom with lines" in line
    assert "unexpected" not in line


class _ReusedClaimTokenQueue(FakeRemoteQueue):
    """Reuses the item's first claim token on every redelivery."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._first_tokens: dict[str, str] = {}

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is None:
            return None
        item.claim_token = self._first_tokens.setdefault(item.id, item.claim_token)
        return item


@_requirement("PCK-09")
def test_PCK_09_reused_token_on_redelivery_fails_new_claim_token(_pck_case) -> None:
    message = _kit_failure(lambda: _ReusedClaimTokenQueue())
    line = _single_obligation_line(message, "new-claim-token")
    assert "redelivery" in line


class _EmptyTokenOnRedeliveryQueue(FakeRemoteQueue):
    """First delivery is valid; redelivery carries an empty claim_token."""

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None and item.retry_count > 0:
            item.claim_token = ""
        return item


@_requirement("PCK-09-redelivery-empty-token")
def test_PCK_09_empty_token_on_redelivery_fails_new_claim_token(_pck_case) -> None:
    message = _kit_failure(lambda: _EmptyTokenOnRedeliveryQueue())
    line = _single_obligation_line(message, "new-claim-token")
    assert "redelivery" in line


class _NonStringTokenOnRedeliveryQueue(FakeRemoteQueue):
    """First delivery is valid; redelivery carries a non-string claim_token."""

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None and item.retry_count > 0:
            item.claim_token = 123  # type: ignore[assignment]  # PCK-09 defect: non-string claim_token on redelivery
        return item


@_requirement("PCK-09-redelivery-nonstring-token")
def test_PCK_09_nonstring_token_on_redelivery_fails_new_claim_token(_pck_case) -> None:
    message = _kit_failure(lambda: _NonStringTokenOnRedeliveryQueue())
    line = _single_obligation_line(message, "new-claim-token")
    assert "redelivery" in line


class _SameObjectRedeliveryQueue(FakeRemoteQueue):
    """Returns the same delivered object on redelivery, refreshed from the fresh copy."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._delivered_by_id: dict[str, QueueItem] = {}

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is None:
            return None
        cached = self._delivered_by_id.get(item.id)
        if cached is None:
            self._delivered_by_id[item.id] = item
            return item
        cached.claim_token = item.claim_token
        cached.transaction_id = item.transaction_id
        cached.fresh_attempt = item.fresh_attempt
        return cached


@_requirement("PCK-09-same-object")
def test_PCK_09_same_object_redelivery_with_new_token_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: _SameObjectRedeliveryQueue()) is None


class _SameObjectWorkerQueue(FakeRemoteQueue):
    """Same-object redelivery that clears ``claimed_by`` in `fail` and is
    worker-sensitive: an empty worker id gets an empty ``transaction_id``."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._delivered_by_id: dict[str, QueueItem] = {}

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        cached = self._delivered_by_id.get(item_id)
        if cached is not None:
            cached.claimed_by = ""
        return outcome

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is None:
            return None
        cached = self._delivered_by_id.get(item.id)
        if cached is None:
            self._delivered_by_id[item.id] = item
            return item
        cached.claim_token = item.claim_token
        cached.transaction_id = item.transaction_id
        cached.fresh_attempt = item.fresh_attempt
        cached.claimed_by = item.claimed_by
        if not worker_id:
            cached.transaction_id = ""
        return cached


@_requirement("PCK-11-same-object-worker")
def test_PCK_11_same_object_worker_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: _SameObjectWorkerQueue()) is None


class _BindStoresNothingQueue(FakeRemoteQueue):
    """`bind_transaction` stores nothing for a current claim."""

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        if _is_current_claim(self, item_id, claimed_by, claim_token):
            return None
        return super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )


class _BindClearsOtherBindingsQueue(FakeRemoteQueue):
    """Binding one item clears every other item's binding."""

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        for other in self.list_items():
            if other.id != item_id:
                self.clear_binding(other.id)
        super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )


class _FirstBindingKeptQueue(FakeRemoteQueue):
    """Only the first binding of an item is kept; later binds are ignored."""

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        existing = self.get_item(item_id)
        if existing is not None and existing.transaction_id:
            return None
        super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )


@pytest.mark.parametrize(
    "queue_cls,present,absent",
    [
        pytest.param(
            _BindStoresNothingQueue,
            ("bound, then redelivered", "binding replaced", "two items"),
            (),
            id="[PCK-11-stores-nothing]",
        ),
        pytest.param(
            _BindClearsOtherBindingsQueue,
            ("two items",),
            ("bound, then redelivered", "binding replaced"),
            id="[PCK-11-clears-others]",
        ),
        pytest.param(
            _FirstBindingKeptQueue,
            ("binding replaced",),
            ("bound, then redelivered", "two items"),
            id="[PCK-11-first-binding-kept]",
        ),
    ],
)
def test_PCK_11_bad_binding_fails_binding_kept_only(queue_cls, present, absent) -> None:
    message = _kit_failure(lambda: queue_cls())
    line = _single_obligation_line(message, "binding-kept")
    for label in present:
        assert label in line
    for label in absent:
        assert label not in line
    assert "binding-per-item:" not in message


class _MostRecentBindingQueue(FakeRemoteQueue):
    """`next_item` returns the most recent binding of any item, for a bound item."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._most_recent_binding = ""

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        self._most_recent_binding = transaction_id
        super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        # First delivery of a never-bound item keeps its empty transaction_id.
        if item is not None and item.transaction_id and self._most_recent_binding:
            item.transaction_id = self._most_recent_binding
        return item


@_requirement("PCK-12")
def test_PCK_12_other_items_binding_fails_binding_per_item(_pck_case) -> None:
    message = _kit_failure(lambda: _MostRecentBindingQueue())
    line = _single_obligation_line(message, "binding-per-item")
    assert "two items" in line
    assert "binding-kept:" not in message


class _SecondItemBindingQueue(FakeRemoteQueue):
    """Records bindings by item id; the second distinct item is overwritten on redelivery."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._bindings: dict[str, str] = {}
        self._bound_order: list[str] = []

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        if item_id not in self._bindings:
            self._bound_order.append(item_id)
        self._bindings[item_id] = transaction_id
        super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if (
            item is not None
            and item.retry_count > 0
            and len(self._bound_order) > 1
            and item.id == self._bound_order[1]
        ):
            item.transaction_id = self._second_item_transaction()
        return item

    def _second_item_transaction(self) -> str:
        raise NotImplementedError


class _SecondItemGetsFirstBindingQueue(_SecondItemBindingQueue):
    """On redelivery the second item carries the first item's bound transaction id."""

    def _second_item_transaction(self) -> str:
        return self._bindings[self._bound_order[0]]


@_requirement("PCK-12-second-item")
def test_PCK_12_second_item_with_first_binding_fails_binding_per_item(_pck_case) -> None:
    message = _kit_failure(lambda: _SecondItemGetsFirstBindingQueue())
    line = _single_obligation_line(message, "binding-per-item")
    assert "two items" in line
    assert "binding-kept:" not in message


class _SecondItemLosesBindingQueue(_SecondItemBindingQueue):
    """On redelivery the second item carries no transaction id."""

    def _second_item_transaction(self) -> str:
        return ""


@_requirement("PCK-11-second-item")
def test_PCK_11_second_item_without_binding_fails_binding_kept(_pck_case) -> None:
    message = _kit_failure(lambda: _SecondItemLosesBindingQueue())
    line = _single_obligation_line(message, "binding-kept")
    assert "two items" in line
    assert "binding-per-item:" not in message


class _DifferentItemAfterFailQueue(FakeRemoteQueue):
    """After a successful `fail(retry=True)`, delivers a different item id."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._failed_ids: set[str] = set()

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        if retry:
            self._failed_ids.add(item_id)
        return outcome

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None and item.id in self._failed_ids:
            item.id = "different-item-id"
        return item


@_requirement("PCK-14-different-item")
def test_PCK_14_different_item_after_fail_fails_settle(_pck_case) -> None:
    message = _kit_failure(lambda: _DifferentItemAfterFailQueue())
    line = _single_obligation_line(message, "settle")
    assert "fail(retry=True)" in line


class _BindRaisesRuntimeErrorQueue(_HandsOutClaimedItemQueue):
    """`bind_transaction` raises RuntimeError; also hands out claimed items.

    The exclusive-claim defect runs in an earlier case, so both lines prove
    the kit goes on after an unexpected error (PCK-06).
    """

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        # Only a current claim raises, so the stale-bind case still sees
        # QueueLeaseLostError and no stale-claim-refused line appears.
        if _is_current_claim(self, item_id, claimed_by, claim_token):
            raise RuntimeError("boom\nwith lines")
        return super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )


@_requirement("PCK-06-runtime-error")
def test_PCK_06_unexpected_bind_error_reported_and_checks_continue(_pck_case) -> None:
    message = _kit_failure(lambda: _BindRaisesRuntimeErrorQueue())
    lines = message.splitlines()

    # Header plus one line per obligation; the multi-line message stayed on its line.
    assert lines[0] == "queue provider broke 3 conformance obligation(s):"
    assert len(lines) == 4
    assert "boom\nwith lines" not in message
    assert lines[1].startswith("exclusive-claim:")
    assert "claimed item" in lines[1]
    assert lines[2].startswith("binding-kept:")
    assert "unexpected RuntimeError" in lines[2]
    assert "boom with lines" in lines[2]
    assert lines[3].startswith("binding-per-item:")
    assert "unexpected RuntimeError" in lines[3]


class _BindRaisesMemoryErrorQueue(FakeRemoteQueue):
    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        raise MemoryError("boom")


@_requirement("PCK-06-memory-error")
def test_PCK_06_memory_error_from_bind_propagates(_pck_case) -> None:
    with pytest.raises(MemoryError):
        check_queue_provider(lambda: _BindRaisesMemoryErrorQueue())


@_requirement("PCK-06-factory-error")
def test_PCK_06_factory_error_on_later_call_propagates(_pck_case) -> None:
    calls = 0

    def factory():
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("factory boom")
        return FakeRemoteQueue()

    with pytest.raises(RuntimeError, match="factory boom"):
        check_queue_provider(factory)

    assert calls == 2


@_requirement("PCK-17-import")
def test_PCK_17_import_rpacore_does_not_import_testing(_pck_case) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            'import rpacore, sys; assert "rpacore.testing" not in sys.modules',
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr


@_requirement("PCK-17-imports")
def test_PCK_17_testing_module_imports_only_stdlib_and_rpacore(_pck_case) -> None:
    tree = ast.parse((_REPO_ROOT / "rpacore" / "testing.py").read_text(encoding="utf-8"))

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0
            names = [node.module or ""]
        else:
            continue
        for name in names:
            top_level = name.split(".")[0]
            assert top_level == "rpacore" or top_level in sys.stdlib_module_names, name


@_requirement("PCK-03")
def test_PCK_03_sqlite_queue_passes_without_local_checkpoints(_pck_case, tmp_path) -> None:
    count = 0

    def factory():
        nonlocal count
        count += 1
        return SqliteQueue(
            {"db_path": str(tmp_path / f"q{count}.db"), "retry_delay": 0}
        )

    assert check_queue_provider(factory, local_checkpoints=False) is None

    message = _kit_failure(factory)
    line = _single_obligation_line(message, "repeat-settle")
    for label in ("complete", "fail(retry=False)", "fail(retry=True)"):
        assert label in line
    assert (
        line.index("complete")
        < line.index("fail(retry=False)")
        < line.index("fail(retry=True)")
    )
    assert "QueueLeaseLostError" in line


class _AcceptsIssuedTokenMixin:
    """Return the stored item's current claim when the token supplied is superseded."""

    def _current_claim_for_superseded_token(self, item_id, claim_token):
        stored = self.get_item(item_id)
        if (
            stored is not None
            and stored.status is QueueStatus.IN_PROGRESS
            and stored.claim_token
            and claim_token != stored.claim_token
        ):
            return stored.claimed_by, stored.claim_token
        return None


class _StaleBindAcceptedQueue(_AcceptsIssuedTokenMixin, FakeRemoteQueue):
    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        current = self._current_claim_for_superseded_token(item_id, claim_token)
        if current is not None:
            return super().bind_transaction(
                item_id, transaction_id, claimed_by=current[0], claim_token=current[1]
            )
        return super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )


class _StaleRenewAcceptedQueue(_AcceptsIssuedTokenMixin, FakeRemoteQueue):
    def renew_lease(self, item_id, *, claimed_by, claim_token):
        current = self._current_claim_for_superseded_token(item_id, claim_token)
        if current is not None:
            return super().renew_lease(
                item_id, claimed_by=current[0], claim_token=current[1]
            )
        return super().renew_lease(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )


class _StaleCompleteAcceptedQueue(_AcceptsIssuedTokenMixin, FakeRemoteQueue):
    def complete(self, item_id, *, claimed_by, claim_token):
        current = self._current_claim_for_superseded_token(item_id, claim_token)
        if current is not None:
            return super().complete(
                item_id, claimed_by=current[0], claim_token=current[1]
            )
        return super().complete(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )


class _StaleFailAcceptedQueue(_AcceptsIssuedTokenMixin, FakeRemoteQueue):
    """A superseded `fail` is applied with the current claim, ending it."""

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        current = self._current_claim_for_superseded_token(item_id, claim_token)
        if current is not None:
            return super().fail(
                item_id, retry=retry, claimed_by=current[0], claim_token=current[1]
            )
        return super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )


@pytest.mark.parametrize(
    "queue_cls,method",
    [
        pytest.param(_StaleBindAcceptedQueue, "bind_transaction", id="[PCK-13-bind_transaction]"),
        pytest.param(_StaleRenewAcceptedQueue, "renew_lease", id="[PCK-13-renew_lease]"),
        pytest.param(_StaleCompleteAcceptedQueue, "complete", id="[PCK-13-complete]"),
        pytest.param(_StaleFailAcceptedQueue, "fail", id="[PCK-13-fail]"),
    ],
)
def test_PCK_13_superseded_token_accepted_fails_stale_claim_refused(queue_cls, method) -> None:
    message = _kit_failure(lambda: queue_cls())
    line = _single_obligation_line(message, "stale-claim-refused")
    assert method in line


class _RememberedSettledOutcomeQueue(FakeRemoteQueue):
    """`fail` with a settled token returns its stored outcome without applying it."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._settled_outcomes: dict[str, QueueAttemptOutcome] = {}

    def complete(self, item_id, *, claimed_by, claim_token):
        result = super().complete(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )
        self._settled_outcomes[claim_token] = QueueAttemptOutcome.SUCCESSFUL
        return result

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        if claim_token in self._settled_outcomes and not _is_current_claim(
            self, item_id, claimed_by, claim_token
        ):
            return self._settled_outcomes[claim_token]
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        self._settled_outcomes[claim_token] = outcome
        return outcome


@_requirement("PCK-13-stored-outcome")
def test_PCK_13_stored_outcome_for_superseded_fail_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: _RememberedSettledOutcomeQueue()) is None


class _CompleteLeavesItemPendingQueue(FakeRemoteQueue):
    """`complete` settles, then the stored item goes back to pending."""

    def complete(self, item_id, *, claimed_by, claim_token):
        super().complete(item_id, claimed_by=claimed_by, claim_token=claim_token)
        entry = self._by_id[item_id]
        entry.item.status = QueueStatus.PENDING
        entry.item.claimed_by = ""
        entry.item.claimed_at = None
        entry.item.claim_token = ""
        # The settled token/outcome is kept, so a repeated complete still passes.


class _FailRetryReturnsFailedQueue(FakeRemoteQueue):
    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        if retry:
            return QueueAttemptOutcome.FAILED
        return outcome


class _FailRetryNeverRedeliversQueue(FakeRemoteQueue):
    """`fail(retry=True)` returns RETRY_SCHEDULED but settles the item as failed."""

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        if retry:
            super().fail(
                item_id, retry=False, claimed_by=claimed_by, claim_token=claim_token
            )
            return QueueAttemptOutcome.RETRY_SCHEDULED
        return super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )


class _FailNoRetryLeavesPendingQueue(FakeRemoteQueue):
    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        if not retry:
            # Delegated outcome is discarded: only the pending branch is wrong.
            super().fail(
                item_id, retry=True, claimed_by=claimed_by, claim_token=claim_token
            )
            return QueueAttemptOutcome.FAILED
        return super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )


class _FailNoRetryReturnsRetryScheduledQueue(FakeRemoteQueue):
    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        if not retry:
            return QueueAttemptOutcome.RETRY_SCHEDULED
        return outcome


class _FailReturnsNoneQueue(FakeRemoteQueue):
    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        return None


@pytest.mark.parametrize(
    "queue_cls,label",
    [
        pytest.param(
            _CompleteLeavesItemPendingQueue, "complete", id="[PCK-14-complete-pending]"
        ),
        pytest.param(
            _FailRetryReturnsFailedQueue,
            "fail(retry=True)",
            id="[PCK-14-fail-retry-returns-failed]",
        ),
        pytest.param(
            _FailRetryNeverRedeliversQueue,
            "fail(retry=True)",
            id="[PCK-14-fail-retry-never-redelivers]",
        ),
        pytest.param(
            _FailNoRetryLeavesPendingQueue,
            "fail(retry=False)",
            id="[PCK-14-fail-no-retry-pending]",
        ),
        pytest.param(
            _FailNoRetryReturnsRetryScheduledQueue,
            "fail(retry=False)",
            id="[PCK-14-fail-no-retry-returns-retry]",
        ),
    ],
)
def test_PCK_14_bad_settle_fails_settle_only(queue_cls, label) -> None:
    message = _kit_failure(lambda: queue_cls())
    line = _single_obligation_line(message, "settle")
    assert label in line


class _CompleteNoopQueue(FakeRemoteQueue):
    """`complete` validates the current claim, then returns without settling."""

    def complete(self, item_id, *, claimed_by, claim_token):
        if _is_current_claim(self, item_id, claimed_by, claim_token):
            return None
        return super().complete(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )


@_requirement("PCK-14-complete-noop")
def test_PCK_14_complete_noop_fails_settle_complete_only(_pck_case) -> None:
    message = _kit_failure(lambda: _CompleteNoopQueue())
    line = _single_obligation_line(message, "settle")
    assert "complete" in line
    assert "still renewable after complete" in line
    assert "fail(retry=False)" not in line
    assert "fail(retry=True)" not in line


class _FailNoRetryNoopQueue(FakeRemoteQueue):
    """`fail(retry=False)` on the current claim returns FAILED without settling."""

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        if not retry and _is_current_claim(self, item_id, claimed_by, claim_token):
            return QueueAttemptOutcome.FAILED
        return super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )


@_requirement("PCK-14-fail-no-retry-noop")
def test_PCK_14_fail_no_retry_noop_fails_settle_fail_only(_pck_case) -> None:
    message = _kit_failure(lambda: _FailNoRetryNoopQueue())
    line = _single_obligation_line(message, "settle")
    assert "fail(retry=False)" in line
    assert "still renewable after fail(retry=False)" in line
    assert "complete:" not in line
    assert "fail(retry=True)" not in line


@_requirement("PCK-14-fail-returns-none")
def test_PCK_14_fail_returning_none_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: _FailReturnsNoneQueue()) is None


class _RepeatSettleRefusedQueue(FakeRemoteQueue):
    """A repeated settle with a settled token raises QueueLeaseLostError."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._settled_tokens: set[str] = set()

    def complete(self, item_id, *, claimed_by, claim_token):
        if claim_token in self._settled_tokens:
            raise QueueLeaseLostError(
                f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
            )
        super().complete(item_id, claimed_by=claimed_by, claim_token=claim_token)
        self._settled_tokens.add(claim_token)

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        if claim_token in self._settled_tokens:
            raise QueueLeaseLostError(
                f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
            )
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        self._settled_tokens.add(claim_token)
        return outcome


@_requirement("PCK-15-repeat-refused")
def test_PCK_15_repeat_settle_refused_fails_repeat_settle_only(_pck_case) -> None:
    message = _kit_failure(lambda: _RepeatSettleRefusedQueue())
    line = _single_obligation_line(message, "repeat-settle")
    for label in ("complete", "fail(retry=False)", "fail(retry=True)"):
        assert label in line

    assert (
        check_queue_provider(
            lambda: _RepeatSettleRefusedQueue(), local_checkpoints=False
        )
        is None
    )


@_requirement("PCK-16")
def test_PCK_16_kit_creates_no_files_and_calls_only_factory_providers(
    _pck_case, tmp_path, monkeypatch
) -> None:
    factory = _RecordingFactory(lambda: FakeRemoteQueue())

    monkeypatch.chdir(tmp_path)
    assert check_queue_provider(factory) is None

    assert list(tmp_path.iterdir()) == []
    assert factory.calls == len(factory.instances)
    assert len({id(instance) for instance in factory.instances}) == factory.calls
    assert factory.instances[0].calls == []
    assert all(len(instance.calls) >= 1 for instance in factory.instances[1:])
    assert sum(len(instance.calls) for instance in factory.instances) > 0


class _StaleFailReturnsDifferentOutcomeQueue(FakeRemoteQueue):
    """A superseded `fail` returns FAILED without applying anything."""

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        stored = self.get_item(item_id)
        if (
            stored is not None
            and stored.status is QueueStatus.IN_PROGRESS
            and stored.claim_token
            and claim_token != stored.claim_token
        ):
            return QueueAttemptOutcome.FAILED
        return super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )


@_requirement("PCK-13-fail-outcome-mismatch")
def test_PCK_13_superseded_fail_outcome_mismatch_fails_stale_only(_pck_case) -> None:
    message = _kit_failure(lambda: _StaleFailReturnsDifferentOutcomeQueue())
    line = _single_obligation_line(message, "stale-claim-refused")
    assert "fail:" in line
    assert "other than the first claim's settled outcome" in line
    assert "ended the current claim" not in line


class _StaleFailEndsClaimThenRaisesQueue(FakeRemoteQueue):
    """A superseded `fail` ends the current claim, then raises QueueLeaseLostError."""

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        stored = self.get_item(item_id)
        if (
            stored is not None
            and stored.status is QueueStatus.IN_PROGRESS
            and stored.claim_token
            and claim_token != stored.claim_token
        ):
            super().fail(
                item_id,
                retry=retry,
                claimed_by=stored.claimed_by,
                claim_token=stored.claim_token,
            )
            raise QueueLeaseLostError(
                f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
            )
        return super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )


@_requirement("PCK-13-fail-ends-claim-then-raises")
def test_PCK_13_superseded_fail_ending_claim_fails_stale_only(_pck_case) -> None:
    message = _kit_failure(lambda: _StaleFailEndsClaimThenRaisesQueue())
    line = _single_obligation_line(message, "stale-claim-refused")
    assert "fail:" in line
    assert "ended the current claim" in line


class _StoredTokenRepeatsOnRedeliveryQueue(FakeRemoteQueue):
    """The stored claim token is reset to the first token on redelivery."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._first_tokens: dict[str, str] = {}

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is None:
            return None
        first_token = self._first_tokens.setdefault(item.id, item.claim_token)
        if item.claim_token != first_token:
            self._by_id[item.id].item.claim_token = first_token
            item.claim_token = first_token
        return item


@_requirement("PCK-09-stored-token-repeats")
def test_PCK_09_stored_token_repeating_fails_new_claim_token_only(_pck_case) -> None:
    message = _kit_failure(lambda: _StoredTokenRepeatsOnRedeliveryQueue())
    line = _single_obligation_line(message, "new-claim-token")
    assert "redelivery" in line
    assert "stale-claim-refused:" not in message


class _InvalidTokenStaleAcceptedQueue(FakeRemoteQueue):
    """Stored token becomes "" on redelivery; superseded bind/renew/complete are
    accepted silently, and a superseded `fail` returns the first settled outcome."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._first_tokens: dict[str, str] = {}
        self._settled_outcomes: dict[str, QueueAttemptOutcome] = {}

    def _is_superseded(self, item_id, claim_token) -> bool:
        stored = self.get_item(item_id)
        return (
            stored is not None
            and stored.status is QueueStatus.IN_PROGRESS
            and claim_token != stored.claim_token
        )

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is None:
            return None
        first_token = self._first_tokens.setdefault(item.id, item.claim_token)
        if item.claim_token != first_token:
            self._by_id[item.id].item.claim_token = ""
            item.claim_token = ""
        return item

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        if self._is_superseded(item_id, claim_token):
            return None
        return super().bind_transaction(
            item_id, transaction_id, claimed_by=claimed_by, claim_token=claim_token
        )

    def renew_lease(self, item_id, *, claimed_by, claim_token):
        if self._is_superseded(item_id, claim_token):
            return None
        return super().renew_lease(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )

    def complete(self, item_id, *, claimed_by, claim_token):
        if self._is_superseded(item_id, claim_token):
            return None
        return super().complete(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        if claim_token in self._settled_outcomes and self._is_superseded(
            item_id, claim_token
        ):
            return self._settled_outcomes[claim_token]
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        self._settled_outcomes[claim_token] = outcome
        return outcome


@_requirement("PCK-13-invalid-token-stale")
def test_PCK_13_invalid_redelivered_token_still_checked_for_stale(_pck_case) -> None:
    lines = _kit_failure(lambda: _InvalidTokenStaleAcceptedQueue()).splitlines()
    assert lines[0] == "queue provider broke 2 conformance obligation(s):"
    assert len(lines) == 3
    assert lines[1].startswith("new-claim-token:")
    assert "redelivery" in lines[1]
    assert lines[2].startswith("stale-claim-refused:")
    for label in ("bind_transaction", "renew_lease", "complete"):
        assert label in lines[2]
    assert "fail:" not in lines[2]


class _RepeatFailDifferentOutcomeQueue(FakeRemoteQueue):
    """Second `fail` with a settled token (before any new claim) returns the opposite outcome."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._settled_tokens: set[str] = set()

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        stored = self.get_item(item_id)
        if (
            claim_token in self._settled_tokens
            and stored is not None
            and stored.status is not QueueStatus.IN_PROGRESS
        ):
            return (
                QueueAttemptOutcome.FAILED
                if retry
                else QueueAttemptOutcome.RETRY_SCHEDULED
            )
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        self._settled_tokens.add(claim_token)
        return outcome


@_requirement("PCK-15-fail-different-outcome")
def test_PCK_15_repeat_fail_different_outcome_fails_repeat_settle(_pck_case) -> None:
    message = _kit_failure(lambda: _RepeatFailDifferentOutcomeQueue())
    line = _single_obligation_line(message, "repeat-settle")
    assert "fail(retry=False)" in line
    assert "fail(retry=True)" in line
    assert "complete:" not in line


class _SecondCompleteRuntimeErrorQueue(FakeRemoteQueue):
    """Second `complete` with a settled token raises a multi-line RuntimeError."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._completed_tokens: set[str] = set()

    def _raise_on_second_complete(self) -> None:
        raise RuntimeError("boom\nwith lines\nmore")

    def complete(self, item_id, *, claimed_by, claim_token):
        if claim_token in self._completed_tokens:
            self._raise_on_second_complete()
        super().complete(item_id, claimed_by=claimed_by, claim_token=claim_token)
        self._completed_tokens.add(claim_token)


class _SecondCompleteMemoryErrorQueue(_SecondCompleteRuntimeErrorQueue):
    def _raise_on_second_complete(self) -> None:
        raise MemoryError("boom")


@_requirement("PCK-15-second-settle-memory-error")
def test_PCK_15_second_complete_memory_error_propagates(_pck_case) -> None:
    with pytest.raises(MemoryError):
        check_queue_provider(lambda: _SecondCompleteMemoryErrorQueue())


@_requirement("PCK-15-second-settle-multiline")
def test_PCK_15_second_complete_multiline_error_stays_on_one_line(_pck_case) -> None:
    message = _kit_failure(lambda: _SecondCompleteRuntimeErrorQueue())
    line = _single_obligation_line(message, "repeat-settle")
    assert "complete" in line
    assert "RuntimeError" in line
    assert "boom with lines more" in line
    assert "boom\nwith lines" not in message


def _assert_obligation_only(message, obligation, present, absent) -> None:
    """One obligation line: `present` entry labels in order, `absent` nowhere on it."""
    line = _single_obligation_line(message, obligation)
    positions = []
    for label in present:
        assert f"{label}:" in line
        positions.append(line.index(f"{label}:"))
    assert positions == sorted(positions)
    for label in absent:
        assert f"{label}:" not in line


def _assert_due_probe_only(message, present, absent) -> None:
    _assert_obligation_only(message, "due-probe", present, absent)


class _ProbeClaimsItemQueue(FakeRemoteQueue):
    def has_due_item(self):
        return self.next_item() is not None


@_requirement("PCK-18-claims-item")
def test_PCK_18_probe_claiming_item_fails_due_probe(_pck_case) -> None:
    _assert_due_probe_only(
        _kit_failure(lambda: _ProbeClaimsItemQueue()),
        ("pending item", "claimed and pending", "delayed item"),
        ("empty queue", "claimed item"),
    )


class _ProbeAlwaysTrueQueue(FakeRemoteQueue):
    def has_due_item(self):
        return True


@_requirement("PCK-18-always-true")
def test_PCK_18_probe_always_true_fails_due_probe(_pck_case) -> None:
    _assert_due_probe_only(
        _kit_failure(lambda: _ProbeAlwaysTrueQueue()),
        ("empty queue", "claimed item"),
        ("pending item", "delayed item"),
    )


class _ProbeAlwaysFalseQueue(FakeRemoteQueue):
    def has_due_item(self):
        return False


@_requirement("PCK-18-always-false")
def test_PCK_18_probe_always_false_fails_due_probe(_pck_case) -> None:
    _assert_due_probe_only(
        _kit_failure(lambda: _ProbeAlwaysFalseQueue()),
        ("pending item", "claimed and pending", "delayed item"),
        ("empty queue", "claimed item"),
    )


class _ProbePendingAndNoneClaimedQueue(FakeRemoteQueue):
    """Probe is True only when something is pending and nothing is claimed."""

    def has_due_item(self):
        items = self.list_items()
        return any(
            item.status is QueueStatus.PENDING for item in items
        ) and not any(item.status is QueueStatus.IN_PROGRESS for item in items)


@_requirement("PCK-18-mixed-state")
def test_PCK_18_probe_false_with_claimed_and_pending_fails_due_probe(
    _pck_case,
) -> None:
    _assert_due_probe_only(
        _kit_failure(lambda: _ProbePendingAndNoneClaimedQueue()),
        ("claimed and pending",),
        ("empty queue", "pending item", "claimed item", "delayed item"),
    )


class _ProbeReturnsIntQueue(FakeRemoteQueue):
    def has_due_item(self):
        return 1  # PCK-18 defect: truthy non-bool probe result


@_requirement("PCK-18-non-bool")
def test_PCK_18_probe_returning_non_bool_fails_due_probe(_pck_case) -> None:
    _assert_due_probe_only(
        _kit_failure(lambda: _ProbeReturnsIntQueue()),
        (
            "empty queue",
            "pending item",
            "claimed item",
            "claimed and pending",
            "delayed item",
        ),
        (),
    )


class _AvailableAtHonoringQueue(FakeRemoteQueue):
    """`next_item` skips pending items whose `available_at` is in the future."""

    def next_item(self, worker_id: str = ""):
        now = datetime.now(timezone.utc)
        with self._lock:
            hidden = [
                entry
                for entry in self._items
                if entry.item.status is QueueStatus.PENDING
                and entry.item.available_at is not None
                and entry.item.available_at > now
            ]
            for entry in hidden:
                entry.item.status = QueueStatus.IN_PROGRESS
            try:
                return super().next_item(worker_id)
            finally:
                for entry in hidden:
                    entry.item.status = QueueStatus.PENDING


class _DelayedItemProbeTrueQueue(_AvailableAtHonoringQueue):
    def has_due_item(self):
        # Ignores `available_at`: True for any pending item, delayed or not.
        return any(
            item.status is QueueStatus.PENDING for item in self.list_items()
        )


@_requirement("PCK-18-delayed")
def test_PCK_18_probe_true_for_undelivered_delayed_item_fails_due_probe(
    _pck_case,
) -> None:
    _assert_due_probe_only(
        _kit_failure(lambda: _DelayedItemProbeTrueQueue()),
        ("delayed item",),
        ("empty queue", "pending item", "claimed item"),
    )


class _ProbeInvalidatesClaimQueue(FakeRemoteQueue):
    def has_due_item(self):
        for item in self.list_items():
            if item.status is QueueStatus.IN_PROGRESS:
                self.expire_claim(item.id)
                return False
        return super().has_due_item()


@_requirement("PCK-18-claim-invalidated")
def test_PCK_18_probe_invalidating_claim_fails_due_probe(_pck_case) -> None:
    _assert_due_probe_only(
        _kit_failure(lambda: _ProbeInvalidatesClaimQueue()),
        ("claimed item",),
        ("empty queue", "pending item", "delayed item"),
    )


class _ProbeRaisesRuntimeErrorQueue(FakeRemoteQueue):
    def has_due_item(self):
        raise RuntimeError("boom\nwith lines\nmore")


@_requirement("PCK-18-raising-probe")
def test_PCK_18_raising_probe_fails_all_due_probe_cases(_pck_case) -> None:
    message = _kit_failure(lambda: _ProbeRaisesRuntimeErrorQueue())
    _assert_due_probe_only(
        message,
        (
            "empty queue",
            "pending item",
            "claimed item",
            "claimed and pending",
            "delayed item",
        ),
        (),
    )
    assert "RuntimeError" in message
    assert "boom with lines more" in message
    assert "boom\nwith lines" not in message


@_requirement("PCK-18-fake-aggregation")
def test_PCK_18_fake_has_due_item_aggregates_statuses(_pck_case) -> None:
    # (a) One pending and one claimed item: a due item exists.
    queue = FakeRemoteQueue()
    queue.add(QueueItem(reference="claimed", payload={"conformance": 1}))
    queue.add(QueueItem(reference="pending", payload={"conformance": 2}))
    assert queue.next_item("worker-a") is not None
    assert queue.has_due_item() is True

    # (b) Only a completed item: nothing is due.
    queue = FakeRemoteQueue()
    queue.add(QueueItem(reference="completed", payload={"conformance": 1}))
    delivered = queue.next_item("worker-a")
    assert delivered is not None
    queue.complete(
        delivered.id, claimed_by=delivered.claimed_by, claim_token=delivered.claim_token
    )
    assert queue.has_due_item() is False

    # (c) Only a finally-failed item: nothing is due.
    queue = FakeRemoteQueue()
    queue.add(QueueItem(reference="failed", payload={"conformance": 1}))
    delivered = queue.next_item("worker-a")
    assert delivered is not None
    queue.fail(
        delivered.id,
        retry=False,
        claimed_by=delivered.claimed_by,
        claim_token=delivered.claim_token,
    )
    assert queue.has_due_item() is False


class _PhantomOnEmptyProbeTrueQueue(_ReturnsItemOnEmptyQueue):
    def has_due_item(self):
        super().has_due_item()  # log the call, so the test can count it
        return True


@_requirement("PCK-18-skip-on-empty-claim")
def test_PCK_18_due_probe_skipped_after_empty_queue_claim_failure(
    _pck_case,
) -> None:
    factory = _RecordingFactory(lambda: _PhantomOnEmptyProbeTrueQueue())

    message = _kit_failure(factory)
    line = _single_obligation_line(message, "claim")
    assert "empty queue" in line
    assert "due-probe:" not in message
    assert (
        sum(len(instance.calls_for("has_due_item")) for instance in factory.instances)
        == 0
    )


class _AvailableAtHonoringProbeQueue(_AvailableAtHonoringQueue):
    def has_due_item(self):
        now = datetime.now(timezone.utc)
        return any(
            item.status is QueueStatus.PENDING
            and (item.available_at is None or item.available_at <= now)
            for item in self.list_items()
        )


@_requirement("PCK-18-available-at-honored")
def test_PCK_18_available_at_honoring_provider_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: _AvailableAtHonoringProbeQueue()) is None


@_requirement("PCK-23")
def test_PCK_23_provider_without_probe_skips_due_probe(_pck_case) -> None:
    factory = _RecordingFactory(lambda: _NoProbeQueue())

    assert check_queue_provider(factory) is None

    assert factory.calls == 1 + 18
    assert all(
        not callable(getattr(instance, "has_due_item", None))
        and not callable(getattr(instance, "next_due_at", None))
        for instance in factory.instances
    )


class _NonCallableProbeQueue(FakeRemoteQueue):
    has_due_item = None  # type: ignore[assignment]  # PCK-23 defect: probe not callable


@_requirement("PCK-23-non-callable-probe")
def test_PCK_23_non_callable_probe_skips_due_probe(_pck_case) -> None:
    factory = _RecordingFactory(lambda: _NonCallableProbeQueue())

    assert check_queue_provider(factory) is None

    # 18 always cases plus the 5 fresh-attempt cases and the 5 due-time
    # cases (the fake's consume and next_due_at methods are present); only
    # the due-probe cases are skipped.
    assert factory.calls == 1 + 28


def _assert_due_time_only(message, present, absent) -> None:
    _assert_obligation_only(message, "due-time", present, absent)


class _DueTimeNonNoneOnEmptyQueue(FakeRemoteQueue):
    def next_due_at(self):
        if not self.list_items():
            return datetime.now(timezone.utc)
        return super().next_due_at()


@_requirement("WRK-13-empty")
def test_WRK_13_non_none_on_empty_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeNonNoneOnEmptyQueue()),
        ("empty queue",),
        ("pending item", "delayed item", "delayed plus due item", "never naive"),
    )


class _DueTimeClaimsPendingQueue(FakeRemoteQueue):
    def next_due_at(self):
        result = super().next_due_at()
        self.next_item()
        return result


@_requirement("WRK-13-pending-delivers-nothing")
def test_WRK_13_probe_taking_pending_item_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeClaimsPendingQueue()),
        ("pending item",),
        ("empty queue", "delayed item", "delayed plus due item", "never naive"),
    )


class _DueTimeLaterForDelayedQueue(FakeRemoteQueue):
    def next_due_at(self):
        pending = [
            item
            for item in self.list_items()
            if item.status is QueueStatus.PENDING
        ]
        if pending and all(item.available_at is not None for item in pending):
            return datetime(2101, 1, 1, tzinfo=timezone.utc)
        return super().next_due_at()


@_requirement("WRK-13-delayed-later")
def test_WRK_13_later_than_delayed_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeLaterForDelayedQueue()),
        ("delayed item",),
        ("empty queue", "pending item", "delayed plus due item", "never naive"),
    )


class _DueTimeLaterWithDueQueue(FakeRemoteQueue):
    def next_due_at(self):
        pending = [
            item
            for item in self.list_items()
            if item.status is QueueStatus.PENDING
        ]
        delayed = datetime(2100, 1, 1, tzinfo=timezone.utc)
        has_delayed = any(item.available_at == delayed for item in pending)
        has_due = any(item.available_at is None for item in pending)
        if has_delayed and has_due:
            return datetime(2101, 1, 1, tzinfo=timezone.utc)
        return super().next_due_at()


@_requirement("WRK-13-delayed-plus-due-later")
def test_WRK_13_later_than_delayed_with_due_item_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeLaterWithDueQueue()),
        ("delayed plus due item",),
        ("empty queue", "pending item", "delayed item", "never naive"),
    )


class _DueTimeNaiveQueue(FakeRemoteQueue):
    def next_due_at(self):
        due = sum(
            1
            for item in self.list_items()
            if item.status is QueueStatus.PENDING and item.available_at is None
        )
        if due >= 2:
            return datetime.now()
        return super().next_due_at()


@_requirement("WRK-13-never-naive")
def test_WRK_13_naive_result_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeNaiveQueue()),
        ("never naive",),
        ("empty queue", "pending item", "delayed item", "delayed plus due item"),
    )


class _DueTimeNoneForDelayedQueue(FakeRemoteQueue):
    def next_due_at(self):
        pending = [
            item
            for item in self.list_items()
            if item.status is QueueStatus.PENDING
        ]
        if pending and all(item.available_at is not None for item in pending):
            return None
        return super().next_due_at()


@_requirement("WRK-13-delayed-none")
def test_WRK_13_none_for_delayed_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeNoneForDelayedQueue()),
        ("delayed item",),
        ("empty queue", "pending item", "delayed plus due item", "never naive"),
    )


class _DueTimeNoneForPendingQueue(FakeRemoteQueue):
    def next_due_at(self):
        pending = [
            item
            for item in self.list_items()
            if item.status is QueueStatus.PENDING
        ]
        if len(pending) == 1 and pending[0].available_at is None:
            return None
        return super().next_due_at()


@_requirement("WRK-13-pending-none")
def test_WRK_13_none_for_single_pending_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeNoneForPendingQueue()),
        ("pending item",),
        ("empty queue", "delayed item", "delayed plus due item", "never naive"),
    )


class _DueTimeNoneForDelayedPlusDueQueue(FakeRemoteQueue):
    def next_due_at(self):
        pending = [
            item
            for item in self.list_items()
            if item.status is QueueStatus.PENDING
        ]
        has_delayed = any(item.available_at is not None for item in pending)
        has_due = any(item.available_at is None for item in pending)
        if has_delayed and has_due:
            return None
        return super().next_due_at()


@_requirement("WRK-13-delayed-plus-due-none")
def test_WRK_13_none_for_delayed_plus_due_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeNoneForDelayedPlusDueQueue()),
        ("delayed plus due item",),
        ("empty queue", "pending item", "delayed item", "never naive"),
    )


class _OffsetlessTzInfo(tzinfo):
    def utcoffset(self, dt):
        return None

    def dst(self, dt):
        return None

    def tzname(self, dt):
        return None


class _DueTimeOffsetlessQueue(FakeRemoteQueue):
    def next_due_at(self):
        due = sum(
            1
            for item in self.list_items()
            if item.status is QueueStatus.PENDING and item.available_at is None
        )
        if due >= 2:
            return datetime(2100, 1, 1, tzinfo=_OffsetlessTzInfo())
        return super().next_due_at()


@_requirement("WRK-13-never-naive-offsetless")
def test_WRK_13_offsetless_result_fails_due_time(_pck_case) -> None:
    _assert_due_time_only(
        _kit_failure(lambda: _DueTimeOffsetlessQueue()),
        ("never naive",),
        ("empty queue", "pending item", "delayed item", "delayed plus due item"),
    )


class _DueTimeNonDatetimeQueue(FakeRemoteQueue):
    def next_due_at(self):
        pending = [
            item
            for item in self.list_items()
            if item.status is QueueStatus.PENDING
        ]
        if len(pending) == 1 and pending[0].available_at is None:
            return "not-a-datetime"
        return super().next_due_at()


@_requirement("WRK-13-pending-nondatetime")
def test_WRK_13_nondatetime_result_fails_due_time_cleanly(_pck_case) -> None:
    message = _kit_failure(lambda: _DueTimeNonDatetimeQueue())
    _assert_due_time_only(
        message,
        ("pending item",),
        ("empty queue", "delayed item", "delayed plus due item", "never naive"),
    )
    line = _single_obligation_line(message, "due-time")
    assert "expected an aware datetime" in line


class _NoNextDueAtQueue(FakeRemoteQueue):
    next_due_at = None  # type: ignore[assignment]  # WRK-13 defect: method absent


@_requirement("WRK-13-skip-absent")
def test_WRK_13_due_time_skipped_without_next_due_at(_pck_case) -> None:
    factory = _RecordingFactory(lambda: _NoNextDueAtQueue())

    assert check_queue_provider(factory) is None

    # 18 always cases plus 5 fresh-attempt and 5 due-probe; only the
    # due-time cases are skipped.
    assert factory.calls == 1 + 28
    assert all(
        not callable(getattr(instance, "next_due_at", None))
        for instance in factory.instances
    )
    assert (
        sum(len(instance.calls_for("has_due_item")) for instance in factory.instances)
        == 5
    )


@_requirement("WRK-13-skip-claim-failed")
def test_WRK_13_due_time_skipped_when_claim_cases_failed(_pck_case) -> None:
    factory = _RecordingFactory(lambda: _ReturnsItemOnEmptyQueue())

    message = _kit_failure(factory)
    line = _single_obligation_line(message, "claim")
    assert "empty queue" in line
    assert "due-time:" not in message
    assert (
        sum(len(instance.calls_for("next_due_at")) for instance in factory.instances)
        == 0
    )


@_requirement("PCK-25-smoke-pinned")
def test_PCK_25_installed_wheel_smoke_runs_conformance_kit(_pck_case) -> None:
    source = (_REPO_ROOT / "scripts" / "validate_installed_wheel.py").read_text(
        encoding="utf-8"
    )

    assert "from rpacore.testing import check_queue_provider" in source
    assert "rpacore.testing" in source
    assert "check_queue_provider" in source
    assert "local_checkpoints=False" in source
    assert '"retry_delay": 0' in source
    assert "Installed queue provider conformance kit passed" in source


@_requirement("PCK-20-page-examples-compile")
def test_PCK_20_extension_points_python_blocks_compile(_pck_case) -> None:
    page = (_REPO_ROOT / "docs" / "extension-points.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```python\n(.*?)```", page, flags=re.DOTALL)

    assert blocks
    for block in blocks:
        compile(block, "docs/extension-points.md", "exec")


_FRESH_ATTEMPT_LABELS = (
    "added flag delivered",
    "flag survives retry without consume",
    "consume clears for current claim",
    "repeated consume succeeds",
    "superseded claim refused",
)


class _FlagStrippedOnFirstDeliveryQueue(FakeRemoteQueue):
    """RQ-29 defect: a first delivery drops the flag; redeliveries keep it."""

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None and item.retry_count == 0:
            item.fresh_attempt = False
        return item


class _FlagClearedByFailQueue(FakeRemoteQueue):
    """RQ-29 defect: `fail(retry=True)` clears the flag without consuming."""

    def fail(self, item_id, *, retry=True, claimed_by, claim_token):
        outcome = super().fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        )
        if retry:
            entry = self._by_id.get(item_id)
            if entry is not None:
                entry.item.fresh_attempt = False
        return outcome


class _ConsumeDoesNotClearQueue(FakeRemoteQueue):
    """RQ-29 defect: consume accepts a current claim but keeps the flag."""

    def consume_fresh_attempt(self, item_id, *, claimed_by, claim_token):
        if _is_current_claim(self, item_id, claimed_by, claim_token):
            return None
        return super().consume_fresh_attempt(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )


class _ConsumeOnceOnlyQueue(FakeRemoteQueue):
    """RQ-29 defect: a second consume with the same claim is refused."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._consumed_tokens: set[str] = set()

    def consume_fresh_attempt(self, item_id, *, claimed_by, claim_token):
        if claim_token in self._consumed_tokens:
            raise QueueLeaseLostError(
                f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
            )
        result = super().consume_fresh_attempt(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )
        self._consumed_tokens.add(claim_token)
        return result


class _StaleConsumeAcceptedQueue(_AcceptsIssuedTokenMixin, FakeRemoteQueue):
    """RQ-29 defect: consume with a superseded claim is applied as current."""

    def consume_fresh_attempt(self, item_id, *, claimed_by, claim_token):
        current = self._current_claim_for_superseded_token(item_id, claim_token)
        if current is not None:
            return super().consume_fresh_attempt(
                item_id, claimed_by=current[0], claim_token=current[1]
            )
        return super().consume_fresh_attempt(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        )


@pytest.mark.parametrize(
    "queue_cls,label",
    [
        pytest.param(
            _FlagStrippedOnFirstDeliveryQueue,
            "added flag delivered",
            id="[RQ-29-added-flag-delivered]",
        ),
        pytest.param(
            _FlagClearedByFailQueue,
            "flag survives retry without consume",
            id="[RQ-29-flag-survives-retry]",
        ),
        pytest.param(
            _ConsumeDoesNotClearQueue,
            "consume clears for current claim",
            id="[RQ-29-consume-clears]",
        ),
        pytest.param(
            _ConsumeOnceOnlyQueue,
            "repeated consume succeeds",
            id="[RQ-29-repeated-consume]",
        ),
        pytest.param(
            _StaleConsumeAcceptedQueue,
            "superseded claim refused",
            id="[RQ-29-superseded-claim]",
        ),
    ],
)
def test_RQ_29_broken_fresh_attempt_fails_only_that_case(queue_cls, label) -> None:
    message = _kit_failure(lambda: queue_cls())
    line = _single_obligation_line(message, "fresh-attempt")
    assert label in line
    for other in _FRESH_ATTEMPT_LABELS:
        if other != label:
            assert other not in line


class _NoConsumeFreshQueue(FakeRemoteQueue):
    consume_fresh_attempt = None  # type: ignore[assignment]  # RQ-30 defect: method absent


@_requirement("RQ-30-no-consume-method")
def test_RQ_30_provider_without_consume_skips_fresh_attempt(_pck_case) -> None:
    factory = _RecordingFactory(lambda: _NoConsumeFreshQueue())

    assert check_queue_provider(factory) is None

    # 18 always cases plus 5 due-probe and 5 due-time; the fresh-attempt
    # cases are skipped.
    assert factory.calls == 1 + 28
    assert (
        sum(
            len(instance.calls_for("consume_fresh_attempt"))
            for instance in factory.instances
        )
        == 0
    )


@_requirement("RQ-30-claim-failed")
def test_RQ_30_fresh_attempt_skipped_when_claim_cases_failed(_pck_case) -> None:
    factory = _RecordingFactory(lambda: _ReturnsItemOnEmptyQueue())

    message = _kit_failure(factory)
    line = _single_obligation_line(message, "claim")
    assert "empty queue" in line
    assert "fresh-attempt:" not in message
    assert (
        sum(
            len(instance.calls_for("consume_fresh_attempt"))
            for instance in factory.instances
        )
        == 0
    )


@_requirement("RQ-31-sqlite")
def test_RQ_31_kit_passes_sqlite_queue_without_local_checkpoints(
    _pck_case, tmp_path
) -> None:
    count = 0

    def factory():
        nonlocal count
        count += 1
        return SqliteQueue(
            {"db_path": str(tmp_path / f"q{count}.db"), "retry_delay": 0}
        )

    assert check_queue_provider(factory, local_checkpoints=False) is None

    # 1 + 30 cases run without local checkpoints, fresh-attempt, due-probe
    # and due-time cases among them (the fake run below pins its own 1 + 33
    # with consume-call counts).
    assert count == 1 + 30


@_requirement("RQ-31-fake")
def test_RQ_31_kit_passes_fake_with_one_retry_including_fresh(_pck_case) -> None:
    factory = _RecordingFactory(lambda: FakeRemoteQueue(max_retries=1))

    assert check_queue_provider(factory) is None

    assert factory.calls == 1 + 33
    # Fresh-attempt cases consumed: current-claim (1) + repeated (2) +
    # superseded (1); the added-flag and survives-retry cases never consume.
    assert (
        sum(
            len(instance.calls_for("consume_fresh_attempt"))
            for instance in factory.instances
        )
        == 4
    )
