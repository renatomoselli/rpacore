"""Tests for the queue-provider conformance kit (``rpacore/testing.py``)."""

from __future__ import annotations

import ast
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from rpacore.queue import QueueItem, QueueLeaseLostError, QueueStatus
from rpacore.testing import check_queue_provider
from tests.fake_remote_queue import FakeRemoteQueue

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _requirement(case_id: str):
    """Put ``case_id`` in a single-case test's node id, so ``-v`` prints it."""
    return pytest.mark.parametrize("_pck_case", [pytest.param(None, id=f"[{case_id}]")])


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


@_requirement("PCK-01")
def test_PCK_01_correct_provider_passes_and_factory_call_count(_pck_case) -> None:
    factory = _RecordingFactory(lambda: FakeRemoteQueue())

    assert check_queue_provider(factory) is None

    # One call for the `methods` check plus one per case that runs
    # (S2: 8 always cases - 2 claim, exclusive, renew, new-token, 2 binding-kept, binding-per-item).
    assert factory.calls == 1 + 8
    assert len({id(instance) for instance in factory.instances}) == factory.calls


@_requirement("PCK-01-max-retries")
def test_PCK_01_correct_provider_with_one_retry_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: FakeRemoteQueue(max_retries=1)) is None


class _TwoObligationDefectsQueue(FakeRemoteQueue):
    """`renew_lease` always raises QueueLeaseLostError; `bind_transaction` stores nothing."""

    def renew_lease(self, item_id, *, claimed_by, claim_token):
        raise QueueLeaseLostError(
            f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
        )

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        return None


@_requirement("PCK-02")
def test_PCK_02_two_defects_reported_in_case_order_with_count(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _TwoObligationDefectsQueue())

    lines = str(excinfo.value).splitlines()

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

    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(factory)

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("methods:")
    for name in missing:
        assert name in lines[1]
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
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _ReturnsItemOnEmptyQueue())

    lines = str(excinfo.value).splitlines()
    assert len(lines) == 2
    assert lines[1].startswith("claim:")
    assert "empty queue" in lines[1]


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
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: queue_cls())

    message = str(excinfo.value)
    lines = message.splitlines()
    assert lines[1].startswith("claim:")
    assert "first delivery" in lines[1]
    assert "empty queue" not in message


class _NeverDeliversQueue(FakeRemoteQueue):
    def next_item(self, worker_id: str = ""):
        return None


@_requirement("PCK-07-never-delivers")
def test_PCK_07_never_delivers_gives_only_claim_line(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _NeverDeliversQueue())

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("claim:")
    assert "first delivery" in lines[1]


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
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _HandsOutClaimedItemQueue())

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("exclusive-claim:")
    assert "claimed item" in lines[1]


class _RenewLeaseLostQueue(FakeRemoteQueue):
    # PCK-10 defect: renew_lease always raises QueueLeaseLostError.
    # In S4 this must run through a wrapper without has_due_item, since the
    # due-probe claimed-item case also renews.

    def renew_lease(self, item_id, *, claimed_by, claim_token):
        raise QueueLeaseLostError(
            f"Queue item {item_id!r} is no longer claimed by {claimed_by!r}"
        )


@_requirement("PCK-10")
def test_PCK_10_renew_lease_on_current_claim_fails_renew_current(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _RenewLeaseLostQueue())

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("renew-current:")
    assert "current claim" in lines[1]
    assert "QueueLeaseLostError" in lines[1]


class _RenewRaisesRuntimeErrorQueue(FakeRemoteQueue):
    def renew_lease(self, item_id, *, claimed_by, claim_token):
        raise RuntimeError("boom\nwith\tlines")


@_requirement("PCK-10-runtime-error")
def test_PCK_10_renew_runtime_error_named_not_unexpected(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _RenewRaisesRuntimeErrorQueue())

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("renew-current:")
    assert "current claim" in lines[1]
    assert "renew_lease raised RuntimeError" in lines[1]
    assert "boom with lines" in lines[1]
    assert "unexpected" not in lines[1]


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
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _ReusedClaimTokenQueue())

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("new-claim-token:")
    assert "redelivery" in lines[1]


class _EmptyTokenOnRedeliveryQueue(FakeRemoteQueue):
    """First delivery is valid; redelivery carries an empty claim_token."""

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None and item.retry_count > 0:
            item.claim_token = ""
        return item


@_requirement("PCK-09-redelivery-empty-token")
def test_PCK_09_empty_token_on_redelivery_fails_new_claim_token(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _EmptyTokenOnRedeliveryQueue())

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("new-claim-token:")
    assert "redelivery" in lines[1]


class _NonStringTokenOnRedeliveryQueue(FakeRemoteQueue):
    """First delivery is valid; redelivery carries a non-string claim_token."""

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is not None and item.retry_count > 0:
            item.claim_token = 123  # type: ignore[assignment]  # PCK-09 defect: non-string claim_token on redelivery
        return item


@_requirement("PCK-09-redelivery-nonstring-token")
def test_PCK_09_nonstring_token_on_redelivery_fails_new_claim_token(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _NonStringTokenOnRedeliveryQueue())

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("new-claim-token:")
    assert "redelivery" in lines[1]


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
        return cached


@_requirement("PCK-09-same-object")
def test_PCK_09_same_object_redelivery_with_new_token_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: _SameObjectRedeliveryQueue()) is None


class _BindStoresNothingQueue(FakeRemoteQueue):
    """`bind_transaction` stores nothing."""

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        return None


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
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: queue_cls())

    message = str(excinfo.value)
    lines = message.splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("binding-kept:")
    for label in present:
        assert label in lines[1]
    for label in absent:
        assert label not in lines[1]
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
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _MostRecentBindingQueue())

    message = str(excinfo.value)
    lines = message.splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("binding-per-item:")
    assert "two items" in lines[1]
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
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _SecondItemGetsFirstBindingQueue())

    message = str(excinfo.value)
    lines = message.splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("binding-per-item:")
    assert "two items" in lines[1]
    assert "binding-kept:" not in message


class _SecondItemLosesBindingQueue(_SecondItemBindingQueue):
    """On redelivery the second item carries no transaction id."""

    def _second_item_transaction(self) -> str:
        return ""


@_requirement("PCK-11-second-item")
def test_PCK_11_second_item_without_binding_fails_binding_kept(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _SecondItemLosesBindingQueue())

    message = str(excinfo.value)
    lines = message.splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("binding-kept:")
    assert "two items" in lines[1]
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
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _DifferentItemAfterFailQueue())

    lines = str(excinfo.value).splitlines()
    assert lines[0] == "queue provider broke 1 conformance obligation(s):"
    assert len(lines) == 2
    assert lines[1].startswith("settle:")
    assert "fail(retry=True)" in lines[1]


class _BindRaisesRuntimeErrorQueue(_HandsOutClaimedItemQueue):
    """`bind_transaction` raises RuntimeError; also hands out claimed items.

    The exclusive-claim defect runs in an earlier case, so both lines prove
    the kit goes on after an unexpected error (PCK-06).
    """

    def bind_transaction(self, item_id, transaction_id, *, claimed_by, claim_token):
        raise RuntimeError("boom\nwith lines")


@_requirement("PCK-06-runtime-error")
def test_PCK_06_unexpected_bind_error_reported_and_checks_continue(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _BindRaisesRuntimeErrorQueue())

    message = str(excinfo.value)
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
