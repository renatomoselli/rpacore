"""Tests for the queue-provider conformance kit (``rpacore/testing.py``)."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

from rpacore.queue import QueueItem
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

    # One call for the `methods` check plus one per case that runs (S1: 2 claim cases).
    assert factory.calls == 1 + 2
    assert len({id(instance) for instance in factory.instances}) == factory.calls


@_requirement("PCK-01-max-retries")
def test_PCK_01_correct_provider_with_one_retry_passes(_pck_case) -> None:
    assert check_queue_provider(lambda: FakeRemoteQueue(max_retries=1)) is None


class _TwoClaimDefectsQueue(FakeRemoteQueue):
    """Returns an item on an empty queue and a wrong payload on first delivery."""

    def next_item(self, worker_id: str = ""):
        item = super().next_item(worker_id)
        if item is None:
            return QueueItem(
                reference="rpacore-conformance-bogus", payload={"conformance": 999}
            )
        item.payload = {}
        return item


@_requirement("PCK-02")
def test_PCK_02_two_defects_reported_in_case_order_with_count(_pck_case) -> None:
    with pytest.raises(AssertionError) as excinfo:
        check_queue_provider(lambda: _TwoClaimDefectsQueue())

    lines = str(excinfo.value).splitlines()
    count = int(lines[0].split("broke ")[1].split(" ")[0])
    obligation_lines = lines[1:]

    assert lines[0].endswith("conformance obligation(s):")
    assert count == len(obligation_lines)
    assert obligation_lines[0].startswith("claim:")
    claim_line = obligation_lines[0]
    assert "empty queue" in claim_line
    assert "first delivery" in claim_line
    assert claim_line.index("empty queue") < claim_line.index("first delivery")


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
