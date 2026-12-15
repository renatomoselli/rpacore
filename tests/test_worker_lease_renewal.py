"""Tests for the late lease renewal warning in both queue runners."""

from __future__ import annotations

import logging
import threading
import time

import pytest

import rpacore.runner as runner_module
from rpacore import (
    QueueLeaseLostError,
)
from rpacore.context import ProcessContext
from rpacore.queue import QueueItem, SqliteQueue
from rpacore.step import Step
from tests.fake_remote_queue import FakeRemoteQueue
from tests.worker_helpers import (
    T0,
    event_records,
    one_step,
    run_loop,
    run_worker,
)


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_loop_logs_late_renewal_at_capped_threshold(_wrk_id, tmp_path, monkeypatch, caplog) -> None:
    # lease_timeout=3 gives a real 1s renewal interval; the capped
    # threshold is min(2*1.0, 3/2) = 1.5. Scripted per-renewal gaps (exact
    # binary quarters so cumulative float sums stay exact):
    # 1.25 (no warn: above one interval, below cap), 1.75 (warn: above
    # cap), 1.5 (no warn: exactly at cap, strictly-greater rule), 1.75
    # (warn: anchor reset after the previous renewal).
    counter = [0.0]
    scripted_gaps = [1.25, 1.75, 1.5, 1.75]

    class LateRenewalQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.renew_calls = 0

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += scripted_gaps[min(self.renew_calls, len(scripted_gaps)) - 1]
            super().renew_lease(
                item_id, claimed_by=claimed_by, claim_token=claim_token
            )

    queue = LateRenewalQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "retry_delay": 0,
            "lease_timeout": 3,
        }
    )
    item = QueueItem(reference="late-loop", payload={}, created_at=T0)
    queue.add(item)
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))

    class WaitForRenewalsStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 20
            while queue.renew_calls < len(scripted_gaps):
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.05)

    logger = logging.getLogger("test.worker.wrk33-loop")
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_loop(
            queue,
            one_step(WaitForRenewalsStep),
            worker_id="wrk33-loop",
            logger=logger,
        )
    elapsed = time.monotonic() - started

    late = event_records(caplog, "queue_lease_renewal_late")
    assert summary.completed == 1
    assert queue.renew_calls >= len(scripted_gaps)
    assert [getattr(record, "gap_seconds", None) for record in late] == [
        pytest.approx(1.75, abs=1e-9),
        pytest.approx(1.75, abs=1e-9),
    ]
    assert all(record.levelno == logging.WARNING for record in late)
    assert all(getattr(record, "lease_timeout", None) == 3 for record in late)
    assert all(getattr(record, "queue_item_id", None) == item.id for record in late)
    assert all(getattr(record, "worker_id", None) == "wrk33-loop" for record in late)
    assert "late" in late[0].getMessage().lower()
    # Four renewals at the real 1s interval pace the scenario.
    assert 3.5 <= elapsed < 20


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_worker_logs_late_renewal_and_skips_on_time_renewal(_wrk_id,
    tmp_path, monkeypatch, caplog
) -> None:
    counter = [0.0]

    class ScriptedRenewalQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.renew_calls = 0

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += 0.05 if self.renew_calls == 1 else 0.15
            super().renew_lease(
                item_id, claimed_by=claimed_by, claim_token=claim_token
            )

    queue = ScriptedRenewalQueue(
        {
            "db_path": str(tmp_path / "queue.db"),
            "retry_delay": 0,
            "lease_timeout": 300,
        }
    )
    item = QueueItem(reference="late-worker", payload={})
    queue.add(item)
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

    class SleepStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 10
            while queue.renew_calls < 3:
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.01)

    stop_event = threading.Event()

    def after_item(queued, transaction, error) -> None:
        stop_event.set()

    logger = logging.getLogger("test.worker.wrk33-worker")
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_worker(
            queue,
            one_step(SleepStep),
            worker_id="wrk33-worker",
            logger=logger,
            stop_event=stop_event,
            after_item=after_item,
            poll_interval=0.05,
        )
    elapsed = time.monotonic() - started

    late = event_records(caplog, "queue_lease_renewal_late")
    assert summary.completed == 1
    assert queue.renew_calls >= 2
    assert late
    gaps = [getattr(record, "gap_seconds", None) for record in late]
    assert all(gap == pytest.approx(0.15, abs=0.01) for gap in gaps)
    assert all(record.levelno == logging.WARNING for record in late)
    assert all(getattr(record, "lease_timeout", None) == 300 for record in late)
    assert all(getattr(record, "queue_item_id", None) == item.id for record in late)
    assert all(getattr(record, "worker_id", None) == "wrk33-worker" for record in late)
    assert 0.1 <= elapsed < 5


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_no_lease_timeout_provider_warns_with_null_lease(_wrk_id, monkeypatch, caplog) -> None:
    counter = [0.0]

    class NoLeaseQueue(FakeRemoteQueue):
        def __init__(self) -> None:
            super().__init__()
            del self.lease_timeout
            self.renew_calls = 0

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += 0.05 if self.renew_calls == 1 else 0.15
            super().renew_lease(item_id, claimed_by=claimed_by, claim_token=claim_token)

    queue = NoLeaseQueue()
    item = QueueItem(reference="no-lease", payload={})
    queue.add(item)
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

    class WaitForRenewalsStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 10
            while queue.renew_calls < 2:
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.01)

    logger = logging.getLogger("test.worker.wrk33-no-lease")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_loop(
            queue,
            one_step(WaitForRenewalsStep),
            worker_id="wrk33-no-lease",
            logger=logger,
        )

    late = event_records(caplog, "queue_lease_renewal_late")
    assert summary.completed == 1
    assert len(late) == 1
    assert getattr(late[0], "gap_seconds", None) == pytest.approx(0.15, abs=0.01)
    assert hasattr(late[0], "lease_timeout")
    assert getattr(late[0], "lease_timeout") is None
    assert getattr(late[0], "queue_item_id", None) == item.id
    assert getattr(late[0], "worker_id", None) == "wrk33-no-lease"


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_failing_renewal_produces_no_late_warning(_wrk_id, monkeypatch, caplog) -> None:
    counter = [0.0]

    class FailingRenewalQueue(FakeRemoteQueue):
        def __init__(self) -> None:
            super().__init__()
            self.renew_calls = 0

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += 0.15
            if self.renew_calls == 2:
                raise QueueLeaseLostError("lost on second renewal")
            super().renew_lease(item_id, claimed_by=claimed_by, claim_token=claim_token)

    queue = FailingRenewalQueue()
    queue.add(QueueItem(reference="failing-renewal", payload={}))
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

    class WaitForRenewalsStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 10
            while queue.renew_calls < 2:
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.01)

    logger = logging.getLogger("test.worker.wrk33-failing-renewal")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_loop(
            queue,
            one_step(WaitForRenewalsStep),
            worker_id="wrk33-failing-renewal",
            logger=logger,
            transaction_db_path=None,
        )

    late = event_records(caplog, "queue_lease_renewal_late")
    # First (successful) late renewal warns; the failing renewal — also
    # past the threshold — must not add another warning.
    assert len(late) == 1
    assert getattr(late[0], "gap_seconds", None) == pytest.approx(0.15, abs=0.01)
    assert summary.lease_lost == 1
    assert summary.completed == 0


@pytest.mark.parametrize("_wrk_id", [0], ids=["WRK-33"])
def test_WRK_33_anchor_is_heartbeat_start_not_claim_time(_wrk_id, tmp_path, monkeypatch, caplog) -> None:
    counter = [0.0]

    class AnchorQueue(SqliteQueue):
        def __init__(self, config) -> None:
            super().__init__(config)
            self.renew_calls = 0

        def next_item(self, worker_id: str = ""):
            claimed = super().next_item(worker_id)
            counter[0] += 100.0
            return claimed

        def renew_lease(self, item_id: str, *, claimed_by: str, claim_token: str) -> None:
            self.renew_calls += 1
            counter[0] += 0.05
            super().renew_lease(item_id, claimed_by=claimed_by, claim_token=claim_token)

    queue = AnchorQueue(
        {"db_path": str(tmp_path / "queue.db"), "retry_delay": 0, "lease_timeout": 300}
    )
    queue.add(QueueItem(reference="anchor", payload={}))
    monkeypatch.setattr(runner_module, "_monotonic", lambda: float(counter[0]))
    monkeypatch.setattr(runner_module, "_lease_renewal_interval", lambda queue: 0.05)

    class WaitForRenewalStep(Step):
        def execute(self, ctx: ProcessContext) -> None:
            deadline = time.monotonic() + 10
            while queue.renew_calls < 2:
                if time.monotonic() > deadline:
                    raise AssertionError("scripted heartbeat renewals never happened")
                time.sleep(0.01)

    logger = logging.getLogger("test.worker.wrk33-anchor")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        summary = run_loop(
            queue,
            one_step(WaitForRenewalStep),
            worker_id="wrk33-anchor",
            logger=logger,
        )

    # The 100s advance inside next_item happened before the heartbeat
    # thread recorded its start, so no renewal gap includes it.
    late = event_records(caplog, "queue_lease_renewal_late")
    assert late == []
    assert summary.completed == 1
    assert queue.renew_calls >= 2
