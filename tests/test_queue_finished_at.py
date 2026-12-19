"""Finish time on every queue transition, insert and read path (PRG-06 to PRG-08, PRG-10)."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from rpacore import (
    QueueItem,
    QueueStatus,
    SqliteQueue,
    get_queue_item,
    query_queue_items,
)
from rpacore.cli import main

NOW = datetime(2026, 12, 19, 12, 0, 0, 123456, tzinfo=timezone.utc)
NOW_TEXT = NOW.isoformat(timespec="microseconds")


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def now_utc(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        pass


def _queue(tmp_path, **config) -> SqliteQueue:
    queue = SqliteQueue({"db_path": str(tmp_path / "queue.db"), "retry_delay": 0, **config})
    queue._clock = Clock(NOW)
    return queue


def _item(item_id: str = "item", **overrides) -> QueueItem:
    return QueueItem(id=item_id, reference=item_id, payload={}, **overrides)


def _stored(queue: SqliteQueue, item_id: str) -> str | None:
    with sqlite3.connect(queue.db_path) as conn:
        return conn.execute(
            "SELECT finished_at FROM queue_items WHERE id = ?", (item_id,)
        ).fetchone()[0]


def _claim(queue: SqliteQueue, item: QueueItem) -> QueueItem:
    queue.add(item)
    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == item.id
    return claimed


def _seed_finished_at(queue: SqliteQueue, item_id: str) -> None:
    """Write a canonical finish time directly, as an older row could hold one."""
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute(
            "UPDATE queue_items SET finished_at = ? WHERE id = ?", (NOW_TEXT, item_id)
        )
    assert _stored(queue, item_id) == NOW_TEXT


@pytest.mark.parametrize(
    "case",
    [
        "complete",
        "fail-terminal",
        "fail-budget",
        "lease-expired",
        "poison",
        "force-complete",
        "force-fail",
    ],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-06"])
def test_prg_06_terminal_transitions_store_finished_at(tmp_path, case, _prg_id):
    queue = _queue(tmp_path, max_retries=0, lease_timeout=1)
    item = _item()
    expected = NOW

    if case == "complete":
        claimed = _claim(queue, item)
        queue.complete(item.id, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token)
    elif case == "fail-terminal":
        claimed = _claim(queue, item)
        queue.fail(
            item.id, retry=False, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
        )
    elif case == "fail-budget":
        claimed = _claim(queue, item)
        # max_retries is 0, so even retry=True ends the item.
        queue.fail(
            item.id, retry=True, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
        )
    elif case == "lease-expired":
        _claim(queue, item)
        expected = NOW + timedelta(seconds=2)
        queue._clock.now = expected
        assert queue.next_item("replacement") is None
    elif case == "poison":
        queue.add(item)
        with sqlite3.connect(queue.db_path) as conn:
            conn.execute("UPDATE queue_items SET payload = 'not-json' WHERE id = ?", (item.id,))
        assert queue.next_item("worker") is None
    elif case == "force-complete":
        queue.add(item)
        queue.force_complete(item.id, reason="resolved")
    else:
        queue.add(item)
        queue.force_fail(item.id, reason="stop", retry=False)

    with sqlite3.connect(queue.db_path) as conn:
        status = conn.execute(
            "SELECT status FROM queue_items WHERE id = ?", (item.id,)
        ).fetchone()[0]
    assert status in ("successful", "failed")
    assert _stored(queue, item.id) == expected.isoformat(timespec="microseconds")


@pytest.mark.parametrize(
    "case", ["fail-retry", "lease-retry", "force-fail-retry", "requeue"]
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-07"])
def test_prg_07_pending_transitions_clear_finished_at(tmp_path, case, _prg_id):
    queue = _queue(tmp_path, max_retries=3, lease_timeout=1, retry_delay=1)
    item = _item()

    if case == "fail-retry":
        claimed = _claim(queue, item)
        _seed_finished_at(queue, item.id)
        queue.fail(
            item.id, retry=True, claimed_by=claimed.claimed_by, claim_token=claimed.claim_token
        )
    elif case == "lease-retry":
        _claim(queue, item)
        _seed_finished_at(queue, item.id)
        queue._clock.now += timedelta(seconds=2)
        assert queue.next_item("replacement") is None
    elif case == "force-fail-retry":
        queue.add(item)
        _seed_finished_at(queue, item.id)
        queue.force_fail(item.id, reason="retry", retry=True)
    else:
        queue.add(item)
        queue.force_fail(item.id, reason="stop", retry=False)
        assert _stored(queue, item.id) is not None
        queue.requeue(item.id, reason="resume")

    assert queue.get_item(item.id).status is QueueStatus.PENDING
    assert _stored(queue, item.id) is None


@pytest.mark.parametrize(
    ("method", "status", "given"),
    [
        ("add", QueueStatus.SUCCESSFUL, NOW - timedelta(hours=1)),
        ("add", QueueStatus.FAILED, None),
        ("add_many", QueueStatus.SUCCESSFUL, NOW - timedelta(hours=1)),
        ("add_many", QueueStatus.FAILED, None),
    ],
    ids=["add-given", "add-insert-time", "add-many-given", "add-many-insert-time"],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-08"])
def test_prg_08_insert_stores_given_or_insert_time(tmp_path, method, status, given, _prg_id):
    queue = _queue(tmp_path)
    item = _item(status=status, finished_at=given)

    getattr(queue, method)([item] if method == "add_many" else item)

    expected = given if given is not None else NOW
    assert _stored(queue, item.id) == expected.isoformat(timespec="microseconds")


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-08"])
def test_prg_08_insert_normalizes_finished_at_to_utc(tmp_path, _prg_id):
    queue = _queue(tmp_path)
    local = (NOW - timedelta(hours=1)).astimezone(timezone(timedelta(hours=-3)))
    item = _item(status=QueueStatus.FAILED, finished_at=local)

    queue.add(item)

    assert _stored(queue, item.id) == (NOW - timedelta(hours=1)).isoformat(timespec="microseconds")


@pytest.mark.parametrize(
    ("method", "status", "finished_at"),
    [
        ("add", QueueStatus.PENDING, NOW),
        ("add", QueueStatus.IN_PROGRESS, NOW),
        ("add", QueueStatus.SUCCESSFUL, NOW.replace(tzinfo=None)),
        ("add_many", QueueStatus.PENDING, NOW),
        ("add_many", QueueStatus.SUCCESSFUL, NOW.replace(tzinfo=None)),
    ],
    ids=[
        "add-pending",
        "add-in-progress",
        "add-naive",
        "add-many-pending",
        "add-many-naive",
    ],
)
@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-08"])
def test_prg_08_refuses_unfinished_or_naive_finished_at(
    tmp_path, method, status, finished_at, _prg_id
):
    queue = _queue(tmp_path)
    item = _item(status=status, finished_at=finished_at)

    with pytest.raises(ValueError):
        getattr(queue, method)([item] if method == "add_many" else item)

    assert queue.list_items() == []


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-08"])
def test_prg_08_add_many_refusal_stores_no_item(tmp_path, _prg_id):
    queue = _queue(tmp_path)

    with pytest.raises(ValueError):
        queue.add_many([
            _item("valid"),
            _item("invalid", status=QueueStatus.PENDING, finished_at=NOW),
        ])

    assert queue.list_items() == []


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-10"])
def test_prg_10_read_paths_return_aware_utc_finished_at(tmp_path, _prg_id):
    queue = _queue(tmp_path)
    stamp = NOW - timedelta(hours=2)
    item = _item("done", status=QueueStatus.SUCCESSFUL, finished_at=stamp)
    queue.add(item)
    queue.add(_item("pending"))

    reads = (
        lambda: queue.get_item(item.id),
        lambda: next(i for i in queue.list_items() if i.id == item.id),
        lambda: get_queue_item(item.id, queue.db_path),
        lambda: next(
            i for i in query_queue_items(queue.db_path).records if i.id == item.id
        ),
    )
    for read in reads:
        value = read().finished_at
        assert value == stamp
        assert value.tzinfo is not None and value.utcoffset() == timedelta(0)

    claimed = queue.next_item("worker")
    assert claimed is not None and claimed.id == "pending" and claimed.finished_at is None
    queue.complete("pending", claimed_by=claimed.claimed_by, claim_token=claimed.claim_token)
    assert queue.get_item("pending").finished_at == NOW


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-10"])
def test_prg_10_cli_item_projection_and_show_line_carry_finished_at(
    tmp_path, capsys, _prg_id
):
    queue = _queue(tmp_path)
    stamp = NOW - timedelta(hours=2)
    queue.add(_item("done", status=QueueStatus.SUCCESSFUL, finished_at=stamp))
    stamp_text = stamp.isoformat(timespec="microseconds")

    assert main(["queue", "list", "--db", queue.db_path, "--json"]) == 0
    listed = json.loads(capsys.readouterr().out)
    assert listed["records"][0]["finished_at"] == stamp_text

    assert main(["queue", "show", "done", "--db", queue.db_path, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["item"]["finished_at"] == stamp_text

    assert main(["queue", "show", "done", "--db", queue.db_path]) == 0
    assert f"Finished:      {stamp_text}" in capsys.readouterr().out


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-10"])
def test_prg_10_show_pending_item_prints_finished_none(tmp_path, capsys, _prg_id):
    queue = _queue(tmp_path)
    queue.add(_item("pending"))

    assert main(["queue", "show", "pending", "--db", queue.db_path]) == 0

    assert "Finished:      (none)" in capsys.readouterr().out


@pytest.mark.parametrize(
    "corrupt",
    ["2026-12-19T12:00:00+00:00", "not-a-time"],
    ids=["PRG-10-noncanonical", "PRG-10-garbage"],
)
def test_prg_10_corrupt_finished_at_is_refused_on_every_read_path(tmp_path, corrupt):
    queue = _queue(tmp_path)
    item = _item("done", status=QueueStatus.SUCCESSFUL, finished_at=NOW)
    queue.add(item)
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute(
            "UPDATE queue_items SET finished_at = ? WHERE id = ?", (corrupt, item.id)
        )

    def stored_row():
        with sqlite3.connect(queue.db_path) as conn:
            return conn.execute(
                "SELECT * FROM queue_items WHERE id = ?", (item.id,)
            ).fetchone()

    before = stored_row()
    reads = (
        lambda: queue.get_item(item.id),
        lambda: queue.list_items(),
        lambda: get_queue_item(item.id, queue.db_path),
        lambda: query_queue_items(queue.db_path),
    )
    for read in reads:
        with pytest.raises(
            ValueError, match=r"queue\.finished_at must use canonical UTC microseconds"
        ):
            read()

    assert stored_row() == before
