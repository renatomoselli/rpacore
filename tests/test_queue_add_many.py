"""Batch insertion through ``SqliteQueue`` (QOP-14, QOP-20 to QOP-23)."""

from __future__ import annotations

import sqlite3
import threading
from datetime import datetime, timezone

import pytest

import rpacore.queue as queue_module
from rpacore import QueueItem, QueueStatus, SqliteQueue


def _queue(tmp_path) -> SqliteQueue:
    return SqliteQueue({"db_path": str(tmp_path / "queue.db")})


def _item(item_id: str, reference: str, **overrides) -> QueueItem:
    return QueueItem(id=item_id, reference=reference, payload={"id": item_id}, **overrides)


def test_qop_20_add_many_stores_every_item(tmp_path) -> None:
    queue = _queue(tmp_path)
    first, second = _item("first", "ref-1"), _item("second", "ref-2")

    assert queue.add_many([first, second]) is None

    stored_first = queue.get_item("first")
    stored_second = queue.get_item("second")
    assert stored_first is not None and stored_first.reference == "ref-1"
    assert stored_second is not None and stored_second.payload == {"id": "second"}


def test_qop_20_add_many_duplicate_id_raises_and_stores_none(tmp_path) -> None:
    queue = _queue(tmp_path)
    queue.add(_item("existing", "original"))

    with pytest.raises(sqlite3.IntegrityError):
        queue.add_many([_item("new", "new-ref"), _item("existing", "duplicate")])

    assert queue.get_item("new") is None
    existing = queue.get_item("existing")
    assert existing is not None and existing.reference == "original"


def test_qop_20_add_many_preserves_every_item_field(tmp_path) -> None:
    queue = _queue(tmp_path)
    deadline = datetime(2027, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    available = datetime(2026, 12, 20, tzinfo=timezone.utc)
    item = QueueItem(
        id="full",
        reference="ref-full",
        payload={"k": "v"},
        priority=7,
        deadline=deadline,
        available_at=available,
        retry_count=3,
        status=QueueStatus.FAILED,
    )

    queue.add_many([item])

    stored = queue.get_item("full")
    assert stored is not None
    assert stored.reference == "ref-full"
    assert stored.payload == {"k": "v"}
    assert stored.priority == 7
    assert stored.retry_count == 3
    assert stored.deadline == deadline
    assert stored.available_at == available
    assert stored.status is QueueStatus.FAILED


def test_qop_22_add_many_validates_before_opening_storage(tmp_path, monkeypatch) -> None:
    queue = _queue(tmp_path)

    def forbidden(path):
        pytest.fail("add_many must validate every item before opening the database")

    monkeypatch.setattr(queue_module, "_connect", forbidden)
    with pytest.raises(ValueError):
        queue.add_many([QueueItem(reference="R", payload={}, priority=101)])


def test_qop_23_add_many_empty_returns_none_without_opening_the_database(
    tmp_path, monkeypatch
) -> None:
    queue = _queue(tmp_path)

    def forbidden(path):
        pytest.fail("add_many must not open the database when there are no items")

    monkeypatch.setattr(queue_module, "_connect", forbidden)
    assert queue.add_many([]) is None
    assert queue.add_many(item for item in []) is None


def test_qop_21_add_many_once_reports_true_and_false_per_item(tmp_path) -> None:
    queue = _queue(tmp_path)

    results = queue.add_many_once(
        [_item("first", "ref-a"), _item("second", "ref-a"), _item("third", "ref-b")]
    )

    assert results == (True, False, True)
    assert sorted(item.id for item in queue.list_items()) == ["first", "third"]


def test_qop_21_add_many_once_none_checks_any_status(tmp_path) -> None:
    queue = _queue(tmp_path)
    queue.add(_item("done", "ref-done", status=QueueStatus.SUCCESSFUL))

    results = queue.add_many_once(
        [_item("again", "ref-done"), _item("twice", "ref-twice"), _item("twice-2", "ref-twice")],
        active_statuses=None,
    )

    assert results == (False, True, False)


def test_qop_21_add_many_once_accepts_active_status_generator(tmp_path) -> None:
    queue = _queue(tmp_path)
    statuses = (status for status in (QueueStatus.PENDING,))

    results = queue.add_many_once(
        [_item("first", "same"), _item("second", "same")], active_statuses=statuses
    )

    assert results == (True, False)


def test_qop_21_add_many_once_rolls_back_when_an_insert_fails(tmp_path) -> None:
    queue = _queue(tmp_path)
    queue.add(_item("existing", "original"))

    with pytest.raises(sqlite3.IntegrityError):
        queue.add_many_once([_item("new", "new-ref"), _item("existing", "duplicate")])

    assert queue.get_item("new") is None
    assert [item.id for item in queue.list_items()] == ["existing"]


def test_qop_21_add_many_once_default_ignores_terminal_reference(tmp_path) -> None:
    queue = _queue(tmp_path)
    queue.add(_item("done", "ref-done", status=QueueStatus.SUCCESSFUL))

    assert queue.add_many_once([_item("default", "ref-done")]) == (True,)
    assert queue.add_many_once([_item("any", "ref-done")], active_statuses=None) == (False,)


def test_qop_21_add_many_once_reads_items_from_a_generator(tmp_path) -> None:
    queue = _queue(tmp_path)
    items = (_item(item_id, "same") for item_id in ("first", "second"))

    assert queue.add_many_once(items) == (True, False)


def test_qop_21_add_many_once_empty_status_selection_matches_nothing(tmp_path) -> None:
    queue = _queue(tmp_path)

    results = queue.add_many_once(
        [_item("first", "same"), _item("second", "same")], active_statuses=[]
    )

    assert results == (True, True)
    assert len(queue.list_items()) == 2


def test_qop_22_add_many_once_validates_a_would_be_skipped_item(tmp_path) -> None:
    queue = _queue(tmp_path)
    queue.add(_item("existing", "same"))
    invalid = QueueItem(reference="same", payload={}, priority=101)

    with pytest.raises(ValueError):
        queue.add_many_once([invalid])

    assert [item.id for item in queue.list_items()] == ["existing"]


def test_qop_21_add_many_once_filters_by_the_selected_status(tmp_path) -> None:
    queue = _queue(tmp_path)
    queue.add(_item("failed", "ref", status=QueueStatus.FAILED))

    assert queue.add_many_once(
        [_item("failed-match", "ref")], active_statuses=(QueueStatus.FAILED,)
    ) == (False,)
    assert queue.add_many_once(
        [_item("pending-miss", "ref")], active_statuses=(QueueStatus.PENDING,)
    ) == (True,)


def test_qop_14_concurrent_add_many_once_keeps_one_item_per_reference(tmp_path) -> None:
    db_path = str(tmp_path / "queue.db")
    SqliteQueue({"db_path": db_path})  # prepare storage before the race
    barrier = threading.Barrier(2)
    results: list[bool] = [False, False]
    errors: list[BaseException] = []

    def worker(index: int) -> None:
        queue = SqliteQueue({"db_path": db_path})
        barrier.wait()
        try:
            results[index] = queue.add_many_once(
                [_item(f"item-{index}", "same-ref")], active_statuses=None
            )[0]
        except BaseException as exc:  # noqa: BLE001 - reported by the main thread
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(index,)) for index in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert sorted(results) == [False, True]
    queue = SqliteQueue({"db_path": db_path})
    assert [item.reference for item in queue.list_items()] == ["same-ref"]


def test_qop_22_add_many_once_validates_before_opening_storage(
    tmp_path, monkeypatch
) -> None:
    queue = _queue(tmp_path)
    invalid = QueueItem(reference="R", payload={}, priority=101)
    with pytest.raises(ValueError) as add_error:
        queue.add(invalid)

    def forbidden(path):
        pytest.fail("add_many_once must validate every item before opening the database")

    with monkeypatch.context() as patch:
        patch.setattr(queue_module, "_connect", forbidden)
        with pytest.raises(ValueError) as batch_error:
            queue.add_many_once([_item("valid", "valid"), invalid])

    assert str(batch_error.value) == str(add_error.value)
    assert queue.list_items() == []


def test_qop_23_add_many_once_empty_returns_empty_tuple_without_opening_the_database(
    tmp_path, monkeypatch
) -> None:
    queue = _queue(tmp_path)

    def forbidden(path):
        pytest.fail("add_many_once must not open the database when there are no items")

    monkeypatch.setattr(queue_module, "_connect", forbidden)
    assert queue.add_many_once([]) == ()
    assert queue.add_many_once(item for item in []) == ()
