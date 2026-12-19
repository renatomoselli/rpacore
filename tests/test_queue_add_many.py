"""Atomic batch insertion through ``SqliteQueue.add_many`` (QOP-20, QOP-23)."""

from __future__ import annotations

import sqlite3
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
