"""Finish time on every queue transition, insert and read path (PRG-06 to PRG-08, PRG-10)."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

import rpacore.queue as queue_module
from rpacore import (
    QueueItem,
    QueueStatus,
    SqliteQueue,
    get_queue_item,
    query_queue_items,
)
from rpacore.cli import main
from tests.test_queue_retry import STAMP, legacy_database

NOW = datetime(2026, 12, 19, 12, 0, 0, 123456, tzinfo=timezone.utc)
NOW_TEXT = NOW.isoformat(timespec="microseconds")
STAMP_TEXT = STAMP.isoformat(timespec="microseconds")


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


def _migrate(path, clock=None):
    conn = queue_module._connect(str(path))
    try:
        queue_module._ensure_schema(conn, clock=clock or Clock(NOW))
    finally:
        conn.close()


def _snapshot(path):
    with sqlite3.connect(path) as conn:
        conn.row_factory = sqlite3.Row
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]
        return {
            table: [
                dict(row)
                for row in conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')
            ]
            for table in tables
        }


@pytest.mark.parametrize("version", range(1, 8), ids=[f"PRG-09-v{v}" for v in range(1, 8)])
def test_prg_09_migration_backfills_from_every_supported_version(tmp_path, version):
    path = tmp_path / "queue.db"
    legacy_database(path, version)
    successful, failed = f"{2:032x}", f"{3:032x}"
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        if version >= 3:
            # Written with an offset: 12:00:05 UTC.
            conn.execute(
                "INSERT INTO queue_admin_events "
                "(item_id, action, reason, previous_status, new_status, created_at) "
                "VALUES (?, 'force_fail', 'r', 'failed', 'failed', ?)",
                (successful, "2026-10-28T09:00:05.000000-03:00"),
            )
        if version >= 4:
            # A naive time is read as UTC: 11:59 UTC.
            conn.execute(
                "INSERT INTO queue_attempts "
                "(item_id, claim_token, claimed_by, started_at, finished_at) "
                "VALUES (?, 'extra', 'w', ?, ?)",
                (successful, STAMP.isoformat(), "2026-10-28T11:59:00"),
            )
            # The latest instant (14:30 UTC) sorts first as text, so text MAX is wrong.
            conn.execute(
                "INSERT INTO queue_poison_events (item_id, error_type, created_at) "
                "VALUES (?, 'E', ?)",
                (successful, "2026-10-28T09:30:00-05:00"),
            )
    before = _snapshot(path)

    _migrate(path)

    after = _snapshot(path)
    for table, rows in before.items():
        if table == "rpacore_schema_versions":
            continue
        assert len(after[table]) == len(rows)
        for row, before_row in zip(after[table], rows, strict=True):
            expected = dict(before_row)
            if version < 3 and before_row.get("id") == f"{1:032x}":
                # The pre-existing v3 step invalidates credentialless leases.
                expected.update(status="pending", claimed_by="", claimed_at=None)
            assert {key: row[key] for key in before_row} == expected
    finished = {row["id"]: row["finished_at"] for row in after["queue_items"]}
    assert finished[f"{0:032x}"] is None
    assert finished[f"{1:032x}"] is None
    if version >= 4:
        expected = "2026-10-28T14:30:00.000000+00:00"
    elif version == 3:
        expected = "2026-10-28T12:00:05.000000+00:00"
    else:
        expected = STAMP_TEXT
    assert finished[successful] == expected
    assert finished[failed] == STAMP_TEXT
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 8
        indexes = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            )
        }
        assert {"idx_queue_items_status_finished_at", "idx_queue_items_transaction_id"} <= indexes
        assert conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'queue_purges'"
        ).fetchone() is not None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-09"])
def test_prg_09_failed_migration_rolls_back_column_table_indexes_and_backfill(
    tmp_path, monkeypatch, _prg_id
):
    path = tmp_path / "queue.db"
    legacy_database(path, 7)
    before = _snapshot(path)
    original = queue_module._record_queue_schema_version

    def fail_before_marker(conn, version):
        if version == 8:
            raise RuntimeError("marker failed")
        original(conn, version)

    monkeypatch.setattr(queue_module, "_record_queue_schema_version", fail_before_marker)
    with pytest.raises(RuntimeError, match="marker failed"):
        _migrate(path)

    assert not (tmp_path / "queue.db-journal").exists()
    after = _snapshot(path)
    assert after == before
    with sqlite3.connect(path) as conn:
        assert "finished_at" not in {
            row[1] for row in conn.execute("PRAGMA table_info(queue_items)")
        }
        names = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master")
        }
        assert "queue_purges" not in names
        assert "idx_queue_items_status_finished_at" not in names
        assert "idx_queue_items_transaction_id" not in names
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 7


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-09"])
def test_prg_09_unparsable_times_are_skipped_and_missing_time_uses_migration_clock(
    tmp_path, _prg_id
):
    path = tmp_path / "queue.db"
    legacy_database(path, 7)
    successful, failed = f"{2:032x}", f"{3:032x}"
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            "INSERT INTO queue_admin_events "
            "(item_id, action, reason, previous_status, new_status, created_at) "
            "VALUES (?, 'x', 'r', 'failed', 'failed', 'not-a-time')",
            (successful,),
        )
        conn.execute(
            "INSERT INTO queue_attempts "
            "(item_id, claim_token, claimed_by, started_at, finished_at) "
            "VALUES (?, 'bad', 'w', ?, 'not-a-time')",
            (successful, STAMP.isoformat()),
        )
        conn.execute(
            "INSERT INTO queue_poison_events (item_id, error_type, created_at) "
            "VALUES (?, 'E', 'not-a-time')",
            (successful,),
        )
        # The failed item's only event is unparsable too: it falls back to created_at.
        conn.execute(
            "UPDATE queue_poison_events SET created_at = 'not-a-time' WHERE item_id = ?",
            (failed,),
        )
        # No parsable time at all, not even created_at: the migration clock fills it.
        conn.execute(
            "UPDATE queue_items SET created_at = 'not-a-time' WHERE id = ?",
            (successful,),
        )

    _migrate(path)

    with sqlite3.connect(path) as conn:
        finished = dict(
            conn.execute("SELECT id, finished_at FROM queue_items").fetchall()
        )
        assert conn.execute(
            "SELECT version FROM rpacore_schema_versions WHERE component = 'queue'"
        ).fetchone()[0] == 8
    assert finished[successful] == NOW_TEXT
    assert finished[failed] == STAMP_TEXT


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-09"])
def test_prg_09_migration_backfills_more_than_two_pages(tmp_path, _prg_id):
    path = tmp_path / "queue.db"
    legacy_database(path, 7)
    event_id = f"{1100:032x}"
    expected = {f"{2:032x}": STAMP_TEXT, f"{3:032x}": STAMP_TEXT}
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        # The two legacy terminal items make 1,201 terminal rows with these.
        for index in range(4, 1203):
            created = STAMP + timedelta(seconds=index)
            conn.execute(
                "INSERT INTO queue_items (id, reference, status, created_at) "
                "VALUES (?, ?, ?, ?)",
                (
                    f"{index:032x}",
                    f"item-{index}",
                    "successful" if index % 2 == 0 else "failed",
                    created.isoformat(),
                ),
            )
            expected[f"{index:032x}"] = created.isoformat(timespec="microseconds")
        # Lands on the third page; its offset time is 14:00 UTC, later than created_at.
        conn.execute(
            "INSERT INTO queue_poison_events (item_id, error_type, created_at) "
            "VALUES (?, 'E', ?)",
            (event_id, "2026-10-29T09:00:00-05:00"),
        )
    expected[event_id] = "2026-10-29T14:00:00.000000+00:00"

    _migrate(path)

    with sqlite3.connect(path) as conn:
        finished = dict(conn.execute("SELECT id, finished_at FROM queue_items").fetchall())
    assert finished[f"{0:032x}"] is None
    assert finished[f"{1:032x}"] is None
    non_null = {item_id: value for item_id, value in finished.items() if value is not None}
    assert len(non_null) == 1201
    assert non_null == expected


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-09"])
def test_prg_09_null_attempt_finish_falls_back_to_created_at(tmp_path, _prg_id):
    path = tmp_path / "queue.db"
    legacy_database(path, 7)
    item_id = f"{2:032x}"
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            "INSERT INTO queue_attempts "
            "(item_id, claim_token, claimed_by, started_at, finished_at) "
            "VALUES (?, 'only', 'w', ?, NULL)",
            (item_id, STAMP.isoformat()),
        )

    _migrate(path)

    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT finished_at FROM queue_items WHERE id = ?", (item_id,)
        ).fetchone()[0] == STAMP_TEXT


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-09"])
def test_prg_09_parse_stored_time_normalizes_offsets_and_skips_junk(_prg_id):
    naive = datetime(2026, 10, 28, 12, 0, 0)
    assert queue_module._parse_stored_time(naive.isoformat()) == naive.replace(
        tzinfo=timezone.utc
    )
    assert queue_module._parse_stored_time("2026-10-28T09:00:00-03:00") == datetime(
        2026, 10, 28, 12, tzinfo=timezone.utc
    )
    assert queue_module._parse_stored_time("not-a-time") is None
    assert queue_module._parse_stored_time(None) is None
