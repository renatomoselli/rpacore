"""Read-only queue statistics contracts (QOP-24 to QOP-34, QOP-42)."""

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import rpacore._queue_cli as queue_cli
import rpacore._queue_stats as queue_stats
from rpacore import QueueStats, SqliteQueue, query_queue_stats
from rpacore._queue_retry import available_at_text
from rpacore.cli import main

STAMP = "2026-01-01T00:00:00+00:00"


def make_queue(tmp_path) -> SqliteQueue:
    return SqliteQueue({"db_path": str(tmp_path / "queue.db")})


def insert_item(
    db_path: str,
    item_id: str,
    status: str,
    *,
    created_at: str = STAMP,
    claimed_at: str | None = None,
    available_at: str | None = None,
    retry_count: int = 0,
) -> None:
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO queue_items "
            "(id, reference, payload, status, retry_count, created_at, claimed_at, available_at) "
            "VALUES (?, ?, '{}', ?, ?, ?, ?, ?)",
            (item_id, item_id, status, retry_count, created_at, claimed_at, available_at),
        )


def insert_poison_event(db_path: str, item_id: str) -> None:
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO queue_poison_events (item_id, error_type, created_at) VALUES (?, ?, ?)",
            (item_id, "JSONDecodeError", STAMP),
        )


def snapshot(path) -> dict[str, bytes | None]:
    """Include absent sidecars, before the first inspection connection."""
    return {
        suffix: candidate.read_bytes() if candidate.exists() else None
        for suffix in ("", "-journal", "-wal", "-shm")
        for candidate in (Path(f"{path}{suffix}"),)
    }


class FixedClock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def now_utc(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        raise AssertionError("query_queue_stats must not sleep")


def assert_aware_utc(value: datetime | None) -> None:
    assert value is not None
    assert value.tzinfo is not None
    assert value.utcoffset() == timedelta(0)


def test_qop_24_status_counts_and_aware_generated_at(tmp_path) -> None:
    queue = make_queue(tmp_path)
    statuses = ["pending", "pending", "in_progress", "successful", "failed", "failed", "failed"]
    for index, status in enumerate(statuses):
        insert_item(queue.db_path, f"item-{index}", status)

    stats = query_queue_stats(queue.db_path)

    assert isinstance(stats, QueueStats)
    assert stats.format_version == 1
    assert (stats.pending, stats.in_progress, stats.successful, stats.failed) == (2, 1, 1, 3)
    assert_aware_utc(stats.generated_at)


def test_qop_24_unknown_status_raises_instead_of_dropping(tmp_path) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "item-0", "corrupt-status")

    with pytest.raises(ValueError):
        query_queue_stats(queue.db_path)


def test_qop_25_due_and_delayed_with_pinned_clock(tmp_path, monkeypatch) -> None:
    queue = make_queue(tmp_path)
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(queue_stats, "_clock", FixedClock(now))
    insert_item(queue.db_path, "none", "pending")
    insert_item(
        queue.db_path, "past", "pending",
        available_at=available_at_text(now - timedelta(seconds=1)),
    )
    insert_item(
        queue.db_path, "equal", "pending",
        available_at=available_at_text(now),
    )
    insert_item(
        queue.db_path, "soon", "pending",
        available_at=available_at_text(now + timedelta(seconds=1)),
    )
    insert_item(
        queue.db_path, "later", "pending",
        available_at=available_at_text(now + timedelta(days=1)),
    )

    stats = query_queue_stats(queue.db_path)

    assert stats.generated_at == now
    assert stats.pending == 5
    assert stats.pending_due == 3
    assert stats.pending_delayed == 2
    assert stats.next_available_at == now + timedelta(seconds=1)


def test_qop_26_retrying_counts_only_pending_with_retries(tmp_path) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "fresh", "pending", retry_count=0)
    insert_item(queue.db_path, "retried", "pending", retry_count=1)
    insert_item(queue.db_path, "retried-twice", "pending", retry_count=2)
    insert_item(queue.db_path, "failed", "failed", retry_count=3)

    stats = query_queue_stats(queue.db_path)

    assert stats.pending_retrying == 2


def test_qop_27_poisoned_counts_failed_items_with_poison_events(tmp_path) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "failed-poisoned", "failed")
    insert_item(queue.db_path, "failed-plain", "failed")
    insert_item(queue.db_path, "pending-poisoned", "pending")
    insert_poison_event(queue.db_path, "failed-poisoned")
    insert_poison_event(queue.db_path, "pending-poisoned")

    stats = query_queue_stats(queue.db_path)

    assert stats.failed == 2
    assert stats.poisoned == 1


def test_qop_28_oldest_is_by_instant_across_offsets_and_naive(tmp_path, monkeypatch) -> None:
    queue = make_queue(tmp_path)
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(queue_stats, "_clock", FixedClock(now))
    # Text order differs from instant order, and one value has no offset.
    insert_item(
        queue.db_path, "offset-east", "pending",
        created_at="2026-01-01T10:00:00+02:00",  # 08:00Z, sorts last as text
    )
    insert_item(
        queue.db_path, "utc", "pending",
        created_at="2026-01-01T09:00:00+00:00",  # 09:00Z
    )
    insert_item(
        queue.db_path, "naive", "pending",
        created_at="2026-01-01T08:30:00",  # naive -> 08:30Z
    )
    insert_item(
        queue.db_path, "claimed-east", "in_progress",
        created_at=STAMP, claimed_at="2026-01-01T11:00:00+03:00",  # 08:00Z
    )
    insert_item(
        queue.db_path, "claimed-naive", "in_progress",
        created_at=STAMP, claimed_at="2026-01-01T08:30:00",  # naive -> 08:30Z
    )
    insert_item(
        queue.db_path, "delayed", "pending",
        created_at="2026-01-02T00:00:00+00:00",
        available_at=available_at_text(now + timedelta(hours=1)),
    )

    stats = query_queue_stats(queue.db_path)

    assert stats.oldest_pending_created_at == datetime(2026, 1, 1, 8, 0, tzinfo=timezone.utc)
    assert stats.oldest_in_progress_claimed_at == datetime(
        2026, 1, 1, 8, 0, tzinfo=timezone.utc
    )
    assert stats.next_available_at == datetime(2026, 1, 1, 13, 0, tzinfo=timezone.utc)
    for timestamp in (
        stats.generated_at,
        stats.oldest_pending_created_at,
        stats.next_available_at,
        stats.oldest_in_progress_claimed_at,
    ):
        assert_aware_utc(timestamp)


def test_empty_queue_reports_zeros_and_no_timestamps(tmp_path) -> None:
    queue = make_queue(tmp_path)

    stats = query_queue_stats(queue.db_path)

    assert (
        stats.pending,
        stats.in_progress,
        stats.successful,
        stats.failed,
        stats.pending_due,
        stats.pending_delayed,
        stats.pending_retrying,
        stats.poisoned,
    ) == (0, 0, 0, 0, 0, 0, 0, 0)
    assert stats.oldest_pending_created_at is None
    assert stats.next_available_at is None
    assert stats.oldest_in_progress_claimed_at is None
    assert_aware_utc(stats.generated_at)


def test_successful_read_leaves_storage_untouched(tmp_path) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "item", "pending")
    before = snapshot(queue.db_path)

    query_queue_stats(queue.db_path)

    assert snapshot(queue.db_path) == before


def test_in_progress_without_a_claim_is_ignored_for_oldest_claim(tmp_path) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "unclaimed", "in_progress")
    insert_item(
        queue.db_path, "claimed", "in_progress",
        claimed_at="2026-01-01T05:00:00+00:00",
    )

    stats = query_queue_stats(queue.db_path)

    assert stats.oldest_in_progress_claimed_at == datetime(
        2026, 1, 1, 5, tzinfo=timezone.utc
    )


def test_only_unclaimed_in_progress_reports_no_oldest_claim(tmp_path) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "unclaimed", "in_progress")

    stats = query_queue_stats(queue.db_path)

    assert stats.oldest_in_progress_claimed_at is None


def test_oldest_and_next_available_ignore_non_pending_rows(tmp_path, monkeypatch) -> None:
    queue = make_queue(tmp_path)
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(queue_stats, "_clock", FixedClock(now))
    insert_item(
        queue.db_path, "successful-oldest", "successful",
        created_at="2020-01-01T00:00:00+00:00",
        available_at=available_at_text(now + timedelta(minutes=1)),
    )
    insert_item(
        queue.db_path, "pending", "pending",
        created_at="2026-01-01T00:00:00+00:00",
        available_at=available_at_text(now + timedelta(hours=1)),
    )

    stats = query_queue_stats(queue.db_path)

    assert stats.oldest_pending_created_at == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert stats.next_available_at == now + timedelta(hours=1)


def test_counts_ignore_non_failed_poison_and_retried_in_progress(tmp_path) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "failed-poisoned", "failed")
    insert_poison_event(queue.db_path, "failed-poisoned")
    insert_poison_event(queue.db_path, "failed-poisoned")
    insert_item(queue.db_path, "running-retried", "in_progress", retry_count=4)

    stats = query_queue_stats(queue.db_path)

    assert stats.poisoned == 1
    assert stats.pending_retrying == 0


def test_naive_clock_generated_at_is_aware_utc(tmp_path, monkeypatch) -> None:
    queue = make_queue(tmp_path)
    monkeypatch.setattr(queue_stats, "_clock", FixedClock(datetime(2026, 1, 1, 12, 0)))

    stats = query_queue_stats(queue.db_path)

    assert stats.generated_at == datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    assert_aware_utc(stats.generated_at)


def test_corrupt_stored_created_at_raises(tmp_path) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "corrupt", "pending", created_at="not-a-timestamp")

    with pytest.raises(ValueError):
        query_queue_stats(queue.db_path)


def test_missing_storage_is_refused_without_creating_files(tmp_path) -> None:
    path = tmp_path / "missing.db"

    with pytest.raises(FileNotFoundError):
        query_queue_stats(str(path))

    assert snapshot(path) == {"": None, "-journal": None, "-wal": None, "-shm": None}
    assert list(tmp_path.iterdir()) == []


def test_future_schema_is_refused_without_mutation(tmp_path) -> None:
    queue = make_queue(tmp_path)
    with sqlite3.connect(queue.db_path) as conn:
        conn.execute("UPDATE rpacore_schema_versions SET version = 99 WHERE component = 'queue'")
    before = snapshot(queue.db_path)

    with pytest.raises(RuntimeError, match="schema version 99"):
        query_queue_stats(queue.db_path)

    assert snapshot(queue.db_path) == before


def test_wal_storage_is_refused_without_mutation(tmp_path) -> None:
    queue = make_queue(tmp_path)
    conn = sqlite3.connect(queue.db_path)
    try:
        assert conn.execute("PRAGMA journal_mode = WAL").fetchone()[0] == "wal"
    finally:
        conn.close()
    before = snapshot(queue.db_path)

    with pytest.raises(RuntimeError, match="WAL"):
        query_queue_stats(queue.db_path)

    assert snapshot(queue.db_path) == before


@pytest.mark.parametrize(
    ("mode", "expected", "match"),
    [
        ("missing", FileNotFoundError, None),
        ("below", RuntimeError, "schema version 6"),
        ("future", RuntimeError, "schema version 99"),
        ("wal", RuntimeError, "WAL"),
    ],
)
def test_qop_29_refusals_leave_database_and_sidecars_unchanged(
    tmp_path, capsys, mode, expected, match
) -> None:
    path = tmp_path / "queue.db"
    if mode != "missing":
        queue = make_queue(tmp_path)
        with sqlite3.connect(queue.db_path) as conn:
            if mode == "below":
                conn.execute(
                    "UPDATE rpacore_schema_versions SET version = 6 WHERE component = 'queue'"
                )
            elif mode == "future":
                conn.execute(
                    "UPDATE rpacore_schema_versions SET version = 99 WHERE component = 'queue'"
                )
            else:
                conn.execute("PRAGMA journal_mode = WAL")
    before = snapshot(path)

    with pytest.raises(expected, match=match):
        query_queue_stats(str(path))
    assert snapshot(path) == before

    assert main(["queue", "stats", "--db", str(path), "--json"]) == 1
    result = capsys.readouterr()
    assert result.out == "" and result.err
    assert "Could not read queue statistics" in result.err
    assert snapshot(path) == before
    if mode == "missing":
        assert not path.exists()


def _fields(text: str) -> dict[str, str]:
    return {
        label: value.strip()
        for label, value in (line.split(":", 1) for line in text.splitlines())
    }


def test_qop_30_json_envelope_has_the_exact_shape(tmp_path, capsys, monkeypatch) -> None:
    queue = make_queue(tmp_path)
    monkeypatch.setattr(
        queue_stats, "_clock",
        FixedClock(datetime(2027, 1, 1, tzinfo=timezone.utc)),
    )
    insert_item(queue.db_path, "pending", "pending", available_at=STAMP)
    insert_item(queue.db_path, "running", "in_progress", claimed_at=STAMP)
    insert_item(queue.db_path, "done", "successful")
    insert_item(queue.db_path, "failed", "failed")
    insert_poison_event(queue.db_path, "failed")

    assert main(["queue", "stats", "--db", queue.db_path, "--json"]) == 0

    result = capsys.readouterr()
    assert not result.err
    assert result.out.count("\n") == 1
    payload = json.loads(result.out)
    assert payload["schema_version"] == 3
    assert payload["command"] == "queue:stats"
    assert set(payload) == {
        "schema_version", "command", "generated_at", "counts", "pending",
        "in_progress", "failed",
    }
    assert set(payload["counts"]) == {
        "pending", "in_progress", "successful", "failed", "total",
    }
    assert payload["counts"]["total"] == sum(
        payload["counts"][name] for name in ("pending", "in_progress", "successful", "failed")
    )
    assert set(payload["pending"]) == {
        "due", "delayed", "retrying", "oldest_created_at", "oldest_age_seconds",
        "next_available_at",
    }
    assert set(payload["in_progress"]) == {"oldest_claimed_at", "oldest_age_seconds"}
    assert payload["failed"] == {"poisoned": 1}
    assert payload["pending"]["next_available_at"] is None
    for text in (
        payload["generated_at"],
        payload["pending"]["oldest_created_at"],
        payload["in_progress"]["oldest_claimed_at"],
    ):
        parsed = datetime.fromisoformat(text)
        assert parsed.utcoffset() == timedelta(0)
        assert len(text.split(".")[1].split("+")[0]) == 6


def test_qop_30_timestamps_are_normalized_to_utc(tmp_path, capsys, monkeypatch) -> None:
    queue = make_queue(tmp_path)
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(queue_stats, "_clock", FixedClock(now))
    insert_item(
        queue.db_path, "pending", "pending",
        created_at="2025-12-31T19:30:00-05:00",  # 2026-01-01T00:30Z
    )
    insert_item(
        queue.db_path, "running", "in_progress",
        created_at=STAMP, claimed_at="2026-01-01T08:30:00",  # naive -> 08:30Z
    )

    assert main(["queue", "stats", "--db", queue.db_path, "--json"]) == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["pending"]["oldest_created_at"] == "2026-01-01T00:30:00.000000+00:00"
    assert payload["pending"]["oldest_age_seconds"] == 41_400
    assert payload["in_progress"]["oldest_claimed_at"] == "2026-01-01T08:30:00.000000+00:00"
    assert payload["in_progress"]["oldest_age_seconds"] == 12_600


def test_qop_31_age_is_floored_and_never_negative(tmp_path, capsys, monkeypatch) -> None:
    queue = make_queue(tmp_path)
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(queue_stats, "_clock", FixedClock(now))
    insert_item(
        queue.db_path, "oldest", "pending",
        created_at="2026-01-01T11:59:54.900000+00:00",
    )
    insert_item(
        queue.db_path, "future", "in_progress",
        created_at=STAMP, claimed_at="2026-01-01T12:00:05+00:00",
    )

    assert main(["queue", "stats", "--db", queue.db_path, "--json"]) == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["pending"]["oldest_age_seconds"] == 5
    assert payload["in_progress"]["oldest_age_seconds"] == 0


def test_qop_32_human_output_labels_every_figure(tmp_path, capsys, monkeypatch) -> None:
    queue = make_queue(tmp_path)
    now = datetime(2026, 1, 2, 12, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(queue_stats, "_clock", FixedClock(now))
    insert_item(
        queue.db_path, "pending-old", "pending",
        created_at="2026-01-01T10:00:00+00:00",
    )
    insert_item(
        queue.db_path, "pending-later", "pending",
        created_at="2026-01-02T00:00:00+00:00",
        available_at=available_at_text(datetime(2026, 1, 2, 13, 0, tzinfo=timezone.utc)),
        retry_count=2,
    )
    insert_item(
        queue.db_path, "running", "in_progress",
        claimed_at="2026-01-02T11:59:30+00:00",
    )
    insert_item(queue.db_path, "done", "successful")
    insert_item(queue.db_path, "failed", "failed")
    insert_poison_event(queue.db_path, "failed")

    assert main(["queue", "stats", "--db", queue.db_path]) == 0

    fields = _fields(capsys.readouterr().out)
    assert fields == {
        "Generated at": "2026-01-02T12:00:00.000000+00:00",
        "Pending": "2",
        "In progress": "1",
        "Successful": "1",
        "Failed": "1",
        "Total": "5",
        "Pending due": "1",
        "Pending delayed": "1",
        "Pending retrying": "1",
        "Oldest pending at": "2026-01-01T10:00:00.000000+00:00",
        "Oldest pending age": "1 days 02:00:00",
        "Next available at": "2026-01-02T13:00:00.000000+00:00",
        "Oldest in progress at": "2026-01-02T11:59:30.000000+00:00",
        "Oldest in progress age": "0 days 00:00:30",
        "Poisoned": "1",
    }


@pytest.mark.parametrize("as_json", [False, True])
def test_qop_33_empty_queue_reports_zeros_and_absent_timestamps(
    tmp_path, capsys, as_json
) -> None:
    queue = make_queue(tmp_path)

    arguments = ["queue", "stats", "--db", queue.db_path]
    assert main(arguments + (["--json"] if as_json else [])) == 0

    output = capsys.readouterr().out
    if as_json:
        payload = json.loads(output)
        assert payload["counts"] == {
            "pending": 0, "in_progress": 0, "successful": 0, "failed": 0, "total": 0,
        }
        assert payload["pending"] == {
            "due": 0, "delayed": 0, "retrying": 0, "oldest_created_at": None,
            "oldest_age_seconds": None, "next_available_at": None,
        }
        assert payload["in_progress"] == {
            "oldest_claimed_at": None, "oldest_age_seconds": None,
        }
        assert payload["failed"] == {"poisoned": 0}
    else:
        fields = _fields(output)
        for label in (
            "Pending", "In progress", "Successful", "Failed", "Total",
            "Pending due", "Pending delayed", "Pending retrying", "Poisoned",
        ):
            assert fields[label] == "0"
        assert fields["Oldest pending at"] == "(none)"
        assert fields["Oldest pending age"] == "(none)"
        assert fields["Oldest in progress at"] == "(none)"
        assert fields["Oldest in progress age"] == "(none)"


def test_qop_34_selection_failure_has_empty_stdout_and_bounded_reason(
    tmp_path, monkeypatch, capsys
) -> None:
    monkeypatch.chdir(tmp_path)
    config = tmp_path / "config.toml"
    config.write_text('max_retries="config-secret"\n', encoding="utf-8")

    assert main(["queue", "stats", "--config", str(config), "--json"]) == 1

    result = capsys.readouterr()
    assert result.out == "" and result.err
    assert "Could not select queue storage" in result.err
    assert "config-secret" not in result.err
    assert not (tmp_path / "queue.db").exists()


def test_qop_34_read_failure_names_only_the_exception_type(
    tmp_path, monkeypatch, capsys
) -> None:
    queue = make_queue(tmp_path)

    def denied(*args, **kwargs):
        raise RuntimeError("read-secret")

    monkeypatch.setattr(queue_cli, "query_queue_stats", denied)
    assert main(["queue", "stats", "--db", queue.db_path, "--json"]) == 1

    result = capsys.readouterr()
    assert result.out == "" and result.err
    assert "RuntimeError" in result.err
    assert "read-secret" not in result.err


def test_qop_34_corrupt_record_has_empty_stdout_and_bounded_reason(
    tmp_path, capsys
) -> None:
    queue = make_queue(tmp_path)
    insert_item(queue.db_path, "corrupt", "pending", created_at="not-a-timestamp")

    assert main(["queue", "stats", "--db", queue.db_path, "--json"]) == 1

    result = capsys.readouterr()
    assert result.out == ""
    assert "Could not read queue statistics" in result.err
    assert "ValueError" in result.err
    assert "not-a-timestamp" not in result.err


def test_qop_42_output_failure_exits_one_with_bounded_reason(
    tmp_path, monkeypatch, capsys
) -> None:
    queue = make_queue(tmp_path)

    def broken_output(*args, **kwargs):
        raise OSError("output-secret")

    monkeypatch.setattr(queue_cli, "_write_output", broken_output)
    assert main(["queue", "stats", "--db", queue.db_path, "--json"]) == 1

    result = capsys.readouterr()
    assert result.out == "" and result.err
    assert "output-secret" not in result.err
