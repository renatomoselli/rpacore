"""``rpacore queue add`` item and file paths (QOP-01 to QOP-13, QOP-15 to QOP-18, QOP-37, QOP-41)."""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone

import pytest

import rpacore._queue_add_cli as queue_add_cli
from rpacore import QueueItem, SqliteQueue
from rpacore.cli import main


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(path)})
    return path


@pytest.fixture
def storage_selections(monkeypatch):
    """Record storage selection; returning None makes the command exit 1 if it runs."""
    calls = []

    def select(args):
        calls.append(args)
        return None

    monkeypatch.setattr(queue_add_cli, "_select_queue_storage", select)
    return calls


def _stored(db_path) -> list[QueueItem]:
    return SqliteQueue({"db_path": str(db_path)}).list_items()


def test_qop_01_single_item_is_stored_with_defaults(db_path, capsys) -> None:
    assert main([
        "queue", "add", "--reference", "CASE-1",
        "--payload-json", '{"a": 1}', "--db", str(db_path),
    ]) == 0
    capsys.readouterr()

    [item] = _stored(db_path)
    assert item.reference == "CASE-1"
    assert item.payload == {"a": 1}
    assert item.priority == 0
    assert item.deadline is None
    assert item.status.value == "pending"


def test_qop_03_human_output_is_one_line(db_path, capsys) -> None:
    assert main(["queue", "add", "--reference", "CASE-1", "--db", str(db_path)]) == 0
    [item] = _stored(db_path)

    result = capsys.readouterr()
    assert result.err == ""
    assert result.out == f"Added queue item '{item.id}' with reference 'CASE-1'\n"


def test_qop_03_json_output_is_one_sorted_object(db_path, capsys) -> None:
    assert main([
        "queue", "add", "--reference", "CASE-1", "--db", str(db_path), "--json",
    ]) == 0
    [item] = _stored(db_path)

    result = capsys.readouterr()
    expected = {
        "schema_version": 3,
        "command": "queue:add",
        "added": [{"line": None, "id": item.id, "reference": "CASE-1"}],
        "skipped": [],
    }
    assert result.err == ""
    assert result.out == json.dumps(expected, sort_keys=True, separators=(",", ":")) + "\n"


def test_qop_16_explicit_db_wins_over_config(tmp_path, capsys) -> None:
    explicit = tmp_path / "explicit.db"
    configured = tmp_path / "configured.db"
    SqliteQueue({"db_path": str(explicit)})
    SqliteQueue({"db_path": str(configured)})
    config = tmp_path / "config.toml"
    config.write_text('[queue]\ndb_path="configured.db"\n', encoding="utf-8")

    assert main([
        "queue", "add", "--reference", "R",
        "--db", str(explicit), "--config", str(config),
    ]) == 0
    capsys.readouterr()

    assert len(_stored(explicit)) == 1
    assert _stored(configured) == []


def test_qop_16_nearest_manifest_selects_its_sibling_config(tmp_path, monkeypatch, capsys) -> None:
    root = tmp_path / "project"
    root.mkdir()
    db = root / "queue.db"
    SqliteQueue({"db_path": str(db)})
    (root / "rpacore.toml").write_text(
        '[project]\nentrypoint="sentinel:main"\n'
        '[storage]\ntransaction_db_path="transactions.db"\n',
        encoding="utf-8",
    )
    (root / "sentinel.py").write_text(
        "raise AssertionError('entrypoint imported')\n", encoding="utf-8"
    )
    (root / "config.toml").write_text('[queue]\ndb_path="queue.db"\n', encoding="utf-8")
    nested = root / "nested"
    nested.mkdir()
    monkeypatch.chdir(nested)

    assert main(["queue", "add", "--reference", "R"]) == 0
    capsys.readouterr()

    assert len(_stored(db)) == 1


def test_qop_16_selection_failure_is_bounded(tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.chdir(tmp_path)

    assert main([
        "queue", "add", "--reference", "R", "--config", str(tmp_path / "absent.toml"),
    ]) == 1
    result = capsys.readouterr()

    assert result.out == ""
    assert "Could not select queue storage" in result.err
    assert "--create" not in result.err
    assert not (tmp_path / "queue.db").exists()


@pytest.mark.parametrize("from_file", [False, True])
@pytest.mark.parametrize("as_json", [False, True])
def test_qop_17_missing_database_without_create_is_refused(
    tmp_path, capsys, from_file, as_json
) -> None:
    db = tmp_path / "queue.db"
    if from_file:
        source = tmp_path / "items.jsonl"
        source.write_text('{"reference": "R"}\n', encoding="utf-8")
        command = ["queue", "add", "--from-file", str(source), "--db", str(db)]
    else:
        command = ["queue", "add", "--reference", "R", "--db", str(db)]
    if as_json:
        command.append("--json")

    assert main(command) == 1
    result = capsys.readouterr()

    assert result.out == ""
    assert "--create" in result.err
    assert not db.exists()


def test_qop_18_create_makes_the_database_and_adds_the_item(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"

    assert main(["queue", "add", "--reference", "R", "--db", str(db), "--create"]) == 0
    capsys.readouterr()

    [item] = _stored(db)
    assert item.reference == "R"


def test_qop_18_create_on_an_existing_database_changes_nothing_else(
    tmp_path, capsys
) -> None:
    created = tmp_path / "created.db"
    existing = tmp_path / "existing.db"
    queue = SqliteQueue({"db_path": str(existing)})
    kept = QueueItem(reference="KEPT", payload={"keep": True})
    queue.add(kept)
    queue.force_complete(kept.id, reason="operator verified completion")

    assert main(["queue", "add", "--reference", "R", "--db", str(created), "--create"]) == 0
    capsys.readouterr()
    assert main(["queue", "add", "--reference", "R", "--db", str(existing), "--create"]) == 0
    capsys.readouterr()

    [from_created] = _stored(created)
    by_reference = {item.reference: item for item in _stored(existing)}
    assert set(by_reference) == {"KEPT", "R"}
    assert by_reference["KEPT"].status.value == "successful"
    from_existing = by_reference["R"]
    assert (
        from_created.reference,
        from_created.payload,
        from_created.priority,
        from_created.status,
    ) == (
        from_existing.reference,
        from_existing.payload,
        from_existing.priority,
        from_existing.status,
    )


def test_qop_11_existing_reference_in_a_non_active_status_is_skipped(
    tmp_path, capsys
) -> None:
    db = tmp_path / "queue.db"
    queue = SqliteQueue({"db_path": str(db)})
    done = QueueItem(reference="DONE", payload={})
    queue.add(done)
    queue.force_complete(done.id, reason="operator verified completion")
    source = tmp_path / "items.jsonl"
    source.write_text('{"reference": "DONE"}\n{"reference": "NEW"}\n', encoding="utf-8")

    assert main([
        "queue", "add", "--from-file", str(source), "--once", "--db", str(db),
    ]) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == (
        "Added 1 queue items; skipped 1.\n"
        "skipped line 1: reference 'DONE' is already queued\n"
    )
    references = [item.reference for item in _stored(db)]
    assert references.count("DONE") == 1
    assert references.count("NEW") == 1


def test_qop_12_repeated_reference_in_one_file_adds_only_the_first(
    tmp_path, capsys
) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "R", "payload": {"secret": "private-marker"}}\n'
        '{"reference": "R"}\n'
        '{"reference": "R"}\n',
        encoding="utf-8",
    )

    assert main([
        "queue", "add", "--from-file", str(source), "--once", "--db", str(db),
    ]) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == (
        "Added 1 queue items; skipped 2.\n"
        "skipped line 2: reference 'R' is already queued\n"
        "skipped line 3: reference 'R' is already queued\n"
    )
    assert "private-marker" not in result.out + result.err
    assert [item.reference for item in _stored(db)] == ["R"]


def test_qop_13_second_run_of_the_same_file_skips_every_line(
    tmp_path, capsys
) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "R-1"}\n{"reference": "R-2"}\n{"reference": "R-3"}\n',
        encoding="utf-8",
    )
    command = ["queue", "add", "--from-file", str(source), "--once", "--db", str(db)]

    assert main(command) == 0
    capsys.readouterr()
    queue = SqliteQueue({"db_path": str(db)})
    stored = {item.reference: item for item in queue.list_items()}
    queue.force_complete(stored["R-1"].id, reason="operator verified completion")
    queue.force_fail(stored["R-2"].id, reason="operator verified failure")

    assert main(command) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == (
        "Added 0 queue items; skipped 3.\n"
        "skipped line 1: reference 'R-1' is already queued\n"
        "skipped line 2: reference 'R-2' is already queued\n"
        "skipped line 3: reference 'R-3' is already queued\n"
    )
    assert len(_stored(db)) == 3


def test_qop_37_json_output_under_once_lists_added_and_skipped_lines(
    tmp_path, capsys
) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)}).add(QueueItem(reference="DONE", payload={}))
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "DONE"}\n\n{"reference": "NEW"}\n{"reference": "DONE"}\n',
        encoding="utf-8",
    )

    assert main([
        "queue", "add", "--from-file", str(source), "--once", "--db", str(db), "--json",
    ]) == 0
    result = capsys.readouterr()

    ids = {item.reference: item.id for item in _stored(db) if item.reference == "NEW"}
    expected = {
        "schema_version": 3,
        "command": "queue:add",
        "added": [{"line": 3, "id": ids["NEW"], "reference": "NEW"}],
        "skipped": [
            {"line": 1, "reference": "DONE"},
            {"line": 4, "reference": "DONE"},
        ],
    }
    assert result.err == ""
    assert result.out == json.dumps(expected, sort_keys=True, separators=(",", ":")) + "\n"


def test_qop_11_single_item_skips_a_finished_reference(db_path, capsys) -> None:
    queue = SqliteQueue({"db_path": str(db_path)})
    done = QueueItem(reference="R", payload={})
    queue.add(done)
    queue.force_complete(done.id, reason="operator verified completion")

    assert main(["queue", "add", "--reference", "R", "--once", "--db", str(db_path)]) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == "Skipped reference 'R': already queued\n"
    assert len(_stored(db_path)) == 1


def test_once_file_with_every_line_new_adds_all(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "R-1"}\n{"reference": "R-2"}\n', encoding="utf-8"
    )

    assert main([
        "queue", "add", "--from-file", str(source), "--once", "--db", str(db),
    ]) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == "Added 2 queue items; skipped 0.\n"
    assert [item.reference for item in _stored(db)] == ["R-1", "R-2"]


def test_qop_41_single_existing_reference_is_skipped(db_path, capsys) -> None:
    SqliteQueue({"db_path": str(db_path)}).add(QueueItem(reference="R", payload={}))

    assert main(["queue", "add", "--reference", "R", "--once", "--db", str(db_path)]) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == "Skipped reference 'R': already queued\n"
    assert len(_stored(db_path)) == 1


def test_qop_41_single_existing_reference_is_skipped_in_json(db_path, capsys) -> None:
    SqliteQueue({"db_path": str(db_path)}).add(QueueItem(reference="R", payload={}))

    assert main([
        "queue", "add", "--reference", "R", "--once", "--db", str(db_path), "--json",
    ]) == 0
    result = capsys.readouterr()

    expected = {
        "schema_version": 3,
        "command": "queue:add",
        "added": [],
        "skipped": [{"line": None, "reference": "R"}],
    }
    assert result.err == ""
    assert result.out == json.dumps(expected, sort_keys=True, separators=(",", ":")) + "\n"
    assert len(_stored(db_path)) == 1


def test_once_single_new_item_is_added(db_path, capsys) -> None:
    assert main(["queue", "add", "--reference", "R", "--once", "--db", str(db_path)]) == 0
    [item] = _stored(db_path)

    result = capsys.readouterr()
    assert result.err == ""
    assert result.out == f"Added queue item '{item.id}' with reference 'R'\n"


def test_qop_16_selection_failure_on_file_path(tmp_path, capsys) -> None:
    source = tmp_path / "items.jsonl"
    source.write_text('{"reference": "R"}\n', encoding="utf-8")

    assert main([
        "queue", "add", "--from-file", str(source),
        "--config", str(tmp_path / "absent.toml"),
    ]) == 1
    result = capsys.readouterr()

    assert result.out == ""
    assert "Could not select queue storage" in result.err
    assert "--create" not in result.err
    assert not (tmp_path / "queue.db").exists()


def test_qop_04_file_adds_lines_in_order_with_u2028_payload(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "R-1"}\n'
        "\n"
        '{"reference": "R-2", "payload": {"text": "a\u2028b"}}\n'
        "   \n"
        '{"reference": "R-3"}\n',
        encoding="utf-8",
    )

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == "Added 3 queue items; skipped 0.\n"
    stored = _stored(db)
    assert [item.reference for item in stored] == ["R-1", "R-2", "R-3"]
    assert stored[1].payload == {"text": "a\u2028b"}
    created = [item.created_at for item in stored]
    assert created == sorted(created)
    assert len(set(created)) == 3
    assert all(item.status.value == "pending" for item in stored)


def test_qop_04_crlf_file_is_added_unchanged(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_bytes(
        b'{"reference": "R-1", "payload": {"k": "v"}}\r\n{"reference": "R-2"}\r\n'
    )

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 0
    capsys.readouterr()

    by_reference = {item.reference: item for item in _stored(db)}
    assert set(by_reference) == {"R-1", "R-2"}
    assert by_reference["R-1"].payload == {"k": "v"}


def test_qop_04_utf8_bom_is_accepted(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_bytes(b'\xef\xbb\xbf{"reference": "R-1"}\n')

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db), "--json"]) == 0
    result = capsys.readouterr()

    assert [item.reference for item in _stored(db)] == ["R-1"]
    assert json.loads(result.out)["added"][0]["line"] == 1


def test_qop_04_created_at_increases_one_microsecond_per_line(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "R-1"}\n{"reference": "R-2"}\n{"reference": "R-3"}\n',
        encoding="utf-8",
    )

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 0
    capsys.readouterr()

    created = [item.created_at for item in sorted(_stored(db), key=lambda i: i.reference)]
    assert [later - earlier for earlier, later in zip(created, created[1:])] == [
        timedelta(microseconds=1),
        timedelta(microseconds=1),
    ]


def test_qop_05_record_defaults_and_full_record(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "DEFAULT"}\n'
        '{"reference": "FULL", "payload": {"k": [1, true]}, "priority": -7, '
        '"deadline": "2027-01-02T03:04:05+02:00"}\n'
        '{"reference": "NULL-DEADLINE", "deadline": null}\n',
        encoding="utf-8",
    )

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 0
    capsys.readouterr()

    by_reference = {item.reference: item for item in _stored(db)}
    default = by_reference["DEFAULT"]
    assert default.payload == {}
    assert default.priority == 0
    assert default.deadline is None
    full = by_reference["FULL"]
    assert full.payload == {"k": [1, True]}
    assert full.priority == -7
    assert full.deadline == datetime(2027, 1, 2, 1, 4, 5, tzinfo=timezone.utc)
    assert by_reference["NULL-DEADLINE"].deadline is None


def test_qop_08_id_collision_stores_none_of_the_file(tmp_path, monkeypatch, capsys) -> None:
    db = tmp_path / "queue.db"
    queue = SqliteQueue({"db_path": str(db)})
    fixed = uuid.UUID("00000000-0000-0000-0000-000000000001")
    queue.add(QueueItem(id=fixed.hex, reference="existing", payload={}))
    monkeypatch.setattr(uuid, "uuid4", lambda: fixed)
    source = tmp_path / "items.jsonl"
    source.write_text('{"reference": "new-1"}\n{"reference": "new-2"}\n', encoding="utf-8")

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 1
    result = capsys.readouterr()

    assert result.out == ""
    assert "Could not add queue items" in result.err
    assert {item.reference for item in _stored(db)} == {"existing"}


def test_qop_08_held_write_lock_stores_none_of_the_file(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text('{"reference": "new-1"}\n{"reference": "new-2"}\n', encoding="utf-8")
    holder = sqlite3.connect(str(db), timeout=1)
    holder.execute("BEGIN IMMEDIATE")
    try:
        assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 1
    finally:
        holder.rollback()
        holder.close()
    result = capsys.readouterr()

    assert result.out == ""
    assert "Could not add queue items" in result.err
    assert _stored(db) == []


def test_qop_15_existing_and_repeated_references_are_added_without_once(
    tmp_path, capsys
) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)}).add(QueueItem(reference="dup", payload={}))
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "dup"}\n{"reference": "dup"}\n{"reference": "new"}\n',
        encoding="utf-8",
    )

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 0
    capsys.readouterr()

    references = [item.reference for item in _stored(db)]
    assert references.count("dup") == 3
    assert references.count("new") == 1


def test_qop_37_human_output_counts_the_file(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text('{"reference": "R-1"}\n{"reference": "R-2"}\n', encoding="utf-8")

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == "Added 2 queue items; skipped 0.\n"


def test_qop_37_json_output_lists_added_in_line_order(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    source = tmp_path / "items.jsonl"
    source.write_text('{"reference": "R-1"}\n\n{"reference": "R-2"}\n', encoding="utf-8")

    assert main(["queue", "add", "--from-file", str(source), "--db", str(db), "--json"]) == 0
    result = capsys.readouterr()

    ids = {item.reference: item.id for item in _stored(db)}
    expected = {
        "schema_version": 3,
        "command": "queue:add",
        "added": [
            {"line": 1, "id": ids["R-1"], "reference": "R-1"},
            {"line": 3, "id": ids["R-2"], "reference": "R-2"},
        ],
        "skipped": [],
    }
    assert result.err == ""
    assert result.out == json.dumps(expected, sort_keys=True, separators=(",", ":")) + "\n"


@pytest.mark.parametrize("priority", [-100, 100])
def test_qop_02_priority_boundaries_are_accepted(db_path, capsys, priority) -> None:
    assert main([
        "queue", "add", "--reference", "R", "--priority", str(priority), "--db", str(db_path),
    ]) == 0
    capsys.readouterr()

    [item] = _stored(db_path)
    assert item.priority == priority


def test_qop_01_nested_payload_is_stored_unchanged(db_path, capsys) -> None:
    payload = {"outer": {"inner": [1, 2, {"a": True}]}, "text": "value"}

    assert main([
        "queue", "add", "--reference", "R",
        "--payload-json", json.dumps(payload), "--db", str(db_path),
    ]) == 0
    capsys.readouterr()

    [item] = _stored(db_path)
    assert item.payload == payload


def test_qop_10_deeply_nested_payload_is_refused(
    tmp_path, capsys, storage_selections
) -> None:
    nested = "[" * 100_000 + "]" * 100_000

    assert main([
        "queue", "add", "--reference", "R",
        "--payload-json", nested, "--db", str(tmp_path / "queue.db"),
    ]) == 2
    result = capsys.readouterr()

    assert result.out == ""
    assert "--payload-json" in result.err
    assert storage_selections == []
    assert not (tmp_path / "queue.db").exists()


@pytest.mark.parametrize(
    ("deadline", "expected"),
    [
        ("2026-01-01T05:00:00+02:00", datetime(2026, 1, 1, 3, tzinfo=timezone.utc)),
        ("2026-01-01T00:00:00Z", datetime(2026, 1, 1, tzinfo=timezone.utc)),
    ],
)
def test_qop_02_priority_and_deadline_are_stored(db_path, capsys, deadline, expected) -> None:
    assert main([
        "queue", "add", "--reference", "CASE-2",
        "--priority", "5", "--deadline", deadline, "--db", str(db_path),
    ]) == 0
    capsys.readouterr()

    [item] = _stored(db_path)
    assert item.priority == 5
    assert item.deadline == expected
    assert item.payload == {}


@pytest.mark.parametrize(
    ("options", "named"),
    [
        (["--from-file", "items.jsonl", "--reference", "R"], "--from-file"),
        ([], "--reference"),
        (["--from-file", "items.jsonl", "--payload-json", "{}"], "--payload-json"),
        (["--from-file", "items.jsonl", "--priority", "5"], "--priority"),
        (["--from-file", "items.jsonl", "--deadline", "2026-01-01T00:00:00Z"], "--deadline"),
    ],
)
def test_qop_09_argument_shape_is_refused_before_selection(
    tmp_path, capsys, storage_selections, options, named
) -> None:
    assert main(["queue", "add", *options, "--db", str(tmp_path / "queue.db")]) == 2
    result = capsys.readouterr()

    assert result.out == ""
    assert named in result.err
    assert storage_selections == []
    assert not (tmp_path / "queue.db").exists()


@pytest.mark.parametrize(
    ("options", "named", "offending"),
    [
        (["--reference", ""], "--reference", None),
        (["--reference", "   "], "--reference", None),
        (["--reference", "R", "--payload-json", '{"a": 1, "a": 2}'], "--payload-json", '{"a": 1, "a": 2}'),
        (["--reference", "R", "--payload-json", '{"outer": {"a": 1, "a": "private-marker"}}'], "--payload-json", "private-marker"),
        (["--reference", "R", "--payload-json", '{"a": NaN, "b": "private-marker"}'], "--payload-json", "private-marker"),
        (["--reference", "R", "--payload-json", '{"a": Infinity, "b": "private-marker"}'], "--payload-json", "private-marker"),
        (["--reference", "R", "--payload-json", '{"a": -Infinity}'], "--payload-json", "Infinity"),
        (["--reference", "R", "--payload-json", '{"a": 1e400, "b": "private-marker"}'], "--payload-json", "private-marker"),
        (["--reference", "R", "--payload-json", '{"a": "private-marker"'], "--payload-json", "private-marker"),
        (["--reference", "R", "--payload-json", '["private-marker"]'], "--payload-json", "private-marker"),
        (["--reference", "R", "--priority", "101"], "--priority", "101"),
        (["--reference", "R", "--priority", "-101"], "--priority", "-101"),
        (["--reference", "R", "--priority", "private-marker"], "--priority", "private-marker"),
        (["--reference", "R", "--deadline", "2026-01-01T00:00:00"], "--deadline", "2026-01-01T00:00:00"),
        (["--reference", "R", "--deadline", "0001-01-01T00:00:00+01:00"], "--deadline", "0001-01-01T00:00:00+01:00"),
        (["--reference", "R", "--deadline", "private-marker"], "--deadline", "private-marker"),
    ],
)
def test_qop_10_invalid_value_is_refused_without_echo(
    tmp_path, capsys, storage_selections, options, named, offending
) -> None:
    assert main(["queue", "add", *options, "--db", str(tmp_path / "queue.db")]) == 2
    result = capsys.readouterr()

    assert result.out == ""
    assert named in result.err
    if offending is not None:
        assert offending not in result.err
    assert storage_selections == []
    assert not (tmp_path / "queue.db").exists()


def test_qop_16_config_without_project(tmp_path, monkeypatch, capsys) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    config = tmp_path / "selected.toml"
    config.write_text('[queue]\ndb_path="queue.db"\n', encoding="utf-8")
    nested = tmp_path / "nested"
    nested.mkdir()
    monkeypatch.chdir(nested)

    assert main([
        "queue", "add", "--reference", "R", "--config", str(config),
    ]) == 0
    capsys.readouterr()

    assert len(_stored(db)) == 1


def _add_from_file(db, source) -> int:
    return main(["queue", "add", "--from-file", str(source), "--db", str(db)])


def _assert_refused(capsys, selections, db, *, code, needle, markers=()) -> None:
    assert code == 2
    result = capsys.readouterr()
    assert result.out == ""
    assert needle in result.err
    for marker in markers:
        assert marker not in result.err
    assert selections == []
    assert not db.exists()


@pytest.mark.parametrize(
    ("content", "needle", "markers"),
    [
        ('{"reference": "private-marker"\n', "line 1", ("private-marker",)),
        ('["private-marker"]\n', "line 1", ("private-marker",)),
        (
            '{"reference": "R", "payload": {"k": 1, "k": "private-marker"}}\n',
            "line 1: repeated key 'k'",
            ("private-marker",),
        ),
        (
            '{"reference": "R", "reference": "private-marker"}\n',
            "line 1: repeated key 'reference'",
            ("private-marker",),
        ),
        (
            '{"reference": "R", "payload": {"list": [{"k": 1, "k": "private-marker"}]}}\n',
            "line 1: repeated key 'k'",
            ("private-marker",),
        ),
        (
            '{"reference": "R", "extra": "private-marker"}\n',
            "line 1: unknown key 'extra'",
            ("private-marker",),
        ),
        ('{"payload": {}}\n', "line 1: missing key 'reference'", ()),
        (
            '{"reference": ["private-marker"]}\n',
            "line 1: invalid key 'reference'",
            ("private-marker",),
        ),
        (
            '{"reference": "R", "payload": ["private-marker"]}\n',
            "line 1: invalid key 'payload'",
            ("private-marker",),
        ),
        (
            '{"reference": "R", "priority": "private-marker"}\n',
            "line 1: invalid key 'priority'",
            ("private-marker",),
        ),
        ('{"reference": "R", "priority": 101}\n', "line 1: invalid key 'priority'", ("101",)),
        (
            '{"reference": "R", "deadline": "private-marker"}\n',
            "line 1: invalid key 'deadline'",
            ("private-marker",),
        ),
        (
            '{"reference": "R", "deadline": "2026-01-01T00:00:00"}\n',
            "line 1: invalid key 'deadline'",
            ("2026-01-01T00:00:00",),
        ),
        (
            '{"reference": "R", "payload": {"a": NaN, "b": "private-marker"}}\n',
            "line 1",
            ("private-marker",),
        ),
        (
            '{"reference": "R", "payload": {"a": Infinity, "b": "private-marker"}}\n',
            "line 1",
            ("private-marker",),
        ),
        (
            '{"reference": "R", "payload": {"a": 1e400, "b": "private-marker"}}\n',
            "line 1",
            ("1e400", "private-marker"),
        ),
    ],
)
def test_qop_06_invalid_line_is_refused_before_selection(
    tmp_path, capsys, storage_selections, content, needle, markers
) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_text(content, encoding="utf-8")

    code = _add_from_file(db, source)

    _assert_refused(capsys, storage_selections, db, code=code, needle=needle, markers=markers)


def test_qop_06_reports_the_first_offending_line(
    tmp_path, capsys, storage_selections
) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "R-1"}\n'
        "\n"
        '{"reference": "R-2", "extra": "second-marker"}\n'
        '{"reference": "R-3", "extra": "third-marker"}\n',
        encoding="utf-8",
    )

    code = _add_from_file(db, source)
    result = capsys.readouterr()

    assert code == 2
    assert "line 3" in result.err
    assert "line 4" not in result.err
    assert "second-marker" not in result.err
    assert "third-marker" not in result.err
    assert storage_selections == []
    assert not db.exists()


def test_qop_06_repeated_key_reports_its_line(
    tmp_path, capsys, storage_selections
) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "R-1"}\n'
        '{"reference": "R-2", "payload": {"k": 1, "k": "private-marker"}}\n',
        encoding="utf-8",
    )

    code = _add_from_file(db, source)
    result = capsys.readouterr()

    assert code == 2
    assert "line 2: repeated key 'k'" in result.err
    assert "private-marker" not in result.err
    assert storage_selections == []
    assert not db.exists()


def test_qop_07_missing_file_is_refused(tmp_path, capsys, storage_selections) -> None:
    db = tmp_path / "queue.db"

    code = _add_from_file(db, tmp_path / "absent.jsonl")

    _assert_refused(capsys, storage_selections, db, code=code, needle="does not exist")


def test_qop_07_directory_is_refused(tmp_path, capsys, storage_selections) -> None:
    db = tmp_path / "queue.db"
    directory = tmp_path / "items"
    directory.mkdir()

    code = _add_from_file(db, directory)

    _assert_refused(capsys, storage_selections, db, code=code, needle="could not be read")


def test_qop_07_file_over_64_mib_is_refused(tmp_path, capsys, storage_selections) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "big.jsonl"
    with source.open("wb") as handle:
        handle.write(b'{"reference": "private-marker"}\n')
        handle.seek(64 * 1024 * 1024)
        handle.write(b" ")

    code = _add_from_file(db, source)

    _assert_refused(
        capsys, storage_selections, db,
        code=code, needle="larger than 64 MiB", markers=("private-marker",),
    )


@pytest.mark.parametrize(
    ("bom", "encoding"), [(b"\xff\xfe", "utf-16-le"), (b"\xfe\xff", "utf-16-be")]
)
def test_qop_07_utf16_bom_is_named(
    tmp_path, capsys, storage_selections, bom, encoding
) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_bytes(bom + '{"reference": "private-marker"}\n'.encode(encoding))

    code = _add_from_file(db, source)

    _assert_refused(
        capsys, storage_selections, db,
        code=code, needle="UTF-16", markers=("private-marker",),
    )


def test_qop_07_invalid_utf8_is_refused(tmp_path, capsys, storage_selections) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_bytes(b'{"reference": "private-marker"}\n\xff\n')

    code = _add_from_file(db, source)

    _assert_refused(
        capsys, storage_selections, db,
        code=code, needle="not valid UTF-8", markers=("private-marker",),
    )


def test_qop_07_no_item_lines_is_refused(tmp_path, capsys, storage_selections) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_text("\n   \n", encoding="utf-8")

    code = _add_from_file(db, source)

    _assert_refused(capsys, storage_selections, db, code=code, needle="no item lines")


def test_qop_07_more_than_10000_item_lines_is_refused(
    tmp_path, capsys, storage_selections
) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "private-marker"}\n'
        + "".join(f'{{"reference": "R-{index}"}}\n' for index in range(10_000)),
        encoding="utf-8",
    )

    code = _add_from_file(db, source)

    _assert_refused(
        capsys, storage_selections, db,
        code=code, needle="more than 10000 item lines", markers=("private-marker",),
    )


def test_qop_07_exactly_10000_item_lines_is_accepted(
    tmp_path, capsys, storage_selections
) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_text(
        '{"reference": "R"}\n' * 9_999
        + '{"reference": "R", "extra": "private-marker"}\n',
        encoding="utf-8",
    )

    code = _add_from_file(db, source)
    result = capsys.readouterr()

    assert code == 2
    assert "line 10000: unknown key 'extra'" in result.err
    assert "more than" not in result.err
    assert "private-marker" not in result.err
    assert storage_selections == []
    assert not db.exists()

