"""Operator selection, privacy, exit codes and buffered queue output."""

import base64
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from rpacore import QueueItem, SqliteQueue
from rpacore._sqlite import QUEUE_SCHEMA_VERSION
from rpacore.cli import main
import rpacore._queue_cli as handler


@pytest.fixture
def storage(tmp_path):
    path = tmp_path / "queue.db"
    queue = SqliteQueue({"db_path": str(path)})
    for name in ("opaque app ID", "eac938cf-390a-488f-8a57-4f6c408f30cd", "f" * 32):
        queue.add(QueueItem(id=name, reference="fixture", payload={"secret": "payload-secret"}))
    item = queue.next_item("worker")
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE queue_attempts SET claim_token='token-secret'")
        conn.execute("INSERT INTO queue_poison_events (item_id,error_type,created_at) VALUES (?, 'JSONDecodeError', ?)", (item.id, item.created_at.isoformat()))
    return path


def test_empty_item_list_in_human_and_json_output(tmp_path, capsys):
    path = tmp_path / "empty.db"
    SqliteQueue({"db_path": str(path)})
    before = {p: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()}
    for json_flag in ([], ["--json"]):
        assert main(["queue", "list", "--db", str(path), *json_flag]) == 0
        result = capsys.readouterr()
        assert not result.err
        if json_flag:
            assert json.loads(result.out) == {
                "schema_version": 3, "command": "queue:list", "limit": 100,
                "records": [], "has_more": False, "next_cursor": None,
            }
        else:
            assert "No queue items found." in result.out and "More records" not in result.out
        assert {p: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()} == before


@pytest.mark.parametrize("command", [["list"], ["show", "opaque app ID"], ["attempts"], ["poison"]])
@pytest.mark.parametrize("as_json", [False, True])
def test_allowlisted_output_and_nonmutation(storage, capsys, command, as_json):
    before = {p: p.read_bytes() for p in storage.parent.iterdir() if p.is_file()}
    assert main(["queue", *command, "--db", str(storage), *(["--json"] if as_json else [])]) == 0
    result = capsys.readouterr()
    assert result.out and not result.err
    assert "payload-secret" not in result.out and "token-secret" not in result.out
    assert "claim_token" not in result.out and "payload" not in result.out
    assert {p: p.read_bytes() for p in storage.parent.iterdir() if p.is_file()} == before
    if as_json:
        data = json.loads(result.out)
        assert data["schema_version"] == 3 and data["command"] == f"queue:{command[0]}"
        records = [data["item"]] if command[0] == "show" else data["records"]
        assert records  # In particular, an omitted --status means all items.


def test_truncation_union_and_continuation(storage, capsys):
    assert main(["queue", "list", "--db", str(storage), "--limit", "1"]) == 0
    assert "More records" in capsys.readouterr().out
    first = ["queue", "list", "--db", str(storage), "--limit", "1", "--status", "pending", "--status", "pending", "--json"]
    assert main(first) == 0
    page = json.loads(capsys.readouterr().out)
    assert page["has_more"] and len(page["records"]) == 1
    assert main(first + ["--cursor", page["next_cursor"]]) == 0
    second = json.loads(capsys.readouterr().out)
    assert not second["has_more"] and second["next_cursor"] is None
    assert second["records"][0]["id"] != page["records"][0]["id"]


def test_db_bypasses_config_and_manifest(storage, monkeypatch, capsys):
    monkeypatch.chdir(storage.parent)
    def forbidden(*args, **kwargs):
        pytest.fail("explicit --db must bypass all config and manifest loading")
    monkeypatch.setattr(handler, "load_config", forbidden)
    monkeypatch.setattr(handler, "load_project_manifest", forbidden)
    assert main(["queue", "list", "--db", storage.name, "--config", "absent.toml", "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)["records"]) == 3


def test_config_without_project_and_upward_nearest_manifest(storage, monkeypatch, capsys):
    root = storage.parent
    config = root / "selected.toml"
    config.write_text('[queue]\ndb_path="queue.db"\n', encoding="utf-8")
    nested = root / "nested"
    nested.mkdir()
    monkeypatch.chdir(nested)
    assert main(["queue", "list", "--config", "../selected.toml", "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)["records"]) == 3
    (root / "config.toml").write_bytes(config.read_bytes())
    (root / "rpacore.toml").write_text('[project]\nentrypoint="sentinel:main"\n[storage]\ntransaction_db_path="transactions.db"\n', encoding="utf-8")
    (root / "sentinel.py").write_text("raise AssertionError('entrypoint imported')\n", encoding="utf-8")
    import rpacore.credentials as credentials
    def forbidden(*args, **kwargs):
        pytest.fail("inspection must not read credentials")
    monkeypatch.setattr(credentials.EnvCredentialProvider, "get", forbidden)
    assert main(["queue", "list", "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)["records"]) == 3
    # The nearest malformed manifest must fail rather than fall through to its parent.
    (nested / "rpacore.toml").write_text('private-key="secret"\n', encoding="utf-8")
    assert main(["queue", "list"]) == 1
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("mode", ["no-manifest", "missing-config", "bad-config", "unreadable-config", "no-queue", "missing-storage"])
def test_selection_failures_have_empty_stdout_and_bounded_errors(tmp_path, monkeypatch, capsys, mode):
    monkeypatch.chdir(tmp_path)
    config = tmp_path / "config.toml"
    config.write_text('[queue]\ndb_path="absent.db"\n', encoding="utf-8")
    args = ["queue", "list", "--json"]
    if mode != "no-manifest":
        args.extend(["--config", str(config)])
    if mode == "missing-config":
        config.unlink()
    elif mode == "bad-config":
        config.write_text('max_retries="config-secret"\n', encoding="utf-8")
    elif mode == "no-queue":
        config.write_text("", encoding="utf-8")
    elif mode == "unreadable-config":
        def denied(*args, **kwargs):
            raise PermissionError("config-secret")
        monkeypatch.setattr(handler, "load_config", denied)
    assert main(args) == 1
    result = capsys.readouterr()
    assert result.out == "" and result.err
    assert "config-secret" not in result.err
    assert not (tmp_path / "absent.db").exists()


@pytest.mark.parametrize("arguments", [["list", "--status", "invalid-secret"], ["list", "--limit", "1001"], ["show", "  "], ["attempts", " "], ["poison", ""]])
def test_invalid_usage_precedes_storage(arguments, monkeypatch, capsys):
    def forbidden(*args):
        pytest.fail("usage error must precede storage selection")
    monkeypatch.setattr(handler, "_queue_db_path", forbidden)
    assert main(["queue", *arguments]) == 2
    result = capsys.readouterr()
    assert not result.out and result.err and "invalid-secret" not in result.err


def test_missing_item_and_empty_event_queries(storage, capsys):
    assert main(["queue", "show", "absent", "--db", str(storage)]) == 1
    assert capsys.readouterr().out == ""
    for command in ("attempts", "poison"):
        assert main(["queue", command, "absent", "--db", str(storage), "--json"]) == 0
        assert json.loads(capsys.readouterr().out)["records"] == []
    assert main(["queue", "list", "--db", str(storage), "--cursor", "bad-secret"]) == 1
    result = capsys.readouterr()
    assert result.out == "" and result.err and "bad-secret" not in result.err


@pytest.mark.parametrize("mode", ["old", "future", "unknown", "wal", "locked", "malformed"])
def test_storage_failures_preserve_first_invocation_bytes(storage, capsys, mode):
    conn = sqlite3.connect(storage)
    try:
        if mode in ("old", "future"):
            version = QUEUE_SCHEMA_VERSION - 1 if mode == "old" else QUEUE_SCHEMA_VERSION + 1
            conn.execute("UPDATE rpacore_schema_versions SET version=?", (version,))
            conn.commit()
        elif mode == "unknown":
            conn.execute("INSERT INTO rpacore_schema_versions VALUES ('schema-secret', 1)")
            conn.commit()
        elif mode == "wal":
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("UPDATE queue_items SET retry_count=1")
            conn.commit()
        elif mode == "locked":
            conn.execute("BEGIN EXCLUSIVE")
        else:
            conn.close()
            storage.write_bytes(b"malformed-storage-secret")
        before = {p: p.read_bytes() for p in storage.parent.iterdir() if p.is_file()}
        for command in ("list", "show", "attempts", "poison"):
            selector = ["opaque app ID"] if command == "show" else []
            assert main(["queue", command, *selector, "--db", str(storage), "--json"]) == 1
            result = capsys.readouterr()
            assert not result.out and result.err
            assert "schema-secret" not in result.err and "malformed-storage-secret" not in result.err
            assert {p: p.read_bytes() for p in storage.parent.iterdir() if p.is_file()} == before
    finally:
        conn.close()


@pytest.mark.parametrize("as_json", [False, True])
def test_later_decode_and_serialization_failures_are_buffered(storage, capsys, monkeypatch, as_json):
    args = ["queue", "list", "--db", str(storage), *(["--json"] if as_json else [])]
    with sqlite3.connect(storage) as conn:
        conn.execute("UPDATE queue_items SET payload='[\"payload-secret\"]' WHERE id=?", ("f" * 32,))
    before = storage.read_bytes()
    assert main(args) == 1
    result = capsys.readouterr()
    assert not result.out and result.err and "payload-secret" not in result.err
    assert storage.read_bytes() == before
    for command in ("attempts", "poison"):
        assert main(["queue", command, "--db", str(storage)]) == 0
        capsys.readouterr()
    with sqlite3.connect(storage) as conn:
        conn.execute("UPDATE queue_items SET payload='{}'")
    original = handler._item_projection
    count = 0
    def projection(item):
        nonlocal count
        count += 1
        if count == 2:
            raise ValueError("serialization-secret")
        return original(item)
    monkeypatch.setattr(handler, "_item_projection", projection)
    assert main(args) == 1
    result = capsys.readouterr()
    assert not result.out and result.err and "serialization-secret" not in result.err


_PRI_CREATED = datetime(2026, 10, 28, 12, 0, 0, tzinfo=timezone.utc)
_PRI_DEADLINE = datetime(2026, 10, 28, 13, 30, 15, 123456, tzinfo=timezone.utc)
_PRI_DEADLINE_ISO = "2026-10-28T13:30:15.123456+00:00"
_PRI_WHOLE_DEADLINE = datetime(2026, 10, 28, 13, 30, 15, tzinfo=timezone.utc)
_PRI_WHOLE_DEADLINE_ISO = "2026-10-28T13:30:15.000000+00:00"
_ITEM_KEYS = {
    "id", "reference", "status", "retry_count", "created_at", "claimed_at",
    "claimed_by", "transaction_id", "available_at", "priority", "deadline",
    "finished_at",
}


def _pri_db(tmp_path):
    path = tmp_path / "pri.db"
    queue = SqliteQueue({"db_path": str(path)})
    queue.add(QueueItem(
        id="dated", reference="dated", payload={}, created_at=_PRI_CREATED,
        priority=7, deadline=_PRI_DEADLINE,
    ))
    queue.add(QueueItem(
        id="undated", reference="undated", payload={},
        created_at=_PRI_CREATED + timedelta(seconds=1), priority=-2,
    ))
    queue.add(QueueItem(
        id="whole", reference="whole", payload={},
        created_at=_PRI_CREATED + timedelta(seconds=2), priority=1,
        deadline=_PRI_WHOLE_DEADLINE,
    ))
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO queue_attempts (item_id, claim_token, claimed_by, started_at) VALUES (?, ?, ?, ?)",
            ("dated", "token-secret", "fixture-worker", _PRI_CREATED.isoformat()),
        )
        conn.execute(
            "INSERT INTO queue_poison_events (item_id, error_type, created_at) VALUES (?, ?, ?)",
            ("dated", "JSONDecodeError", _PRI_CREATED.isoformat()),
        )
    return path


def _cli_json(capsys, *args):
    assert main(list(args)) == 0
    result = capsys.readouterr()
    assert not result.err
    return json.loads(result.out)


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-18"])
def test_pri_18_json_projection_has_priority_and_deadline(tmp_path, capsys, _pri_id):
    path = _pri_db(tmp_path)

    shown = _cli_json(capsys, "queue", "show", "dated", "--db", str(path), "--json")
    assert shown["item"]["priority"] == 7 and type(shown["item"]["priority"]) is int
    assert shown["item"]["deadline"] == _PRI_DEADLINE_ISO

    listed = _cli_json(capsys, "queue", "list", "--db", str(path), "--json")
    by_id = {record["id"]: record for record in listed["records"]}
    assert by_id["dated"]["priority"] == 7
    assert by_id["dated"]["deadline"] == _PRI_DEADLINE_ISO
    assert by_id["undated"]["priority"] == -2
    assert by_id["undated"]["deadline"] is None
    assert by_id["whole"]["priority"] == 1
    assert by_id["whole"]["deadline"] == _PRI_WHOLE_DEADLINE_ISO

    shown_whole = _cli_json(capsys, "queue", "show", "whole", "--db", str(path), "--json")
    assert shown_whole["item"]["deadline"] == _PRI_WHOLE_DEADLINE_ISO


@pytest.mark.parametrize(
    "command", ["list", "show", "attempts", "poison", "complete", "fail"],
    ids=[f"PRI-19-{command}" for command in ("list", "show", "attempts", "poison", "complete", "fail")],
)
def test_pri_19_every_queue_json_command_is_schema_3(tmp_path, capsys, command):
    path = _pri_db(tmp_path)
    if command in ("complete", "fail"):
        payload = _cli_json(capsys, "queue", command, "undated", "--db", str(path),
                             "--reason", "operator verified outcome", "--confirm", "--json")
        assert payload == {
            "schema_version": 3, "command": f"queue:{command}",
            "item_id": "undated", "applied": True,
        }
        return

    selector = ["dated"] if command == "show" else []
    payload = _cli_json(capsys, "queue", command, *selector, "--db", str(path), "--json")
    assert payload["schema_version"] == 3
    if command == "show":
        assert set(payload["item"]) == _ITEM_KEYS
    elif command == "list":
        assert payload["records"] and all(set(record) == _ITEM_KEYS for record in payload["records"])
    elif command == "attempts":
        assert [set(record) for record in payload["records"]] == [
            {"sequence", "item_id", "claimed_by", "started_at", "finished_at", "outcome"}
        ]
    else:
        assert [set(record) for record in payload["records"]] == [
            {"sequence", "item_id", "error_type", "created_at"}
        ]


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-20"])
def test_pri_20_human_output_shows_priority_and_deadline(tmp_path, capsys, _pri_id):
    path = _pri_db(tmp_path)

    assert main(["queue", "show", "dated", "--db", str(path)]) == 0
    shown = capsys.readouterr().out
    assert "Priority:      7" in shown
    assert f"Deadline:      {_PRI_DEADLINE_ISO}" in shown

    assert main(["queue", "show", "undated", "--db", str(path)]) == 0
    shown = capsys.readouterr().out
    assert "Priority:      -2" in shown
    assert "Deadline:      (none)" in shown

    assert main(["queue", "list", "--db", str(path)]) == 0
    lines = {line.split()[0]: line for line in capsys.readouterr().out.splitlines()
             if line.split()[:1] in (["dated"], ["undated"], ["whole"])}
    assert "priority=7" in lines["dated"] and f"deadline={_PRI_DEADLINE_ISO}" in lines["dated"]
    assert "priority=-2" in lines["undated"] and "deadline=(none)" in lines["undated"]
    assert "priority=1" in lines["whole"]
    assert "deadline=2026-10-28T13:30:15+00:00" in lines["whole"]


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-20-claimed"])
def test_pri_20_human_output_for_claimed_item(tmp_path, capsys, _pri_id):
    path = tmp_path / "pri-claimed.db"
    queue = SqliteQueue({"db_path": str(path)})
    queue.add(QueueItem(
        id="claimed", reference="claimed", payload={}, created_at=_PRI_CREATED,
        priority=9, deadline=_PRI_WHOLE_DEADLINE,
    ))
    claimed = queue.next_item("fixture-worker")
    assert claimed is not None and claimed.status.name == "IN_PROGRESS"

    assert main(["queue", "show", "claimed", "--db", str(path)]) == 0
    shown = capsys.readouterr().out
    assert "Status:        in_progress" in shown
    assert "Claimed by:    fixture-worker" in shown
    assert "Priority:      9" in shown
    assert "Deadline:      2026-10-28T13:30:15+00:00" in shown

    assert main(["queue", "list", "--db", str(path)]) == 0
    listed = capsys.readouterr().out
    assert "priority=9" in listed and "deadline=2026-10-28T13:30:15+00:00" in listed


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-21"])
def test_pri_21_schema_2_era_cursor_still_pages_in_creation_order(tmp_path, capsys, _pri_id):
    path = tmp_path / "pri-cursor.db"
    queue = SqliteQueue({"db_path": str(path)})
    # Insertion and priority order both differ from (created_at, id) order.
    for item_id, offset, priority in (("third", 2, 100), ("first", 0, 0), ("second", 1, 50)):
        queue.add(QueueItem(
            id=item_id, reference=item_id, payload={},
            created_at=_PRI_CREATED + timedelta(seconds=offset), priority=priority,
        ))

    first = _cli_json(capsys, "queue", "list", "--db", str(path), "--limit", "1", "--json")
    assert first["schema_version"] == 3
    assert [record["id"] for record in first["records"]] == ["first"] and first["has_more"]
    cursor_payload = json.loads(base64.urlsafe_b64decode(
        first["next_cursor"] + "=" * (-len(first["next_cursor"]) % 4)))
    assert cursor_payload["version"] == 1

    seen = ["first"]
    cursor = first["next_cursor"]
    while cursor is not None:
        page = _cli_json(capsys, "queue", "list", "--db", str(path), "--limit", "1",
                          "--cursor", cursor, "--json")
        assert page["schema_version"] == 3
        seen.extend(record["id"] for record in page["records"])
        cursor = page["next_cursor"]
    assert seen == ["first", "second", "third"]


# Cursor minted by the schema-2-era encoder for position
# (created_at="2026-10-28T12:00:00+00:00", id="first") of the unfiltered list.
_PRI_LITERAL_CURSOR = (
    "eyJmaWx0ZXJzIjoiYjY0ZTgxM2Q3MDNhODBhYzk3ODgwNDBjZGY3YTNkN2ViZTFhYTAxZGFhNGIwYWNhY2U0YzdlZTQzMTVmZjhhMCIs"
    "ImtpbmQiOiJxdWV1ZV9pdGVtcyIsInBvc2l0aW9uIjp7ImNyZWF0ZWRfYXQiOiIyMDI2LTEwLTI4VDEyOjAwOjAwKzAwOjAwIiwiaWQiOiJmaXJzdCJ9"
    "LCJ2ZXJzaW9uIjoxfQ"
)


@pytest.mark.parametrize("_pri_id", [0], ids=["PRI-21-literal-cursor"])
def test_pri_21_literal_preexisting_cursor_accepted(tmp_path, capsys, _pri_id):
    path = tmp_path / "pri-literal.db"
    queue = SqliteQueue({"db_path": str(path)})
    for item_id, offset, priority in (("third", 2, 100), ("first", 0, 0), ("second", 1, 50)):
        queue.add(QueueItem(
            id=item_id, reference=item_id, payload={},
            created_at=_PRI_CREATED + timedelta(seconds=offset), priority=priority,
        ))

    page = _cli_json(capsys, "queue", "list", "--db", str(path),
                     "--cursor", _PRI_LITERAL_CURSOR, "--json")

    assert page["schema_version"] == 3
    assert [record["id"] for record in page["records"]] == ["second", "third"]
    assert page["has_more"] is False and page["next_cursor"] is None
