"""``rpacore queue add`` storage, creation and output boundaries (QOP-17 to QOP-19, QOP-38, QOP-40)."""

from __future__ import annotations

import json
import sqlite3
import uuid

import pytest

import rpacore._queue_add_cli as queue_add_cli
from rpacore import QueueItem, SqliteQueue
from rpacore.cli import main


def _stored(db_path):
    return SqliteQueue({"db_path": str(db_path)}).list_items()


PAYLOAD_SECRET = "payload-secret-marker"


def _assert_payload_silent(capsys):
    result = capsys.readouterr()
    assert PAYLOAD_SECRET not in result.out
    assert PAYLOAD_SECRET not in result.err
    return result


def _make_future_queue_db(path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE rpacore_schema_versions ("
            "component TEXT PRIMARY KEY, version INTEGER NOT NULL)"
        )
        conn.execute("INSERT INTO rpacore_schema_versions VALUES ('queue', 99)")
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("as_json", [False, True])
@pytest.mark.parametrize("create", [False, True])
def test_qop_19_future_queue_schema_is_refused_and_the_file_is_unchanged(
    tmp_path, capsys, create, as_json
) -> None:
    db = tmp_path / "future-queue.db"
    _make_future_queue_db(db)
    before = db.read_bytes()
    command = ["queue", "add", "--reference", "R", "--db", str(db)]
    if create:
        command.append("--create")
    if as_json:
        command.append("--json")

    assert main(command) == 1
    result = capsys.readouterr()

    assert result.out == ""
    assert "Could not add queue items" in result.err
    assert db.read_bytes() == before


def test_qop_18_create_through_from_file(tmp_path, capsys) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_text('{"reference": "R-1"}\n{"reference": "R-2"}\n', encoding="utf-8")

    assert main([
        "queue", "add", "--from-file", str(source), "--db", str(db), "--create",
    ]) == 0
    result = capsys.readouterr()

    assert result.err == ""
    assert result.out == "Added 2 queue items; skipped 0.\n"
    assert [item.reference for item in _stored(db)] == ["R-1", "R-2"]


@pytest.mark.parametrize("as_file", [False, True])
@pytest.mark.parametrize("as_json", [False, True])
def test_qop_38_success_does_not_echo_payload(
    tmp_path, capsys, as_file, as_json
) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})
    if as_file:
        source = tmp_path / "items.jsonl"
        source.write_text(
            json.dumps({"reference": "R", "payload": {"secret": PAYLOAD_SECRET}}) + "\n",
            encoding="utf-8",
        )
        command = ["queue", "add", "--from-file", str(source), "--db", str(db)]
    else:
        command = [
            "queue", "add", "--reference", "R",
            "--payload-json", json.dumps({"secret": PAYLOAD_SECRET}), "--db", str(db),
        ]
    if as_json:
        command.append("--json")

    assert main(command) == 0
    _assert_payload_silent(capsys)

    [item] = _stored(db)
    assert item.payload == {"secret": PAYLOAD_SECRET}


@pytest.mark.parametrize(
    ("options", "content"),
    [
        (
            ["--reference", "R", "--payload-json",
             '{"a": NaN, "secret": "payload-secret-marker"}'],
            None,
        ),
        (
            [],
            '{"reference": "R", "payload": ["payload-secret-marker"]}\n',
        ),
        (
            ["--reference", "R", "--payload-json", '["payload-secret-marker"]'],
            None,
        ),
    ],
)
def test_qop_38_refusal_does_not_echo_payload(
    tmp_path, capsys, options, content
) -> None:
    db = tmp_path / "queue.db"
    if content is not None:
        source = tmp_path / "items.jsonl"
        source.write_text(content, encoding="utf-8")
        options = ["--from-file", str(source)]

    assert main(["queue", "add", *options, "--db", str(db)]) == 2
    _assert_payload_silent(capsys)
    assert not db.exists()


@pytest.mark.parametrize("as_json", [False, True])
def test_qop_38_skip_does_not_echo_payload(tmp_path, capsys, as_json) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)}).add(
        QueueItem(reference="R", payload={"secret": PAYLOAD_SECRET})
    )
    command = ["queue", "add", "--reference", "R", "--once", "--db", str(db)]
    if as_json:
        command.append("--json")

    assert main(command) == 0
    _assert_payload_silent(capsys)


@pytest.mark.parametrize(
    "scenario", ["missing-db", "future-schema", "locked", "id-collision"]
)
def test_qop_38_storage_failure_does_not_echo_payload(
    tmp_path, monkeypatch, capsys, scenario
) -> None:
    db = tmp_path / "queue.db"
    holder = None
    if scenario == "future-schema":
        _make_future_queue_db(db)
    elif scenario in ("locked", "id-collision"):
        queue = SqliteQueue({"db_path": str(db)})
    if scenario == "locked":
        holder = sqlite3.connect(str(db), timeout=1)
        holder.execute("BEGIN IMMEDIATE")
    if scenario == "id-collision":
        fixed = uuid.UUID("00000000-0000-0000-0000-000000000001")
        queue.add(QueueItem(id=fixed.hex, reference="existing", payload={}))
        monkeypatch.setattr(uuid, "uuid4", lambda: fixed)

    source = tmp_path / "items.jsonl"
    source.write_text(
        json.dumps({"reference": "R", "payload": {"secret": PAYLOAD_SECRET}}) + "\n",
        encoding="utf-8",
    )
    try:
        assert main(["queue", "add", "--from-file", str(source), "--db", str(db)]) == 1
    finally:
        if holder is not None:
            holder.rollback()
            holder.close()

    result = _assert_payload_silent(capsys)
    assert result.out == ""
    if scenario == "missing-db":
        assert "--create" in result.err
        assert not db.exists()
    else:
        assert "Could not add queue items" in result.err


def test_qop_40_output_failure_after_commit_exits_1_and_says_items_were_added(
    tmp_path, monkeypatch, capsys
) -> None:
    db = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db)})

    def fail(**_kwargs):
        raise OSError("output closed")

    monkeypatch.setattr(queue_add_cli, "_write_output", fail)

    assert main([
        "queue", "add", "--reference", "R",
        "--payload-json", json.dumps({"secret": PAYLOAD_SECRET}), "--db", str(db),
    ]) == 1
    result = _assert_payload_silent(capsys)

    assert "added" in result.err
    assert "rerun with --once" in result.err
    assert "none of them twice" in result.err
    assert [item.reference for item in _stored(db)] == ["R"]
