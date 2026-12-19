"""``rpacore queue add`` single-item path (QOP-01, QOP-03, QOP-16)."""

from __future__ import annotations

import json

import pytest

from rpacore import QueueItem, SqliteQueue
from rpacore.cli import main


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(path)})
    return path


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
    assert not (tmp_path / "queue.db").exists()


@pytest.mark.parametrize(
    "option",
    [
        ["--from-file", "items.jsonl"],
        ["--deadline", "2026-01-01T00:00:00Z"],
        ["--once"],
        ["--create"],
    ],
)
def test_unwired_options_are_refused(db_path, capsys, option) -> None:
    assert main([
        "queue", "add", "--reference", "R", "--db", str(db_path), *option,
    ]) == 2
    result = capsys.readouterr()

    assert result.out == ""
    assert option[0] in result.err
    assert _stored(db_path) == []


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
