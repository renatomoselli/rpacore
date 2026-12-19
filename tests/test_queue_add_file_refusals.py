"""``rpacore queue add --from-file`` refusals before storage selection (QOP-06, QOP-07)."""

from __future__ import annotations

import json

import pytest

import rpacore._queue_add_cli as queue_add_cli
from rpacore.cli import main


@pytest.fixture
def storage_selections(monkeypatch):
    """Record storage selection; returning None makes the command exit 1 if it runs."""
    calls = []

    def select(args, **kwargs):
        calls.append(args)
        return None

    monkeypatch.setattr(queue_add_cli, "_select_queue_storage", select)
    return calls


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
        # A lone surrogate is valid JSON but cannot be stored in SQLite.
        ('{"reference": "\\ud800"}\n', "line 1: invalid key 'reference'", ()),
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


@pytest.mark.parametrize(
    ("key", "label"),
    [
        ("bad\u001b[2Jkey", "line 1: unknown key 'bad\\x1b[2Jkey'"),
        ("k" * 500, "line 1: unknown key '" + "k" * 64 + "...'"),
    ],
)
def test_qop_06_key_names_are_escaped_and_bounded(
    tmp_path, capsys, storage_selections, key, label
) -> None:
    db = tmp_path / "queue.db"
    source = tmp_path / "items.jsonl"
    source.write_text(json.dumps({"reference": "R", key: 1}) + "\n", encoding="utf-8")

    code = _add_from_file(db, source)

    _assert_refused(capsys, storage_selections, db, code=code, needle=label, markers=("\u001b", "k" * 65))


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


def test_qop_07_exactly_10000_item_lines_pass_the_count_bound(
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

