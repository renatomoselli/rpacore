"""The test-suite settings that keep CI fast, and the setup helpers behind them.

Each test carries its requirement ID in a parametrize id, so a proof checker can
match it in verbose output.
"""

from __future__ import annotations

import ast
import socket
import sqlite3
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

import rpacore.persistence as persistence
from rpacore import Transaction, save_transaction
from tests.notify_helpers import prefer_ipv4_localhost
from tests.seeding import unflushed_saves

REPO_ROOT = Path(__file__).resolve().parents[1]

# The tests that create their setup rows in bulk.
BULK_SEEDED_TESTS = [
    ("test_transaction_cli.py", "test_interleaved_runs_filters_cursors_and_large_cap"),
    (
        "test_purge_transactions.py",
        "test_prg_25_interrupted_transaction_run_keeps_counts_and_rerun_finishes",
    ),
    ("test_purge_transactions.py", "test_prg_28_transaction_purge_runs_full_batches"),
    (
        "test_purge_transactions.py",
        "test_prg_32_transaction_purge_vacuums_and_shrinks_the_file",
    ),
    (
        "test_purge_transactions.py",
        "test_lock_01_transaction_pause_follows_every_write_but_the_last",
    ),
]


@pytest.mark.parametrize("_case", [0], ids=["SLOW-01-ipv4-first"])
def test_slow_01_helper_offers_ipv4_first_and_keeps_every_answer(
    monkeypatch: pytest.MonkeyPatch, _case: int
) -> None:
    stream = socket.SOCK_STREAM
    ipv6 = (socket.AF_INET6, stream, 6, "", ("::1", 80, 0, 0))
    ipv4 = (socket.AF_INET, stream, 6, "", ("127.0.0.1", 80))
    other_ipv4 = (socket.AF_INET, stream, 6, "", ("127.0.0.2", 80))
    questions: list[tuple[tuple[object, ...], dict[str, object]]] = []

    def ipv6_first(*args: object, **kwargs: object) -> list[object]:
        questions.append((args, kwargs))
        return [ipv6, ipv4, other_ipv4]

    monkeypatch.setattr(socket, "getaddrinfo", ipv6_first)
    prefer_ipv4_localhost(monkeypatch)

    answers = socket.getaddrinfo("localhost", 80, type=stream)

    assert answers == [ipv4, other_ipv4, ipv6]
    assert questions == [(("localhost", 80), {"type": stream})]


@pytest.mark.parametrize("_case", [0], ids=["SLOW-02-flushes-off-inside-only"])
def test_slow_02_saves_skip_flushes_only_inside_the_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, _case: int
) -> None:
    ensure_schema = persistence._ensure_schema
    levels: list[int] = []

    def note_flush_level(connection: sqlite3.Connection) -> None:
        """Read the level on the save's own connection, before it writes."""
        levels.append(connection.execute("PRAGMA synchronous").fetchone()[0])
        ensure_schema(connection)

    monkeypatch.setattr(persistence, "_ensure_schema", note_flush_level)
    path = str(tmp_path / "transactions.db")

    with unflushed_saves():
        save_transaction(Transaction(id="inside", reference="r"), path)
    save_transaction(Transaction(id="after", reference="r"), path)

    # 0 is OFF and 2 is FULL, the level users get.
    assert levels == [0, 2]
    assert persistence.load_transaction("inside", path).id == "inside"


@pytest.mark.parametrize(
    ("file_name", "test_name"),
    BULK_SEEDED_TESTS,
    ids=[f"SLOW-02-{test_name}" for _, test_name in BULK_SEEDED_TESTS],
)
def test_slow_02_bulk_setup_and_nothing_else_skips_flushes(
    file_name: str, test_name: str
) -> None:
    source = (REPO_ROOT / "tests" / file_name).read_text(encoding="utf-8")
    (function,) = [
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef) and node.name == test_name
    ]
    blocks = [
        node
        for node in ast.walk(function)
        if isinstance(node, ast.With)
        and [ast.unparse(item) for item in node.items] == ["unflushed_saves()"]
    ]

    assert len(blocks) == 1
    assert [type(statement) for statement in blocks[0].body] == [ast.For]
    assert ast.unparse(function).count("unflushed_saves") == 1


SERIAL_TESTS = [
    "tests/test_purge_queue.py"
    "::test_prg_29_concurrent_writer_never_misses_the_pauses[PRG-29]",
    "tests/test_sqlite_runtime.py"
    "::test_two_processes_checkpoint_distinct_claims[separate-files]",
    "tests/test_sqlite_runtime.py"
    "::test_two_processes_checkpoint_distinct_claims[shared-file]",
]


def _project_settings() -> dict:
    with (REPO_ROOT / "pyproject.toml").open("rb") as handle:
        return tomllib.load(handle)


@pytest.mark.parametrize("_case", [0], ids=["PAR-01-xdist-pin"])
def test_par_01_dev_extra_pins_one_xdist_version(_case: int) -> None:
    dev = _project_settings()["project"]["optional-dependencies"]["dev"]

    assert [entry for entry in dev if "xdist" in entry] == ["pytest-xdist==3.9.0"]


@pytest.mark.parametrize("_case", [0], ids=["PAR-03-registered-with-its-reason"])
def test_par_03_serial_marker_is_registered_with_its_reason(_case: int) -> None:
    options = _project_settings()["tool"]["pytest"]["ini_options"]

    assert options["markers"] == [
        "serial: compares lock waits with real time, so CI runs it alone"
    ]


@pytest.mark.parametrize("_case", [0], ids=["PAR-03-exactly-three-cases"])
def test_par_03_only_the_lock_timing_tests_carry_the_marker(_case: int) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "-p",
            "no:cacheprovider",
            "-m",
            "serial",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert [line for line in result.stdout.splitlines() if "::" in line] == SERIAL_TESTS
