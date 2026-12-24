"""The test-suite settings that keep CI fast, and the setup helpers behind them.

Each test carries its requirement ID in a parametrize id, so a proof checker can
match it in verbose output.
"""

from __future__ import annotations

import ast
import itertools
import re
import socket
import sqlite3
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

import rpacore.persistence as persistence
from rpacore import Transaction, save_transaction
from tests.network_helpers import free_drive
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


@pytest.mark.parametrize("_case", [0], ids=["PAR-01-own-drive-letters"])
def test_par_01_parallel_workers_never_pick_the_same_drive_letter(_case: int) -> None:
    c_and_d_used = 0b1100
    picked: dict[str, int] = {}

    for worker in range(4):
        used = c_and_d_used
        # Until this worker runs out, whatever the others hold meanwhile.
        while True:
            try:
                drive = free_drive(used, worker, 4)
            except RuntimeError:
                break
            assert picked.setdefault(drive, worker) == worker
            used |= 1 << (ord(drive[0]) - ord("A"))

    assert len(picked) == 24
    assert set(picked.values()) == {0, 1, 2, 3}
    assert free_drive(c_and_d_used) == "Z:"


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


PARALLEL_RUN = 'python -m pytest -n 4 --dist worksteal -m "not serial" --durations=25'
SERIAL_RUN = "python -m pytest -m serial"
TEMP_FOLDER_LINES = (
    '          echo "TEMP=$RUNNER_TEMP" >> "$GITHUB_ENV"\n'
    '          echo "TMP=$RUNNER_TEMP" >> "$GITHUB_ENV"\n'
)


def _jobs() -> dict[str, str]:
    """Each job of the CI workflow and its text."""
    workflow = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(
        encoding="utf-8"
    )
    parts = re.split(r"^  ([\w-]+):\n", workflow.split("\njobs:\n", 1)[1], flags=re.M)
    return dict(zip(parts[1::2], parts[2::2], strict=True))


def _job_names() -> list[str]:
    """The check names GitHub gives the jobs: one for each matrix combination."""
    names = []
    for job, text in _jobs().items():
        axes = [
            re.findall(r"[\w.-]+", values)
            for values in re.findall(r"^        [\w-]+: \[(.*)\]$", text, flags=re.M)
        ]
        names += [
            f"{job} ({', '.join(values)})" if values else job
            for values in itertools.product(*axes)
        ]
    return names


@pytest.mark.parametrize("job", ["test", "test-windows"])
@pytest.mark.parametrize("_requirement", [0, 1, 2], ids=["PAR-01", "PAR-02", "SLOW-03"])
def test_par_01_par_02_slow_03_suite_jobs_run_exactly_the_two_commands(
    _requirement: int, job: str
) -> None:
    text = _jobs()[job]
    lines = [line.strip() for line in text.splitlines() if "pytest" in line]

    assert lines == [f"run: {PARALLEL_RUN}", f"run: {SERIAL_RUN}"]
    assert "continue-on-error" not in text


@pytest.mark.parametrize(
    ("job", "first_use"),
    [
        ("test-windows", "pip install"),
        ("installed-artifact", "validate_installed_wheel.py"),
    ],
    ids=["DISK-01-test-windows", "DISK-01-installed-artifact"],
)
def test_disk_01_windows_jobs_first_move_to_the_runner_temp_folder(
    job: str, first_use: str
) -> None:
    text = _jobs()[job]

    assert text.count(TEMP_FOLDER_LINES) == 1
    before, after = text.split(TEMP_FOLDER_LINES)
    assert first_use in after
    # Only the checkout and the Python setup come before it.
    assert re.findall(r"uses: ([\w/-]+)@", before) == [
        "actions/checkout",
        "actions/setup-python",
    ]
    assert before.count("run: ") == 1
    step = before.rsplit("      - name: ", 1)[1]
    assert "shell: bash" in step
    conditions = re.findall(r"^        if: (.*)$", step, flags=re.M)
    assert conditions == (
        ["runner.os == 'Windows'"] if job == "installed-artifact" else []
    )


@pytest.mark.parametrize("_case", [0], ids=["JOB-01-package-needs-docs"])
def test_job_01_package_waits_for_the_docs_only(_case: int) -> None:
    needs = re.findall(r"^    needs: (.*)$", _jobs()["package"], flags=re.M)

    assert needs == ["docs"]


@pytest.mark.parametrize("_case", [0], ids=["JOB-02-windows-suite-job"])
def test_job_02_windows_suite_has_its_own_job_that_waits_for_none(_case: int) -> None:
    jobs = _jobs()

    assert "    runs-on: windows-latest\n" in jobs["test-windows"]
    assert '          python-version: "3.12"\n' in jobs["test-windows"]
    assert "needs:" not in jobs["test-windows"]
    assert "if:" not in jobs["test-windows"]
    assert "pytest" not in jobs["installed-artifact"]


@pytest.mark.parametrize("_case", [0], ids=["JOB-03-documented-names"])
def test_job_03_job_names_match_the_documented_required_checks(_case: int) -> None:
    settings = (REPO_ROOT / "docs" / "repository-settings.md").read_text(
        encoding="utf-8"
    )
    required = settings.split("require the CI jobs that prove the public product:", 1)[1]
    documented = re.findall(r"^- `(.*)`$", required.split("\nRequired checks", 1)[0], re.M)
    versions = ["3.11", "3.12", "3.13", "3.14"]

    assert sorted(_job_names()) == sorted(documented)
    assert documented == [
        *(f"docs ({version})" for version in versions),
        *(f"test ({version})" for version in versions),
        "test-windows",
        "static",
        "package",
        *(
            f"installed-artifact ({os}, {version})"
            for os in ("ubuntu-latest", "windows-latest")
            for version in versions
        ),
    ]


@pytest.mark.parametrize("_case", [0], ids=["DOC-01-contributing"])
def test_doc_01_contributing_gives_both_commands_and_the_marker_rule(
    _case: int,
) -> None:
    text = (REPO_ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")

    assert f"\n{PARALLEL_RUN}\n{SERIAL_RUN}\n" in text
    assert "\npython -m pytest\n" in text
    assert "`@pytest.mark.serial` only when real writers compete" in text
