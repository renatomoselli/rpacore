"""Purge CLI option checks and storage selection (PRG-33, PRG-34, PRG-35)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import MappingProxyType

import pytest

import rpacore._purge_cli as purge_cli
from rpacore import (
    PurgedDatabase,
    QueueItem,
    SqliteQueue,
    Status,
    Transaction,
    save_transaction,
)
from rpacore._purge import PurgeResult
from rpacore.cli import main
from rpacore.queue import QueueStatus
from tests.cli_helpers import run_cli


def _result() -> PurgeResult:
    return PurgeResult(
        dry_run=True,
        finished_before=datetime.now(timezone.utc),
        statuses=("failed", "successful"),
        databases=(),
        kept_referenced=0,
        kept_unverified=0,
        kept_unfinished=0,
    )


_QUEUE_REFUSALS = [
    (["--dry-run"], "no-older-than", "older-than"),
    (["--older-than", "30", "--dry-run"], "invalid-text", "older-than"),
    (["--older-than", "0d", "--dry-run"], "zero-days", "older-than"),
    (["--older-than", "36501d", "--dry-run"], "days-bound", "36500"),
    (["--older-than", "876001h", "--dry-run"], "hours-bound", "876000"),
    (["--older-than", "1d"], "neither-mode", "exactly one"),
    (["--older-than", "1d", "--dry-run", "--confirm", "--reason", "r"], "both-modes", "exactly one"),
    (["--older-than", "1d", "--confirm"], "missing-reason", "reason"),
    (["--older-than", "1d", "--confirm", "--reason", "   "], "blank-reason", "reason"),
    (["--older-than", "1d", "--dry-run", "--status", "pending"], "invalid-status", "status"),
    (["--older-than", "1d", "--dry-run", "--vacuum"], "vacuum-with-dry-run", "vacuum"),
]

_TRANSACTION_REFUSALS = [
    (["--dry-run"], "no-older-than", "older-than"),
    (["--older-than", "30", "--dry-run"], "invalid-text", "older-than"),
    (["--older-than", "0d", "--dry-run"], "zero-days", "older-than"),
    (["--older-than", "36501d", "--dry-run"], "days-bound", "36500"),
    (["--older-than", "876001h", "--dry-run"], "hours-bound", "876000"),
    (["--older-than", "1d"], "neither-mode", "exactly one"),
    (["--older-than", "1d", "--dry-run", "--confirm", "--reason", "r"], "both-modes", "exactly one"),
    (["--older-than", "1d", "--confirm"], "missing-reason", "reason"),
    (["--older-than", "1d", "--confirm", "--reason", "   "], "blank-reason", "reason"),
    (["--older-than", "1d", "--dry-run", "--status", "pending"], "invalid-status", "status"),
    (["--older-than", "1d", "--dry-run", "--vacuum"], "vacuum-with-dry-run", "vacuum"),
    (
        ["--older-than", "1d", "--dry-run", "--db", "t.db", "--queue-db", "q.db", "--no-queue"],
        "both-queue-flags",
        "no-queue",
    ),
    (["--older-than", "1d", "--dry-run", "--db", "t.db"], "db-without-queue-flag", "queue-db"),
]


@pytest.mark.parametrize(
    ("argv", "case", "expected_error"),
    _QUEUE_REFUSALS,
    ids=[f"PRG-33-queue-{case}" for _, case, _ in _QUEUE_REFUSALS],
)
def test_prg_33_queue_option_refusals(
    argv, case, expected_error, tmp_path
):
    result = run_cli("queue", "purge", *argv, cwd=tmp_path)

    assert result.returncode == 2
    assert result.stdout == ""
    assert expected_error in result.stderr
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("argv", "case", "expected_error"),
    _TRANSACTION_REFUSALS,
    ids=[f"PRG-33-transaction-{case}" for _, case, _ in _TRANSACTION_REFUSALS],
)
def test_prg_33_transaction_option_refusals(
    argv, case, expected_error, tmp_path
):
    result = run_cli("transaction", "purge", *argv, cwd=tmp_path)

    assert result.returncode == 2
    assert result.stdout == ""
    assert expected_error in result.stderr
    assert list(tmp_path.iterdir()) == []


def test_prg_34_project_mode_resolves_manifest_and_config_paths(
    tmp_path, monkeypatch, capsys
):
    root = tmp_path / "workspace" / "retention-project"
    root.mkdir(parents=True)
    (root / "rpacore.toml").write_text(
        '[project]\nentrypoint="sentinel:main"\n'
        '[storage]\ntransaction_db_path="audit-transactions.db"\n',
        encoding="utf-8",
    )
    (root / "config.toml").write_text(
        '[queue]\ndb_path="retention-queue.db"\n', encoding="utf-8"
    )
    queue_path = root / "retention-queue.db"
    transaction_path = root / "audit-transactions.db"
    queue_path.write_bytes(b"")
    transaction_path.write_bytes(b"")
    working = root / "run"
    working.mkdir()
    monkeypatch.chdir(working)
    calls = []
    monkeypatch.setattr(
        purge_cli,
        "purge_queue_items",
        lambda *args, **kwargs: calls.append((args, kwargs)) or _result(),
    )

    assert main(["queue", "purge", "--older-than", "1d", "--dry-run"]) == 0

    assert not capsys.readouterr().err
    args, kwargs = calls[0]
    assert args == (str(queue_path),)
    assert kwargs["transaction_db_path"] == str(transaction_path)
    assert kwargs["dry_run"] is True and kwargs["reason"] is None


def test_prg_34_config_selects_transaction_db_path(tmp_path, monkeypatch, capsys):
    settings = tmp_path / "settings"
    settings.mkdir()
    config_path = settings / "retention.toml"
    config_path.write_text(
        'transaction_db_path="configured-transactions.db"\n'
        '[queue]\ndb_path="configured-queue.db"\n',
        encoding="utf-8",
    )
    queue_path = settings / "configured-queue.db"
    transaction_path = settings / "configured-transactions.db"
    queue_path.write_bytes(b"")
    transaction_path.write_bytes(b"")
    # Run from the parent so config-relative resolution differs from cwd-relative.
    monkeypatch.chdir(tmp_path)
    calls = []
    monkeypatch.setattr(
        purge_cli,
        "purge_queue_items",
        lambda *args, **kwargs: calls.append((args, kwargs)) or _result(),
    )

    assert main(
        [
            "queue", "purge", "--older-than", "1d", "--dry-run",
            "--config", str(config_path),
        ]
    ) == 0

    assert not capsys.readouterr().err
    assert calls[0][0] == (str(queue_path),)
    assert calls[0][1]["transaction_db_path"] == str(transaction_path)


def test_prg_34_queue_db_alone_purges_queue_only(tmp_path, monkeypatch, capsys):
    root = tmp_path
    (root / "rpacore.toml").write_text(
        '[project]\nentrypoint="sentinel:main"\n'
        '[storage]\ntransaction_db_path="declared-transactions.db"\n',
        encoding="utf-8",
    )
    queue_path = root / "explicit-queue.db"
    (root / "declared-transactions.db").write_bytes(b"")
    queue_path.write_bytes(b"")
    monkeypatch.chdir(root)
    calls = []
    monkeypatch.setattr(
        purge_cli,
        "purge_queue_items",
        lambda *args, **kwargs: calls.append((args, kwargs)) or _result(),
    )

    assert main(
        ["queue", "purge", "--older-than", "1d", "--dry-run", "--db", str(queue_path)]
    ) == 0

    assert not capsys.readouterr().err
    assert calls[0][0] == (str(queue_path),)
    # A declared manifest transaction path must not be selected with --db alone.
    assert calls[0][1]["transaction_db_path"] is None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-35"])
def test_prg_35_queue_db_flag_is_forwarded(tmp_path, monkeypatch, capsys, _prg_id):
    transaction_path = tmp_path / "transactions.db"
    queue_path = tmp_path / "queue.db"
    transaction_path.write_bytes(b"")
    queue_path.write_bytes(b"")
    calls = []
    monkeypatch.setattr(
        purge_cli,
        "purge_transactions",
        lambda *args, **kwargs: calls.append((args, kwargs)) or _result(),
    )

    assert main(
        [
            "transaction", "purge", "--older-than", "1d", "--dry-run",
            "--db", str(transaction_path), "--queue-db", str(queue_path),
        ]
    ) == 0

    assert not capsys.readouterr().err
    assert calls[0][0] == (str(transaction_path),)
    assert calls[0][1]["queue_db_path"] == str(queue_path)


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-35"])
def test_prg_35_no_queue_flag_selects_no_queue(tmp_path, monkeypatch, capsys, _prg_id):
    transaction_path = tmp_path / "transactions.db"
    transaction_path.write_bytes(b"")
    calls = []
    monkeypatch.setattr(
        purge_cli,
        "purge_transactions",
        lambda *args, **kwargs: calls.append((args, kwargs)) or _result(),
    )

    assert main(
        [
            "transaction", "purge", "--older-than", "1d", "--dry-run",
            "--db", str(transaction_path), "--no-queue",
        ]
    ) == 0

    assert not capsys.readouterr().err
    assert calls[0][1]["queue_db_path"] is None


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-35"])
def test_prg_35_project_mode_reads_transaction_manifest_and_queue_config(
    tmp_path, monkeypatch, capsys, _prg_id
):
    root = tmp_path / "workspace" / "retention-project"
    root.mkdir(parents=True)
    (root / "rpacore.toml").write_text(
        '[project]\nentrypoint="sentinel:main"\n'
        '[storage]\ntransaction_db_path="audit-transactions.db"\n',
        encoding="utf-8",
    )
    (root / "config.toml").write_text(
        '[queue]\ndb_path="retention-queue.db"\n', encoding="utf-8"
    )
    transaction_path = root / "audit-transactions.db"
    queue_path = root / "retention-queue.db"
    transaction_path.write_bytes(b"")
    queue_path.write_bytes(b"")
    working = root / "run"
    working.mkdir()
    monkeypatch.chdir(working)
    calls = []
    monkeypatch.setattr(
        purge_cli,
        "purge_transactions",
        lambda *args, **kwargs: calls.append((args, kwargs)) or _result(),
    )

    assert main(["transaction", "purge", "--older-than", "1d", "--dry-run"]) == 0

    assert not capsys.readouterr().err
    assert calls[0][0] == (str(transaction_path),)
    assert calls[0][1]["queue_db_path"] == str(queue_path)


def test_prg_34_missing_selected_transaction_file_exits_1_and_creates_nothing(
    tmp_path, capsys
):
    queue_path = tmp_path / "queue.db"
    queue_path.write_bytes(b"")
    missing = tmp_path / "absent-transactions.db"

    assert main(
        [
            "queue", "purge", "--older-than", "1d", "--dry-run",
            "--db", str(queue_path), "--transaction-db", str(missing),
        ]
    ) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(missing) in captured.err
    assert not missing.exists()


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-35"])
def test_prg_35_missing_transaction_file_exits_1_and_creates_nothing(tmp_path, capsys, _prg_id):
    missing = tmp_path / "absent-transactions.db"

    assert main(
        [
            "transaction", "purge", "--older-than", "1d", "--dry-run",
            "--db", str(missing), "--no-queue",
        ]
    ) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(missing) in captured.err
    assert not missing.exists()


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-35"])
def test_prg_35_missing_project_queue_file_names_both_flags(tmp_path, monkeypatch, capsys, _prg_id):
    root = tmp_path / "workspace" / "retention-project"
    root.mkdir(parents=True)
    (root / "rpacore.toml").write_text(
        '[project]\nentrypoint="sentinel:main"\n'
        '[storage]\ntransaction_db_path="audit-transactions.db"\n',
        encoding="utf-8",
    )
    (root / "config.toml").write_text(
        '[queue]\ndb_path="absent-retention-queue.db"\n', encoding="utf-8"
    )
    (root / "audit-transactions.db").write_bytes(b"")
    working = root / "run"
    working.mkdir()
    monkeypatch.chdir(working)

    assert main(["transaction", "purge", "--older-than", "1d", "--dry-run"]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "--queue-db" in captured.err and "--no-queue" in captured.err
    assert not (root / "absent-retention-queue.db").exists()


_NOW = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)


class _FrozenClock:
    def now_utc(self) -> datetime:
        return _NOW

    def sleep(self, seconds: float) -> None:
        pass


def _record_queue_purge(monkeypatch) -> list:
    calls: list = []
    monkeypatch.setattr(
        purge_cli,
        "purge_queue_items",
        lambda *args, **kwargs: calls.append((args, kwargs)) or _result(),
    )
    return calls


def _record_transaction_purge(monkeypatch) -> list:
    calls: list = []
    monkeypatch.setattr(
        purge_cli,
        "purge_transactions",
        lambda *args, **kwargs: calls.append((args, kwargs)) or _result(),
    )
    return calls


def test_prg_33_repeated_status_is_deduped(tmp_path, monkeypatch):
    path = tmp_path / "queue.db"
    path.write_bytes(b"")
    calls = _record_queue_purge(monkeypatch)

    assert main(
        [
            "queue", "purge", "--older-than", "1d", "--dry-run",
            "--status", "failed", "--status", "failed", "--db", str(path),
        ]
    ) == 0

    assert calls[0][1]["statuses"] == (QueueStatus.FAILED,)


def test_prg_33_default_statuses_are_the_finished_pair(tmp_path, monkeypatch):
    path = tmp_path / "queue.db"
    path.write_bytes(b"")
    calls = _record_queue_purge(monkeypatch)

    assert main(
        ["queue", "purge", "--older-than", "1d", "--dry-run", "--db", str(path)]
    ) == 0

    assert calls[0][1]["statuses"] == (
        QueueStatus.SUCCESSFUL,
        QueueStatus.FAILED,
    )


def test_prg_33_confirmed_run_forwards_reason_and_vacuum(tmp_path, monkeypatch):
    path = tmp_path / "queue.db"
    path.write_bytes(b"")
    calls = _record_queue_purge(monkeypatch)

    assert main(
        [
            "queue", "purge", "--older-than", "1d", "--confirm",
            "--reason", "retention", "--vacuum", "--db", str(path),
        ]
    ) == 0

    kwargs = calls[0][1]
    assert kwargs["dry_run"] is False
    assert kwargs["reason"] == "retention"
    assert kwargs["vacuum"] is True


def test_prg_34_config_without_transaction_db_path_exits_1(
    tmp_path, monkeypatch, capsys
):
    config = tmp_path / "config.toml"
    config.write_text('[queue]\ndb_path="queue.db"\n', encoding="utf-8")
    (tmp_path / "queue.db").write_bytes(b"")
    calls = _record_queue_purge(monkeypatch)

    assert main(
        [
            "queue", "purge", "--older-than", "1d", "--dry-run",
            "--config", str(config),
        ]
    ) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Missing transaction_db_path; pass --transaction-db" in captured.err
    assert calls == []


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-35"])
def test_prg_35_project_mode_without_sibling_config_exits_1(
    tmp_path, monkeypatch, capsys, _prg_id
):
    root = tmp_path / "workspace" / "retention-project"
    root.mkdir(parents=True)
    (root / "rpacore.toml").write_text(
        '[project]\nentrypoint="sentinel:main"\n'
        '[storage]\ntransaction_db_path="audit-transactions.db"\n',
        encoding="utf-8",
    )
    (root / "audit-transactions.db").write_bytes(b"")
    working = root / "run"
    working.mkdir()
    monkeypatch.chdir(working)
    calls = _record_transaction_purge(monkeypatch)

    assert main(["transaction", "purge", "--older-than", "1d", "--dry-run"]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "--queue-db" in captured.err and "--no-queue" in captured.err
    assert calls == []


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1d", timedelta(days=1)),
        ("1h", timedelta(hours=1)),
        ("36500d", timedelta(days=36500)),
        ("876000h", timedelta(hours=876000)),
    ],
    ids=["PRG-33-1d", "PRG-33-1h", "PRG-33-36500d", "PRG-33-876000h"],
)
def test_prg_33_cutoff_is_now_minus_duration(
    tmp_path, monkeypatch, text, expected
):
    path = tmp_path / "queue.db"
    path.write_bytes(b"")
    monkeypatch.setattr(purge_cli, "_clock", _FrozenClock())
    calls = _record_queue_purge(monkeypatch)

    assert main(
        ["queue", "purge", "--older-than", text, "--dry-run", "--db", str(path)]
    ) == 0

    assert calls[0][1]["finished_before"] == _NOW - expected


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-35"])
def test_prg_35_unresolvable_transaction_database_exits_1(
    tmp_path, monkeypatch, capsys, _prg_id
):
    monkeypatch.chdir(tmp_path)
    calls = _record_transaction_purge(monkeypatch)

    assert main(
        ["transaction", "purge", "--older-than", "1d", "--dry-run", "--no-queue"]
    ) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Could not resolve transaction database" in captured.err
    assert calls == []


_MARKER = "SECRET-MARKER-9f2c"


def _purged_database(
    component: str, *, purge_id: int | None, vacuum_error: str | None = None
) -> PurgedDatabase:
    deleted = (
        {
            "queue_items": 1,
            "queue_attempts": 0,
            "queue_admin_events": 0,
            "queue_poison_events": 0,
        }
        if component == "queue"
        else {
            "transactions": 1,
            "steps": 0,
            "exceptions": 0,
            "transaction_history": 0,
            "transaction_metadata": 0,
            "transaction_artifacts": 0,
        }
    )
    return PurgedDatabase(
        component=component,
        deleted=MappingProxyType(deleted),
        purge_id=purge_id,
        free_bytes=4096,
        vacuumed=vacuum_error is None and purge_id is not None,
        vacuum_error=vacuum_error,
    )


def _purge_result(
    component: str, *, dry_run: bool, vacuum_error: str | None = None
) -> PurgeResult:
    return PurgeResult(
        dry_run=dry_run,
        finished_before=_NOW,
        statuses=("failed", "successful"),
        databases=(
            _purged_database(
                component,
                purge_id=None if dry_run else 1,
                vacuum_error=vacuum_error,
            ),
        ),
        kept_referenced=0,
        kept_unverified=0,
        kept_unfinished=0,
    )


def _marked_queue_db(tmp_path) -> str:
    path = str(tmp_path / "queue.db")
    queue = SqliteQueue({"db_path": path})
    queue._clock = _FrozenClock()
    queue.add(
        QueueItem(
            reference="marked",
            payload={"secret": _MARKER},
            status=QueueStatus.SUCCESSFUL,
            created_at=_NOW - timedelta(days=40),
            finished_at=_NOW - timedelta(days=40),
        )
    )
    return path


def _marked_transaction_db(tmp_path) -> str:
    path = str(tmp_path / "transactions.db")
    save_transaction(
        Transaction(
            id="marked-transaction",
            reference="marked",
            status=Status.SUCCESSFUL,
            created_at=_NOW - timedelta(days=40),
            finished_at=_NOW - timedelta(days=40),
            state={"secret": _MARKER},
            metadata={"secret": _MARKER},
        ),
        path,
    )
    return path


@pytest.mark.parametrize(
    "command",
    [
        pytest.param("queue", id="PRG-38-queue-success"),
        pytest.param("transaction", id="PRG-38-transaction-success"),
    ],
)
def test_prg_38_success_output_never_shows_stored_values(
    command, tmp_path, capsys
):
    if command == "queue":
        db_path = _marked_queue_db(tmp_path)
        argv = [
            "queue", "purge", "--older-than", "30d", "--confirm",
            "--reason", _MARKER, "--db", db_path,
        ]
    else:
        db_path = _marked_transaction_db(tmp_path)
        argv = [
            "transaction", "purge", "--older-than", "30d", "--confirm",
            "--reason", _MARKER, "--db", db_path, "--no-queue",
        ]

    assert main(argv) == 0

    captured = capsys.readouterr()
    if command == "queue":
        assert "queue_items=1" in captured.out
    else:
        assert "transactions=1" in captured.out
    assert _MARKER not in captured.out
    assert _MARKER not in captured.err


_REFUSAL_CASES = [
    (["queue", "purge", "--confirm", "--reason", _MARKER], "queue-missing-older-than"),
    (
        ["queue", "purge", "--older-than", "1d", "--reason", _MARKER],
        "queue-neither-mode",
    ),
    (
        [
            "queue", "purge", "--older-than", "1d", "--dry-run", "--confirm",
            "--reason", _MARKER,
        ],
        "queue-both-modes",
    ),
    (
        [
            "queue", "purge", "--older-than", "1d", "--dry-run", "--vacuum",
            "--reason", _MARKER,
        ],
        "queue-vacuum-with-dry-run",
    ),
    (
        [
            "queue", "purge", "--older-than", "1d", "--confirm",
            "--reason", _MARKER, "--status", "pending",
        ],
        "queue-invalid-status",
    ),
    (
        ["transaction", "purge", "--confirm", "--reason", _MARKER],
        "transaction-missing-older-than",
    ),
    (
        ["transaction", "purge", "--older-than", "1d", "--reason", _MARKER],
        "transaction-neither-mode",
    ),
    (
        [
            "transaction", "purge", "--older-than", "1d", "--dry-run", "--confirm",
            "--reason", _MARKER,
        ],
        "transaction-both-modes",
    ),
    (
        [
            "transaction", "purge", "--older-than", "1d", "--dry-run", "--vacuum",
            "--reason", _MARKER,
        ],
        "transaction-vacuum-with-dry-run",
    ),
    (
        [
            "transaction", "purge", "--older-than", "1d", "--dry-run",
            "--reason", _MARKER, "--queue-db", "q.db", "--no-queue",
        ],
        "transaction-both-queue-flags",
    ),
    (
        [
            "transaction", "purge", "--older-than", "1d", "--dry-run",
            "--reason", _MARKER, "--db", "t.db",
        ],
        "transaction-db-without-queue-flag",
    ),
    (
        [
            "transaction", "purge", "--older-than", "1d", "--confirm",
            "--reason", _MARKER, "--status", "pending",
        ],
        "transaction-invalid-status",
    ),
]


@pytest.mark.parametrize(
    "argv",
    [pytest.param(argv, id=f"PRG-38-{case}") for argv, case in _REFUSAL_CASES],
)
def test_prg_38_refusal_output_never_shows_the_reason(
    argv, tmp_path, capsys, monkeypatch
):
    monkeypatch.chdir(tmp_path)

    try:
        exit_code = main(argv)
    except SystemExit as exc:  # argparse refuses a missing required option
        exit_code = exc.code
    assert exit_code == 2

    captured = capsys.readouterr()
    assert captured.out == ""
    assert _MARKER not in captured.err


@pytest.mark.parametrize(
    ("command", "function", "as_json"),
    [
        pytest.param(
            "queue", "purge_queue_items", False, id="PRG-40-queue-batch-failure"
        ),
        pytest.param(
            "queue", "purge_queue_items", True, id="PRG-40-queue-batch-failure-json"
        ),
        pytest.param(
            "transaction", "purge_transactions", False,
            id="PRG-40-transaction-batch-failure",
        ),
        pytest.param(
            "transaction", "purge_transactions", True,
            id="PRG-40-transaction-batch-failure-json",
        ),
    ],
)
def test_prg_40_batch_failure_exits_1_with_the_rerun_message(
    command, function, as_json, tmp_path, capsys, monkeypatch
):
    db_path = tmp_path / f"{command}.db"
    db_path.write_bytes(b"")

    def failing(*args, **kwargs):
        raise RuntimeError(f"failed with {_MARKER}")

    monkeypatch.setattr(purge_cli, function, failing)
    argv = [
        command, "purge", "--older-than", "1d", "--confirm",
        "--reason", _MARKER, "--db", str(db_path),
    ]
    if command == "transaction":
        argv.append("--no-queue")
    if as_json:
        argv.append("--json")

    assert main(argv) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "RuntimeError" in captured.err
    assert "earlier batches may already be deleted and recorded" in captured.err
    assert "rerunning the same command is safe" in captured.err
    assert _MARKER not in captured.err


@pytest.mark.parametrize(
    ("command", "component", "as_json"),
    [
        pytest.param("queue", "queue", True, id="PRG-40-queue-vacuum-json"),
        pytest.param(
            "transaction", "transactions", False, id="PRG-40-transaction-vacuum-human"
        ),
    ],
)
def test_prg_40_vacuum_failure_prints_the_result_then_exits_1(
    command, component, as_json, tmp_path, capsys, monkeypatch
):
    db_path = tmp_path / f"{command}.db"
    db_path.write_bytes(b"")
    function = "purge_queue_items" if command == "queue" else "purge_transactions"
    monkeypatch.setattr(
        purge_cli,
        function,
        lambda *args, **kwargs: _purge_result(
            component, dry_run=False, vacuum_error="OperationalError"
        ),
    )
    argv = [
        command, "purge", "--older-than", "1d", "--confirm", "--reason", _MARKER,
        "--vacuum", "--db", str(db_path),
    ]
    if command == "transaction":
        argv.append("--no-queue")
    if as_json:
        argv.append("--json")

    assert main(argv) == 1

    captured = capsys.readouterr()
    assert captured.out
    if as_json:
        assert '"vacuum_error":"OperationalError"' in captured.out.replace(" ", "")
    else:
        assert "transactions=1" in captured.out
    assert "VACUUM failed" in captured.err
    assert "OperationalError" in captured.err
    assert _MARKER not in captured.out
    assert _MARKER not in captured.err


@pytest.mark.parametrize(
    ("command", "component", "dry_run"),
    [
        pytest.param("queue", "queue", True, id="PRG-37-queue-dry"),
        pytest.param("queue", "queue", False, id="PRG-37-queue-real"),
        pytest.param("transaction", "transactions", True, id="PRG-37-transaction-dry"),
        pytest.param("transaction", "transactions", False, id="PRG-37-transaction-real"),
    ],
)
def test_prg_37_human_output_reports_every_field(
    command, component, dry_run, tmp_path, capsys, monkeypatch
):
    db_path = tmp_path / f"{command}.db"
    db_path.write_bytes(b"")
    function = "purge_queue_items" if command == "queue" else "purge_transactions"
    result = _purge_result(component, dry_run=dry_run)
    monkeypatch.setattr(purge_cli, function, lambda *args, **kwargs: result)
    if dry_run:
        argv = [command, "purge", "--older-than", "1d", "--dry-run"]
    else:
        argv = [
            command, "purge", "--older-than", "1d", "--confirm", "--reason", "retention",
        ]
    argv.extend(["--db", str(db_path)])
    if command == "transaction":
        argv.append("--no-queue")

    assert main(argv) == 0

    captured = capsys.readouterr()
    assert not captured.err
    lines = captured.out
    assert f"Dry run:       {'yes' if dry_run else 'no'}" in lines
    assert "Finished before: 2026-12-19T12:00:00.000000+00:00" in lines
    assert "Statuses:      failed, successful" in lines
    for table in result.databases[0].deleted:
        assert f"{table}=" in lines
    assert "referenced=0" in lines
    assert "unverified=0" in lines
    assert "unfinished=0" in lines
    assert f"  purge id: {'None' if dry_run else '1'}" in lines
    assert f"  free bytes: {result.databases[0].free_bytes}" in lines


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-37"])
def test_prg_37_human_lines_pin_every_table(_prg_id, tmp_path, capsys, monkeypatch):
    db_path = tmp_path / "queue.db"
    db_path.write_bytes(b"")
    result = PurgeResult(
        dry_run=False,
        finished_before=_NOW,
        statuses=("failed", "successful"),
        databases=(
            PurgedDatabase(
                component="queue",
                deleted=MappingProxyType({
                    "queue_items": 3,
                    "queue_attempts": 5,
                    "queue_admin_events": 2,
                    "queue_poison_events": 1,
                }),
                purge_id=1,
                free_bytes=12_345,
            ),
        ),
        kept_referenced=2,
        kept_unverified=1,
        kept_unfinished=3,
    )
    monkeypatch.setattr(purge_cli, "purge_queue_items", lambda *args, **kwargs: result)

    assert main([
        "queue", "purge", "--older-than", "1d", "--confirm", "--reason", "retention",
        "--db", str(db_path),
    ]) == 0

    captured = capsys.readouterr()
    assert not captured.err
    assert captured.out.splitlines() == [
        "Dry run:       no",
        "Finished before: 2026-12-19T12:00:00.000000+00:00",
        "Statuses:      failed, successful",
        "Kept:          referenced=2 unverified=1 unfinished=3",
        (
            "queue: queue_admin_events=2, queue_attempts=5, queue_items=3, "
            "queue_poison_events=1"
        ),
        "  purge id: 1",
        "  free bytes: 12345",
    ]


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-40"])
def test_prg_40_vacuum_failure_names_every_database(
    _prg_id, tmp_path, capsys, monkeypatch
):
    db_path = tmp_path / "queue.db"
    db_path.write_bytes(b"")
    result = PurgeResult(
        dry_run=False,
        finished_before=_NOW,
        statuses=("failed", "successful"),
        databases=(
            _purged_database("queue", purge_id=1, vacuum_error="OperationalError"),
            _purged_database(
                "transactions", purge_id=2, vacuum_error="DatabaseError"
            ),
        ),
        kept_referenced=0,
        kept_unverified=0,
        kept_unfinished=0,
    )
    monkeypatch.setattr(purge_cli, "purge_queue_items", lambda *args, **kwargs: result)

    assert main([
        "queue", "purge", "--older-than", "1d", "--confirm", "--reason", "retention",
        "--vacuum", "--db", str(db_path), "--json",
    ]) == 1

    captured = capsys.readouterr()
    assert json.loads(captured.out) == purge_cli._purge_projection(
        result, command="queue:purge", schema_version=3
    )
    assert "queue (OperationalError)" in captured.err
    assert "transactions (DatabaseError)" in captured.err
    assert "the purge is committed" in captured.err


@pytest.mark.parametrize("_prg_id", [0], ids=["PRG-36"])
def test_prg_36_projection_normalizes_a_non_utc_cutoff(_prg_id):
    result = PurgeResult(
        dry_run=True,
        finished_before=datetime(
            2026, 11, 19, 17, tzinfo=timezone(timedelta(hours=5))
        ),
        statuses=("successful", "failed"),
        databases=(),
        kept_referenced=0,
        kept_unverified=0,
        kept_unfinished=0,
    )

    projection = purge_cli._purge_projection(
        result, command="queue:purge", schema_version=3
    )

    assert projection["finished_before"] == "2026-11-19T12:00:00.000000+00:00"
    assert projection["statuses"] == ["failed", "successful"]
