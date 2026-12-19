"""Purge CLI option checks and storage selection (PRG-33, PRG-34, PRG-35)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

import rpacore._purge_cli as purge_cli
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


def test_prg_35_queue_db_flag_is_forwarded(tmp_path, monkeypatch, capsys):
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


def test_prg_35_no_queue_flag_selects_no_queue(tmp_path, monkeypatch, capsys):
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


def test_prg_35_project_mode_reads_transaction_manifest_and_queue_config(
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


def test_prg_35_missing_transaction_file_exits_1_and_creates_nothing(tmp_path, capsys):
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


def test_prg_35_missing_project_queue_file_names_both_flags(tmp_path, monkeypatch, capsys):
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


def test_prg_35_project_mode_without_sibling_config_exits_1(
    tmp_path, monkeypatch, capsys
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


def test_prg_35_unresolvable_transaction_database_exits_1(
    tmp_path, monkeypatch, capsys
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

