"""CLI handlers for ``rpacore queue purge`` and ``rpacore transaction purge``."""

from __future__ import annotations

import argparse
import re
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from typing import NamedTuple

from rpacore._clock import _SYSTEM_CLOCK
from rpacore._doctor_errors import input_error_details
from rpacore._purge import PurgeResult, purge_queue_items, purge_transactions
from rpacore._purge_rules import FINISHED_STATUSES
from rpacore._queue_cli import (
    CLI_QUEUE_FORMAT_VERSION,
    CONFIG_NAME,
    EXECUTION_ERROR,
    SUCCESS,
    USAGE_ERROR,
    _print_error,
    _queue_path_from_config,
    _select_queue_storage,
    _write_output,
)
from rpacore._queue_retry import utc_text
from rpacore._transaction_cli import (
    CLI_TRANSACTION_SCHEMA_VERSION,
    _transaction_db_path,
)
from rpacore.config import _load_config
from rpacore.manifest import MANIFEST_NAME, load_project_manifest
from rpacore.queue import QueueStatus
from rpacore.status import Status

_clock = _SYSTEM_CLOCK
_MAX_DAYS = 36_500
_MAX_HOURS = 876_000


class _QueuePurgeStorage(NamedTuple):
    queue_db_path: str
    transaction_db_path: str | None


class _TransactionPurgeStorage(NamedTuple):
    transaction_db_path: str
    queue_db_path: str | None


def _queue_purge_command(args: argparse.Namespace) -> int:
    """Delete finished queue items older than a duration."""
    parsed = _validated_purge_options(args, command="queue purge")
    if parsed is None:
        return USAGE_ERROR
    older_than, statuses = parsed

    selection = _queue_purge_storage(args)
    if selection is None:
        return EXECUTION_ERROR

    finished_before = _clock.now_utc() - older_than
    selected = tuple(QueueStatus(value) for value in statuses) or (
        QueueStatus.SUCCESSFUL,
        QueueStatus.FAILED,
    )
    return _execute_purge(
        args,
        lambda: purge_queue_items(
            selection.queue_db_path,
            finished_before=finished_before,
            statuses=selected,
            transaction_db_path=selection.transaction_db_path,
            dry_run=args.dry_run,
            reason=None if args.dry_run else args.reason,
            vacuum=args.vacuum,
        ),
        storage_label="queue storage",
        command="queue:purge",
        schema_version=CLI_QUEUE_FORMAT_VERSION,
    )


def _transaction_purge_command(args: argparse.Namespace) -> int:
    """Delete finished transactions older than a duration."""
    parsed = _validated_purge_options(args, command="transaction purge")
    if parsed is None:
        return USAGE_ERROR
    if not _validate_transaction_queue_flags(args):
        return USAGE_ERROR
    older_than, statuses = parsed

    selection = _transaction_purge_storage(args)
    if selection is None:
        return EXECUTION_ERROR

    finished_before = _clock.now_utc() - older_than
    selected = tuple(Status(value) for value in statuses) or (
        Status.SUCCESSFUL,
        Status.FAILED,
    )
    return _execute_purge(
        args,
        lambda: purge_transactions(
            selection.transaction_db_path,
            finished_before=finished_before,
            queue_db_path=selection.queue_db_path,
            statuses=selected,
            dry_run=args.dry_run,
            reason=None if args.dry_run else args.reason,
            vacuum=args.vacuum,
        ),
        storage_label="transactions",
        command="transaction:purge",
        schema_version=CLI_TRANSACTION_SCHEMA_VERSION,
    )


def _execute_purge(
    args: argparse.Namespace,
    purge: Callable[[], PurgeResult],
    *,
    storage_label: str,
    command: str,
    schema_version: int,
) -> int:
    """Run one purge call and print its result.

    Any failure is reported by exception type only: its message could quote
    stored values, and the reason is never echoed.
    """
    try:
        result = purge()
    except Exception as exc:  # noqa: BLE001 - purge failed; type name printed, EXECUTION_ERROR follows, rerun is safe
        _print_error(
            f"Could not purge {storage_label} ({type(exc).__name__}); earlier batches "
            "may already be deleted and recorded; rerunning the same command is safe"
        )
        return EXECUTION_ERROR
    return _write_purge_result(
        result, as_json=args.json, command=command, schema_version=schema_version
    )


def _validated_purge_options(
    args: argparse.Namespace, *, command: str
) -> tuple[timedelta, list[str]] | None:
    """Check every shared option before any storage is selected; None is exit 2."""
    try:
        older_than = _parse_older_than(args.older_than)
    except ValueError as exc:
        _print_error(f"{command}: {exc}")
        return None
    if args.dry_run == args.confirm:
        _print_error(f"{command} requires exactly one of --dry-run and --confirm")
        return None
    if args.confirm and not (args.reason or "").strip():
        _print_error(f"{command} requires a nonblank --reason with --confirm")
        return None
    statuses = list(dict.fromkeys(args.status))
    invalid = [value for value in statuses if value not in FINISHED_STATUSES]
    if invalid:
        _print_error(
            f"{command} --status must be successful or failed; got {invalid[0]!r}"
        )
        return None
    if args.vacuum and args.dry_run:
        _print_error(f"{command} refuses --vacuum with --dry-run")
        return None
    return older_than, statuses


def _validate_transaction_queue_flags(args: argparse.Namespace) -> bool:
    """Check the transaction command's queue flags; False is exit 2."""
    if args.queue_db_path is not None and args.no_queue:
        _print_error(
            "transaction purge takes either --queue-db or --no-queue, not both"
        )
        return False
    if args.db_path is not None and args.queue_db_path is None and not args.no_queue:
        _print_error("transaction purge with --db requires --queue-db or --no-queue")
        return False
    return True


def _require_existing(
    path: str | None, *, label: str, hint: str | None = None
) -> bool:
    """Refuse a selected database file that is absent, naming it; never creates it."""
    if path is None or Path(path).is_file():
        return True
    message = (
        f"Could not select {label} storage (the database file does not exist): {path}"
    )
    if hint is not None:
        message = f"{message}; {hint}"
    _print_error(message)
    return False


def _storage_selection_error(label: str, exc: Exception) -> str:
    """One bounded message style for a failed path resolution."""
    if isinstance(exc, ValueError):
        detail = str(exc)
    else:
        detail = str(input_error_details(exc)["cause"])
    if label == "queue":
        hint = (
            f"--queue-db, --no-queue, or the nearest {MANIFEST_NAME} and its "
            f"sibling {CONFIG_NAME}"
        )
    else:
        hint = f"--transaction-db, --config, or the nearest {MANIFEST_NAME}"
    return f"Could not select {label} storage ({detail}); check {hint}"


def _queue_purge_storage(args: argparse.Namespace) -> _QueuePurgeStorage | None:
    """Resolve the queue database and the optional transaction database."""
    queue_db_path = _select_queue_storage(
        args, missing_file_hint="an existing database file is required"
    )
    if queue_db_path is None:
        return None
    try:
        transaction_db_path = _queue_purge_transaction_path(args)
    except Exception as exc:  # noqa: BLE001 - transaction path selection failed; printed as a storage selection error and EXECUTION_ERROR follows
        _print_error(_storage_selection_error("transaction", exc))
        return None
    if not _require_existing(transaction_db_path, label="transaction"):
        return None
    return _QueuePurgeStorage(queue_db_path, transaction_db_path)


def _queue_purge_transaction_path(args: argparse.Namespace) -> str | None:
    if args.transaction_db_path is not None:
        transaction_db_path: str = args.transaction_db_path
        return transaction_db_path
    if args.db_path is not None:
        # An explicit queue database selects no transaction database by itself.
        return None
    if args.config_path is not None:
        return _transaction_path_from_config(Path(args.config_path))
    try:
        manifest = load_project_manifest()
    except FileNotFoundError:
        # No project manifest means project mode selected nothing; queue
        # selection reports its own failure before this in a real run.
        return None
    return manifest.transaction_db_path


def _transaction_path_from_config(config_path: Path) -> str:
    loaded = _load_config(config_path, require_file=True)
    db_path = loaded.config.get("transaction_db_path")
    if (
        "transaction_db_path" not in loaded.source
        and "transaction_db_path" not in loaded.overrides
    ) or not isinstance(db_path, str) or not db_path.strip():
        raise ValueError("Missing transaction_db_path; pass --transaction-db")
    return db_path


def _transaction_purge_storage(
    args: argparse.Namespace,
) -> _TransactionPurgeStorage | None:
    """Resolve the transaction database and the selected queue database."""
    try:
        transaction_db_path = _transaction_db_path(args.db_path)
    except Exception as exc:  # noqa: BLE001 - transaction path selection failed; message printed and EXECUTION_ERROR follows
        _print_error(str(exc))
        return None
    if not _require_existing(transaction_db_path, label="transaction"):
        return None

    if args.no_queue:
        queue_db_path: str | None = None
    elif args.queue_db_path is not None:
        queue_db_path = args.queue_db_path
    else:
        try:
            queue_db_path = _project_queue_path()
        except Exception as exc:  # noqa: BLE001 - queue path selection failed; printed as a storage selection error and EXECUTION_ERROR follows
            _print_error(_storage_selection_error("queue", exc))
            return None
    if not _require_existing(
        queue_db_path,
        label="queue",
        hint="pass --queue-db to name it or --no-queue when no SQLite queue exists",
    ):
        return None
    return _TransactionPurgeStorage(transaction_db_path, queue_db_path)


def _project_queue_path() -> str:
    manifest = load_project_manifest()
    return _queue_path_from_config(manifest.project_dir / CONFIG_NAME)


def _parse_older_than(text: str) -> timedelta:
    match = re.fullmatch(r"([1-9][0-9]*)([dh])", text)
    if match is None:
        raise ValueError("--older-than must be <N>d or <N>h with N a positive integer")
    amount = int(match.group(1))
    unit = match.group(2)
    if unit == "d":
        if amount > _MAX_DAYS:
            raise ValueError(f"--older-than days must be at most {_MAX_DAYS}")
        return timedelta(days=amount)
    if amount > _MAX_HOURS:
        raise ValueError(f"--older-than hours must be at most {_MAX_HOURS}")
    return timedelta(hours=amount)


def _write_purge_result(
    result: PurgeResult, *, as_json: bool, command: str, schema_version: int
) -> int:
    """Print one purge result; a failed VACUUM is reported after it as exit 1."""
    _write_output(
        as_json=as_json,
        envelope=_purge_projection(
            result, command=command, schema_version=schema_version
        ),
        lines=_purge_lines(result),
    )
    failures = [
        f"{database.component} ({database.vacuum_error})"
        for database in result.databases
        if database.vacuum_error is not None
    ]
    if failures:
        _print_error(
            "Purge finished, but VACUUM failed for "
            + ", ".join(failures)
            + "; the purge is committed"
        )
        return EXECUTION_ERROR
    return SUCCESS


def _purge_projection(
    result: PurgeResult, *, command: str, schema_version: int
) -> dict[str, object]:
    return {
        "schema_version": schema_version,
        "command": command,
        "dry_run": result.dry_run,
        "finished_before": utc_text(result.finished_before),
        "statuses": sorted(result.statuses),
        "databases": [
            {
                "component": database.component,
                "deleted": dict(database.deleted),
                "purge_id": database.purge_id,
                "free_bytes": database.free_bytes,
                "vacuumed": database.vacuumed,
                "vacuum_error": database.vacuum_error,
            }
            for database in result.databases
        ],
        "kept": {
            "referenced": result.kept_referenced,
            "unverified": result.kept_unverified,
            "unfinished": result.kept_unfinished,
        },
    }


def _purge_lines(result: PurgeResult) -> list[str]:
    lines = [
        f"Dry run:       {'yes' if result.dry_run else 'no'}",
        f"Finished before: {result.finished_before.isoformat(timespec='microseconds')}",
        f"Statuses:      {', '.join(result.statuses)}",
        (
            "Kept:          "
            f"referenced={result.kept_referenced} "
            f"unverified={result.kept_unverified} "
            f"unfinished={result.kept_unfinished}"
        ),
    ]
    for database in result.databases:
        counts = ", ".join(
            f"{table}={count}" for table, count in sorted(database.deleted.items())
        )
        lines.append(f"{database.component}: {counts}")
        lines.append(f"  purge id: {database.purge_id}")
        lines.append(f"  free bytes: {database.free_bytes}")
    return lines
