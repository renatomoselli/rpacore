"""CLI handler for ``rpacore queue purge``."""

from __future__ import annotations

import argparse
import re
from datetime import timedelta

from rpacore._clock import _SYSTEM_CLOCK
from rpacore._purge import PurgeResult, purge_queue_items
from rpacore._queue_cli import (
    CLI_QUEUE_FORMAT_VERSION,
    EXECUTION_ERROR,
    SUCCESS,
    USAGE_ERROR,
    _print_error,
    _select_queue_storage,
    _write_output,
)

_clock = _SYSTEM_CLOCK
_MAX_DAYS = 36_500
_MAX_HOURS = 876_000


def _queue_purge_command(args: argparse.Namespace) -> int:
    """Delete finished queue items older than a duration after --confirm."""
    try:
        older_than = _parse_older_than(args.older_than)
    except ValueError as exc:
        _print_error(str(exc))
        return USAGE_ERROR
    if not args.confirm:
        _print_error("queue purge requires --confirm; no storage was accessed")
        return USAGE_ERROR
    if not (args.reason or "").strip():
        _print_error("queue purge requires a nonblank --reason with --confirm")
        return USAGE_ERROR

    db_path = _select_queue_storage(
        args, missing_file_hint="an existing database file is required"
    )
    if db_path is None:
        return EXECUTION_ERROR

    finished_before = _clock.now_utc() - older_than
    try:
        result = purge_queue_items(
            db_path, finished_before=finished_before, reason=args.reason
        )
    except Exception as exc:
        _print_error(
            f"Could not purge queue storage ({type(exc).__name__}); earlier batches "
            "may already be deleted and recorded; rerunning the same command is safe"
        )
        return EXECUTION_ERROR

    _write_output(
        as_json=args.json,
        envelope=_purge_projection(
            result, command="queue:purge", schema_version=CLI_QUEUE_FORMAT_VERSION
        ),
        lines=_purge_lines(result),
    )
    return SUCCESS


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


def _purge_projection(
    result: PurgeResult, *, command: str, schema_version: int
) -> dict[str, object]:
    return {
        "schema_version": schema_version,
        "command": command,
        "dry_run": result.dry_run,
        "finished_before": result.finished_before.isoformat(timespec="microseconds"),
        "statuses": list(result.statuses),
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
