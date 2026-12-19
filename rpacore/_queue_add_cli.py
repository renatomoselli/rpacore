"""Write path for ``rpacore queue add``: parse input, select storage, insert, print."""

from __future__ import annotations

import argparse
import json

from rpacore._queue_cli import (
    CLI_QUEUE_FORMAT_VERSION,
    EXECUTION_ERROR,
    SUCCESS,
    USAGE_ERROR,
    _print_error,
    _select_queue_storage,
    _write_output,
)
from rpacore.queue import QueueItem, SqliteQueue

_ADD_COMMAND = "queue:add"


def _add_queue_items(args: argparse.Namespace) -> int:
    """Add one item from the options and print the added record."""
    # shortcut: these options are parsed now and wired in S2/S6/S7; refuse them
    # until then so no option is silently ignored.
    for option, given in (
        ("--from-file", args.from_file is not None),
        ("--deadline", args.deadline is not None),
        ("--once", args.once),
        ("--create", args.create),
    ):
        if given:
            _print_error(f"{option} is not supported yet")
            return USAGE_ERROR
    if args.reference is None:
        _print_error("queue add requires --reference")
        return USAGE_ERROR

    try:
        payload = {} if args.payload_json is None else json.loads(args.payload_json)
    except (json.JSONDecodeError, RecursionError):
        _print_error("Invalid --payload-json: use a JSON object")
        return USAGE_ERROR
    if not isinstance(payload, dict):
        _print_error("Invalid --payload-json: use a JSON object")
        return USAGE_ERROR

    item = QueueItem(reference=args.reference, payload=payload, priority=args.priority)

    db_path = _select_queue_storage(args)
    if db_path is None:
        return EXECUTION_ERROR

    try:
        SqliteQueue({"db_path": db_path}).add_many([item])
    except Exception as exc:
        _print_error(
            f"Could not add queue items ({type(exc).__name__}); check storage "
            "access/locks and compatible schemas"
        )
        return EXECUTION_ERROR

    try:
        _write_output(
            as_json=args.json,
            envelope={
                "schema_version": CLI_QUEUE_FORMAT_VERSION,
                "command": _ADD_COMMAND,
                "added": [{"line": None, "id": item.id, "reference": item.reference}],
                "skipped": [],
            },
            lines=[f"Added queue item '{item.id}' with reference '{item.reference}'"],
        )
    except Exception:
        _print_error(
            "Queue items were added but the result could not be written; "
            "inspect the queue before retrying"
        )
        return EXECUTION_ERROR
    return SUCCESS
