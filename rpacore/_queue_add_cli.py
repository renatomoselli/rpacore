"""Write path for ``rpacore queue add``: parse input, select storage, insert, print."""

from __future__ import annotations

import argparse
import json
import math

from rpacore._queue_cli import (
    CLI_QUEUE_FORMAT_VERSION,
    EXECUTION_ERROR,
    SUCCESS,
    USAGE_ERROR,
    _print_error,
    _select_queue_storage,
    _write_output,
)
from rpacore._queue_retry import checked_priority
from rpacore._validation import parse_aware_timestamp
from rpacore.queue import QueueItem, SqliteQueue

_ADD_COMMAND = "queue:add"


def _strict_json(text: str) -> object:
    """Parse JSON refusing repeated keys, NaN/Infinity constants and non-finite floats."""

    def object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"repeated key: {key}")
            result[key] = value
        return result

    def constant(name: str) -> object:
        raise ValueError(f"non-standard constant: {name}")

    def finite_float(number: str) -> float:
        value = float(number)
        if not math.isfinite(value):
            raise ValueError(f"non-finite number: {number}")
        return value

    return json.loads(
        text,
        object_pairs_hook=object_pairs,
        parse_constant=constant,
        parse_float=finite_float,
    )


def _add_queue_items(args: argparse.Namespace) -> int:
    """Add one item from the options and print the added record."""
    # Argument shape first: refuse before reading a file or selecting storage.
    if args.from_file is not None:
        if args.reference is not None:
            _print_error("queue add accepts either --from-file or --reference, not both")
            return USAGE_ERROR
        for option, given in (
            ("--payload-json", args.payload_json is not None),
            ("--priority", args.priority is not None),
            ("--deadline", args.deadline is not None),
        ):
            if given:
                _print_error(f"{option} cannot be used with --from-file")
                return USAGE_ERROR
    elif args.reference is None:
        _print_error("queue add requires --reference or --from-file")
        return USAGE_ERROR

    # shortcut: these options are parsed now and wired in S6/S7; refuse them
    # until then so no option is silently ignored.
    for option, given in (("--once", args.once), ("--create", args.create)):
        if given:
            _print_error(f"{option} is not supported yet")
            return USAGE_ERROR
    # shortcut: the file path is implemented in S3.
    if args.from_file is not None:
        _print_error("--from-file is not supported yet")
        return USAGE_ERROR

    # Single-item values: every refusal names its option and never its value.
    reference = args.reference
    if not isinstance(reference, str) or not reference.strip():
        _print_error("Invalid --reference: use a non-blank reference")
        return USAGE_ERROR

    payload: dict[str, object] = {}
    if args.payload_json is not None:
        try:
            decoded = _strict_json(args.payload_json)
        except (ValueError, RecursionError):
            _print_error("Invalid --payload-json: use a strict JSON object")
            return USAGE_ERROR
        if not isinstance(decoded, dict):
            _print_error("Invalid --payload-json: use a JSON object")
            return USAGE_ERROR
        payload = decoded

    try:
        priority = checked_priority(0 if args.priority is None else int(args.priority))
    except (TypeError, ValueError):
        _print_error("Invalid --priority: use an integer from -100 to 100")
        return USAGE_ERROR

    try:
        deadline = parse_aware_timestamp(args.deadline)
    except (TypeError, ValueError, OverflowError):
        _print_error("Invalid --deadline: use an ISO-8601 timestamp with an offset or Z")
        return USAGE_ERROR

    item = QueueItem(
        reference=reference, payload=payload, priority=priority, deadline=deadline,
    )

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
