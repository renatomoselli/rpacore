"""Write path for ``rpacore queue add``: parse input, select storage, insert, print."""

from __future__ import annotations

import argparse
import io
import json
import math
from datetime import datetime, timedelta
from pathlib import Path
from typing import cast

from rpacore._clock import _SYSTEM_CLOCK
from rpacore._json_state import validate_json_object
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
_MAX_FILE_BYTES = 64 * 1024 * 1024
_MAX_FILE_ITEMS = 10_000
_RECORD_KEYS = ("reference", "payload", "priority", "deadline")


class _InputError(Exception):
    """A bounded input failure whose message never carries an input value."""


class _RepeatedKeyError(ValueError):
    """A repeated JSON key; it carries the key name, never a value."""


def _strict_json(text: str) -> object:
    """Parse JSON refusing repeated keys, NaN/Infinity constants and non-finite floats."""

    def object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise _RepeatedKeyError(key)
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


def _read_lines(path: Path) -> list[tuple[int, str]]:
    """Read item lines with their 1-based line numbers, bounded by size and count.

    Splits on ``"\\n"`` only: ``str.splitlines`` would also split on U+2028 and
    U+2029, which a JSON string may hold unescaped.
    """
    try:
        with path.open("rb") as handle:
            data = handle.read(_MAX_FILE_BYTES + 1)
    except FileNotFoundError:
        raise _InputError("the file does not exist") from None
    except OSError:
        raise _InputError("the file could not be read") from None
    if len(data) > _MAX_FILE_BYTES:
        raise _InputError("the file is larger than 64 MiB")
    if data[:2] in (b"\xff\xfe", b"\xfe\xff"):
        raise _InputError("the file is UTF-16; save it as UTF-8")
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise _InputError("the file is not valid UTF-8") from None

    lines: list[tuple[int, str]] = []
    # Iterate lazily over "\n" only (never splitlines): the file text is already
    # in memory, but splitting it whole would allocate one string per line
    # before the count bound below could refuse an oversized file.
    for number, raw in enumerate(io.StringIO(text), start=1):
        line = raw[:-1] if raw.endswith("\n") else raw
        line = line[:-1] if line.endswith("\r") else line
        if line.strip():
            if len(lines) == _MAX_FILE_ITEMS:
                raise _InputError(f"the file holds more than {_MAX_FILE_ITEMS} item lines")
            lines.append((number, line))
    if not lines:
        raise _InputError("the file holds no item lines")
    return lines


def _item_from_record(record: object, line: int, created_at: datetime) -> QueueItem:
    """Build one item from a JSON-lines record, refusing by line number and key name."""
    if not isinstance(record, dict):
        raise _InputError(f"line {line}: the record must be a JSON object")
    for key in record:
        if key not in _RECORD_KEYS:
            raise _InputError(f"line {line}: unknown key '{key}'")
    if "reference" not in record:
        raise _InputError(f"line {line}: missing key 'reference'")
    reference = record["reference"]
    if not isinstance(reference, str) or not reference.strip():
        raise _InputError(f"line {line}: invalid key 'reference'")

    payload: dict[str, object] = {}
    if "payload" in record:
        try:
            validate_json_object(record["payload"], path="queue item payload")
        except (TypeError, ValueError, RecursionError):
            raise _InputError(f"line {line}: invalid key 'payload'") from None
        payload = cast(dict[str, object], record["payload"])

    priority = 0
    if "priority" in record:
        try:
            priority = checked_priority(record["priority"])
        except (TypeError, ValueError):
            raise _InputError(f"line {line}: invalid key 'priority'") from None

    deadline = None
    if "deadline" in record and record["deadline"] is not None:
        value = record["deadline"]
        if not isinstance(value, str):
            raise _InputError(f"line {line}: invalid key 'deadline'")
        try:
            deadline = parse_aware_timestamp(value)
        except (TypeError, ValueError, OverflowError):
            raise _InputError(f"line {line}: invalid key 'deadline'") from None

    return QueueItem(
        reference=reference,
        payload=payload,
        priority=priority,
        deadline=deadline,
        created_at=created_at,
    )


def _record_at(line: int, text: str, created_at: datetime) -> QueueItem:
    try:
        record = _strict_json(text)
    except _RepeatedKeyError as exc:
        raise _InputError(f"line {line}: repeated key '{exc}'") from None
    except (ValueError, RecursionError):
        raise _InputError(f"line {line}: the record is not strict JSON") from None
    return _item_from_record(record, line, created_at)


def _add_and_report(
    args: argparse.Namespace,
    items: list[QueueItem],
    *,
    line_numbers: list[int | None],
) -> int:
    """Insert the items in one transaction, then write the shared queue:add envelope."""
    # Construction would create a database at a missing path; only --create may.
    db_path = _select_queue_storage(
        args, requirement=None if args.create else "pass --create to create it"
    )
    if db_path is None:
        return EXECUTION_ERROR

    try:
        queue = SqliteQueue({"db_path": db_path})
        if args.once:
            # Any status counts as queued for the CLI, so a finished item is not
            # added again by a rerun.
            results = queue.add_many_once(items, active_statuses=None)
        else:
            queue.add_many(items)
            results = (True,) * len(items)
    except Exception as exc:
        _print_error(
            f"Could not add queue items ({type(exc).__name__}); check storage "
            "access/locks and compatible schemas"
        )
        return EXECUTION_ERROR

    triples = list(zip(line_numbers, items, results, strict=True))
    stored = [(line, item) for line, item, added_flag in triples if added_flag]
    skipped_pairs = [(line, item) for line, item, added_flag in triples if not added_flag]
    added = [
        {"line": line, "id": item.id, "reference": item.reference}
        for line, item in stored
    ]
    skipped = [{"line": line, "reference": item.reference} for line, item in skipped_pairs]
    if args.from_file is not None:
        lines = [f"Added {len(added)} queue items; skipped {len(skipped)}."]
        lines.extend(
            f"skipped line {line}: reference '{item.reference}' is already queued"
            for line, item in skipped_pairs
        )
    elif skipped_pairs:
        lines = [f"Skipped reference '{skipped_pairs[0][1].reference}': already queued"]
    else:
        item = items[0]
        lines = [f"Added queue item '{item.id}' with reference '{item.reference}'"]

    try:
        _write_output(
            as_json=args.json,
            envelope={
                "schema_version": CLI_QUEUE_FORMAT_VERSION,
                "command": _ADD_COMMAND,
                "added": added,
                "skipped": skipped,
            },
            lines=lines,
        )
    except Exception:
        _print_error(
            "Queue items were added but the result could not be written; "
            "a rerun with --once adds none of them twice"
        )
        return EXECUTION_ERROR
    return SUCCESS


def _add_items_from_file(args: argparse.Namespace) -> int:
    t0 = _SYSTEM_CLOCK.now_utc()
    try:
        lines = _read_lines(Path(args.from_file))
        items = [
            _record_at(line, text, t0 + timedelta(microseconds=index))
            for index, (line, text) in enumerate(lines)
        ]
    except _InputError as exc:
        _print_error(str(exc))
        return USAGE_ERROR

    return _add_and_report(
        args, items, line_numbers=[line for line, _ in lines]
    )


def _add_queue_items(args: argparse.Namespace) -> int:
    """Add one item from the options or a file of items, and print the added records."""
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

    if args.from_file is not None:
        return _add_items_from_file(args)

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

    return _add_and_report(args, [item], line_numbers=[None])
