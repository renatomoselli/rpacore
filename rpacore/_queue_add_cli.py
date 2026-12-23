"""Write path for ``rpacore queue add``: parse input, select storage, insert, print."""

from __future__ import annotations

import argparse
import io
import json
import math
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, TypeVar, cast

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
_MAX_KEY_LABEL = 64
_INTEGER_TEXT = re.compile(r"[+-]?[0-9]+")
# Errors a field check may raise; each becomes a refusal naming the field.
_FIELD_ERRORS = (TypeError, ValueError, OverflowError, RecursionError)
_T = TypeVar("_T")
_V = TypeVar("_V")


class _InputError(Exception):
    """A bounded input failure whose message never carries an input value."""


class _RepeatedKeyError(ValueError):
    """A repeated JSON key; it carries the key name, never a value."""


def _printable(text: str) -> str:
    """Return text for one output line: escaped when it holds control characters."""
    return text if text.isprintable() else ascii(text)[1:-1]


def _key_label(key: str) -> str:
    """Return a key name safe for one stderr line: printable and bounded.

    Key names come from the file, so control characters are escaped and long
    names are cut; refusals name the key without letting it reshape the line.
    """
    label = _printable(key)
    if len(label) > _MAX_KEY_LABEL:
        return label[:_MAX_KEY_LABEL] + "..."
    return label


def _checked_reference(value: object) -> str:
    """Return a non-blank reference that SQLite can store."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("reference must be a non-blank string")
    # A lone surrogate (valid in JSON escapes and Windows argv) cannot be bound.
    value.encode("utf-8")
    return value


def _checked_payload(value: object) -> dict[str, object]:
    validate_json_object(value, path="queue item payload")
    return cast(dict[str, object], value)


def _checked_deadline(value: object) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError("deadline must be a string")
    return parse_aware_timestamp(value)


def _checked_priority_text(text: str) -> int:
    # Plain ASCII digits only: int() would also take "1_0", padding and
    # non-ASCII digits.
    if not _INTEGER_TEXT.fullmatch(text):
        raise ValueError("priority must be an integer")
    return checked_priority(int(text))


def _checked_payload_text(text: str) -> dict[str, object]:
    return _checked_payload(_strict_json(text))


def _checked(check: Callable[[_V], _T], value: _V, refusal: str) -> _T:
    """Run one field check; any failure becomes a refusal that never shows the value."""
    try:
        return check(value)
    except _FIELD_ERRORS:
        raise _InputError(refusal) from None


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
            raise _InputError(f"line {line}: unknown key '{_key_label(key)}'")
    if "reference" not in record:
        raise _InputError(f"line {line}: missing key 'reference'")

    def field(key: str, check: Callable[[object], _T], default: object) -> _T:
        return _checked(check, record.get(key, default), f"line {line}: invalid key '{key}'")

    reference = field("reference", _checked_reference, None)
    payload = field("payload", _checked_payload, {})
    priority = field("priority", checked_priority, 0)
    deadline = field("deadline", _checked_deadline, None)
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
        raise _InputError(f"line {line}: repeated key '{_key_label(str(exc))}'") from None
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
        args, missing_file_hint=None if args.create else "pass --create to create it"
    )
    if db_path is None:
        return EXECUTION_ERROR

    try:
        queue = SqliteQueue({"db_path": db_path})
        # With --once any status counts as queued, so a finished item is not
        # added again by a rerun; without it, an empty selection skips nothing.
        results = queue.add_many_once(items, active_statuses=None if args.once else ())
    except Exception as exc:  # noqa: BLE001 - adding items failed; type name printed and EXECUTION_ERROR follows
        _print_error(
            f"Could not add queue items ({type(exc).__name__}); check storage "
            "access/locks and compatible schemas"
        )
        return EXECUTION_ERROR

    added: list[dict[str, object]] = []
    skipped: list[dict[str, object]] = []
    for line, item, was_added in zip(line_numbers, items, results, strict=True):
        if was_added:
            added.append({"line": line, "id": item.id, "reference": item.reference})
        else:
            skipped.append({"line": line, "reference": item.reference})

    try:
        _write_output(
            as_json=args.json,
            envelope={
                "schema_version": CLI_QUEUE_FORMAT_VERSION,
                "command": _ADD_COMMAND,
                "added": added,
                "skipped": skipped,
            },
            lines=_report_lines(added, skipped, from_file=args.from_file is not None),
        )
    except Exception:  # noqa: BLE001 - items are added; the write failure is printed and EXECUTION_ERROR follows
        _print_error(
            "Queue items were added but the result could not be written; "
            "a rerun with --once adds none of them twice"
        )
        return EXECUTION_ERROR
    return SUCCESS


def _report_lines(
    added: list[dict[str, object]], skipped: list[dict[str, object]], *, from_file: bool
) -> list[str]:
    """Human output: a file summary with its skipped lines, or the single item's outcome."""
    if from_file:
        return [
            f"Added {len(added)} queue items; skipped {len(skipped)}.",
            *(
                f"skipped line {record['line']}: reference "
                f"'{_printable(str(record['reference']))}' is already queued"
                for record in skipped
            ),
        ]
    if skipped:
        return [f"Skipped reference '{_printable(str(skipped[0]['reference']))}': already queued"]
    record = added[0]
    return [f"Added queue item '{record['id']}' with reference '{_printable(str(record['reference']))}'"]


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

    return _add_and_report(args, items, line_numbers=[line for line, _ in lines])


def _add_queue_items(args: argparse.Namespace) -> int:
    """Add one item from the options or a file of items, and print the added records."""
    # Argument shape first: refuse before reading a file or selecting storage.
    if args.from_file is not None:
        if args.reference is not None:
            _print_error("queue add accepts either --from-file or --reference, not both")
            return USAGE_ERROR
        for option, value in (
            ("--payload-json", args.payload_json),
            ("--priority", args.priority),
            ("--deadline", args.deadline),
        ):
            if value is not None:
                _print_error(f"{option} cannot be used with --from-file")
                return USAGE_ERROR
        return _add_items_from_file(args)
    if args.reference is None:
        _print_error("queue add requires --reference or --from-file")
        return USAGE_ERROR

    try:
        item = _item_from_options(args)
    except _InputError as exc:
        _print_error(str(exc))
        return USAGE_ERROR
    return _add_and_report(args, [item], line_numbers=[None])


def _item_from_options(args: argparse.Namespace) -> QueueItem:
    """Build the single item; every refusal names its option and never its value."""
    return QueueItem(
        reference=_checked(
            _checked_reference, args.reference, "Invalid --reference: use a non-blank reference"
        ),
        payload=(
            {}
            if args.payload_json is None
            else _checked(
                _checked_payload_text, args.payload_json,
                "Invalid --payload-json: use a strict JSON object",
            )
        ),
        priority=(
            0
            if args.priority is None
            else _checked(
                _checked_priority_text, args.priority,
                "Invalid --priority: use an integer from -100 to 100",
            )
        ),
        deadline=_checked(
            _checked_deadline, args.deadline,
            "Invalid --deadline: use an ISO-8601 timestamp with an offset or Z",
        ),
    )
