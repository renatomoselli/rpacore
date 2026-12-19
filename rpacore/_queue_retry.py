"""Queue delivery timing and claim-order values, independent from Engine's in-claim retry policy."""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone

from rpacore._validation import type_error, value_error


MAX_RETRY_DELAY = 86_400.0
_MIN_PRIORITY = -100
_MAX_PRIORITY = 100
# Shared claim condition: read-only probes and stats compose this fragment so
# they agree with claim selection by construction.
DUE_AVAILABLE_AT = "(available_at IS NULL OR available_at <= ?)"


def retry_policy(config: dict[str, object]) -> tuple[float, float]:
    values = []
    for key, default, minimum in (("retry_delay", 1.0, 0), ("retry_backoff", 2.0, 1)):
        value = config.get(key, default)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise type_error(f"queue.{key}", "finite number", value)
        try:
            number = float(value)
        except OverflowError:
            raise value_error(f"queue.{key}", "finite number", value) from None
        if not math.isfinite(number) or number < minimum:
            raise value_error(f"queue.{key}", f"finite number >= {minimum}", value)
        if key == "retry_delay" and number > MAX_RETRY_DELAY:
            raise value_error("queue.retry_delay", "number <= 86400", value)
        values.append(number)
    return values[0], values[1]


def utc_text(value: datetime) -> str:
    """Format one aware datetime as canonical UTC text with microseconds."""
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _aware_text(value: datetime | None, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise type_error(field, "aware datetime | None", value)
    if value.utcoffset() is None:
        raise value_error(field, "aware datetime", value)
    return utc_text(value)


def available_at_text(value: datetime | None) -> str | None:
    return _aware_text(value, "queue.available_at")


def deadline_text(value: datetime | None) -> str | None:
    return _aware_text(value, "queue.deadline")


def _parse_aware(raw: object, field: str) -> datetime | None:
    """Return a stored timestamp only when it is exactly its canonical UTC text."""
    if raw is None:
        return None
    if isinstance(raw, str):
        try:
            value = datetime.fromisoformat(raw)
        except ValueError:
            pass
        else:
            if value.utcoffset() is not None and _aware_text(value, field) == raw:
                return value
    raise ValueError(f"{field} must use canonical UTC microseconds")


def parse_available_at(raw: str | None) -> datetime | None:
    """Reject stored available_at values that cannot safely use UTC text comparisons."""
    return _parse_aware(raw, "queue.available_at")


def parse_deadline(raw: str | None) -> datetime | None:
    """Reject stored deadline values that cannot safely use UTC text comparisons."""
    return _parse_aware(raw, "queue.deadline")


def finished_at_text(value: datetime | None) -> str | None:
    return _aware_text(value, "queue.finished_at")


def parse_finished_at(raw: str | None) -> datetime | None:
    """Reject stored finish times that cannot safely use UTC text comparisons."""
    return _parse_aware(raw, "queue.finished_at")


def checked_priority(value: object) -> int:
    """Return a claim priority, refusing bools, non-ints and values outside -100..100."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise type_error("queue.priority", "int", value)
    if not _MIN_PRIORITY <= value <= _MAX_PRIORITY:
        raise value_error("queue.priority", f"int between {_MIN_PRIORITY} and {_MAX_PRIORITY}", value)
    return value


def retry_available_at(
    now: datetime, retry_count: int, delay: float, backoff: float,
) -> str | None:
    if delay == 0:
        return None
    # Bound the exponent first, without losing ordinary values to a log roundtrip.
    log_seconds = math.log(delay) + (retry_count - 1) * math.log(backoff)
    if log_seconds >= math.log(MAX_RETRY_DELAY):
        seconds = MAX_RETRY_DELAY
    else:
        try:
            seconds = delay * backoff ** (retry_count - 1)
        except OverflowError:
            # A tiny base can offset an overflowing intermediate exponent.
            seconds = math.exp(log_seconds)
    wait = timedelta(microseconds=max(1, math.ceil(seconds * 1_000_000)))
    return available_at_text(now + wait)
