"""Queue delivery timing, independent from Engine's in-claim retry policy."""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone

from rpacore._validation import type_error, value_error


MAX_RETRY_DELAY = 86_400.0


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


def _aware_text(value: datetime | None, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise type_error(field, "aware datetime | None", value)
    if value.utcoffset() is None:
        raise value_error(field, "aware datetime", value)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def available_at_text(value: datetime | None) -> str | None:
    return _aware_text(value, "queue.available_at")


def deadline_text(value: datetime | None) -> str | None:
    return _aware_text(value, "queue.deadline")


def _parse_aware(raw: str | None, field: str, text) -> datetime | None:
    if raw is None:
        value = None
    elif not isinstance(raw, str):
        raise ValueError(f"{field} must use canonical UTC microseconds")
    else:
        try:
            value = datetime.fromisoformat(raw)
        except ValueError:
            raise ValueError(f"{field} must use canonical UTC microseconds") from None
    if text(value) != raw:
        raise ValueError(f"{field} must use canonical UTC microseconds")
    return value


def parse_available_at(raw: str | None) -> datetime | None:
    """Reject stored available_at values that cannot safely use UTC text comparisons."""
    return _parse_aware(raw, "queue.available_at", available_at_text)


def parse_deadline(raw: str | None) -> datetime | None:
    """Reject stored deadline values that cannot safely use UTC text comparisons."""
    return _parse_aware(raw, "queue.deadline", deadline_text)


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
