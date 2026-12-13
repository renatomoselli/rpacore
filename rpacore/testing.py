"""Conformance kit for custom queue providers."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from rpacore.queue import QueueItem, QueueProvider

__all__ = ["check_queue_provider"]

_METHODS = ("add", "next_item", "bind_transaction", "renew_lease", "complete", "fail")
_WORKER_A = "rpacore-conformance-a"
_WORKER_B = "rpacore-conformance-b"


class _Violation(Exception):
    """A check case failed; ``obligation``/``label`` override the case's own when set."""

    def __init__(
        self, detail: str, *, obligation: str | None = None, label: str | None = None
    ) -> None:
        super().__init__(detail)
        self.detail = detail
        self.obligation = obligation
        self.label = label


def _claim_first(provider: QueueProvider, n: int, worker: str) -> QueueItem:
    item = QueueItem(reference=f"rpacore-conformance-{n}", payload={"conformance": n})
    expected_id = item.id
    expected_reference = item.reference
    expected_payload = dict(item.payload)
    provider.add(item)
    delivered = provider.next_item(worker)
    if delivered is None:
        raise _Violation(
            "next_item returned None for a pending item",
            obligation="claim",
            label="first delivery",
        )
    if (
        getattr(delivered, "id", None) != expected_id
        or getattr(delivered, "reference", None) != expected_reference
        or getattr(delivered, "payload", None) != expected_payload
    ):
        raise _Violation(
            "next_item delivered a different item than the one added "
            "(id, reference or payload differs)",
            obligation="claim",
            label="first delivery",
        )
    token = getattr(delivered, "claim_token", None)
    if not isinstance(token, str) or not token:
        raise _Violation(
            "first delivery claim_token is not a non-empty str",
            obligation="claim",
            label="first delivery",
        )
    if getattr(delivered, "transaction_id", ""):
        raise _Violation(
            "first delivery transaction_id is non-empty",
            obligation="claim",
            label="first delivery",
        )
    return delivered


def _case_empty_queue(provider: QueueProvider) -> None:
    if provider.next_item(_WORKER_A) is not None:
        raise _Violation(
            "next_item returned an item on an empty provider (provider was not empty)"
        )


def _case_first_delivery(provider: QueueProvider) -> None:
    _claim_first(provider, 1, _WORKER_A)


@dataclass(frozen=True)
class _Case:
    obligation: str
    label: str
    run: Callable[[QueueProvider], None]
    needs: str = "always"


_CASES: tuple[_Case, ...] = (
    _Case("claim", "empty queue", _case_empty_queue),
    _Case("claim", "first delivery", _case_first_delivery),
)


def check_queue_provider(
    make_provider: Callable[[], QueueProvider], *, local_checkpoints: bool = True
) -> None:
    """Check a custom queue provider against the obligations ``run_queue_loop`` relies on.

    Each ``make_provider()`` call must return a new, empty provider that
    allows at least one retry, redelivers a retried item at once, and keeps
    a claim for at least 30 seconds.

    Pass ``local_checkpoints=False`` for providers (such as ``SqliteQueue``)
    that refuse a repeated settle with the token that settled the item.

    Returns ``None`` when every checked obligation passes. Otherwise raises
    ``AssertionError`` with a header and one line per broken obligation. If
    a provider method raises an unexpected exception during a check, that
    check fails under its own obligation naming the exception type and the
    remaining checks still run; ``MemoryError`` and any exception
    ``make_provider`` itself raises propagate unchanged.
    """
    provider = make_provider()
    missing = [
        name for name in _METHODS if not callable(getattr(provider, name, None))
    ]
    if missing:
        raise AssertionError(
            "queue provider broke 1 conformance obligation(s):\n"
            f"methods: missing {', '.join(missing)}"
        )
    has_due_probe = callable(getattr(provider, "has_due_item", None))

    violations: list[tuple[str, str, str]] = []
    for case in _CASES:
        if case.needs == "local_checkpoints" and not local_checkpoints:
            continue
        if case.needs == "has_due_item" and (
            not has_due_probe
            or any(obligation == "claim" for obligation, _, _ in violations)
        ):
            continue
        case_provider = make_provider()
        try:
            case.run(case_provider)
        except _Violation as exc:
            violations.append(
                (exc.obligation or case.obligation, exc.label or case.label, exc.detail)
            )
        except MemoryError:
            raise
        except Exception as exc:
            message = " ".join(str(exc).split())
            detail = f"unexpected {type(exc).__name__}: {message}"
            violations.append((case.obligation, case.label, detail))

    grouped: dict[str, list[str]] = {}
    for obligation, label, detail in violations:
        entry = f"{label}: {detail}"
        entries = grouped.setdefault(obligation, [])
        if entry not in entries:
            entries.append(entry)
    if not grouped:
        return None
    lines = [
        f"{obligation}: {'; '.join(entries)}" for obligation, entries in grouped.items()
    ]
    raise AssertionError(
        f"queue provider broke {len(lines)} conformance obligation(s):\n"
        + "\n".join(lines)
    )
