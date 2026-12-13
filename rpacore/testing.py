"""Conformance kit for custom queue providers."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import NamedTuple, TypeVar

from rpacore.queue import (
    QueueAttemptOutcome,
    QueueItem,
    QueueLeaseLostError,
    QueueProvider,
)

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


_CallResult = TypeVar("_CallResult")


def _call_must_succeed(description: str, call: Callable[[], _CallResult]) -> _CallResult:
    try:
        return call()
    except MemoryError:
        raise
    except Exception as exc:
        detail = (
            f"{description} raised {type(exc).__name__}: "
            f"{' '.join(str(exc).split())}"
        )
        raise _Violation(detail) from None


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


def _redeliver(
    provider: QueueProvider, item: QueueItem
) -> tuple[QueueItem, QueueAttemptOutcome | None]:
    expected_id = item.id
    worker = item.claimed_by
    outcome = provider.fail(
        item.id, retry=True, claimed_by=item.claimed_by, claim_token=item.claim_token
    )
    delivered = provider.next_item(worker)
    if delivered is None:
        raise _Violation(
            "next_item returned None after fail(retry=True); "
            "the factory's provider must redeliver at once",
            obligation="settle",
            label="fail(retry=True)",
        )
    if getattr(delivered, "id", None) != expected_id:
        raise _Violation(
            "next_item returned a different item after fail(retry=True); "
            "the factory's provider must redeliver at once",
            obligation="settle",
            label="fail(retry=True)",
        )
    return delivered, outcome


def _case_empty_queue(provider: QueueProvider) -> None:
    if provider.next_item(_WORKER_A) is not None:
        raise _Violation(
            "next_item returned an item on an empty provider (provider was not empty)"
        )


def _case_first_delivery(provider: QueueProvider) -> None:
    _claim_first(provider, 1, _WORKER_A)


def _case_exclusive_claim(provider: QueueProvider) -> None:
    _claim_first(provider, 1, _WORKER_A)
    if (
        provider.next_item(_WORKER_A) is not None
        or provider.next_item(_WORKER_B) is not None
    ):
        raise _Violation("next_item returned an item that is still claimed")


def _case_renew_current(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    _call_must_succeed(
        "renew_lease",
        lambda: provider.renew_lease(
            item.id, claimed_by=item.claimed_by, claim_token=item.claim_token
        ),
    )


def _case_new_claim_token(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    first_token = item.claim_token
    delivered, _outcome = _redeliver(provider, item)
    token = getattr(delivered, "claim_token", None)
    if not isinstance(token, str) or not token or token == first_token:
        raise _Violation(
            "redelivered claim_token is empty or equal to the first claim's token"
        )


def _case_binding_kept(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    bound = uuid.uuid4().hex
    provider.bind_transaction(
        item.id, bound, claimed_by=item.claimed_by, claim_token=item.claim_token
    )
    delivered, _outcome = _redeliver(provider, item)
    if getattr(delivered, "transaction_id", None) != bound:
        raise _Violation("redelivered transaction_id is not the bound transaction_id")


def _case_binding_replaced(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    provider.bind_transaction(
        item.id,
        uuid.uuid4().hex,
        claimed_by=item.claimed_by,
        claim_token=item.claim_token,
    )
    replacement = uuid.uuid4().hex
    provider.bind_transaction(
        item.id, replacement, claimed_by=item.claimed_by, claim_token=item.claim_token
    )
    delivered, _outcome = _redeliver(provider, item)
    if getattr(delivered, "transaction_id", None) != replacement:
        raise _Violation(
            "redelivered transaction_id is not the last bound transaction_id"
        )


def _case_binding_per_item(provider: QueueProvider) -> None:
    item_a = _claim_first(provider, 1, _WORKER_A)
    item_b = _claim_first(provider, 2, _WORKER_B)
    bound_a = uuid.uuid4().hex
    bound_b = uuid.uuid4().hex
    provider.bind_transaction(
        item_a.id, bound_a, claimed_by=item_a.claimed_by, claim_token=item_a.claim_token
    )
    provider.bind_transaction(
        item_b.id, bound_b, claimed_by=item_b.claimed_by, claim_token=item_b.claim_token
    )
    redelivered_a, _outcome = _redeliver(provider, item_a)
    redelivered_b, _outcome = _redeliver(provider, item_b)
    for delivered, own, other in (
        (redelivered_a, bound_a, bound_b),
        (redelivered_b, bound_b, bound_a),
    ):
        actual = getattr(delivered, "transaction_id", None)
        if actual == own:
            continue
        if actual == other:
            raise _Violation(
                "redelivered transaction_id belongs to the other item",
                obligation="binding-per-item",
                label="two items",
            )
        raise _Violation(
            "redelivered transaction_id is not the id bound to the item",
            obligation="binding-kept",
            label="two items",
        )


class _SupersededClaim(NamedTuple):
    first_id: str
    first_claimed_by: str
    first_token: str
    second_claimed_by: object
    second_token: object
    first_outcome: QueueAttemptOutcome | None


def _superseded_claim(provider: QueueProvider) -> _SupersededClaim | None:
    item = _claim_first(provider, 1, _WORKER_A)
    first_id = item.id
    first_claimed_by = item.claimed_by
    first_token = item.claim_token
    second, first_outcome = _redeliver(provider, item)
    second_claimed_by: object = getattr(second, "claimed_by", None)
    second_token: object = getattr(second, "claim_token", None)
    # No superseded claim to judge when the token did not change; the
    # new-claim-token case already reports that defect.
    if second_token == first_token:
        return None
    return _SupersededClaim(
        first_id=first_id,
        first_claimed_by=first_claimed_by,
        first_token=first_token,
        second_claimed_by=second_claimed_by,
        second_token=second_token,
        first_outcome=first_outcome,
    )


def _require_stale_refusal(description: str, call: Callable[[], object]) -> None:
    try:
        call()
    except QueueLeaseLostError:
        return
    raise _Violation(
        f"{description} returned without raising QueueLeaseLostError "
        "for a superseded claim"
    )


def _case_stale_bind_transaction(provider: QueueProvider) -> None:
    setup = _superseded_claim(provider)
    if setup is None:
        return
    _require_stale_refusal(
        "bind_transaction",
        lambda: provider.bind_transaction(
            setup.first_id,
            uuid.uuid4().hex,
            claimed_by=setup.first_claimed_by,
            claim_token=setup.first_token,
        ),
    )


def _case_stale_renew_lease(provider: QueueProvider) -> None:
    setup = _superseded_claim(provider)
    if setup is None:
        return
    _require_stale_refusal(
        "renew_lease",
        lambda: provider.renew_lease(
            setup.first_id,
            claimed_by=setup.first_claimed_by,
            claim_token=setup.first_token,
        ),
    )


def _case_stale_complete(provider: QueueProvider) -> None:
    setup = _superseded_claim(provider)
    if setup is None:
        return
    _require_stale_refusal(
        "complete",
        lambda: provider.complete(
            setup.first_id,
            claimed_by=setup.first_claimed_by,
            claim_token=setup.first_token,
        ),
    )


def _case_stale_fail(provider: QueueProvider) -> None:
    setup = _superseded_claim(provider)
    if setup is None:
        return
    try:
        outcome = provider.fail(
            setup.first_id,
            retry=True,
            claimed_by=setup.first_claimed_by,
            claim_token=setup.first_token,
        )
    except QueueLeaseLostError:
        pass
    else:
        if outcome != setup.first_outcome:
            raise _Violation(
                "fail returned an outcome other than the first claim's "
                "settled outcome for a superseded claim"
            )
    # The closing complete needs a usable second claim; when redelivery
    # carried an invalid one, new-claim-token already reports that defect.
    second_claimed_by = setup.second_claimed_by
    second_token = setup.second_token
    if (
        isinstance(second_claimed_by, str)
        and second_claimed_by
        and isinstance(second_token, str)
        and second_token
    ):
        try:
            provider.complete(
                setup.first_id,
                claimed_by=second_claimed_by,
                claim_token=second_token,
            )
        except QueueLeaseLostError:
            raise _Violation(
                "fail with a superseded claim ended the current claim "
                "(complete with the current claim raised QueueLeaseLostError)"
            ) from None


def _require_claim_ended(
    provider: QueueProvider, item_id: str, claimed_by: str, claim_token: str, after: str
) -> None:
    try:
        provider.renew_lease(item_id, claimed_by=claimed_by, claim_token=claim_token)
    except QueueLeaseLostError:
        return
    except MemoryError:
        raise
    except Exception as exc:
        detail = (
            f"renew_lease after {after} raised {type(exc).__name__}: "
            f"{' '.join(str(exc).split())}"
        )
        raise _Violation(detail) from None
    raise _Violation(f"item still renewable after {after} (claim not ended)")


def _case_settle_complete(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    item_id, claimed_by, claim_token = item.id, item.claimed_by, item.claim_token
    provider.complete(item_id, claimed_by=claimed_by, claim_token=claim_token)
    if provider.next_item(_WORKER_A) is not None:
        raise _Violation("next_item returned an item after complete settled it")
    _require_claim_ended(provider, item_id, claimed_by, claim_token, "complete")


def _case_settle_fail_no_retry(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    item_id, claimed_by, claim_token = item.id, item.claimed_by, item.claim_token
    outcome = provider.fail(
        item_id, retry=False, claimed_by=claimed_by, claim_token=claim_token
    )
    if outcome not in (QueueAttemptOutcome.FAILED, None):
        raise _Violation(
            "fail(retry=False) returned an outcome other than FAILED or None"
        )
    if provider.next_item(_WORKER_A) is not None:
        raise _Violation("next_item returned an item after fail(retry=False) settled it")
    _require_claim_ended(provider, item_id, claimed_by, claim_token, "fail(retry=False)")


def _case_settle_fail_retry(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    _delivered, outcome = _redeliver(provider, item)
    if outcome not in (QueueAttemptOutcome.RETRY_SCHEDULED, None):
        raise _Violation(
            "fail(retry=True) returned an outcome other than RETRY_SCHEDULED or None"
        )


def _case_repeat_complete(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    item_id, claimed_by, claim_token = item.id, item.claimed_by, item.claim_token
    provider.complete(item_id, claimed_by=claimed_by, claim_token=claim_token)
    _call_must_succeed(
        "second complete",
        lambda: provider.complete(
            item_id, claimed_by=claimed_by, claim_token=claim_token
        ),
    )


def _repeat_fail(provider: QueueProvider, retry: bool) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    item_id, claimed_by, claim_token = item.id, item.claimed_by, item.claim_token
    first_outcome = provider.fail(
        item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
    )
    second_outcome = _call_must_succeed(
        f"second fail(retry={retry})",
        lambda: provider.fail(
            item_id, retry=retry, claimed_by=claimed_by, claim_token=claim_token
        ),
    )
    if second_outcome != first_outcome:
        raise _Violation(
            f"second fail(retry={retry}) returned a different outcome than the first"
        )


def _case_repeat_fail_no_retry(provider: QueueProvider) -> None:
    _repeat_fail(provider, False)


def _case_repeat_fail_retry(provider: QueueProvider) -> None:
    _repeat_fail(provider, True)


def _due_probe(provider: QueueProvider) -> object:
    return getattr(provider, "has_due_item")()


def _case_due_probe_empty_queue(provider: QueueProvider) -> None:
    result = _due_probe(provider)
    if result is not False:
        raise _Violation(
            f"has_due_item returned {result!r} on an empty provider, expected False"
        )


def _case_due_probe_pending_item(provider: QueueProvider) -> None:
    provider.add(
        QueueItem(reference="rpacore-conformance-1", payload={"conformance": 1})
    )
    result = _due_probe(provider)
    if result is not True:
        raise _Violation(
            f"has_due_item returned {result!r} with a pending item, expected True"
        )
    if provider.next_item(_WORKER_A) is None:
        raise _Violation(
            "next_item returned None after has_due_item returned True "
            "with a pending item (probe took the item)"
        )


def _case_due_probe_claimed_item(provider: QueueProvider) -> None:
    item = _claim_first(provider, 1, _WORKER_A)
    result = _due_probe(provider)
    if result is not False:
        raise _Violation(
            f"has_due_item returned {result!r} while the only item is "
            "claimed, expected False"
        )
    _call_must_succeed(
        "renew_lease",
        lambda: provider.renew_lease(
            item.id, claimed_by=item.claimed_by, claim_token=item.claim_token
        ),
    )


def _case_due_probe_claimed_and_pending(provider: QueueProvider) -> None:
    _claim_first(provider, 1, _WORKER_A)
    pending = QueueItem(
        reference="rpacore-conformance-2", payload={"conformance": 2}
    )
    pending_id = pending.id
    provider.add(pending)
    result = _due_probe(provider)
    if result is not True:
        raise _Violation(
            f"has_due_item returned {result!r} with one item claimed and "
            "another awaiting delivery, expected True"
        )
    delivered = provider.next_item(_WORKER_A)
    if delivered is None:
        raise _Violation(
            "next_item returned None after has_due_item with one item claimed "
            "and another awaiting delivery"
        )
    if getattr(delivered, "id", None) != pending_id:
        raise _Violation(
            "next_item delivered a different item after has_due_item with one "
            "item claimed and another awaiting delivery"
        )


def _case_due_probe_delayed_item(provider: QueueProvider) -> None:
    provider.add(
        QueueItem(
            reference="rpacore-conformance-1",
            payload={"conformance": 1},
            available_at=datetime(2100, 1, 1, tzinfo=timezone.utc),
        )
    )
    result = _due_probe(provider)
    delivered = provider.next_item(_WORKER_A)
    if delivered is not None:
        if result is not True:
            raise _Violation(
                f"has_due_item returned {result!r} for a delayed item that "
                "next_item delivered, expected True (probe must agree with next_item)"
            )
    elif result is not False:
        raise _Violation(
            f"has_due_item returned {result!r} for a delayed item that "
            "next_item did not deliver, expected False "
            "(probe must agree with next_item)"
        )


@dataclass(frozen=True)
class _Case:
    obligation: str
    label: str
    run: Callable[[QueueProvider], None]
    needs: str = "always"


_CASES: tuple[_Case, ...] = (
    _Case("claim", "empty queue", _case_empty_queue),
    _Case("claim", "first delivery", _case_first_delivery),
    _Case("exclusive-claim", "claimed item", _case_exclusive_claim),
    _Case("renew-current", "current claim", _case_renew_current),
    _Case("new-claim-token", "redelivery", _case_new_claim_token),
    _Case("binding-kept", "bound, then redelivered", _case_binding_kept),
    _Case("binding-kept", "binding replaced", _case_binding_replaced),
    _Case("binding-per-item", "two items", _case_binding_per_item),
    _Case("stale-claim-refused", "bind_transaction", _case_stale_bind_transaction),
    _Case("stale-claim-refused", "renew_lease", _case_stale_renew_lease),
    _Case("stale-claim-refused", "complete", _case_stale_complete),
    _Case("stale-claim-refused", "fail", _case_stale_fail),
    _Case("settle", "complete", _case_settle_complete),
    _Case("settle", "fail(retry=False)", _case_settle_fail_no_retry),
    _Case("settle", "fail(retry=True)", _case_settle_fail_retry),
    _Case("repeat-settle", "complete", _case_repeat_complete, "local_checkpoints"),
    _Case(
        "repeat-settle",
        "fail(retry=False)",
        _case_repeat_fail_no_retry,
        "local_checkpoints",
    ),
    _Case(
        "repeat-settle",
        "fail(retry=True)",
        _case_repeat_fail_retry,
        "local_checkpoints",
    ),
    _Case("due-probe", "empty queue", _case_due_probe_empty_queue, "has_due_item"),
    _Case("due-probe", "pending item", _case_due_probe_pending_item, "has_due_item"),
    _Case("due-probe", "claimed item", _case_due_probe_claimed_item, "has_due_item"),
    _Case(
        "due-probe",
        "claimed and pending",
        _case_due_probe_claimed_and_pending,
        "has_due_item",
    ),
    _Case("due-probe", "delayed item", _case_due_probe_delayed_item, "has_due_item"),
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
