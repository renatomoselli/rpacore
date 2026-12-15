"""Conformance kit for custom queue providers."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal, NamedTuple, TypeGuard, TypeVar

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


class _Claim(NamedTuple):
    """A delivered claim, copied so a provider that mutates its item cannot change it."""

    item_id: str
    claimed_by: str
    claim_token: str


def _describe_error(exc: BaseException) -> str:
    """``<Type>: <message>``, with whitespace collapsed so it stays on one line."""
    return f"{type(exc).__name__}: {' '.join(str(exc).split())}"


_CallResult = TypeVar("_CallResult")


def _call_must_succeed(
    description: str, call: Callable[[], _CallResult]
) -> _CallResult:
    try:
        return call()
    except MemoryError:
        raise
    except Exception as exc:
        raise _Violation(f"{description} raised {_describe_error(exc)}") from None


def _require_lease_lost(call: Callable[[], object], violation: str) -> None:
    """Pass when ``call`` raises ``QueueLeaseLostError``; any return is ``violation``."""
    try:
        call()
    except QueueLeaseLostError:
        return
    raise _Violation(violation)


def _new_item(
    n: int, available_at: datetime | None = None, fresh_attempt: bool = False
) -> QueueItem:
    return QueueItem(
        reference=f"rpacore-conformance-{n}",
        payload={"conformance": n},
        available_at=available_at,
        fresh_attempt=fresh_attempt,
    )


def _deliver_added(
    provider: QueueProvider,
    item: QueueItem,
    worker: str,
    *,
    broken: Callable[[str], _Violation],
    flagged: bool = False,
) -> tuple[_Claim, QueueItem]:
    """Add ``item`` and claim it as ``worker``; a bad delivery raises ``broken(detail)``."""
    kind = "flagged" if flagged else "first"
    expected = (item.id, item.reference, dict(item.payload))
    provider.add(item)
    delivered = provider.next_item(worker)
    if delivered is None:
        pending = "flagged pending" if flagged else "pending"
        raise broken(f"next_item returned None for a {pending} item")
    actual = (
        getattr(delivered, "id", None),
        getattr(delivered, "reference", None),
        getattr(delivered, "payload", None),
    )
    if actual != expected:
        raise broken(
            "next_item delivered a different item than the one added "
            "(id, reference or payload differs)"
        )
    token = getattr(delivered, "claim_token", None)
    if not isinstance(token, str) or not token:
        raise broken(f"{kind} delivery claim_token is not a non-empty str")
    if getattr(delivered, "transaction_id", ""):
        raise broken(f"{kind} delivery transaction_id is non-empty")
    return _Claim(delivered.id, delivered.claimed_by, token), delivered


def _claim_first(provider: QueueProvider, n: int, worker: str) -> _Claim:
    """Add item ``n`` and claim it; a bad delivery is a ``claim`` violation."""

    def broken(detail: str) -> _Violation:
        return _Violation(detail, obligation="claim", label="first delivery")

    claim, _delivered = _deliver_added(provider, _new_item(n), worker, broken=broken)
    return claim


def _redeliver(
    provider: QueueProvider, claim: _Claim
) -> tuple[QueueItem, QueueAttemptOutcome | None]:
    """``fail(retry=True)`` the claim, then claim the item again with the same worker.

    A missing or different delivery is a ``settle`` violation, since a correct
    provider with a retry delay also lands here.
    """
    outcome = provider.fail(
        claim.item_id,
        retry=True,
        claimed_by=claim.claimed_by,
        claim_token=claim.claim_token,
    )
    delivered = provider.next_item(claim.claimed_by)
    if delivered is None:
        problem = "next_item returned None after fail(retry=True)"
    elif getattr(delivered, "id", None) != claim.item_id:
        problem = "next_item returned a different item after fail(retry=True)"
    else:
        return delivered, outcome
    raise _Violation(
        f"{problem}; the factory's provider must redeliver at once",
        obligation="settle",
        label="fail(retry=True)",
    )


def _case_empty_queue(provider: QueueProvider) -> None:
    if provider.next_item(_WORKER_A) is not None:
        raise _Violation(
            "next_item returned an item on an empty provider (provider was not empty)"
        )


def _case_first_delivery(provider: QueueProvider) -> None:
    _claim_first(provider, 1, _WORKER_A)


def _case_exclusive_claim(provider: QueueProvider) -> None:
    # Both the claiming worker and another one must be refused: several
    # processes on one host share the default worker id.
    _claim_first(provider, 1, _WORKER_A)
    if (
        provider.next_item(_WORKER_A) is not None
        or provider.next_item(_WORKER_B) is not None
    ):
        raise _Violation("next_item returned an item that is still claimed")


def _case_renew_current(provider: QueueProvider) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)
    _call_must_succeed(
        "renew_lease",
        lambda: provider.renew_lease(
            claim.item_id, claimed_by=claim.claimed_by, claim_token=claim.claim_token
        ),
    )


def _case_new_claim_token(provider: QueueProvider) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)
    delivered, _outcome = _redeliver(provider, claim)
    token = getattr(delivered, "claim_token", None)
    if not isinstance(token, str) or not token or token == claim.claim_token:
        raise _Violation(
            "redelivered claim_token is empty or equal to the first claim's token"
        )


def _bind(provider: QueueProvider, claim: _Claim) -> str:
    transaction_id = uuid.uuid4().hex
    provider.bind_transaction(
        claim.item_id,
        transaction_id,
        claimed_by=claim.claimed_by,
        claim_token=claim.claim_token,
    )
    return transaction_id


def _case_binding_kept(provider: QueueProvider) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)
    bound = _bind(provider, claim)
    delivered, _outcome = _redeliver(provider, claim)
    if getattr(delivered, "transaction_id", None) != bound:
        raise _Violation("redelivered transaction_id is not the bound transaction_id")


def _case_binding_replaced(provider: QueueProvider) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)
    _bind(provider, claim)
    replacement = _bind(provider, claim)
    delivered, _outcome = _redeliver(provider, claim)
    if getattr(delivered, "transaction_id", None) != replacement:
        raise _Violation(
            "redelivered transaction_id is not the last bound transaction_id"
        )


def _case_binding_per_item(provider: QueueProvider) -> None:
    claim_a = _claim_first(provider, 1, _WORKER_A)
    claim_b = _claim_first(provider, 2, _WORKER_B)
    bound_a = _bind(provider, claim_a)
    bound_b = _bind(provider, claim_b)
    redelivered_a, _outcome = _redeliver(provider, claim_a)
    redelivered_b, _outcome = _redeliver(provider, claim_b)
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
    stale: _Claim
    stale_outcome: QueueAttemptOutcome | None
    current_claimed_by: object
    current_token: object


def _superseded_claim(provider: QueueProvider) -> _SupersededClaim | None:
    """Claim an item, then redeliver it so the first claim is superseded.

    Returns ``None`` when the redelivery kept the same token: there is no
    superseded claim to judge, and the new-claim-token case reports that defect.
    """
    stale = _claim_first(provider, 1, _WORKER_A)
    current, stale_outcome = _redeliver(provider, stale)
    current_token: object = getattr(current, "claim_token", None)
    if current_token == stale.claim_token:
        return None
    return _SupersededClaim(
        stale=stale,
        stale_outcome=stale_outcome,
        current_claimed_by=getattr(current, "claimed_by", None),
        current_token=current_token,
    )


def _stale_refused(method: str) -> str:
    return (
        f"{method} returned without raising QueueLeaseLostError for a superseded claim"
    )


def _case_stale_bind_transaction(provider: QueueProvider) -> None:
    setup = _superseded_claim(provider)
    if setup is None:
        return
    stale = setup.stale
    _require_lease_lost(
        lambda: provider.bind_transaction(
            stale.item_id,
            uuid.uuid4().hex,
            claimed_by=stale.claimed_by,
            claim_token=stale.claim_token,
        ),
        _stale_refused("bind_transaction"),
    )


def _case_stale_renew_lease(provider: QueueProvider) -> None:
    setup = _superseded_claim(provider)
    if setup is None:
        return
    stale = setup.stale
    _require_lease_lost(
        lambda: provider.renew_lease(
            stale.item_id, claimed_by=stale.claimed_by, claim_token=stale.claim_token
        ),
        _stale_refused("renew_lease"),
    )


def _case_stale_complete(provider: QueueProvider) -> None:
    # Unlike fail, complete has no repeat allowance here: a returning complete
    # would tell a stale worker that its retried item succeeded.
    setup = _superseded_claim(provider)
    if setup is None:
        return
    stale = setup.stale
    _require_lease_lost(
        lambda: provider.complete(
            stale.item_id, claimed_by=stale.claimed_by, claim_token=stale.claim_token
        ),
        _stale_refused("complete"),
    )


def _case_stale_fail(provider: QueueProvider) -> None:
    # The first claim was settled by fail(retry=True), so a second fail with it
    # is a repeat of that settle: it may raise QueueLeaseLostError or return
    # the stored outcome, but must leave the current claim alone.
    setup = _superseded_claim(provider)
    if setup is None:
        return
    stale = setup.stale
    try:
        outcome = provider.fail(
            stale.item_id,
            retry=True,
            claimed_by=stale.claimed_by,
            claim_token=stale.claim_token,
        )
    except QueueLeaseLostError:
        pass
    else:
        if outcome != setup.stale_outcome:
            raise _Violation(
                "fail returned an outcome other than the first claim's "
                "settled outcome for a superseded claim"
            )
    # The closing complete needs a usable current claim; when redelivery
    # carried an invalid one, new-claim-token already reports that defect.
    current_claimed_by = setup.current_claimed_by
    current_token = setup.current_token
    if not (
        isinstance(current_claimed_by, str)
        and current_claimed_by
        and isinstance(current_token, str)
        and current_token
    ):
        return
    try:
        provider.complete(
            stale.item_id, claimed_by=current_claimed_by, claim_token=current_token
        )
    except QueueLeaseLostError:
        raise _Violation(
            "fail with a superseded claim ended the current claim "
            "(complete with the current claim raised QueueLeaseLostError)"
        ) from None


def _require_claim_ended(provider: QueueProvider, claim: _Claim, after: str) -> None:
    """A settled claim is no longer current, so renewing it must be refused."""
    _require_lease_lost(
        lambda: provider.renew_lease(
            claim.item_id, claimed_by=claim.claimed_by, claim_token=claim.claim_token
        ),
        f"item still renewable after {after} (claim not ended)",
    )


def _case_settle_complete(provider: QueueProvider) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)
    provider.complete(
        claim.item_id, claimed_by=claim.claimed_by, claim_token=claim.claim_token
    )
    if provider.next_item(_WORKER_A) is not None:
        raise _Violation("next_item returned an item after complete settled it")
    _require_claim_ended(provider, claim, "complete")


def _case_settle_fail_no_retry(provider: QueueProvider) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)
    outcome = provider.fail(
        claim.item_id,
        retry=False,
        claimed_by=claim.claimed_by,
        claim_token=claim.claim_token,
    )
    if outcome not in (QueueAttemptOutcome.FAILED, None):
        raise _Violation(
            "fail(retry=False) returned an outcome other than FAILED or None"
        )
    if provider.next_item(_WORKER_A) is not None:
        raise _Violation(
            "next_item returned an item after fail(retry=False) settled it"
        )
    _require_claim_ended(provider, claim, "fail(retry=False)")


def _case_settle_fail_retry(provider: QueueProvider) -> None:
    # None is accepted: a provider may not be able to attest the outcome.
    claim = _claim_first(provider, 1, _WORKER_A)
    _delivered, outcome = _redeliver(provider, claim)
    if outcome not in (QueueAttemptOutcome.RETRY_SCHEDULED, None):
        raise _Violation(
            "fail(retry=True) returned an outcome other than RETRY_SCHEDULED or None"
        )


def _case_repeat_complete(provider: QueueProvider) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)

    def complete() -> None:
        provider.complete(
            claim.item_id, claimed_by=claim.claimed_by, claim_token=claim.claim_token
        )

    complete()
    _call_must_succeed("second complete", complete)


def _repeat_fail(provider: QueueProvider, retry: bool) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)

    def fail() -> QueueAttemptOutcome | None:
        return provider.fail(
            claim.item_id,
            retry=retry,
            claimed_by=claim.claimed_by,
            claim_token=claim.claim_token,
        )

    first_outcome = fail()
    second_outcome = _call_must_succeed(f"second fail(retry={retry})", fail)
    if second_outcome != first_outcome:
        raise _Violation(
            f"second fail(retry={retry}) returned a different outcome than the first"
        )


def _case_repeat_fail_no_retry(provider: QueueProvider) -> None:
    _repeat_fail(provider, False)


def _case_repeat_fail_retry(provider: QueueProvider) -> None:
    _repeat_fail(provider, True)


def _due_probe(provider: QueueProvider) -> object:
    # has_due_item is optional and not part of the QueueProvider protocol.
    return getattr(provider, "has_due_item")()


def _case_due_probe_empty_queue(provider: QueueProvider) -> None:
    result = _due_probe(provider)
    if result is not False:
        raise _Violation(
            f"has_due_item returned {result!r} on an empty provider, expected False"
        )


def _case_due_probe_pending_item(provider: QueueProvider) -> None:
    provider.add(_new_item(1))
    result = _due_probe(provider)
    if result is not True:
        raise _Violation(
            f"has_due_item returned {result!r} with a pending item, expected True"
        )
    # Delivery already worked in the claim cases, so None here means the
    # probe took the item.
    if provider.next_item(_WORKER_A) is None:
        raise _Violation(
            "next_item returned None after has_due_item returned True "
            "with a pending item (probe took the item)"
        )


def _case_due_probe_claimed_item(provider: QueueProvider) -> None:
    claim = _claim_first(provider, 1, _WORKER_A)
    result = _due_probe(provider)
    if result is not False:
        raise _Violation(
            f"has_due_item returned {result!r} while the only item is "
            "claimed, expected False"
        )
    _call_must_succeed(
        "renew_lease",
        lambda: provider.renew_lease(
            claim.item_id, claimed_by=claim.claimed_by, claim_token=claim.claim_token
        ),
    )


def _case_due_probe_claimed_and_pending(provider: QueueProvider) -> None:
    _claim_first(provider, 1, _WORKER_A)
    pending = _new_item(2)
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
    # A fixed far-future date, so the kit reads no clock. The probe must agree
    # with next_item; a provider that ignores available_at in both passes.
    provider.add(_new_item(1, available_at=datetime(2100, 1, 1, tzinfo=timezone.utc)))
    result = _due_probe(provider)
    delivered = provider.next_item(_WORKER_A) is not None
    if result is not delivered:
        what = "delivered" if delivered else "did not deliver"
        raise _Violation(
            f"has_due_item returned {result!r} for a delayed item that "
            f"next_item {what}, expected {delivered} "
            "(probe must agree with next_item)"
        )


def _next_due_at(provider: QueueProvider) -> object:
    # next_due_at is optional and not part of the QueueProvider protocol.
    return getattr(provider, "next_due_at")()


def _is_aware_datetime(value: object) -> TypeGuard[datetime]:
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() is not None
    )


def _case_due_time_empty_queue(provider: QueueProvider) -> None:
    result = _next_due_at(provider)
    if result is not None:
        raise _Violation(
            f"next_due_at returned {result!r} on an empty provider, expected None"
        )


def _aware_next_due_at(provider: QueueProvider, context: str) -> datetime:
    result = _next_due_at(provider)
    if not _is_aware_datetime(result):
        raise _Violation(f"next_due_at returned {result!r} {context}")
    return result


def _case_due_time_pending_item(provider: QueueProvider) -> None:
    provider.add(_new_item(1))
    _aware_next_due_at(
        provider, "with a pending item, expected an aware datetime"
    )
    # Delivery already worked in the claim cases, so None here means the
    # probe took the item.
    if provider.next_item(_WORKER_A) is None:
        raise _Violation(
            "next_item returned None after next_due_at "
            "with a pending item (probe took the item)"
        )


def _case_due_time_delayed_item(provider: QueueProvider) -> None:
    # A fixed far-future date, so the kit reads no clock.
    delayed = datetime(2100, 1, 1, tzinfo=timezone.utc)
    provider.add(_new_item(1, available_at=delayed))
    result = _aware_next_due_at(
        provider,
        "for a delayed item, expected an aware datetime not later "
        "than its available_at",
    )
    if result > delayed:
        raise _Violation(
            f"next_due_at returned {result!r} for a delayed item, "
            "expected a time not later than its available_at"
        )


def _case_due_time_delayed_and_pending(provider: QueueProvider) -> None:
    delayed = datetime(2100, 1, 1, tzinfo=timezone.utc)
    provider.add(_new_item(1, available_at=delayed))
    provider.add(_new_item(2))
    result = _aware_next_due_at(
        provider,
        "with a delayed item plus a due item, expected an aware "
        "datetime not later than the delayed item's available_at",
    )
    if result > delayed:
        raise _Violation(
            f"next_due_at returned {result!r} with a delayed item plus "
            "a due item, expected a time not later than "
            "the delayed item's available_at"
        )


def _case_due_time_never_naive(provider: QueueProvider) -> None:
    provider.add(_new_item(1))
    provider.add(_new_item(2))
    _aware_next_due_at(
        provider,
        "with pending items, expected an aware datetime "
        "(result must never be naive)",
    )


def _claim_flagged(provider: QueueProvider) -> tuple[_Claim, QueueItem]:
    """Add a flagged item and claim it; the flag itself is judged by the caller."""
    return _deliver_added(
        provider,
        _new_item(1, fresh_attempt=True),
        _WORKER_A,
        broken=_Violation,
        flagged=True,
    )


def _consume_fresh(provider: QueueProvider, claim: _Claim) -> None:
    # consume_fresh_attempt is optional and not part of the QueueProvider protocol.
    getattr(provider, "consume_fresh_attempt")(
        claim.item_id, claimed_by=claim.claimed_by, claim_token=claim.claim_token
    )


def _case_fresh_added_flag_delivered(provider: QueueProvider) -> None:
    _claim, delivered = _claim_flagged(provider)
    if not getattr(delivered, "fresh_attempt", False):
        raise _Violation(
            "next_item delivered an added flagged item without fresh_attempt set"
        )


def _case_fresh_flag_survives_retry_without_consume(provider: QueueProvider) -> None:
    claim, _delivered = _claim_flagged(provider)
    delivered, _outcome = _redeliver(provider, claim)
    if not getattr(delivered, "fresh_attempt", False):
        raise _Violation(
            "redelivered fresh_attempt is not set after fail(retry=True) "
            "without consuming it"
        )


def _case_fresh_consume_clears_for_current_claim(provider: QueueProvider) -> None:
    claim, _delivered = _claim_flagged(provider)
    _call_must_succeed(
        "consume_fresh_attempt", lambda: _consume_fresh(provider, claim)
    )
    delivered, _outcome = _redeliver(provider, claim)
    if getattr(delivered, "fresh_attempt", False):
        raise _Violation(
            "redelivered fresh_attempt is still set after consuming it "
            "with the current claim"
        )


def _case_fresh_repeated_consume_succeeds(provider: QueueProvider) -> None:
    claim, _delivered = _claim_flagged(provider)
    _call_must_succeed(
        "first consume_fresh_attempt", lambda: _consume_fresh(provider, claim)
    )
    _call_must_succeed(
        "second consume_fresh_attempt", lambda: _consume_fresh(provider, claim)
    )


def _case_fresh_superseded_claim_refused(provider: QueueProvider) -> None:
    stale, _delivered = _claim_flagged(provider)
    current, _outcome = _redeliver(provider, stale)
    if getattr(current, "claim_token", None) == stale.claim_token:
        return
    _require_lease_lost(
        lambda: _consume_fresh(provider, stale),
        _stale_refused("consume_fresh_attempt"),
    )


@dataclass(frozen=True)
class _Case:
    obligation: str
    label: str
    run: Callable[[QueueProvider], None]
    needs: Literal[
        "always",
        "local_checkpoints",
        "has_due_item",
        "next_due_at",
        "consume_fresh_attempt",
    ] = "always"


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
    _Case(
        "fresh-attempt",
        "added flag delivered",
        _case_fresh_added_flag_delivered,
        "consume_fresh_attempt",
    ),
    _Case(
        "fresh-attempt",
        "flag survives retry without consume",
        _case_fresh_flag_survives_retry_without_consume,
        "consume_fresh_attempt",
    ),
    _Case(
        "fresh-attempt",
        "consume clears for current claim",
        _case_fresh_consume_clears_for_current_claim,
        "consume_fresh_attempt",
    ),
    _Case(
        "fresh-attempt",
        "repeated consume succeeds",
        _case_fresh_repeated_consume_succeeds,
        "consume_fresh_attempt",
    ),
    _Case(
        "fresh-attempt",
        "superseded claim refused",
        _case_fresh_superseded_claim_refused,
        "consume_fresh_attempt",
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
    _Case("due-time", "empty queue", _case_due_time_empty_queue, "next_due_at"),
    _Case("due-time", "pending item", _case_due_time_pending_item, "next_due_at"),
    _Case("due-time", "delayed item", _case_due_time_delayed_item, "next_due_at"),
    _Case(
        "due-time",
        "delayed plus due item",
        _case_due_time_delayed_and_pending,
        "next_due_at",
    ),
    _Case("due-time", "never naive", _case_due_time_never_naive, "next_due_at"),
)


def _failure_message(lines: list[str]) -> str:
    return (
        f"queue provider broke {len(lines)} conformance obligation(s):\n"
        + "\n".join(lines)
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
    missing = [name for name in _METHODS if not callable(getattr(provider, name, None))]
    if missing:
        raise AssertionError(
            _failure_message([f"methods: missing {', '.join(missing)}"])
        )
    has_due_probe = callable(getattr(provider, "has_due_item", None))
    has_next_due_at = callable(getattr(provider, "next_due_at", None))
    has_consume_fresh = callable(getattr(provider, "consume_fresh_attempt", None))

    # obligation -> "<label>: <detail>" entries, in first-failure order.
    failures: dict[str, list[str]] = {}
    for case in _CASES:
        if case.needs == "local_checkpoints" and not local_checkpoints:
            continue
        # A provider that does not deliver gives no way to judge its probe;
        # the claim cases run first.
        if case.needs == "has_due_item" and (not has_due_probe or "claim" in failures):
            continue
        if case.needs == "next_due_at" and (
            not has_next_due_at or "claim" in failures
        ):
            continue
        if case.needs == "consume_fresh_attempt" and (
            not has_consume_fresh or "claim" in failures
        ):
            continue
        case_provider = make_provider()
        try:
            case.run(case_provider)
        except _Violation as exc:
            obligation = exc.obligation or case.obligation
            entry = f"{exc.label or case.label}: {exc.detail}"
        except MemoryError:
            raise
        except Exception as exc:
            obligation = case.obligation
            entry = f"{case.label}: unexpected {_describe_error(exc)}"
        else:
            continue
        # Several cases can meet the same missing delivery; report it once.
        entries = failures.setdefault(obligation, [])
        if entry not in entries:
            entries.append(entry)

    if failures:
        raise AssertionError(
            _failure_message(
                [
                    f"{obligation}: {'; '.join(entries)}"
                    for obligation, entries in failures.items()
                ]
            )
        )
