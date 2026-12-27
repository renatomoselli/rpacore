# Extension Points

This page lists the hooks an application can supply to rpacore. Each hook is
explicit Python supplied by your code; there is no generic event bus. See the
[Extension and Event API Decision](durability.md#extension-and-event-api-decision)
for why that surface stays narrow.

An external scheduler or orchestrator can drive rpacore without rpacore owning
that scheduling process: work is enqueued through a queue provider, and a
worker process invokes `run_queue_loop` again when it is next started. One
invocation drains the items that are currently eligible and returns; it does
not wait in-process for delayed items. `run_queue_worker` is the waiting
counterpart: one call keeps claiming items as they are added and as delayed
retries fall due, until a stop condition ends the run.

## Custom queue providers

`QueueProvider` is the protocol a queue backend implements, and `SqliteQueue`
is the shipped implementation. The runner calls it while draining a queue:
`next_item` claims work, `bind_transaction` and `renew_lease` maintain the
claim, and `complete` or `fail` settles it. An application, or an external
scheduler or orchestrator on its behalf, can also call `add` to enqueue work
for a worker to claim later.

The provider owns errors raised by its own methods, including retries for its
own transport. How the runner treats those errors is documented in the
[Runner Failure Policy](durability.md#runner-failure-policy) and, for local
checkpoints, in
[Custom Queue Providers with Local Checkpoints](durability.md#custom-queue-providers-with-local-checkpoints).
That section states the provider obligations; this page does not restate them.

One rule holds for every provider: the runner refuses a bound transaction
recorded as another item's and fails that item without retry. A transaction
with no recorded owner is resumed. See
[how to recover](durability.md#custom-queue-providers-with-local-checkpoints):
fix the binding, then `requeue` the original item if it failed, or add a new
item without a `transaction_id`. Requeueing the refused item fails again.

The worker id passed to `next_item` comes back as `claimed_by` on the
delivered item. The runner then passes that `claimed_by`, together with the
item's `claim_token`, to every later provider call for that claim.

A provider may expose a `lease_timeout` attribute, in seconds, to say how long
a claim is kept; see the
[lease timing](durability.md#lease-timing) guidance. The conformance kit does
not test lease expiry or concurrency, and it cannot move a provider's clock.

### Optional `next_due_at`

A provider may define `next_due_at(self) -> datetime | None`. It is read-only,
like `has_due_item` below: it must not claim an item, change any claim token,
or change any lease. It returns an aware UTC `datetime`, or `None` when no
item is pending or in progress. The result must never be later than the
moment `next_item` would next deliver or reclaim an item: the earliest
pending item's `available_at`, or the first moment an in-progress item's lease
becomes reclaimable under `next_item`'s stale rule, whichever comes first —
and a time not later than now when an item is already due.

The conformance kit checks this contract as its `due-time` obligation, but
only when the provider offers the method; where it is absent the kit skips
those cases without reporting a failure. The `due-time` cases cover an empty
provider (`None`), a pending item (an aware datetime, and `next_item` still
delivers afterwards, so the probe took nothing), a delayed item and a delayed
item beside a due one (never later than the delayed item's `available_at`),
and a result that is never naive. The kit reads no clock — it uses a fixed
far-future delayed item — so it cannot catch a future time returned for an
item that is due now; a provider must still keep that case honest, because
the worker trusts the answer.

### Optional `has_due_item`

A provider may define `has_due_item(self) -> bool`. It returns `True` exactly
when `next_item` would deliver an item if called now, and `False` otherwise,
judged by the row states it reads: a pending item whose `available_at` is
`None` or not later than the queue clock's now counts, and a stale
in-progress item counts only when `retry_delay` is 0, the item is stale
under `next_item`'s rule, and its `retry_count` is below `max_retries` (retry
budget left). A delayed item that `next_item` would not yet deliver therefore
does not count. The probe is read-only: it must not claim an item, change any
claim token, or change any lease, and it loads no payload — a due pending
item whose payload `next_item` would quarantine still counts as due, because
`next_item` quarantines it rather than skipping it. It returns a `bool`.

Both probes are optional. `SqliteQueue` implements both `next_due_at` and
`has_due_item` read-only, so an idle worker on it takes no write lock until
work is due. `run_queue_worker` calls `next_due_at` when the provider offers
it (before each claim, and again after a claim that delivered nothing), else
`has_due_item` when offered (claiming on its first poll, whenever the probe
reports due work, and once every `lease_timeout` seconds — 30 seconds when
the provider exposes none — so expired leases are reclaimed), else
`next_item` on every poll. `run_queue_loop` calls neither probe. The conformance kit checks `has_due_item` only when present.

### Signal recipe for `run_queue_worker`

rpacore installs no signal handler: importing rpacore and running
`run_queue_worker` leave the handlers for `SIGINT`, `SIGTERM` and (where it
exists) `SIGBREAK` unchanged. An application that wants Ctrl+C, Ctrl+Break
or SIGTERM to stop an idle worker can install its own handlers, set a
`stop_event` from them, and restore the previous handlers when the run
returns:

<!-- recipe-file: worker_signals.py -->
```python
import signal
import threading

from rpacore import QueueWorkerSummary, run_queue_worker


def run_until_signalled(*args, **kwargs) -> QueueWorkerSummary:
    stop_event = kwargs.pop("stop_event", None)
    if stop_event is None:
        stop_event = threading.Event()

    def _signal_handler(signum, frame):
        stop_event.set()

    previous_handlers = {}
    try:
        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            signum = getattr(signal, name, None)
            if signum is None:
                continue
            previous_handlers[signum] = signal.signal(signum, _signal_handler)
        return run_queue_worker(*args, stop_event=stop_event, **kwargs)
    finally:
        for signum, previous_handler in previous_handlers.items():
            signal.signal(signum, previous_handler)
```

Call `run_until_signalled` in the main thread: only the main thread can
install signal handlers. On Windows, Ctrl+Break delivery arrives as
`CTRL_BREAK_EVENT` and reaches the `SIGBREAK` handler; on POSIX, termination
arrives as `SIGTERM`. Pass your own `stop_event` if you already have
one; otherwise the recipe creates one.

### Optional `consume_fresh_attempt`

A provider that stores the `fresh_attempt` flag on its items may define
`consume_fresh_attempt(item_id, *, claimed_by, claim_token) -> None`. The flag
marks an item that an operator returned to pending for a fresh attempt; in a
`run_queue_loop` run with `transaction_db_path`, the runner resumes the item's
bound transaction with its business-failed step and the steps that failure
skipped set to pending, so each of them executes once. After the local save of
the `transaction_started` checkpoint, and before the first step starts, the
runner calls `consume_fresh_attempt` once for that attempt with the delivered
item's `claimed_by` and `claim_token`, under the attempt's operation lock.
Consuming must clear the item's flag for that claim. A repeated call with the
same current claim succeeds; a call with a superseded (stale) claim raises
`QueueLeaseLostError` and leaves the flag set.

The runner applies a fixed error policy to the call: `QueueLeaseLostError` and
`TransactionFenceError` take the existing lease-lost path, `MemoryError`
propagates unwrapped, and any other `Exception` fails the item with retry
before any step starts. `SqliteQueue` clears the flag inside its fenced
checkpoint commit instead, and the runner never calls the method on it; the
method exists on `SqliteQueue` for the conformance kit and direct callers.

The method is optional. A provider without a callable `consume_fresh_attempt`
keeps working: the runner resumes with the configured
`retry_business_failures` policy, logs `queue_fresh_attempt_ignored`, and
ignores the flag. The conformance kit checks the `fresh-attempt` obligation
only when the provider offers the method: an added flagged item is delivered
flagged, the flag survives a retry that does not consume it, consuming with
the current claim clears it for the next delivery, a repeated consume with
the same claim succeeds, and a consume with a superseded claim raises
`QueueLeaseLostError`. Where the method is absent, or the kit's claim cases
already failed, the kit skips the `fresh-attempt` cases without reporting a
failure.

### Checking a provider with the conformance kit

Run `rpacore.testing.check_queue_provider` against your provider before using
it for real work:

```python
from rpacore.testing import check_queue_provider


def make_provider():
    return MyQueue(...)  # a new, empty provider on every call


def test_queue_provider_conformance():
    check_queue_provider(make_provider)
```

Each factory call must return a new, empty provider that allows at least one
retry, redelivers a retried item at once, and keeps a claim for at least 30
seconds.

By default the kit also checks that a repeated settle with the token that
settled an item returns the stored outcome. Providers such as `SqliteQueue`
that refuse a repeated settle instead need `local_checkpoints=False`:

```python
check_queue_provider(make_provider, local_checkpoints=False)
```

After an item has been claimed again, a repeated settle is read differently.
A superseded `fail()` may raise `QueueLeaseLostError` or return the outcome
the first claim settled with, and it must not end the current claim.
`bind_transaction`, `renew_lease`, and `complete` called with a superseded
claim must raise `QueueLeaseLostError`. Likewise, once `complete()` or
`fail(retry=False)` settles an item, that claim is no longer current, so the
kit expects `renew_lease` with it to raise `QueueLeaseLostError`.

## `CredentialProvider`

`CredentialProvider.get(name)` runs when your step or other calling code asks
for a named credential, for example through `ctx.credentials.get(name)` during
execution. Provider construction itself reads no secret. Use the shipped
providers, or your own backed by your secret store, when your steps need
credentials that are not kept in configuration.

Your calling code owns handling errors from `get`; a provider raises its own
lookup failures for the caller to handle. See
[Credentials, Logging, Reports, and Notifications](api.md#credentials-logging-reports-and-notifications)
and
[Credential selection in existing projects](config.md#credential-selection-in-existing-projects).

## `Notifier`

A `Notifier` implements `send(report)`. Both queue runners send item reports
through the configured notifiers, and an application can also call `send` or
`dispatch` directly. Use the shipped notifiers, or your own, to forward a
report to your mail, webhook, or other notification backend.

A custom notifier may expose a `policy` attribute holding a
`NotificationPolicy`. Without that attribute it keeps the default policy:
`notify_on = "always"`, no summaries and no periodic schedule. A present
policy must be a `NotificationPolicy`. When `policy.summary` is true, the
notifier must also implement `send_summary(summary)`, accepting a
`RunSummaryReport`; this is required even for a direct `dispatch` call, which
validates policies but sends only item reports. Queue runners use
`send_summary` for final and periodic summaries.

`dispatch` validates every policy and required `send_summary` before any
notifier sends. Both runners do so before preparing transaction storage or
claiming an item, and raise `TypeError` naming the notifier class for an
invalid combination. The shipped email and webhook notifiers validate their
configuration and construct their policy when they are built.

A direct `send` or `send_summary` caller owns errors that method raises.
Through `dispatch` or either queue runner, ordinary notifier failures are
contained as documented in
[Credentials, Logging, Reports, and Notifications](api.md#credentials-logging-reports-and-notifications)
and the [Runner Failure Policy](durability.md#runner-failure-policy).

## `transition_sink` on `Engine.run`, `execute_transaction`, `run_queue_loop`, and `run_queue_worker`

All four runners — `Engine.run`, `execute_transaction`, `run_queue_loop`, and
`run_queue_worker` — accept an optional keyword-only `transition_sink` (and
`transition_state_fields`). The callable it names receives one
`ExecutionTransition` after each lifecycle change. Where a fact falls
relative to checkpoints — including resume facts, which replay entries
that may already be durable — is defined in
[Execution transition sink](api.md#execution-transition-sink). Use it to
send those facts to your own logs, metrics, or audit store; rpacore
performs no I/O in the sink itself.

In `run_queue_loop` and `run_queue_worker` the sink runs synchronously in the
worker thread while the heartbeat thread renews the lease, so a sink that
blocks stalls its item's progress. Keep it quick, or hand work to your own
queue. The sink must not change the transaction: treat each fact as a
read-only snapshot to forward, not as a handle for steering the run.

The sink callable owns its errors. In `Engine.run` and `execute_transaction`,
a raising sink propagates its exception, and a resource scope cannot suppress
it, as documented in the
[Execution transition sink](api.md#execution-transition-sink) section. In both
queue runners, a raising sink whose exception is an `Exception` other than
`MemoryError` fails the item for retry (with no queue transition when the lease
is lost), stops the worker, and raises the sink's exception — for
`run_queue_worker` the factory scope's `__exit__` never suppresses it.
`MemoryError`, `KeyboardInterrupt` and `SystemExit` raised by a sink follow the
same rule in every runner: they always reach the caller. See the
[Runner Failure Policy](durability.md#runner-failure-policy).

## `run_queue_loop` arguments

These arguments are supplied by the calling application for one invocation of
`run_queue_loop`. `run_queue_worker` accepts the shared ones among them
(`worker_id`, `notifiers`, `logger`, `after_item`, `stop_event`,
`retry_business_failures`, `transaction_db_path`, `on_finish`,
`transition_sink`, `transition_state_fields`) plus its own scope and limit
arguments; see the worker entry in [API](api.md). An external scheduler or
orchestrator starts the worker
invocation; it does not call these hooks across a process boundary. Error
handling for the runner-owned dispositions is summarized in the
[Runner Failure Policy](durability.md#runner-failure-policy).

### `build_transaction`

The runner calls `build_transaction(item)` after claiming an item, to build
the `Transaction` the engine runs for it. Use it to map the item's reference
and payload to your steps, arguments, and definition identity.

Your callable owns the errors it raises. The runner turns them into the queue
outcome documented in the
[Runner Failure Policy](durability.md#runner-failure-policy).

### `after_item`

The runner calls `after_item(item, transaction, error)` once per ordinary item
outcome, after execution, checkpointing, reporting, and any `always` item
reports, and before the final queue transition. A `failure` item report is
sent later, after `after_item` and a terminal or unattested `fail()` result.
Use the callback to observe or record that item's outcome in your own systems.

Your callback owns its side effects and ordinary errors, which the runner
contains without changing the intended queue transition. See the
[Runner Failure Policy](durability.md#runner-failure-policy), including the
fatal-signal cases that still propagate.

### `on_finish`

The runner calls `on_finish(summary)` exactly once after the loop exits,
including on an empty queue. Use it to record the run summary in the worker
process, for example by logging it or writing it where the invoking scheduler
or orchestrator reads results.

Your callback owns its side effects. Ordinary `on_finish` errors are logged
and swallowed by the runner, as documented in the
[Runner Failure Policy](durability.md#runner-failure-policy).

### `resource_scope`

`run_queue_loop` enters `resource_scope` before claiming any item and exits
it after processing. Resources it yields are copied into each item's context.
Use it to open shared resources once per invocation and close them paired
with that opening. `run_queue_worker` takes a `resource_scope_factory`
instead and opens a scope after a claim, with the lease heartbeat already
running, and before `build_transaction`; after a recycle or an idle release
the next claim opens a new one. See
[Long-running queue worker](api.md#long-running-queue-worker).

Your scope owns its setup and cleanup errors. For `run_queue_loop`, setup
failures stop the run before any claim, and cleanup failures propagate after
queue outcomes already decided, as documented in the
[Runner Failure Policy](durability.md#runner-failure-policy).

### `stop_event`

`stop_event` is a `threading.Event` the runner checks before claiming the
next item. The item already in flight finishes normally. A signal handler or
another thread in the worker process can set it to stop claiming gracefully;
an external scheduler or orchestrator controls the worker process that owns
the event. The caller owns creating and setting the event; the runner only
reads it.

## Compatibility

These hooks follow the compatibility policy in [SUPPORT.md](../SUPPORT.md).
There is no integrator-specific contract for any particular scheduler,
orchestrator, queue backend, or notification backend: integrations built on
these hooks are user code, and the conformance kit's checks are the guarantee
for a custom queue provider rather than a promise about a specific system's
behavior.
