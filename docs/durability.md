# Durability and Storage

RPA Core persists transaction audit data to SQLite using only the Python
standard library. Persistence is local-first: users can inspect database files
without a service, and queue storage remains separate from transaction history
by default.

SQLite is the built-in persistence backend. Users can choose where
the SQLite files live, but RPA Core does not yet ship alternate transaction
persistence adapters for databases such as PostgreSQL or MySQL.

The storage contract is still kept explicit and portable so a future backend can
preserve the same transaction semantics without changing how steps are written.

## Storage Location

The queue database and the transaction database must live on a fixed local disk
of the one machine that runs every process opening them, not on a network share
or in a cloud-synced folder. SMB/CIFS shares, NFS mounts, UNC paths such as
`\\server\share`, and mapped network drives are unsupported locations for
either database. Several worker processes on the same machine may share both
local database files. `rpacore doctor` warns when a selected database is on a
network location; see the [CLI reference](cli.md#rpacore-doctor).

A database on a network share can appear to work for a long time, but that does
not make it supported:

- SQLite is not tested or supported over network filesystems. Lock or sync
  failures there can be silent and can corrupt databases; see SQLite's guidance
  on [using SQLite over a network filesystem](https://www.sqlite.org/useovernet.html).
- Lease expiry compares the reclaiming machine's clock with the claim or renewal
  time another machine wrote. If clocks differ by more than `lease_timeout`
  minus the renewal interval (about 20 seconds with the default 30-second
  lease), a live item can be reclaimed and run twice.
- The bounded lock retries are sized for a local disk, so network latency turns
  into more lock errors, queue retries, and failed runs.

Cloud-synced folders, such as OneDrive or Dropbox, are unsupported too, because
a sync client can copy the database apart from its journal mid-transaction.

Where work spans several machines, use one of two shapes:

1. Each machine runs its own local queue and transaction database, and the
   project decides which machine receives which work. There is no shared pool
   or central view.
2. For one shared pool, the project provides a shared queue through a custom
   `QueueProvider` whose store decides lease expiry by one clock. That queue is
   never a shared SQLite file. With `transaction_db_path`, a custom provider
   uses the local-checkpoint mode described in
   [Custom Queue Providers with Local Checkpoints](#custom-queue-providers-with-local-checkpoints):
   the transaction is saved in the worker's local database and the provider
   stores the binding.

If a database already sits on a share, stop every process that opens it, then
move the database together with any `-journal` file to a local-disk path (or
copy it with `VACUUM INTO` or the SQLite backup API), and restart against that
path. Never copy a database while a process still has it open.

## Durable State and Resources

`Transaction.state` is the durable, transaction-owned state mapping. Steps
access it through `ProcessContext.state`, and queue item payload initializes it
when `run_queue_loop()` builds an item context.

If `build_transaction()` pre-populates `Transaction.state` with a key that is
also present in the queue item payload, the queue payload value wins. The runner
logs the collision at warning level with the overlapping keys.

Durable transaction data must be JSON-safe: dictionaries with string keys,
lists, strings, numbers, booleans, or `None`. This contract covers transaction
state and metadata, step arguments, and artifact metadata. RPA Core validates
the complete durable data model at explicit execution, serialization, recovery,
and persistence boundaries. Errors include the path to the offending value and
direct runtime objects toward `ProcessContext.resources` or durable artifact
paths. Tuples and other Python-only containers are rejected rather than silently
coerced into a different shape during persistence.

`ProcessContext.resources` is for ephemeral runtime objects such as clients,
sessions, handles, and open files. Resources are never persisted with
transactions and are not included in reports or notifications.

`Transaction.metadata` is a JSON-safe, transaction-owned mapping for durable
tags and descriptors used outside step execution. Metadata is persisted with
the transaction, but it is not exposed through `ProcessContext.state` and should
not be used as mutable workflow state. `save_transaction()` validates metadata
with the same JSON-safe value rules as transaction state, and validation errors
include the offending `transaction.metadata[...]` path.

SQLite stores top-level metadata entries in a dedicated table as canonical JSON
values. `list_transactions(..., metadata_filter={...})` supports deterministic
exact-match filters on those top-level entries, including list and object values.
`query_transactions(..., metadata_filter={...})` provides the same exact-match
boundary as a versioned, read-only summary page. The filter is intentionally
limited: it does not provide nested path queries, partial matches, or SQLite
JSON-extension behavior.

`Transaction.status` remains a lifecycle value. Its durable
`outcome_category`, `retry_disposition`, and optional `failure_code` describe
terminal work truth independently: they are not derived from exception prose or
retry counts. The Engine sets its own terminal outcome and retry decision at the
point it decides them. A queue attempt keeps its separate delivery outcome, so a
later lease loss or requeue does not rewrite an already completed transaction.
Legacy or incomplete rows use `unknown`; they are not backfilled with invented
causes. Failure codes are empty or lowercase dot-separated ASCII namespaces;
`rpacore.*` is reserved for framework-owned causes.

At completion, only the latest exception on each currently failed step
contributes to the terminal cause. System failures take precedence over business
failures; within that category the latest matching failure history sequence
selects the code. Exceptions on recovered or skipped steps remain diagnostic
history. If matching history is absent, the highest execution order in the
winning category supplies the cause. A failed step without an exception, or an
unsuccessful execution with no failed step, yields `system_failed` /
`retry_exhausted` with an empty code. A selected empty code stays empty.
A `ConfigurationError` is a system failure for this selection, but it is never
retried: the transaction is recorded `validation_failed` / `not_requested` with
its code (empty for an application's own error that gave none), and the queue
fails the item without a queue retry.
Explicit resume recomputes the outcome on completion while retaining transaction
identity and diagnostics. Loading old completed records preserves their captured
fields; there is no backfill or format/schema migration. Business-only terminal
transactions still fail queue delivery without retry unless the caller sets
`retry_business_failures=True`.

`Transaction.artifacts` records generated or captured file paths as durable audit
records. Steps register artifacts with
`ProcessContext.add_artifact(name, path, kind="", metadata=None)`. Each artifact
has a stable id, name, path, free-form kind, UTC creation timestamp, and
JSON-safe metadata. Artifact files are not read, hashed, uploaded, or required by
default; missing files do not prevent save, load, reporting, or notification.
Framework-captured screenshots are registered as screenshot artifacts while the
exception `screenshot_path` remains intact.

Artifacts are part of transaction recovery because they are loaded with the
transaction. They remain attached to the durable transaction that recorded them,
including interrupted or `IN_PROGRESS` transactions left behind by a failed
checkpoint. RPA Core does not clean up those records automatically; queue-to-
transaction binding makes stranded transaction records discoverable from queue
retries. Transaction schema migrations are forward-only; older code must reject
a newer artifact schema version rather than silently ignoring artifact rows.

`atomic_output_path(destination)` supports content-agnostic file publication for
steps that write JSON, CSV, workbooks, or library-owned formats. It yields a
temporary path in the destination directory and calls `os.replace()` only after
the context exits successfully. If writer code raises, the previous destination
is preserved and the temporary file is removed without masking the original
exception. The helper fsyncs the temporary file before replacement, but it does
not create parent directories, preserve prior file permissions, coordinate
cross-process writers, or make file publication atomic with SQLite checkpoints.
Register artifacts only after the context succeeds so durable transaction
records do not point at partial files.

Queue resource lifecycle:

- queue item payload populates `ctx.state`
- `resource_scope` is entered once before queue claims and exited once after
  processing
- `resource_scope` may yield resources that populate `ctx.resources`
- each item context receives a shallow copy of the resource mapping, so
  top-level resource names are isolated while nested resource objects retain
  identity
- resource setup failures prevent queue claims
- resource cleanup failures propagate after already-decided queue outcomes
- `MemoryError`, `KeyboardInterrupt`, and `SystemExit` cannot be suppressed by
  `resource_scope`; cleanup still runs before the original fatal signal
  propagates

One-off transaction lifecycle:

- `execute_transaction(transaction, transaction_db_path=...)` builds a
  `ProcessContext` and supplies strict SQLite checkpoints to `Engine.run()`
- transient SQLite `locked` or `busy` checkpoint failures are retried briefly
  before propagating
- pass `engine=Engine(...)` when the run needs custom retry or screenshot
  settings
- pass `checkpoint=...` for custom persistence instead of `transaction_db_path`;
  supplying both is rejected
- `resource_scope` is entered once before the transaction starts and exited once
  after `Engine.run()` returns or raises
- `resource_scope` may yield resources that populate `ctx.resources`
- the context receives a shallow copy of the resource mapping
- resource setup failures prevent step execution
- resource cleanup failures propagate after the transaction outcome is already
  decided
- a custom context manager that returns truthy from `__exit__` may suppress an
  execution exception; the transaction status and history still record the
  engine outcome
- `MemoryError`, `KeyboardInterrupt`, and `SystemExit` cannot be suppressed by
  `resource_scope`; cleanup still runs, and a cleanup failure is added to the
  signal as an exception note before it propagates

A bound transaction is resumed only if it is not recorded as another item's;
see [the ownership rule](#custom-queue-providers-with-local-checkpoints), which
applies to `SqliteQueue` too.

When `run_queue_loop()` is configured with `transaction_db_path`, queue items
also retain a durable `transaction_id` binding. The single SQLite commit that
covers the claim, the checkpoint, and the binding applies to `SqliteQueue`
only (including subclasses). A custom `QueueProvider` cannot join that commit:
the runner saves the snapshot to the local transaction database first, then
calls the provider's `bind_transaction`, and only then starts work; see
[Custom Queue Providers with Local Checkpoints](#custom-queue-providers-with-local-checkpoints).
The runner creates or
migrates transaction storage before claiming work so an old/future schema cannot
strand a newly claimed item. On the first claim, it builds the transaction,
seeds queue payload into transaction state, and validates transaction wiring and
all durable data before writing a transaction row. Only a valid, unstarted
pending transaction is persisted and bound before step execution begins.
Deterministic validation failure terminally fails the queue item without
creating or binding a durable transaction row. The preflight database and
current schema may already exist. Schema assurance for transaction storage
takes a write lock only when a migration is needed; when the schema is
current it is confirmed by reading it without taking that lock.

Every claim has a fresh opaque `claim_token`; `claimed_by` remains a diagnostic
worker label and is not a credential. Binding, renewal, completion, and failure
require both the label and current token. A reclaimed item receives a different
token even when the new worker uses the same label. Queue-run transaction
checkpoints also require the token and the transaction's expected persistence
revision. The queue guard, revision update, transaction header, steps,
exceptions, history, metadata, and artifacts are committed in one SQLite
transaction. A stale token or revision raises `TransactionFenceError` before
child rows are changed, and any later write failure rolls the entire snapshot
back.

The token, revision, and queue-item binding are persistence-fencing records,
not public `Transaction` attributes. `load_transaction()` returns the domain
transaction snapshot; the runner owns the private fencing values needed to
persist its next checkpoint safely. Queue recovery captures the transaction
and its expected revision in the same read snapshot. If another save commits
after that snapshot, the resumed runner's first checkpoint rejects its stale
revision instead of overwriting the newer record. The read connection closes
before executable steps are reattached or user code runs.

Every new claim also opens one durable `QueueAttempt`. Completion, explicit
retry, terminal failure, lease expiry, and an administrative override close that
attempt with a distinct outcome. Lease expiry consumes the same queue retry
budget as a retriable failure, so repeated worker crashes eventually reach a
terminal queue state. A malformed pending payload is not claimed: the queue
leaves its raw stored value in place, marks the item failed, appends a
`QueuePoisonEvent` containing only the parser error type, and continues to the
next valid item. Use `list_attempts()` and `list_poison_events()` for focused
operator inspection.

On a later queue retry, a bound item resumes the same persisted transaction with
fresh executable step instances from `build_transaction(item)`. Persisted state
is authoritative on retry; queue payload is not applied a second time. When
transaction persistence is not configured, queue retries rebuild work from the
beginning because no durable transaction binding exists.

When resuming a bound transaction, a transient SQLite lock/busy error on the
load retries within the bounded persistence policy (3 attempts). If those
retries are exhausted, or any other SQLite error occurs on the load, the runner
schedules a queue retry with the item's binding and the persisted transaction
unchanged, and the next delivery resumes that same transaction. If a bound
transaction is missing, corrupt, mismatched with the supplied definition or
steps, or fails execution validation, resume fails terminally without creating
a replacement. The existing binding
and any durable record are retained for operator inspection and repair; the
runner never deletes a transaction that has already been bound to a queue item.
This includes migrated non-successful transactions with an empty definition
identity: the queue item terminal-fails, while the unidentified transaction is
left unchanged for audit. Continue that work only under the pinned pre-identity
runtime, or start a new identified transaction and record the old id as audit
metadata. If a crash instead leaves a bound transaction durably successful
before queue completion, reclaim completes the queue item without rerunning the
Engine or appending another transaction lifecycle.

With `SqliteQueue`, initial persistence validates the current queue token,
requires an unused nonblank string transaction ID and an empty or matching
queue binding, writes the pending snapshot, and binds the item in one SQLite
transaction. Before any step runs, both the snapshot and binding commit
together or neither does. This applies to shared-file storage and separate
files attached under DELETE journals. Even an existing revision-zero
transaction with the same definition identity is rejected; an ID collision
terminally fails initialization without overwriting that record. Transient
SQLite `locked` or `busy` errors retry the whole transaction within the
bounded persistence retry policy. In-memory binding and revision become
available only after commit.

With a custom provider, the same validation and revision rules guard the
local snapshot, but the snapshot commit and the provider's
`bind_transaction` call are two separate commits, in that order.

The persisted SQLite runner performs this binding directly inside its storage
transaction; it no longer invokes `SqliteQueue.bind_transaction()` overrides
as initialization callbacks. Direct `QueueProvider.bind_transaction()` and
`SqliteQueue.bind_transaction()` calls retain their claim-guarded behavior.
Move application observation to `build_transaction`, step code or `after_item`
as appropriate; none is a transactional binding hook. Without transaction
persistence, the runner still builds work without a durable binding.

Older runtimes could leave an unbound pending transaction after a process crash
between save and bind, or after binding and compensating cleanup both failed.
Those existing orphan records remain audit data; the `SqliteQueue` path
prevents new initialization orphans and does not discover, delete or repair old
ones. With a custom provider the two commits are separate, so a crash — or a
refused bind — between the local save and the binding still leaves one unbound
pending record; redelivery then starts a new transaction and leaves that
record unchanged for audit.

Queue claims are leases, not ownership forever. `SqliteQueue` uses
`lease_timeout` to decide when an `IN_PROGRESS` item is abandoned and may be
claimed by another worker. While an item is running, `run_queue_loop()` starts
one runner-owned heartbeat thread that only calls `queue.renew_lease()`; it does
not run step code or user callbacks. The heartbeat starts immediately after
claim and remains active through processing, reporting, callbacks, and the final
queue transition.

Every exit after a claim stops and joins that item's heartbeat exactly once,
including fatal failures from execution, reporting, notification, callbacks,
and final queue transitions. If heartbeat cleanup also fails while another
exception is active, the active exception remains primary and the cleanup
failure is attached to it as an exception note. A fatal signal, such as Ctrl+C
during that cleanup, instead replaces an active ordinary exception, which
becomes its cause.

The renewal interval is shorter than `lease_timeout`; for `SqliteQueue` the
runner uses one third of the lease timeout, bounded between 0.1 and 10 seconds.
Transient SQLite `locked` or `busy` renewal errors are retried briefly before
they are treated as renewal failures.

If renewal proves the worker no longer owns the item, the runner records a
`QueueLeaseLostError`, logs the item and worker identifiers, and skips the
final `complete()` or `fail()` call; `run_queue_loop()` then claims no
further work, while `run_queue_worker` continues with the next claim. A step
already executing when the lease is lost cannot be safely terminated by RPA Core
and may finish external side effects before the next checkpoint or final transition
observes the loss. Queue delivery is therefore at least once; steps should be
idempotent when they perform external side effects.

Worker transitions never double as operator overrides. `force_complete()` and
`force_fail()` are separately named administrative methods, require a non-empty
reason, invalidate any active token, and append a durable `QueueAdminEvent`.
Use `list_admin_events()` to inspect those overrides. `force_fail(retry=True)`
is bounded by the retry budget: when the incremented `retry_count` would
exceed `max_retries`, it raises `ValueError` naming `requeue` and changes
nothing, instead of pushing the counter past the budget.

`SqliteQueue.requeue(item_id, *, reason, reset_retries=True)` returns a
`failed` item to `pending` with a `requeue` admin event in the same commit,
resetting `retry_count` to 0 unless `reset_retries=False` keeps it. It refuses
a non-`failed` item, a failed item whose stored payload cannot be decoded
(`payload is poisoned`), a blank reason, and an unknown id, leaving the item
and admin events unchanged. For a bound item, requeue stores the durable
`fresh_attempt` flag; in a `run_queue_loop` run with `transaction_db_path`, the
runner resumes the bound transaction with its business-failed step and the
steps the halting failure skipped set to pending, and the flag is consumed at
the attempt's first checkpoint (`SqliteQueue` clears it in that checkpoint's
commit; a custom provider's optional `consume_fresh_attempt` is called right
after its local save of that checkpoint). Successful steps are not re-run, and
the attempt's own outcome still follows the configured
`retry_business_failures` policy. If the worker stops after claiming a flagged
item but before its first checkpoint commits, the redelivered attempt still
carries the flag while the stale-reclaim retry budget allows the redelivery;
if that reclaim's count exceeds the budget, the item ends `FAILED` with the
flag still set, so a later requeue can be applied. Without
`transaction_db_path`, or with a provider that offers no callable
`consume_fresh_attempt`,
the runner builds or resumes as configured, logs `queue_fresh_attempt_ignored`,
and ignores the flag.

The [administrative CLI](cli.md#queue-administration) exposes the terminal forms
as `queue complete` and `queue fail` and the non-terminal `queue requeue`
(above), requiring a reason and `--confirm` before
storage access. It preserves the existing API's audit and fencing transaction,
payload and transaction binding; the terminal forms do not change transaction
checkpoints, and `queue requeue` changes only the next runner's resume
preparation, through the flag above.
An acknowledgement follows commit and is not a later state read. Repeated
overrides are not idempotent requests: `fail` increments retry count again.
After confirmation the writable constructor can migrate supported storage,
initialize a queue component in an existing file, or persistently convert WAL
to DELETE journaling even if the requested item is later found missing. Stop
workers and back up before migration or journal conversion. Lost-ack audit
recovery still requires Python `list_admin_events()`; inspect before retrying.

## Runner Failure Policy

`run_queue_loop()` keeps framework lifecycle behavior separate from user
automation behavior. `resource_scope` is the only setup/cleanup mechanism for
shared runtime resources. It is entered before queue claims and exited after
item processing. Setup failures prevent queue claims. Cleanup failures propagate
after already-decided queue outcomes.

`run_queue_worker` follows the same separation with two differences in scope
and claiming. Its `resource_scope_factory` is entered after an item is
claimed — the item's lease heartbeat is already running — and before
`build_transaction`, and only when no scope is currently open, so an empty
poll never opens a scope; each item in the scope receives a shallow copy of
the yielded resources. The worker never treats a true `__exit__` return as
suppression: an exception leaving item processing exits the scope once with
that exception and propagates. The policies below are shared by both runners
unless a row or paragraph names one runner. The named differences are: lease
loss stops `run_queue_loop` but not `run_queue_worker`; exhausted claim
retries stop `run_queue_loop` but become an empty poll in
`run_queue_worker`; and scope entry timing and suppression differ as
described above.

For the built-in `SqliteQueue.next_item` method, the runner retries transient
SQLite lock/busy claim failures with at most three total calls and two waits
of 0.05 and 0.1 seconds. A subclass inheriting that method receives the same
handling. Custom providers and overridden claim methods are called once, since
an exception from them may follow a committed claim. Direct calls to
`SqliteQueue.next_item` remain single-attempt. The runner checks `stop_event`
before every call, including after a retry wait. SQLite's one-second connection
busy timeout still applies; this attempt budget is not a hard elapsed-time limit.

Built-in claims prepare the returned item before committing the item and its
attempt together. A failed read, decoding operation or commit rolls back that
new claim. In `run_queue_loop`, exhausted lock errors and other claim
failures propagate without counting an unclaimed item as processed or
failed. The worker differs only at the contention boundary: when its
built-in claim exhausts transient-lock retries, it logs a
`queue_claim_contended` warning, treats the poll as empty and keeps running;
any other claim error propagates. `after_item` is not called for an
unsuccessful claim; `on_finish` still receives counts for work already
claimed. Queue delivery and external effects remain at least once.

Retry diagnostics use `queue_claim_retry`, with worker, attempt, maximum attempts
and wait duration, without payload or claim token. A normal return, including
empty queues, graceful stops and ordinary errors suppressed by `resource_scope`,
logs `queue_run_completed`. A propagating error, including a fatal `on_finish`
error, logs `queue_run_aborted` at ERROR with the partial counts and exception.
JSON log v3 names these new events `rpacore.queue.claim.retry` and
`rpacore.queue.run.aborted`; completion retains `rpacore.queue.run_completed`.

While idle, the worker claims according to the probe contract in
[Extension Points](extension-points.md#optional-next_due_at): it prefers
`next_due_at` when offered, then `has_due_item`, and claims on every poll
only when the provider offers neither. On `SqliteQueue` both probes are
read-only, so an idle worker takes no write lock until work is due. When a
claim delivers nothing, the worker reads `next_due_at` again before it waits,
so an expired lease it has just reclaimed is retried when its delay ends.

`after_item` is a per-item observer for ordinary item outcomes. It receives
`(QueueItem, Transaction | None, Exception | None)` after execution,
checkpointing, report generation, and any `notify_on = "always"` item reports,
immediately before the intended final queue transition. Those `always` reports
keep their pre-callback, pre-transition point even when the queue later
schedules a retry. `after_item` never receives `ProcessContext` or resources.

An item report for `notify_on = "failure"` is sent later, after `after_item`
and after `fail()` returns `QueueAttemptOutcome.FAILED` or `None`. It is not
sent for a completed item, a `RETRY_SCHEDULED` outcome, confirmed lease loss,
or a `fail()` call that raises. Thus an `always` notifier can observe every
attempt while a `failure` notifier observes only terminal or unattested queue
outcomes. `notify_on = "never"` sends no item report. Ordinary item-report
failures are logged and contained without changing the intended queue outcome.

Ordinary `after_item` exceptions are logged as `after_item_error`; on
successful item paths they increment `QueueRunSummary.callback_errors`; on
failure paths they are logged but do not increment that counter. Ordinary
callback failures do not change the intended `complete()` or `fail()`
transition. Confirmed lease loss skips `after_item` because the worker no
longer owns the item outcome. Fatal process signals from `after_item` propagate.
User callbacks own their mutations and external side effects.

When initial persistence rejects a blank/non-string or already-used transaction
ID, `after_item` receives `transaction=None`; its error wraps an
`ExecutionValidationError` in `error.__cause__`. The wrapper's private class is
not a supported API. This validation failure terminally fails the item without
retry, step execution or changes to existing transaction records.

A raising `transition_sink` is not classified as a business or system step
failure by its exception type: validation, JSON-state, lease-loss and fence
errors raised by a sink take the same disposition as any other sink
exception. While the worker's lease holds, the item still produces its
report, any `always` item reports and its `after_item` call (with the sink's
exception as the error), and the item is failed with retry; any `failure`
item report then follows the actual `fail()` result as described above. The
queue item is never completed. When the lease is confirmed lost, the item gets no queue
transition — the usual lease-loss disposition — and counts as lease lost. Either way both runners claim no
further item and stop, and the sink's exception is raised after `on_finish`
runs once — for `run_queue_loop` even when `resource_scope.__exit__` returns
a truthy value, and for `run_queue_worker` the scope exit never suppresses
it either: a suppressing scope does not swallow a sink error.
Fatal signals (`MemoryError`, `KeyboardInterrupt`, `SystemExit`) keep the
existing fatal-signal policy and propagate unwrapped, with no queue transition.

`on_finish` is a final summary observer. It receives the run summary —
`QueueRunSummary`, or `QueueWorkerSummary` from `run_queue_worker` — exactly
once from the runner's finalization path, including empty-queue runs and
`resource_scope` setup failures that happen before the item loop starts.
Configured final `RunSummaryReport` notifications are sent before `on_finish`;
periodic summaries are sent after items settle and before another claim, or
when an idle worker's nonempty interval window falls due.

Run-summary windows and their bounded failure lists belong to one notifier in
one runner invocation and exist only in memory. They are not written to the
transaction database, queue database or a notification journal. A crash loses
the open window and any unsent final summary; transport exhaustion can lose an
item report or summary, and an ambiguous acknowledgement can duplicate either.
There is no durable outbox, replay or cross-worker aggregation. Ordinary
summary-send failures increment `notification_errors` but do not change an
item outcome, the run's other counts, its return value or its raised
exception, and `on_finish` still runs once.

Ordinary `on_finish` exceptions are logged as `on_finish_error`, increment
`QueueRunSummary.lifecycle_errors`, and are swallowed so cleanup callbacks do
not change the run outcome. Fatal process signals from `on_finish` propagate.

A `SqliteQueue` construction failure happens before `run_queue_loop()` starts,
so it propagates to the caller constructing the queue with no
`queue_run_aborted` event and no `on_finish` call; those runner outcomes
apply only once a run has begun.

For this lifecycle policy, fatal process signals are `MemoryError`,
`KeyboardInterrupt`, and `SystemExit`. They always propagate and cannot be
suppressed by `resource_scope`, in `execute_transaction` as in both queue
runners. Cleanup still runs. If cleanup raises while a fatal signal is active,
the fatal signal remains primary and the cleanup failure is visible in its
exception notes.

Runner failure dispositions:

| Boundary | Ordinary outcome | Fatal signal outcome |
| --- | --- | --- |
| resource setup (`run_queue_loop` `resource_scope`) | propagates before queue claim | propagates |
| transaction storage preparation | transient lock/busy retried up to three total calls (0.05s and 0.10s waits); stop checked between attempts ends the run normally through `queue_run_completed`; exhaustion and other errors propagate through `queue_run_aborted` | propagates |
| queue claim (`run_queue_loop`) | built-in SQLite lock/busy retries up to three total calls; exhaustion, other errors and custom-provider errors propagate without item failure counts | propagates |
| queue claim (`run_queue_worker`) | built-in SQLite lock/busy retries up to three total calls; on exhaustion the worker logs `queue_claim_contended`, treats the poll as empty and keeps running; other errors propagate | propagates |
| resource scope entry (`run_queue_worker` `resource_scope_factory`) | entered after the claim (heartbeat running) and before transaction build, only when no scope is open; on entry failure the item does not run — it is failed with retry (no transition when its lease is lost), the scope's `__exit__` runs exactly once when `__enter__` returned, the worker stops, and the exception propagates after `on_finish` | propagates |
| idle wait and due probes (`run_queue_worker`) | per the probe contract in extension-points.md: `next_due_at` when callable, else `has_due_item` when callable (first poll claims without probing), else a claim on every poll; a `has_due_item`-only worker also claims once per `lease_timeout` (30 seconds when the provider exposes none) to reclaim expired leases; a built-in probe that meets a lock, or a rollback journal left by a process that died while writing, counts as due, and the claim that follows recovers the journal; other probe errors propagate | propagates |
| transaction build | item fails with queue retry, or without one for a validation failure or a `ConfigurationError` | propagates |
| payload/state validation | terminal queue failure without retry | propagates |
| engine system failure | queue failure with retry | propagates |
| engine configuration failure (`ConfigurationError`) | terminal queue failure without retry, whatever `retry_business_failures` is | propagates |
| engine business-only failure | terminal queue failure unless `retry_business_failures=True` | propagates |
| transaction checkpoint | queue retry only before successful/skipped/terminal business work is durably at risk | propagates |
| `transition_sink` raises | report, `always` item reports and `after_item` still run unless lease loss was already confirmed before post-processing; any `failure` report follows the actual `fail()` result; item failed with retry, or no queue transition when the lease is confirmed lost; worker stops and the sink's exception is raised even if `resource_scope.__exit__` returns truthy | propagates unwrapped, with no queue transition |
| reporting or `always` item notification | sent before `after_item` and the final transition; ordinary errors are logged and the intended queue outcome is preserved | propagates |
| `failure` item notification | sent only after `after_item` and a `fail()` result of `FAILED` or `None`; none for completion, retry, confirmed lease loss or a raising `fail()`; ordinary send errors are logged and contained | propagates |
| run-summary notification | final summaries precede `on_finish`; ordinary send errors increment `notification_errors`, preserve item/run outcomes and exceptions, and do not skip `on_finish`; windows are in-memory and volatile | propagates; a fatal run signal suppresses the final summary |
| `after_item` | logged; intended queue outcome preserved; skipped after confirmed lease loss | propagates |
| final `complete()`/`fail()` transition | transient SQLite lock/busy is retried; non-transient errors propagate; an `always` report may already have been sent, but a raising `fail()` sends no `failure` report | propagates |
| lease loss (`run_queue_loop`) | increments `failed` and `lease_lost`, logs `queue_item_lease_lost`, skips final transition, stops claiming work | propagates if heartbeat failure is fatal |
| lease loss (`run_queue_worker`) | increments `failed` and `lease_lost`, logs `queue_item_lease_lost` with a message that the worker continues, makes no `complete()` or `fail()` call for the lost item, and continues claiming | propagates if heartbeat failure is fatal |
| resource scope exit and release (`run_queue_worker`) | a failing `__exit__` is not called again; the worker claims no further item and the exception propagates after `on_finish`, leaving settled queue outcomes unchanged; when the scope is exited because of an error, that error propagates and the `__exit__` failure is added to it as a note | propagates, replacing an ordinary error |
| scope health check (`run_queue_worker` `scope_check`) | a false result or an exception logs `resource_scope_unhealthy` and exits the scope without changing the item's outcome | propagates |
| idle scope release (`run_queue_worker` `release_scope_after_idle`) | `0.0` releases the open scope on the first empty poll; a positive value releases it that many seconds after the first empty poll following the last item; `None` keeps one scope for the whole run | propagates |
| resource cleanup (`run_queue_loop`) | propagates after already-decided queue outcomes | propagates |
| `on_finish` | logged and swallowed | propagates |

The runner keeps a small number of broad `except Exception` boundaries to
convert unexpected ordinary failures into explicit queue retry decisions, to
preserve already-decided outcomes after reporting/callback failures, and to
keep lifecycle cleanup observers from changing the run result. Those catch-all
boundaries do not suppress fatal process signals.

After confirmed lease loss, the old worker records the item as failed in its run
summary but leaves the queue row untouched. If another worker already claimed
the item, that worker owns the next transition. If no worker owns it, normal
lease expiry makes the item reclaimable later. `run_queue_loop()` stops
claiming after the loss; `run_queue_worker` instead continues with the next
claim, because a long-lived worker must outlast one item's override.

Both runners renew a claimed item's lease from a heartbeat thread while the
item runs, and both share one limitation: a step, callback, or sink that holds
the GIL for longer than the lease can starve that heartbeat thread, so a
renewal arrives late or the lease expires underneath a running item. This
limit applies to every runner, not only to the custom-provider mode below.
When a renewal lands more than twice the renewal interval after the claim or
the previous renewal — capped at half the provider's `lease_timeout` when
that is smaller — the runner logs a `queue_lease_renewal_late` warning with
the gap and the `lease_timeout`, and the item's processing continues
unchanged. Providers should expose `lease_timeout` in seconds and finish each
renewal well within it, and steps should keep any GIL-holding section well
inside the lease: choose a `lease_timeout` comfortably longer than the
longest such section rather than expecting the heartbeat thread to preempt
it. Only work in a separate process escapes this limit.

## Custom Queue Providers with Local Checkpoints

With `SqliteQueue`, the claim, the checkpoint, and the binding commit in one
SQLite transaction. A custom `QueueProvider` cannot join that commit, so when
`run_queue_loop()` gets any other provider together with
`transaction_db_path`, it uses a different order: save the pending transaction
to the worker's local database, call `bind_transaction`, then — before the
`transaction_started` checkpoint and before each `step_started` checkpoint —
make one lease check (`renew_lease`) and only then save. Checkpoints after a
step finishes save locally with no lease check, so a finished step's result is
recorded even if the lease was lost while the step ran. Passing the provider
and `transaction_db_path` together is enough to switch this mode on; a
provider that lacks `next_item`, `bind_transaction`, `renew_lease`,
`complete`, or `fail` is refused with `TypeError` before the transaction
database is created or any item is claimed.

For an item with an empty `transaction_id`, the transaction built by
`build_transaction` must have an id that is not in the local database yet. If
the first save finds that id already there, no step runs, the existing record
is left unchanged, no `bind_transaction` call is made, and the item fails
without retry. For a bound item, the runner ignores the built transaction's
id and loads the transaction named by `transaction_id` instead.

A transaction belongs to one queue item. Every checkpoint saved by a queue run
records the item's id on the transaction, and both runners, with every
provider including `SqliteQueue`, compare it before resuming a bound
transaction. When the recorded owner is another item, no step runs,
`complete()` is never called, the stored transaction is left unchanged and the
runner calls `fail()` with `retry=False`. A transaction with no recorded owner
(one saved outside a queue run, or before owners were recorded) is resumed. An
unfinished one records the item as its owner at the first save. For a successful
one the item is completed without a save, and the transaction stays unowned.

To recover, first fix whatever supplied the wrong `transaction_id`. Then, if the
original item is `failed`, `requeue` it to resume its transaction; to run the
refused item's work, add a new item without a `transaction_id`. Requeueing the
refused item keeps the wrong binding, so it fails again.

### Provider obligations

A provider used in this mode must meet all of these:

- The item id is stable across deliveries, and each claim gets a new,
  non-empty `claim_token`.
- The binding given to `bind_transaction` is stored, returned as
  `transaction_id` on later deliveries, and replaceable by the current claim.
- A delivered `transaction_id` is that item's own binding, never one stored for
  another item. The runner refuses a transaction recorded as another item's.
- A bound item is delivered to a worker that uses the transaction database
  holding its transaction, or it comes back with an empty `transaction_id`.
  An empty `transaction_id` on redelivery asks the runner to restart the item
  from its first step with a new transaction, leaving any earlier local
  record unchanged.
- `bind_transaction`, `renew_lease`, `complete()`, and `fail()` raise
  `QueueLeaseLostError` only when the claim is not the current claim. A
  repeated `complete()` or `fail()` with the token that already settled the
  item returns the stored outcome instead of raising.
- Transport errors are handled by the provider's own bounded retries inside
  its methods; the runner does not retry provider calls for them. The one
  exception is a transient SQLite lock error (`database is locked` or
  `database is busy`) raised by `renew_lease`, `complete()`, or `fail()`: the
  runner retries that call a bounded number of times before giving up, so a
  SQLite-backed provider can see the same call repeated.
- For one claim the runner calls the provider from two threads — the main
  thread and the lease heartbeat thread — and never at the same time. Calls
  for different claims, including two claims of the same item, can be
  concurrent, so the provider store must be safe for concurrent use.

### Failure outcomes

| Situation | Outcome |
| --- | --- |
| A redelivered item's bound transaction is already saved as successful because the worker died before `complete()`, or its response was lost | The runner calls `complete()` without running a step. |
| A claimed item's `transaction_id` is not in the local database | No step runs and nothing is saved; the binding is left unchanged and the runner calls `fail()` with `retry=False`. |
| A claimed item's `transaction_id` names a transaction recorded as another item's | No step runs, `complete()` is not called, the stored transaction, its revision and its owner are unchanged, and the runner calls `fail()` with `retry=False`. The error names the item, the transaction and the owning item. |
| A claimed item, bound or not, has an empty `claim_token` | No step runs and nothing is saved; the runner makes a lease-lost stop: no `complete()` or `fail()` call, the item counts as `failed` and `lease_lost`, `after_item` is not called, and `run_queue_loop` claims no further item (`run_queue_worker` counts the loss and continues claiming). |
| A lease check or `bind_transaction` raises `QueueLeaseLostError` | No step starts and the runner makes a lease-lost stop (`run_queue_loop` stops claiming; `run_queue_worker` counts the loss with no transition for that item and continues claiming). A checkpoint whose lease check was refused stays unsaved, so no step is left recorded as started. |
| A lease check or `bind_transaction` raises any other ordinary exception | The step does not start and the runner calls `fail()` with `retry=True`. |
| A step finishes after the heartbeat recorded a lost claim | The step's result is saved before the lease is recorded lost, unless a stale revision rejects the save, so a redelivery on the same machine does not run that step again. |
| Another worker saved the transaction after this worker loaded it | This worker's next save raises `TransactionFenceError`, changes no row, and makes a lease-lost stop (`run_queue_loop` stops claiming; `run_queue_worker` counts the loss with no transition for that item and continues claiming). |
| The worker died after the first local save and before the binding | Redelivery runs a new transaction once from its first step; the unbound record stays saved as pending. |
| A local save fails for a reason other than a stale revision | The runner does not call `complete()`; it calls `fail()` with the same `retry` value the `SqliteQueue` mode uses for the same failure. The item is retried unless the step was a business failure, the data failed validation, or the database shows the save after a finished step did land. |
| The binding was stored but its response was lost, or the worker died after the binding and before the first lease check | Redelivery resumes the bound transaction, runs each step once, and records no `step_interrupted` entry. |
| The worker died after `step_started` was saved | Redelivery records `step_interrupted` and runs the step again: one external effect if the worker died before the effect happened, two if it died after. |
| The first save finds a local transaction with the same id for an unbound item | No step runs, the existing record is left unchanged, no `bind_transaction` call is made, and the runner calls `fail()` with `retry=False`. |

Four boundaries in this table deserve emphasis. First, the worker stopped by
a rejected stale-revision save can be the current owner: the stale worker's
saved step is the newer record, the owner's first save fails, and the owner
makes a lease-lost stop without a queue transition (`run_queue_loop` stops
claiming there; `run_queue_worker` counts the loss and continues claiming).
Its item returns after
the lease expires, and the next delivery reads the step the stale worker
saved, so no finished step is lost. Second, a step recorded as
`step_interrupted` may never have run: `step_started` is saved before the step
executes, and a lost claim between that save and execution leaves the same
record, so the outcome is unknown and the step's effects must be idempotent.
Third, an error from `complete()` or `fail()` that the provider does not
absorb ends `run_queue_loop`; the runner does not convert it into a queue
transition. Fourth, until the worker that lost its claim reaches its next
lease check, two workers can act on one item: the current owner can start its
work while the stale worker is still inside a step or saving its result, and
only the next lease check or the revision guard stops the stale worker.

### Lease timing

While a step runs, the heartbeat thread records a lost claim within one
renewal interval plus the duration of two `renew_lease` calls, and no further
step starts after that. The renewal interval is one third of the provider's
`lease_timeout` attribute, bounded between 0.1 and 10 seconds, or 10 seconds
when the provider exposes no `lease_timeout`. Providers should expose
`lease_timeout` in seconds, or keep leases of at least 30 seconds, and finish
each `renew_lease` call — its own bounded retries included — within one third
of the lease. The GIL-holding heartbeat limitation, the
`queue_lease_renewal_late` warning, and the `lease_timeout` guidance for it
apply to every runner and are stated once in the
[Runner Failure Policy](#runner-failure-policy) above.

## Extension and Event API Decision

RPA Core does not provide a generic synchronous `Engine` event bus.
The extension surface stays explicit:

- persisted transaction history records the durable execution timeline
- structured logs expose operational events for observers and log pipelines
- `after_item` observes per-item outcomes after reporting and any `always`
  item reports, before the final transition and any `failure` item report
- `on_finish` observes the final runner summary exactly once, after any final
  run-summary notifications
- `resource_scope` owns paired setup and cleanup for shared runtime resources
- reports, item-notification payloads, and canonical transaction serialization
  expose completed transaction records without reading artifact contents;
  run-summary notifications expose volatile per-notifier windows, not durable
  audit records

`generate_report()` snapshots nested JSON-safe metadata, artifact metadata,
exceptions, history, and the canonical transaction record. Its `outcome` view
directly projects the transaction's captured terminal category, retry
disposition, and optional failure code; it reports `unknown` rather than
reconstructing missing truth from lifecycle status, history, or queue attempts.
Canonical transaction format v4 includes the caller-owned definition identity
and current step vocabulary. Report format v4 embeds that canonical record.
`dispatch()` gives each notifier
a fresh snapshot, so one notifier cannot mutate the transaction, the source
report, or a later notifier's view. Unsupported arbitrary runtime objects are
not recursively cloned; they do not belong in durable report data.

Canonical transaction format v4 is closed. A framework-owned field may
not be added, removed, renamed, retyped, or given a new meaning without a new
transaction format version. Query-page fields follow the same rule. Query
cursors are opaque, remain bound to their filters, and must be accepted only by
the version that emitted them; applications should never decode or construct
them.

These mechanisms cover the demonstrated extension needs without adding an
in-process handler chain inside `Engine.run()`. A generic event bus would require
new decisions about handler timing, handler failure disposition, transaction
mutation rights, ordering between handlers, and checkpoint boundaries. Those
decisions affect determinism and durability: a handler that mutates transaction
state before a checkpoint, raises after external side effects, or depends on
relative ordering with another handler could change retry behavior in ways that
are hard to audit.

If a future workflow cannot be expressed with durable history, structured logs,
runner callbacks, resource scopes, reports, notifications, or explicit step
code, add a narrow extension point for that workflow rather than a broad event
bus. The extension point must document when it runs, whether ordinary exceptions
propagate or are swallowed, whether mutation is allowed, and how it orders
relative to persistence checkpoints and queue transitions.

## Timestamps and History

`Transaction.created_at` is set when a new transaction object is constructed.
It records local object creation, not a durable checkpoint. Legacy persisted
transactions that predate this field expose `created_at=None` when the original
creation time is unknown.

`Transaction.started_at` records the current execution window start.
`Transaction.finished_at` records terminal completion and is cleared, along
with `started_at`, when a non-successful transaction is explicitly resumed.

`Transaction.history` is an append-only audit trail persisted separately from
logs. Each `HistoryEntry` has a transaction-local `sequence`, UTC `timestamp`,
closed `HistoryEvent`, resulting `status`, `retry_number`, and optional step
identity.

The history vocabulary is closed:

- `transaction_started`
- `step_started`
- `step_succeeded`
- `step_failed`
- `step_skipped`
- `step_interrupted`
- `retry_scheduled`
- `transaction_resumed`
- `transaction_completed`

History entries are persisted audit records, not an in-process event bus.
Repeated `save_transaction()` calls do not duplicate history rows.

## Automation Definition Identity

`Transaction.definition_identity` is an opaque compatibility token chosen by
the automation application. It identifies the automation definition that can
safely continue an in-progress durable transaction. It is not the RPA Core
package version, a Git commit, a deployment identifier, or a framework protocol
version. A compatible framework upgrade or application bug fix can keep the
same token; an incompatible change to recovery semantics, step identity, or
durable state interpretation must use a new token and start a new transaction.

The value is optional only for legacy, completed, or inspection-only records.
Persistent `execute_transaction()` runs and durable queue-created transactions
require a non-empty identity before any user step runs. An identity is at most
255 characters, has no leading or trailing whitespace, and contains no Unicode
control characters.

The first persisted value is immutable for that transaction id, including an
empty value written through the manual `save_transaction()` audit path.
`save_transaction()` rejects attempts to change it without modifying the
existing record. A non-successful record first saved without an identity is
inspection-only and cannot later adopt an identity or resume. Loads, queries,
CLI inspection, exports, and reports continue to work for records whose identity
is empty.

## Resume Behavior

`resume_transaction()` reloads a persisted transaction and reattaches executable
step instances supplied by the caller. For a non-successful transaction, the
caller must also supply the exact persisted `definition_identity`. Missing,
unidentified, or mismatched identities raise `DefinitionIdentityError` before
step/status validation or in-memory recovery mutation. Successful transactions
are returned unchanged as an idempotent no-op and do not require an identity
match. Successful steps remain successful. Persisted `IN_PROGRESS` transaction
or step state remains visible after `load_transaction()` and is recovered only
when `resume_transaction()` is called.

For interrupted transactions, `resume_transaction()` preserves successful and
skipped steps, resets interrupted or pending work to `PENDING`, and keeps
durable state from the last successful checkpoint. For ordinary failed
transactions, failed steps whose latest exception is a `SystemException` are
reset to `PENDING` so they can be retried after recovery. Failed steps whose
latest exception is a `BusinessException` remain `FAILED`; bad input or
business-rule failures are terminal until user code or durable state is changed
explicitly. When the resumed transaction is passed to `Engine.run()`, those
recovered business-failed steps are not re-executed.

When a persisted `BusinessException(halts_remaining_steps=True)` caused the engine to skip
downstream steps, those causal skips also remain `SKIPPED`. Recovery requires
the corresponding persisted `step_skipped` history; it does not infer causality
from status and execution order alone. Passing `retry_business_failures=True`
explicitly resets both the stopping failure and its causal downstream skips to
`PENDING`.

A step persisted `IN_PROGRESS` was running when its process stopped. Resume, in
both `resume_transaction()` and queue redelivery through `run_queue_loop()`,
appends one `step_interrupted` history entry for each such step before the
`transaction_resumed` entry, and the step then runs again. Each
`step_interrupted` entry keeps the transaction status and retry number from
before the resume. The outcome of the interrupted step is unknown: its external
work may or may not have finished. Under at-least-once delivery that work can
happen twice, so a step's external effects must be idempotent.

Saving a resumed transaction and resuming it again before it runs appends no
further `step_interrupted` or `transaction_resumed` entries.

For a runnable application with a completed step, a publication failure, and a
separate same-ID resume process, follow the
[tutorial recovery recipe](tutorial.md#same-id-recovery-from-a-disposable-scaffold).
Persisted step arguments replace fresh constructor arguments during recovery.
Atomic artifact publication and SQLite checkpoints are separate commits;
application effects must tolerate replay across that gap.

## Queue Batch Writes

`SqliteQueue.add_many(items)` and
`SqliteQueue.add_many_once(items, *, active_statuses=...)` insert a whole batch
between one `BEGIN IMMEDIATE` and one `COMMIT`, rolling back on any failure so
the batch is all or nothing. Every item is validated before the transaction
starts. The batch holds SQLite's write lock for its whole duration; other
connections wait at most the fixed one-second SQLite busy timeout before a lock
error, so keep batches bounded. The CLI bounds one file at 10,000 lines; Python
callers choose their own size. `add_many_once` checks each reference inside the
same write transaction, so concurrent adders are serialized and earlier inserts
of the call are visible to later checks.

Without a set `created_at`, items built in a tight loop can share the same
timestamp on a coarse clock and claim order falls back to the id. Callers that
need claim order to follow batch order set increasing `created_at` values.

## Read-only Queue Inspection

`get_queue_item`, `query_queue_items`, `query_queue_attempts`,
`query_queue_poison_events` and `query_queue_stats`, and the
[queue inspection commands](cli.md#queue-commands) `list/show/attempts/poison`
plus `stats`, open only
existing storage through SQLite read-only URI connections. Inspection requires
the current queue schema and compatible component markers. It does not create,
migrate, claim, reclaim expired leases, quarantine payloads or repair storage.
Missing/older/future/unknown schemas and malformed storage fail visibly. WAL is
refused by a file-header probe before opening SQLite; hot-journal recovery and
blocking locks fail without changing database or sidecar bytes.

One page uses a bounded limit-plus-one read and releases its connection before
returning. Items follow persisted `(created_at, id)` text order ascending;
attempts and poison events follow sequence ascending. Filter-bound keyset
cursors avoid offset shifts when workers claim earlier items. Separate pages
are not one global snapshot: items newly eligible behind a cursor, new/backdated
rows and status changes can require a fresh traversal, even for terminal status
filters because administrative overrides can change them. Complete audit
enumeration needs separately obtained quiescent storage. Reads report persisted
facts, including stored `available_at`, without inferring lease validity or
guaranteeing delivery at that instant.

Invalid payloads fail item decoding without quarantine; attempts and poison
events remain independently readable. Existing `SqliteQueue` construction and
read methods retain their writable schema-assurance policy and unbounded list
defaults; use the explicit read-only functions for nonmutating inspection.
Existing queue databases must be migrated offline to schema v8 with the current
writable runtime before these current-schema reads are used. Inspection itself
never migrates. Queue applications adopting the new retry timing must arrange
later invocations or explicitly select zero delay.

## Retention and Purge

Finished queue items and transactions can be deleted by `rpacore queue purge`
and `rpacore transaction purge`, or by the `purge_queue_items` and
`purge_transactions` functions. Age counts from when work finished, never from
when it was created: a queue item is eligible only when it is `successful` or
`failed` and its stored `finished_at` is strictly earlier than the cutoff, and a
transaction uses its stored finish time, or its creation time when that is
empty. Pending, in-progress and skipped records are never purged, and a finished
transaction with neither a finish nor a creation time is kept and counted as
unfinished.

A transaction referenced by a remaining queue item is never purged: the item's
`transaction_id` binding, or the transaction's `queue_item_id`, must survive so
that a later requeue can resume the transaction. A transaction purge therefore
needs the queue database to check those references, or an explicit `--no-queue`
(`queue_db_path=None`) declaration that no SQLite queue ever bound work in that
database; without it, a transaction carrying a nonempty queue item binding is
kept and counted as unverified. Older transactions saved before transaction
schema v6 have an empty `queue_item_id` while their item still names them, which
is why the check reads both sides.

With both databases, a queue purge deletes an item and its finished bound
transaction in one SQLite transaction across both files (one connection, the
transaction file as main, the queue file attached, rollback journals), so a
crash leaves neither file half of a pair. Work is deleted in batches of at most
31 queue items or 31 transactions, with eligibility decided again inside each
batch. After the start record and after each batch the purge releases the write
lock and waits for as long as the batch held it, at least 100 milliseconds and
at most one second. A running worker's write therefore waits for one batch, not
for several in a row, and fits its one-second busy timeout unless a single batch
takes about that long on a very slow disk. A transaction purge also checks up to
500 finished transactions per batch, so finished transactions newer than the
cutoff are skipped quickly instead of costing a pause every 31 rows. An item
that is requeued, or a transaction that gains a reference or loses its finish
time, before its batch commits is not deleted by that batch.

Every real run writes one durable record per database it may delete from:
`queue_purges` in the queue database (schema v8) and `transaction_purges` in the
transaction database (schema v12). A record holds the start time, cutoff,
statuses, operator, reason and the counts deleted per table, updated in the same
commit as each batch, and its `finished_at` is set when the run ends. A record
whose `finished_at` is null belongs to a run that is still going or was
interrupted: its `started_at` and its counts describe what it deleted so far,
and a later run writes a new record. A dry run writes nothing.

Deleting rows does not shrink a database file. The freed pages go to SQLite's
freelist (`PRAGMA freelist_count` times `PRAGMA page_size` is the free space a
purge reports as `free_bytes`) and are reused by later writes, but the file keeps
its size. To reclaim space, run `VACUUM` (`--vacuum`) after a purge when the
workers can be stopped: it needs up to twice the size of the file in free disk
space, cannot run inside a transaction or beside a connection holding the write
lock, and keeps the database's journal policy. A failed `VACUUM` does not undo
the purge; it is reported separately. Without stopping the workers, use
`VACUUM INTO 'copy.db'` to write a compacted copy and then move it into place, or
leave the free pages to be reused. An interrupted or failed run can be rerun
safely: committed batches and their record counts stay, and the rerun recomputes
what is left.

## Transaction Persistence

Transaction history is written through:

```python
save_transaction(transaction, db_path="rpacore.db")
```

and loaded through:

```python
load_transaction(transaction_id, db_path="rpacore.db")
list_transactions(db_path="rpacore.db")
```

With `readonly=True` (the default) these loads require an existing
current-schema database and never write. A missing file raises
`FileNotFoundError`, and an older schema or a WAL-mode file raises
`RuntimeError` naming `migrate_transaction_database`. Pass `readonly=False` to
create or migrate storage as earlier releases did.

Each individual transaction load captures its header, steps, exceptions,
history, metadata and artifacts in one SQLite read transaction after schema
handling. It fetches raw rows and closes the connection before decoding JSON
or constructing domain objects. A concurrent save therefore cannot mix parts
of different checkpoints in a loaded record. Missing rows and read errors
also close the connection; decoding errors occur after it has closed.

DELETE rollback journals mean a reader can delay a writer's commit during row
capture. Records have no row or size limit, so large loads and concurrent
writes can still reach the existing one-second SQLite busy timeout, including
queue heartbeat writes when both components share a file. This adds no hidden
retry, new timeout or throughput guarantee. Domain decoding, recovery
preparation, callbacks, step execution and paused iteration hold no snapshot
lock. Separate transaction loads and paginated exports do not share one global
snapshot.

CLI list and export select full records through `query_transactions()` summary
pages ordered by normalized UTC creation time and transaction id. Each page is
loaded independently, so inserts before the cursor do not appear later while
inserts after it can appear in a later page. Updates to an already selected
transaction are visible if they commit before that individual record is loaded;
a selected transaction deleted by concurrent cleanup before its load is omitted.
This avoids a long-lived SQLite read lock and retains only one summary page at a
time. List continuation counts selected summaries, even if cleanup removes
records before load, and retains the last consumed summary page's cursor.
All-record export has no transaction-list cap and walks additional pages as needed.
Single-ID export instead fails if that record is missing; it never exports
other transactions. See the [CLI reference](cli.md#transaction-commands).
`list_transactions()` remains the compatible full-record API with its existing
bounded snapshot behavior; it filters and orders by normalized UTC creation
time.

These function parameters are still named `db_path` because they directly name
the database file being used by the function. In configuration, the transaction
database path is named `transaction_db_path` to avoid confusing it with the
queue database path.

## Configuration

Top-level transaction persistence configuration:

```toml
transaction_db_path = "rpacore.db"
```

Queue persistence remains under the queue section:

```toml
[queue]
db_path = "queue.db"
lease_timeout = 30
max_retries = 3
```

When loaded from `config.toml`, relative `transaction_db_path` and
`queue.db_path` values are resolved relative to the config file's directory.
This keeps both storage files stable when a process runs from a different
current working directory.

For generated and CLI-managed projects, place the declared transaction path in
`rpacore.toml`; the generated entrypoint uses that manifest path. A direct
library application can still pass a config-derived path explicitly.

Durable database paths cannot be blank or `:memory:`. An empty path creates a
temporary database, whitespace-only paths do not identify an intentional
durable target, and `:memory:` creates connection-local state. RPA Core uses
multiple connections for normal persistence and queue operation.

## SQLite Journal Policy

Queue databases, and transaction databases attached for queue checkpoints, use
SQLite's rollback journal rather than WAL. This is a
correctness-first policy for the supported stdlib SQLite runtimes: SQLite
documents a rare multi-connection WAL-reset corruption
race in affected releases. RPA Core does not claim that a Python package can
replace the SQLite library embedded in CPython. CI and installed-wheel jobs
record both Python and SQLite versions so this policy can be revisited from
runtime evidence. See SQLite's official
[WAL-reset bug documentation](https://www.sqlite.org/wal.html#walreset).

The installed-wheel gate runs the queue and transaction persistence tests plus
real-process checkpoint/restart probes outside the source checkout. Its CI
matrix covers Windows and Ubuntu on Python 3.11–3.14 with one shared wheel.
Each cell retains `sqlite-runtime.json` and any available JUnit report, joining the wheel
SHA-256, OS, Python, embedded SQLite version, effective journal modes and test
result. A configured cell is not proof until its tests pass for that wheel.
Precheck failures and interrupted pytest runs may leave no JUnit report; use
the failed JSON result and job diagnostics in those cases. Package-import or
identity failures may precede JSON publication; absent reports are not passing
evidence, and reports from a previous attempt are discarded before validation.
The gate checks supported migration fixtures, future-schema rejection,
concurrent claims/checkpoints, interruption before and after initial commit,
restart from a bound checkpoint, stale claim rejection and WAL
conversion/rejection for shared and separate files.

These probes preserve the existing stdlib/DELETE policy; they do not certify
every SQLite build or filesystem, power-loss recovery or exactly-once external
effects. No schema migration or examples-project update is required to run them.

Rollback journal permits concurrent workers through SQLite's normal locking;
RPA Core keeps claim, heartbeat, checkpoint, and transition transactions short
and retains bounded lock retries at the runner boundaries. Do not manually
switch an active queue or queue-run transaction database to WAL. Fenced
checkpoints reject either file when its journal mode is not `DELETE`.

After compatibility checks pass, the rollback-journal policy is applied before
schema migration. Journal mode is an independent persistent safety setting, not
part of the schema transaction: if migration fails and rolls back, the database
deliberately remains in rollback-journal mode rather than returning to WAL.

## Schema Versions

RPA Core stores component schema versions in a framework-owned table:

```text
rpacore_schema_versions
```

The current transaction persistence component is recorded as:

```text
component = "transactions"
version   = 12
```

The SQLite queue records its own component version:

```text
component = "queue"
version   = 8
```

This lets transaction and queue tables safely coexist in one SQLite file if a
user intentionally chooses the same path, while keeping their schema versions
independent.

Compatibility is checked before migrations or persistent journal changes. A
component version newer than this runtime supports is rejected without changing
the schema marker. Transaction CLI inspection additionally requires the current
transaction schema and never migrates.

## Migrations

Transaction schema migrations are explicit and sequential. The current latest
transaction schema is version 12.

`migrate_transaction_database(db_path)` is the explicit upgrade path for
transaction storage. Stop workers and back up the database first. It never
creates a missing file, leaves a current rollback-journal database untouched,
converts a WAL file to the rollback journal, and returns a
`TransactionDatabaseMigration` reporting the version it found, the current
version and whether it converted the journal. Read-only inspection
(`load_transaction`, `list_transactions`, `iter_transactions`,
`query_transactions` and the `rpacore transaction` commands) never migrates;
without this call or another write-capable path it refuses an older schema.

Version 1 stores:

- transactions
- skills
- exceptions
- transaction `created_at`
- exception `stops_execution`

Version 2 adds:

- durable transaction `state`

This migration is additive and forward-only. Rolling back to version 1 code
means the older code can coexist with the extra `transactions.state` column, but
the schema version remains recorded as version 2.

Version 3 adds:

- transaction `started_at`
- transaction `finished_at`
- append-only `transaction_history`

Version 4 adds:

- transaction metadata

Version 5 adds:

- transaction artifacts

Version 6 adds:

- monotonic transaction persistence revision
- active queue item id and claim token for queue-run checkpoints

Version 7 adds `created_at_utc` for deterministic transaction query ordering,
plus indexes for the summary-page ordering and exact metadata filter shape.
New transaction timestamps are stored in UTC. A timezone-aware legacy timestamp
is normalized during migration; a missing or timezone-naive legacy value remains
loadable but has no invented UTC instant and sorts after timestamped query rows.
An unchanged timezone-naive timestamp loaded from such a legacy row can still be
checkpointed or resumed without coercion; genuinely new naive timestamps are
rejected because their UTC instant is ambiguous.
Transaction summaries expose the UTC query key, while `load_transaction()`
preserves the original persisted timestamp representation; aware values still
represent the same instant. The migration sequence runs in an explicit SQLite
write transaction, so a failed migration rolls back its schema changes and
component version marker together.

Version 8 adds transaction `outcome_category`, `retry_disposition`, and
`failure_code`, plus the optional `code` on persisted exceptions. All
new fields default to `unknown` or empty rather than inferring missing terminal
truth from prior status, messages, or retries.

Version 9 adds immutable transaction `definition_identity`. Existing records
migrate with an empty identity because a compatible automation definition
cannot be inferred from framework version, source history, execution-unit
names, or execution history. They remain readable and exportable, but a
non-successful unidentified record cannot be resumed.

Version 10 performs the one-way execution-vocabulary migration: `skills`
becomes `steps`; exception ownership/timestamp/halt columns become `step_id`,
`occurred_at`, and `halts_remaining_steps`; and history identity columns and
event values become `step_*`. The migration rebuilds constrained tables in one
transaction, preserves all row values other than those explicit names, and
rolls back the schema and version marker together on failure.

Version 11 adds `exceptions.original_exception_class`
(`TEXT NOT NULL DEFAULT ''`) and `exceptions.cause_exception_classes`
(`TEXT NOT NULL DEFAULT '[]'`). The migration adds only those two columns;
every pre-existing row keeps its values. A legacy exception row therefore
loads with an empty class and no causes — the class was not recorded, and no
class is invented for it. A v10 database is upgraded to the current schema by
`migrate_transaction_database(db_path)` or another write-capable call such as
`save_transaction` before read-only inspection works: read-only paths refuse
an un-migrated v10 file without writing it. After migration, a schema version
11 database cannot be opened by an older rpacore; there is no downgrade path,
so stop workers and back up before upgrading.

Version 12 adds the durable transaction purge record `transaction_purges`
(`sequence`, `started_at`, nullable `finished_at`, `finished_before`, `statuses`,
`operator`, `reason` and JSON `deleted` counts) and an index on
`exceptions.step_id`, so deleting a step does not scan every exception row. It
creates only the new table and index; every existing row keeps its values. Run
`migrate_transaction_database(db_path)` (or a write-capable call such as
`save_transaction`) on a v11 database before read-only inspection works,
and after migration a schema version 12 database cannot be opened by an older
rpacore; there is no downgrade path, so stop workers and back up before
upgrading.

Private-development databases created before component schema versions are still
readable. When opened, they are migrated to transaction schema version 12 by
adding missing columns and recording the component version.

Migration defaults must not invent execution history. Current legacy defaults
are deliberately limited:

- missing `transactions.created_at` remains explicitly unknown
- missing `exceptions.stops_execution` defaults to `false`
- missing `transactions.state` defaults to an empty object
- missing `transactions.started_at` and `transactions.finished_at` remain
  explicitly unknown
- missing history defaults to no history entries
- missing metadata defaults to an empty object
- missing artifacts default to an empty list
- missing revision defaults to zero
- missing queue item id and claim token default to empty strings
- missing outcome category and retry disposition default to `unknown`
- missing transaction and exception failure codes default to empty strings
- missing definition identity defaults to an empty, unidentified value
- missing `original_exception_class` defaults to `''` (not recorded) and
  missing `cause_exception_classes` defaults to `'[]'` (no recorded causes)

Future persisted models must add fixture-based migration tests from the previous
latest schema to the new latest schema.

Queue migrations are also sequential: version 1 creates the queue item model;
version 2 adds durable transaction binding and inspection indexes; version 3
adds opaque claim tokens and the administrative override audit; version 4 adds
append-only claim attempts and poison dispositions. Migration to version 3
invalidates legacy `IN_PROGRESS` leases by returning them to `PENDING` without
discarding their transaction binding, so they must be reacquired with a token.
Version 4 begins attempt history for future claims; it does not invent attempt
records for older rows. Version 5 adds nullable `available_at` UTC timestamps;
existing items retain NULL (immediately eligible when pending), unchanged IDs,
bindings and history. Version 6 adds the `fresh_attempt` flag
(`INTEGER NOT NULL DEFAULT 0`) backing `requeue`; existing items default to
unflagged, with items, attempts, admin events and poison events unchanged.
Version 7 adds `priority` (`INTEGER NOT NULL DEFAULT 0`) and a nullable
`deadline` UTC timestamp, plus the `idx_queue_items_claim_order` index on
`(status, priority DESC, deadline IS NULL, deadline, created_at, id)` backing
the claim order; existing items get priority 0 and no deadline, so a queue that
sets neither keeps its previous `(created_at, id)` claim order, with items,
attempts, admin events and poison events unchanged. Version 8 adds
`queue_items.finished_at` (the terminal item's finish time, backfilled from the
latest attempt, admin or poison event time, else the creation time, as canonical
UTC text), the `queue_purges` record table and the
`idx_queue_items_status_finished_at` and `idx_queue_items_transaction_id`
indexes; non-finished items stay null, and an unparsable stored event time is
skipped rather than blocking the upgrade. The
whole sequential upgrade from any supported version
(every schema change, data update and version-marker write from the starting
schema through version 8) commits or rolls back as one transaction. If a
statement is rejected before execution, an exception occurs between
statements, or the process is killed before commit, the next writable open can
retry from the prior schema, rows, and version marker. The queue sets journal
mode to `DELETE` before the transaction and keeps that mode after failure.
Mid-statement I/O errors and failed commits are outside this guarantee.
Read-only inspection rejects older schemas without migrating them.

Treat transaction-schema upgrades and the queue schema upgrade as offline: stop every worker, back up
both database files together, upgrade and open both with the new runtime, then
restart workers so pending items are reacquired. Old workers reject the newer
schema on their next framework database operation, but the offline boundary is
what closes the interval between migrating separate files. For rollback, stop
workers and restore both code and database files from the same pre-upgrade
backup; never edit version markers or point an older runtime at the newer live
files.

Initial transaction creation and queue binding roll back together on failure;
the runner requires no compensating deletion. Previously bound records and
older unbound records are retained for audit.

### Delayed queue redelivery

Queue retries have a durable eligibility time independent of Engine's in-claim
retries. Retryable `fail`, lease expiry and `force_fail(retry=True)` within the
retry budget persist `available_at` with the queue state and attempt
disposition in one transaction; past the budget, `force_fail(retry=True)`
raises instead (see `requeue` above). A requeued item is due immediately
(`available_at` is NULL) unless its preserved count and a later failure
schedule a new delay.
Delay defaults to 1 second with backoff 2, capped at one day; see
[queue configuration](config.md#which-code-consumes-a-setting). Set queue
`retry_delay=0` explicitly for immediate redelivery. Positive delays have a
minimum of one microsecond. Terminal transitions and successful claims clear
the field. Reopening or changing worker settings does not recompute `available_at`.

Claims choose among eligible pending items only — pending items whose
`available_at` is due — bypassing delayed older items, and recheck eligibility
under the write lock. Priority is strict: it ranges from -100 to 100 (default
0), and the eligible item with the highest priority is claimed first, then the
earliest `deadline` among items at that priority (no deadline ranks after every
deadline at the same priority), then the earliest `created_at`, then the lowest
`id`. A deadline is an ordering cutoff, not an expiry: an item whose deadline
has passed stays claimable with its status, `retry_count` and `available_at`
unchanged by the queue. Strict priority has an accepted starvation consequence:
a lower-priority eligible item can stay unclaimed for as long as higher-priority
items keep arriving; there is no aging or bounded promotion. Other workers
cannot bypass a stored `available_at` by reusing a stale selection or claim
token. Eligibility uses UTC wall time; clock adjustments can lengthen or shorten
the elapsed wait. Queue retries and external effects remain at least once.
Selected `available_at` values are validated before claiming or quarantining
the item, and the write is fenced to the same stored value that was validated.
Noncanonical stored `available_at` UTC text raises `ValueError` without erasing
that item's `available_at` or recording a claim/quarantine event. The same rule
applies to `deadline` and `priority`: a noncanonical stored deadline on the
selected item raises `ValueError` naming `queue.deadline`, and a stored priority
that is not an integer from -100 to 100 raises naming `queue.priority`; either
makes the claim raise until the stored value is repaired, leaving the item
unchanged. Inspect and repair
externally edited storage offline; queue operations do not silently normalize it.

`run_queue_loop()` drains currently eligible work and returns normally when
none remains. Delayed pending work can remain after that return. Arrange a later
OS-scheduled or supervised invocation, inspect `available_at` with
`rpacore queue list/show`, and reopen the same queue/transaction files. With
transaction persistence, the due item resumes its existing bound transaction;
this does not create a daemon or register a schedule. Existing queue applications
and examples must arrange later invocations or select zero delay; no examples
files are modified automatically. Queue JSON consumers must adopt schema v3 and
library pages format 2; cursor v1, transaction records and Engine policy remain
unchanged by those queue format changes. See [queue compatibility](cli.md#queue-machine-readable-compatibility).

## Crash Behavior

`Engine.run()` accepts an optional strict checkpoint callback:

```python
Engine().run(ctx, checkpoint=lambda tx: save_transaction(tx, db_path))
```

When configured, the engine validates durable transaction state and calls the
checkpoint after each transaction or step state transition, including the
`step_started` checkpoint before user step code begins. Checkpoint failures
propagate and stop execution. They are not converted into successful outcomes.

For ordinary non-queue runs, `execute_transaction()` provides the same strict
SQLite checkpoint behavior without hand-writing the callback:

```python
execute_transaction(transaction, transaction_db_path="rpacore.db")
```

The transaction must carry a non-empty application-owned definition identity.
Its built-in SQLite checkpoint retries match the same short-lived `locked` or
`busy` policy used by the queue runner. Other SQLite errors remain loud.

The queue runner supplies its claim-and-revision-fenced SQLite checkpoint when
`transaction_db_path` is configured. This means a process that exits after a
step succeeds leaves that step status, durable state, timestamps, and history
saved before downstream steps begin. Public `save_transaction()` remains an
unconditional non-queue API. If it is deliberately used on a queue-bound
transaction, it advances the revision so an older runner snapshot fails closed
instead of overwriting that manual save.

Checkpoint failures prevent queue completion. The runner marks the queue item
failed and the item is retried, unless the failure happened after a terminal
business-failed step outcome, the work failed validation, or the database
shows that the save after a finished step did land — in those cases a retry
would replay work whose outcome is already decided or already saved. A stale
claim or revision is a fencing failure instead: `run_queue_loop` stops
without a queue transition, while `run_queue_worker` counts the loss, makes
no transition for that item, and continues claiming (see
[Custom Queue Providers with Local Checkpoints](#custom-queue-providers-with-local-checkpoints)
for the custom-provider case).

After any checkpoint failure, treat the in-memory `Transaction` object as a
diagnostic snapshot of the interrupted run. For durable recovery, reload the
persisted transaction and call `resume_transaction()` with fresh step
instances and the exact persisted definition identity instead of retrying the
same partially mutated object.

Runner retry has two separate layers. `Engine(max_retries=...)` owns in-process
step retry passes for `SystemException` failures inside one claimed queue item;
it increments `Transaction.retry_count`. The queue owns item delivery retry:
`SqliteQueue(max_retries=...)` increments `QueueItem.retry_count` only when
`run_queue_loop()` calls `queue.fail(..., retry=True)`. These counters are not
interchangeable, and a queue retry may resume an already persisted transaction
when `transaction_db_path` is configured. A `ConfigurationError` spends neither
layer: the Engine starts no retry pass for it, and the runner fails the item
without a queue retry.

`QueueRunSummary.processed` counts claims handed to the runner, and its legacy
`failed` counter includes every non-completed claim, including a requeue or
lease loss. Use `retry_scheduled`, `terminal_failed`, and `lease_lost` for the
separate known dispositions. `SqliteQueue.fail()` returns the durable attempt
outcome it just wrote, so those counters describe the transition that happened,
not merely the retry request. A custom `QueueProvider` may return `None`; the
runner records that as `transition_unknown` rather than guessing from its retry
argument.

The runner retries only short-lived SQLite `OperationalError` messages that
contain `locked` or `busy`. This bounded retry policy uses 3 attempts with
0.05s then 0.10s sleeps before the final attempt, and each sleep is logged with
the operation, worker id, attempt, maximum attempts, and delay. An item id is
included after a claim; claim retries have no item yet and use an empty item id.
The policy applies to built-in SQLite claims made by the runner, transaction
checkpoints, atomic initial persistence/binding, queue lease renewal, final
queue `complete()`/`fail()` transitions, and storage preparation at startup:
`SqliteQueue` construction (`queue_prepare_retry`, JSON log v3
`rpacore.queue.prepare.retry`, with an empty worker id) and the runner's
transaction database preparation (`transaction_prepare_retry`, JSON log v3
`rpacore.transaction.prepare.retry`, with the runner's worker id). Each
preparation attempt uses a fresh connection and the 1-second busy timeout,
and the runner checks stop between transaction preparation attempts. This
attempt budget is not a hard elapsed-time limit, so a lock held past about
3 seconds can still stop startup, and an exhausted retry raises the original
error unchanged. Direct claim calls and overridden or
custom-provider claim methods remain single-attempt, as described in the
[Runner Failure Policy](#runner-failure-policy). Other SQLite operational errors
remain loud and are not retried merely because they came from SQLite.

Deterministic input, wiring and configuration failures are terminal queue
outcomes. Invalid transaction wiring, invalid queue payload/state JSON, invalid
durable data, and a `ConfigurationError` from a step or `build_transaction` are
failed after one delivery attempt without queue retry. Initial validation
applies queue payload precedence first, then validates wiring, state, transaction
metadata, artifact metadata, and step arguments before any transaction database
write or queue binding. Other system failures and unexpected processing errors,
including checkpoint failures, remain retryable unless the failed step was a
business failure, the data failed validation, or the database shows that the
save after a finished step did land.

An unavoidable boundary remains: external side effects can happen just before
the checkpoint that records their success. Steps should still be idempotent
where practical.

When loading persisted data, any `IN_PROGRESS` transaction or step remains
visible as `IN_PROGRESS` until explicit recovery.
