# API Reference

The supported API is exposed from the top-level `rpacore` package. Prefer
imports such as:

```python
from rpacore import Engine, ProcessContext, Step, Transaction
```

Only symbols exported by `rpacore.__all__` are covered by the public compatibility
contract. Public submodules remain implementation locations; see
[Public Submodule Policy](public-submodules.md).

The package includes PEP 561 type information. Mypy is the supported static
checker for this release line. When `require_config`, `optional_config`, or the
matching `ProcessContext` accessors receive one concrete runtime type such as
`str` or `int`, their result is typed as that type. Tuple-type and untyped
lookups remain `object`; durable JSON-safe data does not have a public recursive
type alias.

## Execution

| Symbol | Purpose | Durable mutations and side effects |
| --- | --- | --- |
| `Engine` | Executes ordered steps in a `Transaction`. | Mutates transaction, step statuses, history, timestamps, retry count, state, metadata, and artifacts in memory. Persists only when `checkpoint` calls a persistence function. |
| `ExecutionTransition` | Frozen execution-transition-v2 fact emitted by an optional sink passed to `Engine.run()`, `execute_transaction`, or `run_queue_loop`. | Contains closed lifecycle truth and only explicitly allowlisted checkpoint state. `checkpoint_state` and `to_record()` return fresh detached dictionaries; the fact performs no I/O. |
| `execute_transaction` | Run one transaction with a `ProcessContext`, optional strict SQLite checkpoints, and optional runtime resources. Accepts optional keyword-only `transition_sink` and `transition_state_fields`. | Mutates the transaction through `Engine.run()`. When `transaction_db_path` is set, requires a non-empty definition identity before opening the database, then creates or migrates SQLite storage and checkpoints each transition. |
| `ProcessContext` | Runtime context passed to steps. | Carries durable `state`, runtime-only `resources`, config, and transaction reference. Resources are not serialized. |
| `Step` | Base class for user-authored work units. | User subclasses implement `execute(ctx)`. Side effects belong to user code. |
| `Transaction` | Unit of execution and persistence. | Stores reference, caller-owned automation `definition_identity`, lifecycle status, terminal outcome/retry truth, steps, durable state, metadata, artifacts, and history. Validates wiring and JSON-safe durable data before execution or persistence. |
| `Status` | Transaction and step status enum. | No side effects. |
| `OutcomeCategory`, `RetryDisposition` | Stable terminal work reason and actual retry decision. | No side effects. `unknown` represents legacy or incomplete truth; it is never inferred from message text or retry count. |

`Engine.run(ctx, checkpoint=...)` validates wiring and JSON-safe transaction
state, metadata, step arguments, and artifact metadata before user step code
runs. When a checkpoint callback is supplied, it is called after each
transaction or step state transition. Checkpoint failures propagate and stop
execution.

Use `execute_transaction(transaction, transaction_db_path=...,
transition_sink=..., transition_state_fields=...)` for ordinary
one-off runs that should persist strict SQLite checkpoints. Use raw
`Engine.run(ctx, checkpoint=...)` when you need to build the full
`ProcessContext` or custom persistence callback yourself.

With a `resource_scope`, `execute_transaction` lets the scope suppress an
ordinary execution exception by returning a truthy value from `__exit__`; the
transaction status and history still record the engine outcome. A scope cannot
suppress a fatal signal (`MemoryError`, `KeyboardInterrupt` or `SystemExit`) or
an `Exception` raised by `transition_sink`: both reach the caller even when
`__exit__` returns a truthy value. Cleanup still runs, and if it raises while a
fatal signal is active, the signal is still the exception raised, with the
cleanup failure added to it as an exception note.

### Execution transition sink

`Engine.run()`, `execute_transaction`, and `run_queue_loop` each accept the
same optional keyword-only sink arguments: `transition_sink=None` and
`transition_state_fields=()`. The two runners forward them to `Engine.run()`
only when a sink is given. The sink receives one `ExecutionTransition` after
each lifecycle mutation and history append. Where a checkpoint is configured,
a fact for an entry first appended in the run reaches the sink before the
checkpoint that persists the entry (for `run_queue_loop` with a custom
provider, before that checkpoint's lease check). A validation failure's
`transaction_completed` fact has no checkpoint in that run, resumed or not.
A fact is durable only once
its checkpoint commits, so emission is not a delivery guarantee: if the
checkpoint then fails and the work is redelivered, the later run emits a fact
with the same `transition_id` carrying the persisted truth, and that repeated
`transition_id` replaces the earlier fact — consumers that store facts should
deduplicate or overwrite by `transition_id`, keeping the later fact.

A resumed run first emits resume facts — one per entry of the trailing resume
block (`step_interrupted` entries followed by `transaction_resumed`) — before
it validates the transaction and before any other fact of the run. Resume
facts replay entries that may already be durable, so they are not ordered
behind a checkpoint in that run, and emitting them appends no history entry.
If validation then fails, the sink receives those resume facts before the
`transaction_completed` fact. Resume facts always carry an empty
`checkpoint_state`, even when `transition_state_fields` selects keys present
in the state. Continuity across attempts needs the same sink, or the same
store behind it, on every attempt: a sink first attached at a redelivery
starts at that run's resume facts and does not receive earlier facts. In
`run_queue_loop`, validation that rejects a built transaction before
`Engine.run` — wiring or definition-identity/binding checks during resume
preparation — emits no facts, resume or otherwise.

The sink is synchronous: if it raises, the exception propagates, user
execution stops before the next enforceable effect boundary, and the
already-applied in-memory mutation is not rolled back. In `execute_transaction`
and `run_queue_loop`, a sink exception that is an `Exception` other than
`MemoryError` is raised to the caller even when `resource_scope.__exit__`
returns a truthy value. If the sink raises while
another exception is already being handled, the sink exception supersedes it;
the lifecycle status and history already applied remain available in memory.
No retry, replay, transport, persistence, or delivery guarantee is implied.

`transition_state_fields` is an explicit allowlist of non-empty, unique state
keys. It requires a sink and is validated before transaction mutation. Selected
values must be JSON-safe, are detached at emission time, and cannot be changed
by later transaction or decoded-record mutation. Selected keys absent from
`transaction.state` are omitted. Config, metadata, resources, credentials,
exceptions, paths, and retry disposition are never copied automatically.

Execution transition format v2 is a closed 17-field record: `schema_version`,
`transition_id`, `sequence`, `occurred_at`, `event`, `transaction_id`,
`transaction_reference`, `definition_identity`, `transaction_status`,
`execution_pass`, `step_name`, `step_execution_order`, `step_status`,
`outcome_category`, `failure_code`, `retry_recommended`, and
`checkpoint_state`. `retry_recommended` is a Core classification fact, not a
durable retry decision. Consumers should call `to_record()` and reject schema
versions they do not support.

## Exceptions

| Symbol | Purpose | Retry classification |
| --- | --- | --- |
| `BusinessException` | Expected business-rule failure. | Terminal for that step unless user data or code changes. Downstream steps continue unless `halts_remaining_steps=True`. |
| `SystemException` | Technical failure such as file, network, or service errors. | Retryable by `Engine(max_retries=...)`. |
| `ConfigurationError` | Missing or mistyped configuration, raised by `ProcessContext.require_config`. A `SystemException` subclass. | Not retryable; the same configuration would fail again. Raised in a step, it records `validation_failed` / `not_requested` with the exception's code. |
| `ExecutionValidationError` | Invalid transaction wiring or invalid durable state. | Not retryable; fix code or persisted state. |
| `DefinitionIdentityError` | Missing, invalid, changed, unidentified, or incompatible automation definition identity. | Not retryable with the current definition; supply the exact compatible identity or start a new transaction. |
| `TransactionFenceError` | A durable queue checkpoint has a stale claim token or transaction revision. | Not retryable by that worker; stop and reacquire the queue item. |

Unhandled exceptions from step code are recorded as system failures.
`MemoryError` is not masked by checkpoint errors.

`ConfigurationError` raised by `ProcessContext.require_config` carries code
`rpacore.validation.config`. The Engine starts no further step or retry pass in
that run and records the transaction as `validation_failed` / `not_requested`
with that code, so both queue runners fail the item without a queue retry.
Application code may raise `ConfigurationError` itself, in a step or in
`build_transaction`; it keeps its own message and the code it gives, or an empty
code when it gives none. One raised in `build_transaction` also fails the item
without a queue retry, but records no transaction outcome, because the Engine
has not run.

`ProcessContext.require_state` accepts `business_failure=True` to classify a
missing or mistyped state value as a `BusinessException`; `optional_state`
classifies a present value of the wrong type the same way. Both accept
`halts_remaining_steps=True` to skip later steps. Without the halt, later steps
still run after a business failure. `halts_remaining_steps=True` requires
`business_failure=True`, and both arguments must be booleans.

Both `BusinessException` and `SystemException` carry two plain attributes —
not constructor parameters — that the Engine records from the exception the
step actually raised: `original_exception_class` (a `str`, default `""`) and
`cause_exception_classes` (a `tuple[str, ...]`, default `()`). The original
class is the raised class's qualified `<__module__>.<__qualname__>` name, with
`<unknown>` in place of a part whose read is not a string or itself raises.
The cause list follows CPython's own chain rule, nearest cause first and
excluding the original exception itself: follow `__cause__`; when it is
`None` and `__suppress_context__` is unset, follow `__context__` instead (so
`raise X from None` records no causes, while an explicit `__cause__` is
followed regardless of suppression). The walk stops before an exception
already visited, so cyclic chains terminate with each distinct exception at
most once, and it keeps at most 16 cause classes with no truncation marker.
A `__cause__`/`__context__` read that raises ends the walk with the classes
recorded so far.
An `ExceptionGroup` is recorded as its own class with its own
`__cause__`/`__context__` chain; its members are not walked as causes. A
legacy exception loaded from a database that predates schema v11 carries
`""` and `()` — not recorded — and saving it again never invents a class.

For an exception that is neither a `BusinessException` nor a
`SystemException`, the Engine records a `SystemException` wrapper whose
message names the original type in CPython's traceback naming — the
`__qualname__` alone for classes in `builtins` or `__main__`, otherwise the
qualified name — followed by `: ` and `str(exc)`, as in
`KeyError: 'missing_key'`. When `str(exc)` is empty the message is the type
name alone; when `str(exc)` raises an `Exception` the message is the type
name followed by `: <exception str() failed>`. An exception the step raises
as a `BusinessException` or `SystemException` (subclasses included) keeps its
own message and class, and its chain is recorded the same way.

`BusinessException` and `SystemException` accept an optional `code=`. Codes are
empty or lowercase dot-separated ASCII namespaces, such as
`acme.invoice.missing_number`; `rpacore.*` is reserved for framework-owned
causes. The Engine records its terminal transaction outcome separately from
`Status`: success is `successful`/`not_applicable`, a terminal business or
validation result is `not_requested`, and a system failure after the Engine's
configured retry budget is `retry_exhausted`. Interrupted and legacy/incomplete
records remain explicit rather than guessed.

`validation_failed` covers two cases. A `ConfigurationError` raised by a step is
recorded and persisted like any other failed run. Invalid step wiring raises
`ExecutionValidationError` before any step runs: the transaction receives its
outcome in memory before the error is re-raised. Strict persistence creates no
transaction row for invalid wiring or durable data.

Terminal failure selection uses only the latest exception on each step still
`FAILED`. Recovered or skipped steps retain diagnostic exceptions but do not
select the outcome. An unresolved system failure takes precedence over business
failures; the latest matching failure history sequence in that category supplies
the code, including an empty code. Without matching history, the highest
execution order in that category supplies the cause. A failed step with no
exception, or unsuccessful execution with no failed step, conservatively yields
`system_failed` / `retry_exhausted` with an empty code. Loading an existing
completed record preserves its captured outcome; a new completion, including
explicit same-ID resume, applies this rule.

## Persistence, Serialization, and Recovery

| Symbol | Purpose | Side effects |
| --- | --- | --- |
| `save_transaction(transaction, db_path)` | Validate and unconditionally save one non-queue transaction to SQLite. | Invalid wiring or durable data fails before the database is opened; valid input creates or migrates the database, writes transaction rows, and advances its persistence revision. A transaction's first persisted definition identity, including an empty inspection-only identity, is immutable. A non-successful record first saved without an identity cannot later be resumed. Queue runners use a fenced internal checkpoint instead. |
| `load_transaction(transaction_id, db_path, readonly=True)` | Load one coherent transaction checkpoint from SQLite, read-only by default. The default `readonly=True` never creates, migrates or locks the database for writing: a missing file raises `FileNotFoundError`, and an older schema or a WAL-mode file raises `RuntimeError` naming `migrate_transaction_database`. `readonly=False` keeps the 0.4.x writing behavior and creates or migrates storage. A non-bool `readonly` raises `TypeError`. | Captures the header and child rows in one read snapshot, closes it before decoding, and preserves persisted status values. A read-only call needs an existing current-schema rollback-journal database; an explicit `readonly=False` call creates or migrates older schemas as before. |
| `list_transactions(db_path, readonly=True)` | List persisted transactions, newest first by UTC instant, read-only by default. The default `readonly=True` never creates, migrates or locks the database for writing: a missing file raises `FileNotFoundError`, and an older schema or a WAL-mode file raises `RuntimeError` naming `migrate_transaction_database`. `readonly=False` keeps the writing behavior. A non-bool `readonly` raises `TypeError`. Its `since` filter selects by UTC instant and must be an aware `datetime`: a naive `datetime` raises `ValueError` and a `date` raises `TypeError`. Unlike `query_transactions` it compares legacy rows without a timezone as UTC instead of excluding them. | Reads SQLite; read-only by default, and writes only with `readonly=False`. A selected transaction removed by concurrent cleanup before deferred load is omitted; other load failures propagate. |
| `TransactionSummary`, `TransactionPage`, `query_transactions(...)` | Versioned, lightweight transaction query page. `readonly` defaults to `True`; a non-bool `readonly` raises `TypeError`. | Read-only by default and requires a current schema: a missing file raises `FileNotFoundError`, a WAL file or an older schema raises `RuntimeError` naming `migrate_transaction_database`, and a non-SQLite file raises `RuntimeError` naming the file; `readonly=False` keeps the writing behavior. Supports exact status-set, UTC window, reference, and top-level metadata filters. Results are ordered by normalized UTC creation time descending then id ascending; opaque cursors are bound to those filters. |
| `migrate_transaction_database(db_path)`, `TransactionDatabaseMigration` | Upgrade transaction storage to the current schema explicitly and report what happened: a frozen `TransactionDatabaseMigration(previous_version, current_version, journal_converted)` whose `migrated` property is true when the version changed. | Never creates a database: a missing file raises `FileNotFoundError`, and a non-empty file that is not SQLite raises `RuntimeError` before SQLite reads it. A current rollback-journal file is returned unchanged without a journal pragma or a write lock. A WAL file is converted to the rollback journal, and an older schema is migrated in one transaction. Stop workers and back up before upgrading. |
| `resume_transaction(transaction_id, steps, db_path=..., definition_identity=...)` | Load, validate, and prepare a persisted transaction for retry. | Requires an exact identity match for non-successful records before any in-memory mutation, reattaches executable steps, preserves history-proven skips caused by a halting business failure, and appends resume history when needed, including one `step_interrupted` entry for each step persisted `IN_PROGRESS`, which then runs again. Successful records return unchanged as an idempotent no-op. |
| `serialize_transaction(transaction)` | Convert a transaction to a JSON-safe format-v4 record. | Includes `definition_identity`, validates durable JSON fields without requiring executable wiring, and performs no I/O. |
| `TRANSACTION_FORMAT_VERSION` | Serialized transaction format (`4`). | No side effects. |

## Configuration and Paths

| Symbol | Purpose | Side effects |
| --- | --- | --- |
| `load_config(path, *, require_file=False, environ=None)` | Load and validate TOML configuration. | Reads a TOML file, applies `RPACORE__` environment overrides after it (a setting path in upper case, each `.` written `__`), and resolves database and non-empty screenshot paths relative to it. `environ=None` reads `os.environ` at call time; `environ={}` disables overrides. An unknown `RPACORE__` variable raises `ValueError` before the file is read. |
| `optional_config`, `require_config`, `require_section` | Validate config dictionaries. | No I/O. |
| `ConfigField`, `validate_config` | Validate immutable flat field specifications, including dotted nested keys, and return a plain dictionary. | No mutation or I/O. Path, filesystem, and cross-field rules remain explicit Python. |
| `resolve_config_path`, `resolve_config_paths` | Resolve path values from config. | No I/O beyond path normalization. |
| `atomic_output_path` | Yield a temporary sibling path and publish it to the destination only after the writer succeeds. | Creates a temporary file beside the destination, fsyncs the temporary file, replaces the destination with `os.replace()`, and removes failed temporary files. |

Use scalar helpers for one or two values. For repeated validation, define a
flat immutable specification and keep non-local rules in ordinary Python:

```python
from rpacore import ConfigField, validate_config

values = validate_config(
    config,
    (
        ConfigField("log_level", str, choices=("INFO", "ERROR")),
        ConfigField("queue.lease_timeout", int, min_value=1),
        ConfigField("max_retries", int, required=False, default=0, min_value=0),
    ),
)
```

The result is keyed by the same flat names, including dotted keys. Declarations
are validated when constructed, and their choices are deep-copied at that point:
`field.choices` is a public copy for inspection while validation uses a
separate private snapshot, so mutating the original objects passed as
`choices`, or the members of `field.choices`, does not change the accepted
values. A choice that cannot be deep-copied raises `TypeError` at declaration.
Membership is decided by equality, so a choice compared by identity, such as a
bare `object()` sentinel, no longer matches the original object. JSON-safe
defaults are independently copied for each missing-value result. Optional
fields without a default omit their result key. `default=None` is explicit and
must be included in the declared expected type. Defaults use Python's standard
JSON encoder with non-finite floats disallowed; values such as `datetime`,
`Decimal`, sets, bytes, and arbitrary objects are rejected. The helper does not
mutate `config`, resolve paths, access the filesystem, load secrets, interpolate
environment variables, or enforce cross-field rules.

Numeric `min_value` / `max_value` bounds must be finite. A NaN or infinite
bound is rejected with `ValueError` when a `ConfigField` is declared and when
`require_config` / `optional_config` is called. At declaration, a bound that
also fails the field's declared type raises `TypeError` instead, as before.
`None` leaves an end open. A float value checked against at least one bound
must itself be finite, but with both ends `None` NaN and infinite values are
accepted, so `None` does not replace the former `min_value=-inf,
max_value=inf` pair as a finite-only check.

## Credentials, Logging, Reports, and Notifications

`execute_transaction(config=...)` exposes config to steps without automatically
applying Engine, storage or provider settings. Inject `credentials=` explicitly
to select a provider; omission preserves the env default. Provider construction
does not read secrets. See [configuration consumers](config.md#which-code-consumes-a-setting)
and the [existing-project edit](config.md#credential-selection-in-existing-projects).

| Symbol | Purpose | Side effects |
| --- | --- | --- |
| `CredentialProvider`, `EnvCredentialProvider`, `KeyringCredentialProvider`, `CredentialNotFoundError`, `build_credential_provider` | Resolve credentials from documented providers. | Environment/keyring reads depending on provider. Credentials are not persisted by RPA Core. |
| `configure_logger`, `get_logger`, `bind_log_context` | Configure stdlib logging and scoped correlation. | Successful configuration atomically replaces RPA Core-owned handlers while preserving application handlers. Invalid configuration leaves the logger unchanged. Context is restored when a binding scope exits. |
| `ArtifactReport`, `OutcomeReport`, `ReportRecord`, `StepReport`, `TransactionReport`, `generate_report`, `render_json`, `render_html`, `render_text` | Build and render transaction reports. | `TransactionReport.outcome` directly projects captured terminal category, retry disposition, and optional failure code; it does not infer them from status, history, or queue attempts. `TransactionReport.record` is an immutable, JSON-safe report format v4 record; `render_json()` returns its canonical JSON. Report generation snapshots JSON-safe nested data and exceptions; rendering has no file I/O. |
| `NotificationPolicy`, `RunSummaryReport`, `RunSummaryFailure` | Frozen notification-policy and run-summary data types. | Construction of a policy validates its fields and performs no I/O. Summary reports carry window counts and selected failures; creating one performs no I/O. |
| `Notifier`, `EmailNotifier`, `WebhookNotifier`, `build_notifiers`, `dispatch` | Send item reports and run summaries. | Dispatch gives each notifier an isolated item-report snapshot. SMTP or HTTP requests occur when configured. Payloads can contain sensitive transaction data. |

`NotificationPolicy(notify_on="always", summary=False, summary_interval=None,
summary_every_items=None)` selects item reports and summary schedules.
`notify_on` is `"always"`, `"failure"` or `"never"`; `summary` must be a
boolean; an interval must be a finite number greater than zero; and an item
count must be an integer of at least one. Booleans are not accepted as either
numeric value. Either schedule requires `summary=True`, as does
`notify_on="never"`. Invalid values raise `TypeError` or `ValueError` naming
the field. `build_notifiers` applies the same rules with the full
`notification.<section>.<key>` names and stores the result on the notifier's
`policy` attribute. See [Notification settings](config.md#notification-settings)
for scheduling and window behavior.

`dispatch(notifiers, report, *, logger=None, on_failure=None)` honors every
notifier's policy before sending anything: `"always"` receives every report,
`"failure"` receives only a report whose `status` is `Status.FAILED`, and
`"never"` receives none. A notifier without a `policy` attribute uses the
default `NotificationPolicy()`. A policy of the wrong type, or `summary=True`
without a callable `send_summary`, raises `TypeError` naming the notifier
class before any notifier sends. `dispatch` itself sends item reports only;
the queue runners send configured summaries.

Dispatch makes at most three attempts per selected notifier, waiting 1 then 2
seconds after retryable failures. Every item attempt receives a fresh isolated
report snapshot. It retries HTTP
408/429/500/502/503/504; SMTP response errors in 400-499, unexpected SMTP
disconnects, or all-recipient refusal with only 400-499 codes; socket timeouts,
connection errors and temporary DNS failures (`EAI_AGAIN`). For `URLError`, only
those socket errors in its exception-valued `reason` qualify. Other failures,
including permanent HTTP/SMTP responses, certificate verification errors and
unknown/string reasons, stop immediately. Direct notifier `send(report)` calls
remain single-attempt and propagate their errors. A direct webhook caller
owns the propagated `HTTPError` response: its body stays readable, and the
caller should close it when finished. Dispatch consumes and closes HTTP error
responses before retrying or swallowing terminal failure.

Retry warnings use `rpacore.notifier.retry` in JSON logs, with `notifier`,
`notification_kind`, `attempt`, `max_attempts` and `wait_seconds` attributes.
Terminal errors use `rpacore.notifier.error`, retaining exception evidence,
`notification_kind`, and actual attempt/max attributes. The kind is `"item"`
for item reports and `"summary"` for run summaries. `on_failure` receives the notifier class name once for a terminal
failure; successful retries do not call it. Ordinary notification, backoff and
callback failures are contained so later notifiers and queue processing can
continue. `MemoryError`, `KeyboardInterrupt` and `SystemExit` propagate.
Notification retries do not re-execute steps or change transaction outcomes or
transaction retry counts. Queue `notification_errors` counts terminal notifier
failures, rather than individual attempts.

This changes dispatch's previous single-attempt behavior: allow up to three
seconds of extra synchronous waits plus transport time. There is no total
deadline, configurable retry policy, jitter or `Retry-After` scheduling.
Delivery is best-effort; an ambiguous acknowledgement may cause duplicates,
while exhaustion or process exit may lose a notification. No durable outbox,
delivery history or replay is provided. Use receiver-side deduplication with
transaction identity, or own delivery directly through `send` when single-call
control is needed. This retry behavior requires no schema migration or
examples-project update.

`RunSummaryReport` is a frozen report of one notifier's window in one
`run_queue_loop` or `run_queue_worker` invocation. Its fields are `worker_id`,
aware UTC `window_started_at` and `window_ended_at`, `final`, `stop_reason`,
`run_error`, `processed`, `completed`, `retry_scheduled`, `terminal_failed`,
`transition_unknown`, `lease_lost`, `failures` and `failures_omitted`.
`processed` is the sum of the five disposition counts. `stop_reason` is the
worker's `QueueWorkerStopReason` value on its final summary and is otherwise
`None`. Each `RunSummaryFailure` carries `queue_item_id`, `reference`,
`transaction_id`, `disposition`, `outcome_category`, `failure_code` and
`error`. Runner-built reports list at most 50 terminal or unattested failures
in settle order and clip failure error text and `run_error` to 500 characters.

Both shipped notifiers implement `send_summary(summary)`. Email sends a
plain-text and HTML message without attachments. Webhook posts a JSON object
with `type: "run_summary"`, a `summary` object with `format_version: 1`, and a
`text` rendering. The configured SMTP or webhook session, TLS verification,
redirect refusal, credential redaction, headers and signatures apply exactly
as they do to item reports. Queue runners send summaries through the same
bounded retry and terminal-failure handling as item reports. Direct
`send_summary` calls are single-attempt and propagate their errors, like
direct `send` calls.

`ReportRecord` is report format v4: a frozen JSON-safe record formed once by
`generate_report()`. `render_json()`, `render_text()`, and `render_html()` all
derive their output from that record, so later mutation of the legacy
`TransactionReport` convenience fields cannot change rendered operator truth.
The record carries `report_format_version: 4`; consumers reading its fields
should gate on that version. Its embedded `transaction_record` snapshot is a
canonical transaction-v4 record that includes `definition_identity` and uses
the current step vocabulary. Each `steps[].exceptions[]` entry also carries
the recorded `original_exception_class` and `cause_exception_classes`. The
text renderer prints `class: <original_exception_class>` under each
exception — `class: (not recorded)` when the recorded class is empty, as for
exceptions loaded from databases predating schema v11 — and, only when the
cause list is non-empty, `causes: <classes joined by ", ">`. The HTML
renderer shows the same class and causes values inline, HTML-escaped. An
entry whose class fields are missing or wrongly typed (for example a
non-string original, a non-tuple cause list, or a tuple containing a
non-string) makes the record incomplete instead of raising: `complete:
false` with the `rpacore.report.record_serialization_failed` error and empty
`steps`.
The decoded record has `complete` and `errors` fields. If canonical transaction
serialization or record encoding cannot complete, it remains renderable with
`complete: false`, a stable `rpacore.report.*` error code, and only the
available transaction header; it never changes the transaction outcome. This
also covers transaction or artifact metadata that is cyclic or nested too
deeply to snapshot or encode: the report uses the existing
`rpacore.report.record_serialization_failed` code with `complete: false`.
How deep is "too deep" has no fixed cap - it depends on the interpreter's
recursion limit and the caller's stack when the report is built. These cases
extend the fallback; the existing guarantee is not narrowed.

Each `steps[].exceptions[]` entry carries a `category` of `business` for any
`BusinessException` instance (subclasses included) and `system` for every other
recorded exception. This is the business/system field report readers should use;
the entry's `type` is the exception's class name (the base class name after a
transaction has been saved and reloaded). Do not confuse this `category` with
the `type` inside the embedded `transaction_record`: that `type` is also
`business` or `system`, but it belongs to the canonical transaction record, not
to the report exception entry.

`render_html()` links only unambiguous local screenshot paths: relative paths
(including `./` and `../`), single-root POSIX paths, and fully qualified Windows
drive paths. Relative backslashes become separators; Windows drive paths become
local `file:///` targets. Filename spaces and URL delimiters are percent-encoded.
Explicit URLs (including `file:`), UNC/device paths, drive-relative or
drive-root-relative paths, authority-style prefixes, control characters, and
leading/trailing whitespace render as escaped text. Paths that cannot be
encoded as Unicode URL targets also remain text. Empty paths add no link.
Rendering does not check file existence or resolve paths against the working
directory; relative links use the report location as their base. Original
values remain intact in report JSON, text, and persisted exceptions.

`WebhookNotifier` preserves its existing payload by default. Set
`notification.webhook.include_report = true` to add a `report` member
containing report format v4. This is opt-in because reports include existing
diagnostic metadata, artifact paths, and exception details.

`WebhookNotifier(config, credentials=None)` takes an optional credential
provider. A `notification.webhook.url` of the form `{ credential = "<name>" }`,
the `notification.webhook.headers` entries that reference a credential, and
`notification.webhook.hmac_secret` read it from `credentials` on every `send`,
never at construction. A referenced URL must use `https` unless the host is
loopback. `WebhookNotifier.url` is the configured string, or `""` when `url`
references a credential. Construction without `credentials`
works when no setting references a credential and otherwise raises
`ValueError` naming the `credentials` argument; `build_notifiers(config,
credentials)` passes its provider. Constructing either notifier raises
`TypeError` or `ValueError` for an invalid section, including the `https` rule
for credential-backed headers and the `EmailNotifier` `security`, `auth` and
`username` combinations; see the
[configuration reference](config.md#notification-settings) for every rule. A
missing or malformed credential raises from `send` before any connection opens,
and `dispatch` makes one attempt.

`WebhookNotifier.send` never follows a redirect. Any 3xx answer, including 301,
302 and 303, raises `urllib.error.HTTPError` with that status, nothing is sent
to the `Location` target, and the `Location` value is not read. `dispatch`
treats it as a terminal failure: one attempt, one `rpacore.notifier.error`
record whose exception text reads `HTTP Error <status>`, and one `on_failure`
call. A receiver that accepts the POST and then answers with a redirect is
therefore reported as failed. Each send builds its own opener, so an opener
installed with `urllib.request.install_opener` does not apply to webhooks,
while proxy variables and `SSL_CERT_FILE` still apply, except that a loopback
`http` webhook carrying a credential-backed header, or whose URL comes from a
credential, bypasses proxies.

With `hmac_secret`, every POST carries `webhook-id`, `webhook-timestamp` and
`webhook-signature` (Standard Webhooks). The id is the same on each attempt for
a report and the timestamp is per attempt.

When a send fails, the notifier replaces credential values it used, and for a
webhook the URL, its path with query and its path, with `<redacted>` in the
exception text (and in an `HTTPError`'s `url`, `filename` and `geturl()`) before
it propagates, leaving the exception type, HTTP status, SMTP code, response body
and retry decision unchanged. Response headers are not edited either; see
[Security and Privacy](security.md#notifications-and-network-calls) for the
limits.

### Logging format contract

`TextFormatter` emits human-readable sections separated by ` | `. Exception
tracebacks and explicit stack information are appended as additional sections
when present, so consumers must not assume a fixed number of delimiters. Use
`JsonFormatter` for machine parsing.

JSON log format v3 uses a protected envelope with `log_format_version`, UTC
`timestamp`, `severity`, `logger`,
namespaced `event`, `message`, and nested `attributes`. Exception details use
`exception.type`, `exception.message`, and `exception.stacktrace`; explicit
stack information is `stacktrace`. The `exception` member is present when the
record carries an exception. On `step_failed` for an unexpected exception,
the log message is `Step failed: ` followed by the recorded wrapper message
(`KeyError: 'missing_key'` for a missing key), `exception.type` names the
original class while `attributes.exception_type` stays the recorded
`SystemException`. When an exception in the cause chain raises while its
traceback is formatted, `stacktrace` is `<traceback formatting failed>`. If a
formatter that is not RPA Core's raises instead, the event is logged again
without the exception.
V3 intentionally keeps attributes separate from the envelope and omits automatic config, credential, resource,
state, metadata, path, and URL fields. Framework event names are prefixed
with `rpacore.` and use dot separators; for example, `queue_run_completed`
is `rpacore.queue.run_completed` in v3. Old JSON log format selection is no
longer available.

Runner claim retries use `queue_claim_retry` (`rpacore.queue.claim.retry` in
JSON v3). A propagating run failure uses `queue_run_aborted`
(`rpacore.queue.run.aborted`) at ERROR, with partial claim/transition counts.
Normal returns retain the completion event above. See the
[runner failure policy](durability.md#runner-failure-policy) for the three-call
SQLite claim budget and the single-call custom-provider boundary.

`bind_log_context()` temporarily attaches approved scalar correlation fields
such as transaction, queue-item, worker, step, retry, and attempt identifiers.
Nested scopes restore the prior context even when execution raises. Context is
local to the current execution context: code that starts a new thread must bind
the identifiers it needs in that thread. `get_logger("my_automation")` returns
an `rpacore.application.my_automation` child, so a configured `rpacore` root
captures both framework and application events without duplicate handlers.

### Versioned record compatibility

Canonical transaction, execution-transition, query-page/cursor, report, doctor,
CLI, export, and log records are framework-owned contracts. For a given version,
their documented framework fields are closed: adding, removing, renaming,
retyping, or changing the meaning of one requires a new version. Existing
conditional fields retain their documented conditions; they do not create a
general extension point.

Doctor format v1 check details include the optional `reason`, `cause`,
`location` and `advisories` diagnostics documented in the
[CLI reference](cli.md#rpacore-doctor). These documented additions preserve the
envelope, check IDs and status vocabulary. Config advisories contain fixed
codes, known suggested setting names, notification setting names and counts;
the schema check's `network_database_path` advisory is its code alone. No
advisory contains a config value, an unknown application key name or a database
path.

Query cursors are opaque. Pass a cursor only back to the matching
`query_transactions()` call; the framework accepts its supported cursor version
and rejects unsupported versions. JSON log v3 keeps a protected envelope and
confines event attributes to `attributes`. Doctor
consumers should use check `id`, `status`, and documented detail fields;
summary prose is for people rather than semantic parsing.

## Queue Processing

| Symbol | Purpose | Side effects |
| --- | --- | --- |
| `get_queue_item(item_id, db_path)` | Return a persisted `QueueItem`, or `None` if absent. IDs are opaque nonblank strings. | Always read-only; the database path is required. |
| `QueuePage`, `query_queue_items(db_path, *, statuses=None, cursor=None, limit=100)`, `query_queue_attempts(db_path, *, item_id=None, cursor=None, limit=100)`, `query_queue_poison_events(db_path, *, item_id=None, cursor=None, limit=100)` | One typed page of items, claim attempts or poison events. | Always read-only; never creates, migrates, reclaims or quarantines. Requires existing current-schema storage and refuses WAL before opening SQLite. |
| `QueueStats`, `query_queue_stats(db_path)` | Versioned, read-only queue summary: status counts, pending due/delayed/retrying, poisoned failures and oldest timestamps. | Always read-only in one read transaction; never creates, migrates or changes storage. Requires existing current-schema storage and refuses WAL before opening SQLite. |
| `PurgeResult`, `PurgedDatabase`, `purge_queue_items(db_path, *, finished_before, ...)`, `purge_transactions(db_path, *, finished_before, queue_db_path, ...)` | Delete finished queue items (with their attempts, admin events and poison events) or finished transactions (with their steps, exceptions, history, metadata and artifacts) older than an aware cutoff, and return per-database deleted counts, kept counts and the purge record ids. | A real run prepares and mutates SQLite storage and writes one `queue_purges` or `transaction_purges` record per database it may delete from. `finished_before` must be an aware `datetime`, and a real run needs a nonblank reason. A queue purge given a transaction database deletes an item and its finished bound transaction in one commit across both files; a transaction purge needs `queue_db_path` (or `None` to declare no SQLite queue) and never writes the queue file. |
| `SqliteQueue.add_many(items)`, `SqliteQueue.add_many_once(items, *, active_statuses=...)` | Insert many items atomically, optionally skipping references that are already active. | Both validate every item before the write lock and run the whole batch in one transaction. `add_many` stores every item or none; `add_many_once` returns one boolean per item (`True` added, `False` skipped). Mutates SQLite queue state and holds the write lock for the batch. |
| `QueueItem`, `QueueStatus`, `QueueLeaseLostError`, `QueueAdminEvent`, `QueueAttempt`, `QueueAttemptOutcome`, `QueuePoisonEvent`, `QueueProvider`, `SqliteQueue` | Queue item model, statuses, claim-loss error, audited overrides, attempt/disposition records, provider contract, and SQLite implementation. | `SqliteQueue` creates/migrates and mutates SQLite queue state. Every claim receives an opaque `claim_token`; claimed-worker mutations require the current token. Its `fail()` returns the durable `retry_scheduled` or `failed` attempt disposition; custom providers may return `None` when they cannot attest it. `list_attempts()` exposes one final outcome per post-v4 claim without fabricating history for older rows. |
| `QueueRunSummary`, `run_queue_loop` | Process claimed queue items through user factories and `Engine`. Accepts optional keyword-only `transition_sink` and `transition_state_fields`, forwarded to `Engine.run()` when a sink is given (see [Execution transition sink](#execution-transition-sink)). Fatal `MemoryError`, `KeyboardInterrupt`, and `SystemExit` signals propagate after deterministic cleanup. | `processed` and `failed` remain compatibility aggregates. Use `retry_scheduled`, `terminal_failed`, `lease_lost`, and `transition_unknown` for disposition truth; unknown is never inferred from a requested retry flag. Mutates queue and transaction SQLite databases; renews leases; checkpoints transactions when `transaction_db_path` is configured. With `SqliteQueue`, durable checkpoints atomically validate its claim token plus transaction revision in one commit; with a custom `QueueProvider` the runner saves locally, binds through the provider, and lease-checks before each step starts — see [Custom Queue Providers with Local Checkpoints](durability.md#custom-queue-providers-with-local-checkpoints). Every post-claim exit stops and joins its lease heartbeat. |
| `QueueWorkerSummary`, `QueueWorkerStopReason`, `run_queue_worker` | Long-running worker: claim and process items as they become due, waiting in-process for items added later and for delayed retries, then return a summary with the reason it stopped. | Carries every `QueueRunSummary` total for the whole run, plus `stop_reason` and `scopes_entered`; see [Long-running queue worker](#long-running-queue-worker). Mutates queue and transaction databases and renews leases as `run_queue_loop` does. |

`purge_queue_items` deletes finished items and their child rows and, given a
transaction database, also their finished bound transactions in the same
commit; `purge_transactions` deletes finished transactions and needs the queue
database path to check references, or `None` when no SQLite queue exists. Both
return a `PurgeResult` (format version 1) whose `databases` tuple holds one
`PurgedDatabase` per database, with per-table `deleted` counts (a read-only
mapping), the record `purge_id` (null on a dry run), `free_bytes`, and
`vacuumed`/`vacuum_error`. A dry run counts without writing.

`QueueItem.finished_at` is the persisted finish time of a terminal item as an
aware UTC `datetime`, or `None` while it is pending or in progress. It is set on
every terminal transition, cleared when an item returns to pending, stored on
insert for an already-finished item, and backfilled by queue schema v8;
retention counts from it.

`QueueItem.available_at: datetime | None` exposes the persisted next eligible UTC
instant; `None` means no outstanding delay. The field is appended after existing
constructor fields. Inserts accept only aware datetimes or `None` and normalize
them to UTC microseconds. Claims clear the field. `SqliteQueue` accepts
`retry_delay` (default 1 second, range 0–86400) and `retry_backoff` (default 2,
finite and at least 1) in its config dictionary. Boolean values are invalid.
Retryable failures, expired leases and retrying administrative overrides that stay within the retry budget persist
`min(86400, retry_delay * retry_backoff ** (retry_count - 1))` seconds of delay,
rounded up to whole microseconds, with a minimum of one for positive delays. Zero selects immediate
redelivery. Terminal transitions clear `available_at`. Settings apply to newly
scheduled retries; reopening with different settings retains stored `available_at` values.
Queue construction retries transient lock/busy errors during storage
preparation within the bounded policy; other direct `SqliteQueue` methods
remain single-attempt.

`QueueItem.priority: int` (default `0`) and `QueueItem.deadline: datetime | None`
(default `None`) are appended after the existing constructor fields, below
`fresh_attempt`. Priority is an integer from -100 to 100 inclusive; a `bool` or
non-`int` raises `TypeError` naming `queue.priority`, and a value outside that
range raises `ValueError` naming `queue.priority`, storing nothing. Deadline
must be an aware `datetime` or `None`; a naive value raises `ValueError` naming
`queue.deadline` and any other type raises `TypeError` naming `queue.deadline`,
storing nothing. Aware deadlines are stored as canonical UTC text with six
fractional digits and read back as an equal aware `datetime`. A deadline is an
ordering cutoff only: it never expires an item, so an item whose deadline has
passed stays claimable with its status, `retry_count` and `available_at`
unchanged. Retry, lease reclaim, requeue and retrying administrative overrides
keep an item's priority and deadline.

`QueueItem.fresh_attempt: bool` (default `False`) marks an item returned for a
fresh attempt. `SqliteQueue.requeue(item_id, *, reason, reset_retries=True)`
returns a `failed` item to `pending` in one transaction with an audited
`requeue` admin event: by default it resets `retry_count` to 0 and clears claim
ownership, claim token and `available_at`, keeping the transaction
binding, priority and deadline; `reset_retries=False` keeps the count, so the remaining budget applies (an
item already at the budget gets one more attempt). Requeue sets `fresh_attempt` only when the item is bound to a
transaction. In a `run_queue_loop` run with `transaction_db_path` and a
provider that can consume the flag (`SqliteQueue`, or a custom provider
offering a callable `consume_fresh_attempt`), the runner
resumes that bound transaction with its business-failed step and the steps the
failure skipped set to pending, and consumes the flag at the attempt's first
checkpoint; the attempt's own outcome still follows the configured
`retry_business_failures` policy. Requeue refuses a non-`failed` item
(`ValueError` naming `is not failed`), a failed item whose stored payload
cannot be decoded (`payload is poisoned`), a blank reason (`ValueError`), and
an unknown id (`KeyError`), leaving the item and admin events unchanged.
`force_fail(retry=True)` past the retry budget likewise raises `ValueError`
naming `requeue` instead of incrementing the counter; use `requeue` to give an
exhausted item a fresh attempt.

`next_item()` claims among eligible pending items only — pending items whose
`available_at` is due (`None`, or at or before the queue clock's now); a delayed
item is never claimed, whatever its priority or deadline. Among eligible items,
highest `priority` wins; ties go to the earliest `deadline`, with no deadline
after every dated item at the same priority, then to the earliest `created_at`,
then to the lowest `id`. A queue in which every pending item has priority 0 and
no deadline therefore claims in the same `(created_at, id)` order as before.
`priority` and `deadline` persist in queue schema v7. `run_queue_loop()` still
drains once and can return with delayed pending work; schedule a later
invocation to process it.
The queue clock is UTC wall time, so clock adjustments affect eligibility. This
adds no exactly-once guarantee and does not change Engine retry behavior.
Stored `available_at` and `deadline` values must use canonical UTC text with six
fractional digits. A selected noncanonical `available_at` raises `ValueError`
before claiming or quarantining that item, and a noncanonical stored `deadline`
on the selected item raises `ValueError` naming `queue.deadline`, leaving the
item unchanged until the stored value is repaired; the queue never repairs
either by erasing it.

With `transaction_db_path` and `SqliteQueue`, the runner creates the initial
pending snapshot and queue binding in one commit, before executing steps; that
single commit for save and binding applies to `SqliteQueue` (including
subclasses) only. With a custom `QueueProvider`, the runner saves the pending
snapshot to the local transaction database first and then calls
`bind_transaction` — two commits — and makes one lease check before the
transaction-starts checkpoint and before each step-starts checkpoint. See
[Custom Queue Providers with Local Checkpoints](durability.md#custom-queue-providers-with-local-checkpoints)
for the provider obligations and failure outcomes.

The transaction id rule is the same shape in both modes: for an unbound item
(empty `transaction_id`), the built transaction's id must be a nonblank string
that is not in the local database yet, including by revision-zero records. An
ID collision raises an execution validation failure and terminally fails the
item without overwriting the existing record, and in custom-provider mode
without any `bind_transaction` call. For a bound item, the runner ignores the
built transaction's id and resumes the transaction named by
`transaction_id`; if that transaction is not in the local database, or is
recorded as another queue item's, no step runs and the item fails without retry
with its binding unchanged (see
[how to recover](durability.md#custom-queue-providers-with-local-checkpoints);
the ownership rule applies to `SqliteQueue` too). With
`SqliteQueue`, initialization bypasses `SqliteQueue.bind_transaction()`
overrides; direct provider binding calls retain their behavior. Use the factory,
step code or `after_item` for application observation at those lifecycle points;
there is no transactional binding callback. No schema migration or
examples-repository update is required. Existing orphan records are retained.

If initial persistence rejects a blank/non-string or already-used ID,
`after_item` receives `transaction=None` and an error whose `__cause__` is an
`ExecutionValidationError`. The item fails terminally without queue retry. The
wrapper's private class is not part of the supported API.

`QueuePage[T]` has `records: tuple[T, ...]`, `has_more: bool`,
`next_cursor: str | None` and `format_version: int` (currently `2`). Limits are
integers from 1 through 1000. Item `statuses` takes a union of `QueueStatus`
values: `None` selects all, an empty iterable selects none, and repetitions or
reordering do not change cursor identity. Event `item_id` selectors use exact
equality; no selector means all events. Unknown selectors return an empty page.

Items sort by persisted `(created_at, id)` text ascending; events sort by
sequence ascending. Cursors are opaque, versioned and bound to the query kind
and normalized filters; malformed, unsupported or mismatched cursors raise
`ValueError`. Pass them back to the same query with the same filters. Each call
returns one page and closes its connection. Page format 2 adds the item
`available_at`; `priority` and `deadline` ride along on item records without a
format-version bump, so `format_version` stays 2 and
cursor format remains 1 because query positions and ordering are unchanged.
Saved v1 cursors remain accepted. Pages are current reads, not a
global snapshot: filter changes or new/backdated rows behind the cursor require
a fresh traversal. Complete enumeration requires quiescent storage.

`SqliteQueue.add_many(items)` inserts every item in one transaction: if any
insert fails, none is stored, and the exception is the one `add` would raise for
that item. `SqliteQueue.add_many_once(items, *, active_statuses=...)` does the
same while skipping an item whose reference already exists in
`active_statuses` (default `pending` and `in_progress`; `None` means any status,
and an empty selection matches nothing), returning a boolean per item: `True`
when added, `False` when skipped. An item added earlier in the same call counts
for later checks. Both validate every item before taking the write lock and
hold it for the whole batch; other connections wait at most the fixed
one-second SQLite busy timeout, so keep batches bounded. Items built in a tight loop
can share `created_at` on a coarse clock, so batch callers that need claim order
to follow their order set increasing `created_at` values. With the default
`active_statuses`, only pending and in-progress items block a reference: an
item that ends between two `add_many_once` calls is no longer active, so the
second call adds its reference again. Pass `active_statuses=None` to treat an
item in any status as queued. `add_many` with no items returns `None`, and
`add_many_once` with no items returns `()`, both without opening the database.

`query_queue_stats(db_path)` returns a `QueueStats` (format version 1) read in
one read-only transaction: counts by status, pending due/delayed/retrying,
poisoned failed items, and the oldest pending creation, next available and
oldest in-progress claim timestamps (aware UTC, or `None`). It never changes
storage; see the [CLI reference](cli.md#queue-stats) for the printed figures.

Library reads return full records, including item **payloads and claim tokens**
and attempt **claim tokens**. Treat them as sensitive; the
[queue CLI](cli.md#queue-commands) uses minimized projections instead. Invalid
payloads fail item decoding without quarantine or partial results; attempts and
poison events remain independently inspectable. No attempt history is invented
for pre-tracking rows. Storage errors propagate without repair or migration.

### Long-running queue worker

`run_queue_worker(queue, engine, build_transaction, config, credentials, *, ...)`
is the long-lived counterpart of `run_queue_loop`. Where `run_queue_loop`
drains the items eligible now and returns, the worker keeps polling and
processing items added later and delayed retries when they fall due, until a
stop condition ends the run. It returns a `QueueWorkerSummary`, which carries
every `QueueRunSummary` total for the whole run plus two worker fields:
`stop_reason`, the `QueueWorkerStopReason` member that ended the run, and
`scopes_entered`, the number of resource scopes entered during the run.
`on_finish`, when given, is called exactly once with that summary.

The stop reasons are `QueueWorkerStopReason.STOP_EVENT` (`"stop_event"`),
`MAX_ITEMS` (`"max_items"`), and `MAX_DURATION` (`"max_duration"`). A stop
request never abandons an item mid-run: the item in flight finishes with its
queue transition, and no further item is claimed.

Worker arguments (all keyword-only after `credentials`):

- `resource_scope_factory=None`: zero-argument callable returning a context
  manager; called to open a fresh scope when an item is claimed and none is
  open.
- `poll_interval=1.0`: seconds for the first idle wait; backoff doubles from
  here after each empty poll.
- `max_poll_interval=30.0`: cap, in seconds, on the idle backoff wait; must be
  at least `poll_interval`.
- `max_items=None`: claim at most this many items, then stop with
  `"max_items"`.
- `max_duration=None`: stop with `"max_duration"` once this many seconds have
  passed since the worker started.
- `release_scope_after_idle=0.0`: release the open scope after this many idle
  seconds (`0.0` releases on the first empty poll); `None` keeps one scope for
  the whole run.
- `recycle_after_items=None`: exit the scope after this many items were
  processed in it.
- `recycle_after_seconds=None`: exit the scope once it has been open this many
  seconds or more when an item settles.
- `recycle_after_failures=None`: exit the scope after this many items in a row
  settled without completing.
- `scope_check=None`: callable receiving a copy of the scope resources after
  each item; a false result or an exception exits the scope as unhealthy
  without changing the item's outcome.
- `worker_id=""`: claim identity; when empty, the machine hostname is used.
- `stop_event=None`: a `threading.Event` the worker checks between polls;
  setting it stops with `"stop_event"` after the item in flight.

The other keyword arguments match `run_queue_loop` (`worker_id` is listed
above; also `notifiers=None`, `logger=None`, `after_item=None`,
`retry_business_failures=False`, `transaction_db_path=None`,
`on_finish=None`, `transition_sink=None`, `transition_state_fields=()`).

Differences from `run_queue_loop`:

- The worker waits for later and delayed work instead of draining once and
  returning; when the provider offers a due probe it asks when work next
  falls due (see [Extension Points](extension-points.md) for the probe
  contract) instead of claiming blindly, and with neither probe it claims
  on every poll.
- Resource scope comes from a `resource_scope_factory` callable rather than a
  `resource_scope` instance, because a single context manager cannot be
  re-entered after a recycle. The factory is called after an item is claimed
  (its lease heartbeat is already running) and before `build_transaction`;
  the yielded `dict` (or `None`) is shallow-copied into each item's resources,
  so objects from a released or recycled scope never reach a later item.
- The worker never suppresses an error through the scope's `__exit__`: when
  item processing raises, the scope is exited once with that exception and
  the exception propagates even if `__exit__` returns a true value. A failure
  inside that `__exit__` is added to the exception as a note, except that
  `MemoryError`, `KeyboardInterrupt`, or `SystemExit` replaces an ordinary
  exception.
- One item's lease loss does not stop the worker: the item is counted as
  failed and lease-lost, no `complete()` or `fail()` call is made for it, and
  the worker claims the next item. Exhausted claim retries under SQLite lock
  contention likewise become an empty poll with a `queue_claim_contended`
  warning instead of ending the run. See the
  [Runner Failure Policy](durability.md#runner-failure-policy).

Concurrent workers on one queue need distinct `worker_id` values, so each
worker's claims stay identifiable and its idle jitter stays spread out.

### Testing helpers

`rpacore.testing` is a public submodule for checking a custom `QueueProvider`
before using it with `run_queue_loop`. Call
`rpacore.testing.check_queue_provider(factory)` in a test, passing a factory
that returns a fresh provider on each call; it returns `None` when every
checked obligation passes and otherwise raises `AssertionError` naming each
broken obligation. See [Extension Points](extension-points.md) for the factory
requirements, the `local_checkpoints=False` case for providers that refuse a
repeated settle, and the kit's limits.

## Manifest and Project Entrypoints

| Symbol | Purpose | Side effects |
| --- | --- | --- |
| `ProjectManifest`, `find_project_manifest`, `load_project_manifest`, `resolve_project_entrypoint` | Locate and load `rpacore.toml` and resolve the configured Python entrypoint. | Reads files, temporarily modifies `sys.path`, and replaces cached modules only within a conflicting entrypoint package namespace. Failed resolution restores that namespace; dependencies outside it retain normal Python import-cache side effects. |

## Artifacts and History

| Symbol | Purpose | Side effects |
| --- | --- | --- |
| `Artifact`, `HistoryEntry`, `HistoryEvent` | Durable records attached to transactions. | No I/O. Artifact records store paths and metadata, not file contents. |

The [CLI inspection surface](cli.md#machine-readable-compatibility) exposes the
existing query filters and stored outcomes without changing `TransactionSummary`
or the query API. For executable same-ID recovery with persisted arguments, see
the [tutorial](tutorial.md#same-id-recovery-from-a-disposable-scaffold).
