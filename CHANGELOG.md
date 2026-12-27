# Changelog

All notable user-facing changes are recorded here.

## Unreleased

### Added

- `notification.webhook.url` accepts `{ credential = "<name>" }`, so a URL that
  is itself the secret (such as a Slack webhook; sending to Slack is untested)
  stays out of `config.toml`. It is read on every send and must use `https`
  unless the host is loopback. No error or log record prints a configured URL:
  construction errors no longer quote it, and a failed send replaces the URL,
  the path with its query and the bare path, each with `<redacted>` (response
  headers and bodies are not edited). No schema change and no
  examples-repository update is needed.
- `load_config` applies `RPACORE__` environment overrides to documented
  `config.toml` settings: one variable per setting (a setting path in upper
  case with each `.` written `__`), TOML literal values for integer, number and
  boolean settings, paths resolved against the config directory, and the same
  validation as the same value in the file. An unknown `RPACORE__` name is
  refused. `load_config` gains the keyword-only `environ` parameter
  (`environ={}` disables overrides), and `rpacore doctor` lists overridden
  settings without their values. No examples-repository update is required.
- `rpacore queue purge` and `rpacore transaction purge` delete finished queue
  items and finished transactions older than `--older-than <N>d|<N>h`, with
  `--status`, a `--dry-run` that changes nothing, `--confirm --reason` for a
  real run and an optional `--vacuum`. The Python API gains
  `purge_queue_items`, `purge_transactions`, `PurgeResult` and
  `PurgedDatabase`; `QueueItem.finished_at` records when a terminal item
  finished and appears in the queue item JSON. No examples-repository update
  is required.
- Queue schema v8 adds `queue_items.finished_at`, `queue_purges` and two
  indexes; transaction schema v12 adds `transaction_purges` and an index on
  `exceptions.step_id`. A migrated database cannot be opened by older rpacore.
- `[notification.email]` and `[notification.webhook]` accept `notify_on =
  "always" | "failure" | "never"` (default `"always"`), `summary` (default
  `false`), and the optional `summary_interval` and `summary_every_items`
  schedules. Queue runners can now send final and periodic run summaries, with
  per-notifier windows, disposition counts and a bounded failure list. A
  configuration without these keys keeps the existing item reports and sends
  no summaries.
- Added the public `NotificationPolicy`, `RunSummaryReport` and
  `RunSummaryFailure` types and `send_summary` on the shipped email and webhook
  notifiers. Summaries use the existing transport protections and bounded
  delivery retries.
- `[notification.email]` accepts `security` (`"starttls"` by default, `"ssl"`
  for TLS from the first byte on port 465, or `"none"` for no encryption on port
  25), `auth` (default `true`; `false` sends no login and never reads the
  `smtp_password` credential) and `username` (the SMTP login name, default
  `from_addr`, which stays the sender address and `From` header).
  `security = "none"` requires `auth = false`, so a login is never sent without
  TLS. Both TLS modes verify the certificate and host name before any credential
  is sent. OAuth login for SMTP is not supported. A configuration without the
  new keys sends the same SMTP session as before; the one difference is that a
  non-string or non-ASCII `smtp_password` now fails the send with an error
  naming it before any connection opens.
- `[notification.webhook]` accepts `headers`, each a plain string or
  `{ credential = "<name>", prefix = "<text>" }` read from the credential
  provider on every send, and `hmac_secret = { credential = "<name>" }`, which
  signs each POST with the Standard Webhooks scheme (`webhook-id`,
  `webhook-timestamp` and `webhook-signature`; the secret is `whsec_` plus
  base64). A credential-backed header requires an `https` URL unless the host is
  loopback. `WebhookNotifier(config, credentials=None)` takes the optional
  provider, which `build_notifiers` passes. A configuration without the new keys
  sends the same request as before.
- Credential values a notifier used are replaced by `<redacted>` in the text of
  a failed notification, so a server that repeats one in an HTTP reason phrase
  or an SMTP reply no longer puts it in the exception or the logs.
- `rpacore doctor` suggests the new notification keys through its typo advisory
  and adds the nonfatal advisories `notification_cleartext_transport` (an
  unencrypted email session, or an `http` webhook URL for a host that is not
  loopback) and `notification_section_invalid` (a section `build_notifiers`
  would reject), each with a `setting` field and no configured value.
  No schema change and no examples-repository update is required.
- Every recorded step exception now durably carries its original exception
  class (`original_exception_class`) and the classes of its cause chain
  (`cause_exception_classes`, nearest first, at most 16), visible in
  `rpacore transaction show`, reports, notifications and exports. Legacy
  exceptions carry an empty class (not recorded); transaction schema v11 adds
  the two columns with empty defaults.
- Added `run_queue_worker`, a long-running queue worker that waits for new and
  delayed work and stops on a stop event, an item count, or a duration,
  returning `QueueWorkerSummary` with a `QueueWorkerStopReason`.
  `SqliteQueue.has_due_item` and the optional `next_due_at` provider hint,
  checked by the conformance kit's `due-time` obligation, let it wait without
  taking the write lock, and a late lease renewal is logged as
  `queue_lease_renewal_late`. No schema change; no examples-repository update
  is required.
- `run_queue_loop` now checkpoints locally with any `QueueProvider`, not only
  `SqliteQueue`: passing a custom provider together with
  `transaction_db_path` saves the transaction to the worker's local database,
  binds it through `bind_transaction`, and lease-checks before each step
  starts, so a redelivered item resumes its saved transaction instead of
  repeating finished steps. The single-commit save and binding remains the
  `SqliteQueue` path. Provider obligations, failure outcomes, and lease
  guidance are documented under "Custom Queue Providers with Local
  Checkpoints". No schema change and no examples-repository update is needed.
- Added `rpacore.testing.check_queue_provider`, a conformance kit for custom queue providers, and the `docs/extension-points.md` page listing the supported hooks; no schema change and no examples-repository update is needed.
- `SqliteQueue.requeue(item_id, *, reason, reset_retries=True)` returns a
  failed item to pending with an audited `requeue` admin event, optionally
  keeping its retry count, and `rpacore queue requeue <id> --reason R
  --confirm [--json]` exposes it from the CLI. For an item bound to a
  transaction, requeue stores the durable `QueueItem.fresh_attempt` flag; in a
  `run_queue_loop` run with `transaction_db_path` and a provider that can
  consume it (`SqliteQueue`, or a custom provider offering a callable
  `consume_fresh_attempt`), the next attempt resumes the
  bound transaction and re-executes the failed step and the steps its failure
  skipped once, without re-running successful steps, and consumes the flag at
  its first checkpoint. Custom providers may offer the optional
  `consume_fresh_attempt` method checked by the conformance kit's
  `fresh-attempt` obligation. Queue schema v6; no examples-repository update
  is required.
- `QueueItem.priority` (integer, -100 to 100, default 0) and
  `QueueItem.deadline` (aware `datetime` or `None`) order queue claims:
  `next_item` claims among eligible pending items by priority descending, then
  deadline ascending with no deadline last, then `created_at`, then `id`; a
  deadline never expires an item. Queue schema v7 migrates existing items with
  priority 0 and no deadline, keeping the previous claim order when neither is
  set. Queue JSON is now `schema_version` 3 with `priority` and `deadline` item
  fields; no examples-repository update is required.
- `execute_transaction` and `run_queue_loop` now accept optional
  `transition_sink` and `transition_state_fields` arguments, like
  `Engine.run`, forwarding each run's execution-transition facts to the
  caller's sink (for example logs, metrics, or an audit store) before the
  checkpoint that persists entries first appended in the run, where one is
  configured. No schema change and no examples-repository update is needed.
- `migrate_transaction_database(db_path)` and the frozen
  `TransactionDatabaseMigration` result (`previous_version`, `current_version`,
  `journal_converted`, and a `migrated` property) upgrade a transaction
  database explicitly, converting a WAL file to the rollback journal and
  reporting what changed; it never creates a missing database. Both are
  exported from top-level `rpacore`.
- `rpacore queue add` adds one item or a whole JSON-lines file of items in one
  transaction, with `--once` skipping references already queued in any status,
  and `rpacore queue stats` reports counts by status, pending due/delayed/
  retrying, poisoned failures and the oldest pending and in-progress ages in
  human or schema-3 JSON form without changing storage. The Python API gains
  `SqliteQueue.add_many`, `SqliteQueue.add_many_once`, `QueueStats` and
  `query_queue_stats`. No schema change and no examples-repository update is
  required.
- Added the [Running on a Schedule](docs/scheduling.md) guide and the
  `scripts/smoke_task_scheduler.py` smoke script: tested Windows Task Scheduler
  and Linux cron/systemd recipes for a scheduled run and a long-running queue
  worker, with a smoke that registers the Windows tasks for real. No runtime
  behaviour or schema changed, and no examples-repository update is needed.
- `rpacore doctor` warns, without changing the exit code, when a selected queue
  or transaction database is on a network location: a Windows UNC path or
  mapped/remote drive, or a listed network filesystem on Linux. The schema check
  carries `{"code": "network_database_path"}` in `details.advisories`, turns
  `pass` or `not_applicable` into `warning`, keeps `fail` as `fail`, and never
  shows the path, server, share or drive letter. No examples-repository update
  is required.
- Added the public `ConfigurationError` for missing or mistyped configuration
  read through `ProcessContext.require_config`, and the `business_failure` and
  `halts_remaining_steps` arguments on `ProcessContext.require_state` and
  `optional_state` so a step author can classify missing state as a business
  failure and optionally halt later steps. No examples-repository update is
  required.

### Changed

- **Breaking:** a queue item bound to a transaction recorded as another item's
  now fails without retry, with every queue provider, instead of running or
  being reported complete. This includes an item bound by hand through
  `bind_transaction` or added with another item's `transaction_id`; `requeue`
  the original failed item instead. See
  [the migration guide](docs/v0.5-migration.md#a-transaction-belongs-to-one-queue-item).
  No schema change and no examples-repository update is needed.
- Breaking: a missing or mistyped config key read through
  `ProcessContext.require_config` now raises `ConfigurationError`, a
  `SystemException` the Engine never retries. The step runs once, the
  transaction records `validation_failed` / `not_requested` with code
  `rpacore.validation.config`, and a queue item ends failed after one delivery
  instead of spending its retries. A `ConfigurationError` that an application
  raises in a step or in `build_transaction` is not retried either. Consumers
  that filter on `system_failed` now see `validation_failed`. No
  examples-repository update is required.
- Breaking: a resource scope no longer suppresses a fatal signal in
  `execute_transaction`. `MemoryError`, `KeyboardInterrupt` and `SystemExit`
  from a step, checkpoint or transition sink always reach the caller, as they
  already did in the queue runners, and a cleanup failure is added to the
  signal as an exception note instead of replacing it. A scope can still
  suppress an ordinary execution exception. No examples-repository update is
  required.
- The `RPACORE__` prefix is now reserved: a process holding an `RPACORE__`
  variable that is not a documented setting fails at `load_config` with a
  `ValueError` that lists the names, instead of ignoring them. Rename the
  variable or pass `environ={}` to a call that must not read the environment.
  No examples-repository update is required.
- Item reports for `notify_on = "failure"` are sent after `after_item` and the
  final `fail()` queue transition, only for a terminal (`FAILED`) or unattested
  (`None`) outcome; completed and retry-scheduled items send none. Reports for
  `notify_on = "always"` keep their earlier point before `after_item` and the
  final queue transition. Notification retry and terminal-error log records
  now carry `notification_kind = "item"` or `"summary"`. No schema change or
  migration is required, and no examples-repository update is required.
- A webhook that answers with a 301, 302 or 303 is now a delivery failure:
  `WebhookNotifier.send` raises `urllib.error.HTTPError` with that status,
  sends nothing to the `Location` target, and `dispatch` logs one failure and
  does not retry. Before, the POST was re-sent as an empty GET and the target's
  200 counted as delivered, so the report was lost. This includes an endpoint
  that accepts the POST and then redirects, for example with `303`: it is now
  reported as failed, so configure the final URL. A 300, 304, 305, 307 or 308
  answer already failed.
- Webhooks now use a private opener for each send. An opener installed with
  `urllib.request.install_opener` no longer applies to them, and tests that
  patch `urllib.request.urlopen` no longer intercept webhook requests; patch
  `urllib.request.OpenerDirector.open` or use a local server instead. Proxy
  variables and `SSL_CERT_FILE` still apply, except that a loopback `http`
  webhook carrying a credential-backed header bypasses proxies. No schema
  change and no examples-repository update is required.
- Breaking format and message changes for v0.5: transaction schema v11 (a
  v10 database is migrated by a write-capable call before read-only
  inspection works, and a migrated database cannot be opened by older
  rpacore), transaction format 4, report format 4, export format 3, and CLI
  transaction JSON `schema_version` 4. An unexpected step exception's
  persisted message now names its type — `KeyError: 'missing_key'` instead
  of only `'missing_key'`. An examples-repository update is required: the
  example tests that pin report format 3 or export format 2 must adopt the
  new versions when the examples adopt v0.5.
- `force_fail(retry=True)` past the retry budget now raises `ValueError`
  naming `requeue` and changes nothing, instead of incrementing `retry_count`
  past `max_retries`; use `requeue` to give an exhausted item a fresh attempt.
  Within the budget its behavior is unchanged. Queue schema v6; no
  examples-repository update is required.
- Resuming a transaction now records one `step_interrupted` history entry for
  each step persisted `IN_PROGRESS`, before `transaction_resumed`, in both
  `resume_transaction` and queue-bound resume in `run_queue_loop`. This is a
  deliberate standalone change to resume history: which steps run again is
  unchanged, but code that compares the exact history of a resumed transaction
  sees the added entries. No schema change and no examples-repository update is
  needed.
- `Engine.run` with a sink now emits a resumed transaction's resume facts —
  its `step_interrupted` entries and `transaction_resumed` — before its other
  facts, so a sink attached across attempts sees gap-free sequences. A sink
  that assumed `transaction_started` opens every run now receives the resume
  facts first on a resumed run. No schema change and no examples-repository
  update is needed.
- Breaking: transaction inspection is read-only by default in 0.5.
  `load_transaction`, `list_transactions` and `iter_transactions` take
  `readonly=True` by default and never create, migrate or lock a transaction
  database for writing; `query_transactions` already defaulted read-only and now
  shares the same opener and rejects a non-bool mode. A missing file raises
  `FileNotFoundError`, an older schema raises `RuntimeError` naming
  `migrate_transaction_database`, and a WAL or non-SQLite file is refused
  before SQLite opens it (also for `rpacore transaction list`, `show` and
  `export`). A non-bool `readonly`, including `readonly=None`, raises
  `TypeError`; pass `readonly=False` to keep the writing behavior.
  `list_transactions` and `iter_transactions` now reject a naive `datetime`
  with `ValueError` and a `date` with `TypeError` for `since` instead of
  warning. An examples-repository update is required:
  `examples/json_event_log_processor/tests/unit/test_main_helpers.py` lists a
  database that was never created and expects an empty result, which now
  raises `FileNotFoundError`.

### Fixed

- A queue runner no longer turns a `MemoryError` raised while it reloads a
  transaction after a failed checkpoint into a retry decision: the error leaves
  the runner with no `complete()` or `fail()` call. No schema change and no
  examples-repository update is needed.
- A purge now waits after its start record and after each batch for as long as
  the batch held the write lock (at least 100 ms, at most one second), instead
  of a fixed 100 ms between batches only. On a slow disk, a worker writing
  during a purge could miss every short pause and fail with
  `database is locked`; it now waits for one batch at most. No
  examples-repository update is required.
- Read-only and existing-file opens now work on UNC paths and mapped drives:
  the SQLite URI no longer puts the server name in the authority, so
  `rpacore doctor`, `rpacore transaction list`, queue inspection and purge dry
  runs read a database there. `rpacore doctor` no longer fails a healthy
  database on such a path; it reports the network advisory instead. The
  location stays unsupported. No examples-repository update is required.
- In the queue runners, a cleanup failure whose `str()` raises no longer
  replaces the error it is noted on, such as a fatal signal or a
  `transition_sink` exception: that error is raised with a note that reads
  `<exception str() failed>`. A fatal signal raised by that `str()` call still
  replaces an ordinary error. No examples-repository update is required.
- `MemoryError`, `KeyboardInterrupt` or `SystemExit` raised while a queue
  runner stops an item's lease heartbeat is no longer reduced to a note on an
  ordinary error that is already active, where a resource scope could suppress
  both. The signal is raised with that error as its cause. No
  examples-repository update is required.
- `execute_transaction` no longer makes a re-raised exception its own
  `__cause__`: when a scope raises the active non-fatal exception again, it is
  raised unchanged. No examples-repository update is required.

## v0.4.1 - 2026-12-12

### Changed

- Documented the single-host local-disk rule: the queue and transaction
  databases belong on a fixed local disk of one machine, not on network
  shares or in cloud-synced folders. No runtime behavior or schema changed, and
  no examples-repository update is needed.

### Fixed

- Resuming a bound queue transaction no longer fails terminally on a transient
  SQLite lock/busy error or another SQLite error: lock/busy retries within the
  bounded persistence policy, then the item schedules a queue retry with its
  binding and persisted transaction unchanged, and the next delivery resumes
  the same transaction. An ordinary `build_transaction` error (a plain
  `ValueError`) now schedules a queue retry as on first delivery, while
  validation errors still fail terminally. Missing, corrupt or mismatched
  bindings still fail terminally. No schema change or examples-repository
  update is needed.
- Unexpected step exceptions are now logged with their original class and
  traceback, and chained as the recorded wrapper's `__cause__`. Persisted
  messages, reports and the log format v3 are unchanged; no schema change and
  no examples-repository update is needed.
- `list_transactions` and `iter_transactions` now select and order by UTC
  instant, as `query_transactions` does: an aware `since` is converted to UTC,
  legacy rows without a timezone compare as UTC, and ordering is by the same
  UTC instant. A naive `datetime` or `date` `since` is read as UTC (midnight
  for a `date`) with a `FutureWarning` and becomes an error in 0.5; any other
  type raises `TypeError`. No schema change and no
  examples-repository update is needed.
- `SqliteQueue` construction and `run_queue_loop` transaction database
  preparation now retry a transient SQLite lock/busy error within the bounded
  policy (3 attempts, 0.05s then 0.10s waits, each attempt still subject to
  the 1-second busy timeout): transaction schema checks take a write lock
  only to migrate, and when all attempts are exhausted the original error is
  raised unchanged. A lock held past that bounded budget can still stop
  startup. No schema change and no examples-repository update is needed.

### Deprecated

- The defaults of `load_transaction`, `list_transactions` and
  `iter_transactions` are deprecated as writing inspection modes: a default
  call (`readonly=None`) which creates or migrates the transaction database
  warns with `FutureWarning` in 0.4.x. In 0.5 the default becomes
  `readonly=True`, which requires an existing current-schema database and
  never creates or migrates one. Until then, pass `readonly=True` to read
  without writing or `readonly=False` to keep the writing behavior without
  the warning. No schema change and no examples-repository update are needed.

## v0.4.0 - 2026-12-07

### Added

- `rpacore queue complete` and terminal `queue fail` wrap the existing audited
  overrides, requiring `--reason` and `--confirm` before storage access. They
  reuse queue storage selection and return schema-2 JSON acknowledgements or
  human output with escaped IDs. Confirmed commands inherit writable storage
  initialization, migration and WAL-to-DELETE conversion; lost acknowledgements
  require inspection before retrying. No new schema, dependency or
  examples-repository update is required.
- Notification dispatch retries selected transient SMTP/HTTP/socket failures
  up to three attempts, with 1- and 2-second waits and attempt logs. Terminal
  failure accounting and transaction outcomes remain separate. This replaces
  dispatch's single attempt: delivery can duplicate and take longer; exhaustion
  or process exit can still lose notifications. Direct notifier `send` remains
  single-attempt and preserves readable HTTP error responses for caller-owned
  cleanup; dispatch closes the errors it consumes. No schema migration,
  dependency or examples update is needed.
- Read-only queue item, attempt and poison inspection through top-level query
  functions and `rpacore queue list/show/attempts/poison`. Bounded keyset pages
  and queue-specific JSON v1 omit payloads/tokens from CLI output. Inspection
  requires current schemas, refuses WAL, and never creates, migrates, reclaims
  or quarantines storage. No migration or examples-project change is required.
- `doctor` offers nonfatal, privacy-bounded guidance for likely root, queue and
  notification setting typos and divergent explicit config/manifest transaction
  paths. Doctor-v1 config details optionally include ordered advisory codes,
  known suggested keys and counts; human summaries explain the same findings.
  Custom keys remain valid and database selection is unchanged.
- Transaction list filters for status, aware creation-time windows, reference,
  typed metadata and application run IDs, with cursor continuation and stored
  outcome fields in human list/show output. Single-record export is available
  through `transaction export --transaction-id ID` in both existing formats.
- A disposable scaffold tutorial demonstrates failure after file publication,
  separate-process recovery of the same ID, completed-step preservation,
  persisted arguments, reports and selected exports. Installed-wheel CI covers
  Windows and Ubuntu on Python 3.11–3.14 using one shared wheel artifact.
- Newly scaffolded projects enable configured framework logging on stderr,
  including verbatim step-failure exception messages under the existing
  security policy. Logging values retain existing load-time validation;
  generated entrypoints treat `NOTSET` as `DEBUG`. They
  print a human run receipt with transaction identity, saved outcome, storage
  path, and inspection guidance. Ordinary execution/checkpoint exceptions
  instead report unconfirmed durability on stderr and propagate the original
  error.
  Another plain run creates a new transaction. Existing projects are unchanged
  and require no migration.

### Breaking

- A `ConfigField` choice that cannot be deep-copied now raises `TypeError` at
  declaration instead of being accepted, and a choice compared by identity (for
  example a bare `object()` sentinel) is copied and no longer matches the
  original object. No migration or examples-repository update is needed.
- Queue delivery retries now persist a next-eligible UTC `available_at`, with
  default delay 1 second, backoff 2 and a one-day cap. Retryable failures, lease
  expiry and retrying administrative overrides share this policy. Set queue
  `retry_delay=0` for immediate redelivery. Drain-once workers can return with
  delayed pending work; applications/examples need later invocations or the
  explicit zero-delay setting. No examples files are changed automatically.
  Claims reject selected noncanonical stored deadlines before claiming or
  quarantining the item, preserving the malformed record for diagnosis.
- Queue SQLite schema advances from v4 to v5. Stop all workers and back up both
  databases before the forward transactional migration. Existing items become
  immediately eligible without changing their IDs/bindings/history. Rollback
  requires the matching pre-upgrade code and database backup.
- All queue CLI JSON envelopes advance to schema v2; item records add nullable
  `available_at`, also visible in human output. Library QueuePage format is 2;
  cursor format stays 1 and existing query positions remain valid. Historical
  v1 JSON fixtures are retained; consumers must accept v2 and its item field.

- Transaction list/show JSON advance to CLI schema v3 for truthful captured
  outcomes beside unchanged transaction-v3 records. List consumers must read
  `entry.transaction` and `entry.outcome`; show retains `payload.transaction`
  and adds `payload.outcome`. Gate interpretation on `schema_version`.
  List adds `has_more` and `next_cursor`. SQLite, query/cursor and export
  formats remain unchanged; no database migration is required.

- Report records advance from format v2 to v3. Each `steps[].exceptions[]`
  entry gains a `category` of `business` (any `BusinessException` instance,
  subclasses included) or `system` (every other recorded exception), beside the
  existing `type` class name. Consumers must gate on `report_format_version`
  before reading `category`. No database migration is needed because Core does
  not persist report records. Example tests in `rpacore-examples` that assert
  `report_format_version == 2` need an update.

- `rpacore init` now rejects invalid package basenames with usage error `2`
  before creating directories or files. Use a valid basename such as
  `my-project` instead of `my project`; accepted metadata spelling is preserved.
  Existing generated projects and durable data require no migration.

### Fixed

- `ConfigField` choices are owned by their declaration: each choice is
  deep-copied at construction into a public copy and a private snapshot read by
  `validate_config`, so mutating the caller's objects or `field.choices` no
  longer changes the accepted values. No migration, signature change or
  examples-repository update is needed.
- Reports built from transactions with cyclic or too-deeply nested transaction
  or artifact metadata stay renderable: they use the existing incomplete
  `rpacore.report.record_serialization_failed` record instead of raising
  `RecursionError`. The report format and error codes are unchanged; no
  migration or examples-repository update is required.
- `rpacore doctor` now fails a current-version queue or transaction database
  that lacks a framework table or column, instead of reporting a healthy
  schema. The schema check reports `reason="missing_schema_objects"`, marks
  the deeper checks (including `queue.health`) `not_applicable`, and exits `1`;
  it names no tables or columns. Extra tables and columns, indexes, types and
  constraints are not compared, and a WAL database is still not structurally
  checked. Doctor format v1 only gains this optional `reason` value. No
  migration or examples-repository update is required.
- Candidate validation runs the installed-wheel contract checks on the exact
  candidate wheel. No migration or examples-repository update is required.
- Candidate validation reads transaction IDs from `transaction list --json`
  entries as `entry.transaction.id`, matching the documented list shape,
  instead of failing every full run with a missing-`id` error.
- The release-candidate and installed-wheel validators no longer delete
  pre-existing work-directory content or inputs placed inside the work
  directory. A caller-supplied `--work-dir` must be new or empty and must not
  overlap `--wheel-dir` or `--prebuilt-artifacts-dir`. For the
  release-candidate validator it must not lie inside either repository, and
  `--output-dir` may sit inside it only as `<work-dir>/validation-results`. A
  missing `--wheel-dir` or `--prebuilt-artifacts-dir` is refused instead of
  being created. No migration or examples-repository update is required.
- A failed `v0.3.0` queue upgrade could leave part of the new schema committed
  under the old version marker. The whole upgrade now runs in one transaction.
  If a statement is rejected before execution, an exception occurs between
  statements, or the process is killed before commit, the next writable open
  can retry from the previous schema, rows, and marker. Journal mode remains
  `DELETE`. A `v0.3.0` queue still marked v3 with the published v4 attempts
  table and index already present can finish upgrading on writable open when
  the rest of the schema still matches v3. This fix requires no separate
  migration or example-project update.
- Terminal transaction outcomes now use unresolved failures. Recovered system
  errors no longer override a remaining business failure. Unresolved system
  failures take precedence, with the latest matching failure history selecting
  the code. New completion, including same-ID resume, captures the correction;
  loading old records preserves their original fields and diagnostic history.
  No API, record version or schema migration changes. Existing examples need
  no migration; outcome-consuming examples should add a regression against the
  corrected wheel.

- `rpacore init` preserves a destination created concurrently and reports it
  as an existing path with exit code `2`. No migration or examples-repository
  update is required.
- Transaction loads now capture all record rows and their private revision in
  one SQLite read snapshot, closing the connection before decoding or recovery
  preparation. Queue recovery keeps that matching revision so a concurrent save
  cannot be overwritten by an older snapshot carrying a newer revision. Public
  signatures, schemas, formats and retry policy are unchanged; no migration,
  dependency or examples-repository update is required.
- Queue runners retry built-in SQLite claim lock/busy failures with three total
  attempts and 0.05/0.1-second waits, checking for stop before each call. Custom
  providers and overridden claim methods retain single-call behavior. Claim
  preparation now precedes commit, so read/decoding failures cannot strand a new
  claim. Propagating run errors emit an ERROR abort event with partial counts
  instead of normal completion, including fatal final-summary callbacks. JSON
  log v3 names the new events `rpacore.queue.claim.retry` and
  `rpacore.queue.run.aborted`. Public signatures and schemas are unchanged;
  no migration, dependency or examples-repository update is required.
- Persisted SQLite queue initialization now commits the initial pending
  transaction and its item binding together, in shared or separate database
  files, before steps run. It rejects every existing transaction ID, including
  revision-zero records, without overwriting it. This closes the process-crash
  save/bind window; old orphan records remain audit data. The runner now bypasses
  `bind_transaction` overrides during persisted initialization; direct binding
  calls retain their behavior. Move application observation to the factory,
  step code or `after_item` as appropriate. No schema migration, dependency or
  examples-repository update is required.
- New generated entrypoints explicitly build and inject the configured credential
  provider before durable work. The default remains env; construction and the
  greeting read no secrets. Existing projects can add explicit provider injection
  as described in the configuration reference; no data migration is required.
- `doctor` treats only absent discovered transaction/queue storage as unchecked
  `not_applicable`, including queue paths from explicit `--config`. Direct DB
  flags still fail on absence; an absent/invalid explicit config also fails.
  Verify configured locations and recovery/backup before recreating storage.
  Format v1 adds optional bounded `reason`, `cause`, and TOML `location` details;
  input errors omit offending values/source excerpts. Transaction inspection
  resolution errors no longer announce an empty database path.
- Future scaffolds use `generated-greeting/v2` and atomically replace one
  project-root greeting file, including nested runs and same-ID replay after
  publication failure. Persisted output arguments/state/artifacts expose absolute
  local paths; copied records keep their original destination, while a fresh run
  uses the current project root. Existing v1 projects need no migration and
  cannot be resumed with the v2 definition. Python APIs, SQLite and transaction/
  export schemas, and dependencies are unchanged.

- HTML reports and email HTML now render unsafe or ambiguous screenshot paths
  as escaped text. Local screenshot paths remain clickable, with Windows drive
  paths converted to local file URLs and filename delimiters encoded. Explicit
  URLs, UNC/device paths, control characters, and padded values are no longer
  links. Persisted screenshot values, report JSON, and text are unchanged.

- Numeric `min_value` / `max_value` configuration bounds must be finite. A NaN
  or infinite bound now fails fast with `ValueError` at `ConfigField`
  declaration and at `require_config` / `optional_config` calls (at declaration,
  the existing `TypeError` is raised where the bound also fails the declared
  type) instead of silently disabling the bound. Infinite bounds were previously
  accepted, so the `min_value=-inf, max_value=inf` idiom for a finite-only float
  with no numeric range is removed; use `None` for an open end, noting it does
  not itself require finiteness. No migration, signature change or examples
  update is needed.

See [Migrating from v0.3 to v0.4](docs/v0.4-migration.md).

## v0.3.0 - 2026-09-03

### Added

- Added caller-owned automation definition identity to durable transactions.
  Persistent one-off and queue execution require a non-empty identity, and
  recovery accepts only an exact identity match before mutating resumable state.
  The identity is independent of the RPA Core, source-control, and deployment
  versions.
- Added `DefinitionIdentityError` for missing, invalid, changed, unidentified,
  or incompatible durable definition identities.
- Added an optional synchronous execution-transition sink to `Engine.run()` and
  a frozen top-level `ExecutionTransition` format-v2 fact. Standalone calls are
  unchanged when no sink is supplied; selected checkpoint state is explicit,
  JSON-safe, minimized, and detached.

### Breaking

- Renamed the public execution object from `Skill` to `Step`, including
  transaction collections/helpers, report views, generated project packages,
  history, transitions, logging fields, and machine-record keys. The retired
  Python names have no compatibility aliases. Generic terms such as
  `arguments`, `exceptions`, `BusinessException`, `SystemException`,
  `Status.SUCCESSFUL`, and `execution_order` are unchanged.
- Renamed exception timestamps to `occurred_at` and the business-failure halt
  option to `halts_remaining_steps`. System failures still always halt the
  current execution pass.
- Advanced transaction SQLite schema 9 to 10 with a transactional, one-way
  migration from the retired table, column, and history-event vocabulary.
  Queue schema remains version 4.
- Advanced machine-readable contracts without reusing old version numbers:

  | Contract | v0.2 | v0.3 |
  | --- | --- | --- |
  | Canonical transaction | 2 | 3 |
  | Report | 1 | 2 |
  | Execution transition | 1 | 2 |
  | CLI transaction list/show | 1 | 2 |
  | JSON/NDJSON export | 1 | 2 |
  | JSON log | 1 or 2 | 3 |

  Doctor and query-cursor formats remain version 1. JSON log v3 is the sole
  JSON output; the old format selector has been removed. See
  [Migrating from v0.2 to v0.3](docs/v0.3-migration.md).

## v0.2.0 - 2026-07-29

### Added

- Added PEP 561 type information and a pinned development-only Mypy check for
  the supported top-level public API.
- Added a read-only, cursor-paginated `query_transactions()` API with compact
  transaction summaries, deterministic UTC ordering, exact filters, and
  query-specific SQLite indexes.
- Added `atomic_output_path()` for content-agnostic file publication that
  replaces destinations only after writer success.
- Added `execute_transaction()` as a one-off transaction runner with strict
  SQLite checkpoint persistence and explicit `resource_scope` support.
- Added `ConfigField` and `validate_config()` for immutable batch configuration
  specifications with dotted nested keys, frozen reusable choices, independent
  JSON-safe defaults, and plain-dictionary results.
- Added reason-bearing `SqliteQueue.force_complete()` and `force_fail()`
  administrative overrides with durable `QueueAdminEvent` inspection.
- Added durable `QueueAttempt` outcomes and `QueuePoisonEvent` inspection.
- Added `OutcomeCategory` and `RetryDisposition` terminal work vocabulary,
  plus optional namespaced failure codes on framework exceptions and persisted
  transaction outcomes.
- Added disposition-specific queue-run summary counters. `SqliteQueue.fail()`
  now returns the actual durable attempt disposition; custom providers can
  return `None`, which the runner reports as an unknown transition.
- Added `OutcomeReport` and text/HTML report fields that directly expose a
  transaction's captured outcome category, retry disposition, and optional
  failure code. The canonical JSON transaction export remains format version 1.
- Added opt-in JSON log format v2 with a protected nested attribute envelope,
  scoped scalar correlation context, corrected application logger hierarchy,
  and a terminal queue-run summary event. JSON log format v1 remains the
  default compatibility format.
- Added immutable report format v1 via `ReportRecord` and `render_json()`.
  Text and HTML reports derive from the same record, whose explicit incomplete
  state preserves visible report-generation errors without changing transaction
  outcome. Webhooks can opt in to a `report` v1 member with
  `include_report = true`; their existing default payload is unchanged.
- Added `rpacore doctor`, a versioned, privacy-bounded read-only diagnostic
  command for runtime, project, transaction, and queue storage checks. It never
  creates, migrates, repairs, imports project code, or contacts endpoints.

### Changed

- New generated projects declare their transaction path only in `rpacore.toml`;
  generated `main.py` reads that manifest path for checkpoint persistence.
- Transaction CLI list and export now select membership through normalized-UTC
  query pages, avoiding export's unbounded identifier snapshot while preserving
  JSON and NDJSON export format version 1.
- Expired leases now consume queue retry budget, and malformed pending payloads
  are quarantined so later valid work can continue.

### Breaking

- Queue claims now carry an opaque `claim_token`. Claimed-worker
  `bind_transaction()`, `renew_lease()`, `complete()`, and `fail()` calls must
  provide the current worker label and token; unguarded transitions were
  replaced by separately named administrative methods. Durable
  `run_queue_loop(transaction_db_path=...)` now requires `SqliteQueue` so claim
  and transaction writes can be fenced in one SQLite transaction.

- Queue schema version 4 records attempts and poison dispositions. Upgrade queue
  databases offline with the same stop, backup, migrate, and restart procedure
  required for the queue/transaction fencing upgrade.

- Transaction schema version 8 records terminal outcome/retry truth and optional
  failure codes. Stop workers and back up transaction databases before upgrade;
  older runtimes reject the newer schema rather than silently ignoring it.

- Renamed maintainer release validation interfaces from evidence/go-no-go
  wording to validation results and approval wording.

  | Old | New |
  | --- | --- |
  | `--release-candidate-evidence` | `--release-candidate-validation-results` |
  | `--examples-wheel-evidence` | `--examples-wheel-validation-results` |
  | `release-candidate-evidence.json` | `release-candidate-validation-results.json` |
  | `release-go-no-go.md` | `release-approval.md` |
  | `evidence` manifest key | `validation_results` manifest key |
  | `go` / `no-go` decision values | `approved` / `rejected` decision values |
  | default `evidence/` output directory | default `validation-results/` output directory |

- Updated public docs to describe the maintained `0.2.x` release line where the
  wording applies to current documentation and API coverage.
- Moved package license-file metadata to `project.license-files` and declared an
  explicit setuptools build backend to avoid deprecated build configuration.

### Fixed

- Preserved resumability for existing transactions with timezone-naive legacy
  timestamps without inventing a UTC instant for query filtering or ordering.
- Fenced administrative queue overrides before their claim snapshot so an
  override cannot transition a claim acquired concurrently by another worker.
- Guaranteed that every queue-item exit stops and joins its lease heartbeat.
- Prevented resource and lifecycle cleanup from suppressing or replacing
  `MemoryError`, `KeyboardInterrupt`, and `SystemExit`.
- Enabled certificate and hostname verification for SMTP STARTTLS before email
  credentials are sent. Private certificate authorities must be installed in
  the Python runtime's trust store.
- Rejected blank and in-memory durable SQLite paths, protected future schema
  markers from mutation, made transaction CLI inspection read-only, selected
  rollback journal for queue safety, and moved initial-transaction cleanup into
  persistence ownership.
- Validated transaction wiring and all durable JSON data before initial
  persistence, rejected execution-argument shape coercion and corrupt stored
  arguments, and preserved history-proven downstream skips from stopping
  business failures during recovery.
- Preserved exception and stack diagnostics in text and JSON logs, protected
  canonical JSON fields, made logger reconfiguration atomic and ownership-aware,
  and isolated report and notifier snapshots from observer mutation. Text logs
  can now append traceback and stack sections, and JSON v1 can include additive
  `exception` and `stack` fields.
- Prevented paused transaction exports from blocking concurrent checkpoints by
  snapshotting the ordered matching identifiers before records are yielded.
  Export intentionally has no transaction-list limit and omits identifiers
  removed by concurrent cleanup before deferred loading.
- Resolved dotted entrypoints from each manifest's project even when another
  same-named package was cached, and made non-empty `screenshot_dir` paths
  resolve relative to their configuration file. Whitespace-only values and the
  SQLite-only `:memory:` sentinel, including whitespace-padded forms, are
  rejected as screenshot directories and durable database paths.
- Prevented stale or same-label workers from renewing, binding, transitioning,
  or checkpointing a reclaimed queue item by combining per-claim tokens with
  transaction revisions. Fenced checkpoint failures leave transaction headers
  and child rows unchanged, while legacy active leases are invalidated for
  token-bearing reacquisition during schema migration.

## v0.1.1 - 2026-07-06

### Fixed

- Cleaned public documentation and package metadata language after the v0.1.0
  public release while preserving existing maintainer script names.
- Kept public docs focused on supported local-first behavior.

## v0.1.0 - 2026-07-05

RPA Core v0.1.0 is the first public compatibility baseline for local-first,
deterministic Python automation.

### Added

- `rpacore` package and `rpacore` CLI.
- `rpacore init` project scaffold with strict checkpoint persistence.
- `rpacore run` manifest-based entrypoint execution.
- Transaction inspection and export commands:
  - `rpacore transaction list`
  - `rpacore transaction show`
  - `rpacore transaction export --format json`
  - `rpacore transaction export --format ndjson`
- Public top-level API for execution steps, transactions, engine execution,
  persistence, recovery, queue processing, config, logging, reports,
  notifications, credentials, and project manifests.
- SQLite transaction persistence with explicit schema versions and migrations.
- SQLite queue provider with leases, reclaim behavior, retry accounting, and
  transaction binding.
- JSON-safe durable transaction state, metadata, history, and artifact records.
- Optional screenshot capture via the `screenshots` extra.
- Optional OS credential-store integration via the `keyring` extra.
- Repository settings documentation for release metadata, branch
  protection, required checks, and issue/security routes.
- Canonical `rpacore.dev` homepage metadata, with `rpacore.org` and
  `rpacore.net` reserved as defensive redirects.
- Release rehearsal documentation for freeze inputs, validation results, examples
  validation, and approval decisions.
- Release manifest preparation script for combining framework and examples
  rehearsal validation results into an approval draft.

### Compatibility

- Python 3.11, 3.12, 3.13, and 3.14 are supported.
- Runtime dependencies remain empty by default.
- Package license metadata uses the PEP 621 table form, with license file
  inclusion configured through the current build backend.
- The supported import boundary is the top-level `rpacore` package.
- `transaction_db_path` is the public transaction database config key.
- `ProcessContext.state` stores durable shared state; `ProcessContext.resources`
  stores runtime-only objects that are not persisted.
- Queue lease configuration uses `lease_timeout`.

### Known Limits

- RPA Core is not a sandbox; it executes user-authored Python.
- There is no runtime AI behavior or AI dependency.
- There is no managed execution service or remote worker protocol in v0.1.0.
- There is no generic per-step hard timeout or arbitrary cancellation.
- There is no automatic step discovery or configuration-defined pipeline model.
- Artifact records store paths and metadata, not file contents.

### Validation

- Installed-wheel validation passed on Windows.
- Deterministic examples validation passed from copied workspaces against a
  freshly built wheel.
- Public documentation links, stale public-doc patterns, and API-reference
  coverage are verified in CI.
