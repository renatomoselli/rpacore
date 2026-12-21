# CLI Reference

The `rpacore` command is installed by the `rpacore` package.

## `rpacore init <project_name>`

Creates a normal Python project directory containing:

- `pyproject.toml`
- `rpacore.toml`
- `config.toml`
- `main.py`
- `steps/`
- `tests/`
- `.gitignore`

The destination basename becomes `[project].name` unchanged. It must start and
end with an ASCII letter or digit; interior characters may also include `.`,
`_`, and `-`. Single letters/digits and repeated separators are accepted. Parent
directories may contain spaces. Invalid basenames return exit code `2` with an
explanation on stderr before any directories or files are created. For example,
use `rpacore init my-project` instead of `rpacore init "my project"`. Existing
generated projects are unchanged and require no data migration. A valid package
name still requires an available filesystem destination. If the destination
already exists, including when another creator makes it concurrently, init
returns exit code `2` and leaves its contents intact.

The generated `main.py` uses `execute_transaction(transaction_db_path=...)`
with the project manifest's storage path, so execution and default inspection
refer to the same durable transaction history. It also supplies a stable
application-owned `definition_identity` so an interrupted run can be resumed
only by a compatible automation definition.
It constructs `credential_provider` from config with `build_credential_provider`
and passes it explicitly to execution. Construction reads no secret; the greeting
does not request credentials. Existing projects can adopt the
[provider-injection edit](config.md#credential-selection-in-existing-projects).

New scaffolds use `generated-greeting/v2`. Their default `greeting.txt` is
anchored to the project root, including runs from nested directories. The step
publishes a complete temporary sibling with `atomic_output_path` before recording
state/artifact metadata. Re-execution replaces the same greeting bytes rather
than appending; publication and the SQLite checkpoint are separate operations.
The output argument, state, and artifact store the same absolute destination.
Inspection and exports can therefore expose account/directory names. A copied
record retains its original destination on resume; a fresh run after moving the
project computes the new project root. Existing v1 projects/records are unchanged
and require no migration; v2 code must not be used to resume v1 records.

Newly generated entrypoints configure framework logging from `config.toml`'s
`log_level` and `log_format`; earlier scaffolds did not configure logging.
Invalid values are rejected by `load_config` before transaction execution.
Generated entrypoints treat `NOTSET` as `DEBUG`, enabling all framework levels
without inheriting the root logger's threshold. Text or JSON logs go
to stderr, including step-failure exception messages without content redaction.
After execution returns normally, stdout contains a human receipt with the
transaction ID, terminal status, resolved database path, project directory, and
`rpacore transaction show <actual-id>`. Run that inspection command from the
displayed project directory. A saved failed transaction receives the same
receipt and exits `1`; a saved successful transaction exits `0`. Log filtering
does not suppress the receipt.

If execution or a checkpoint raises an ordinary exception, the generated
entrypoint reports the attempted ID, database path, and inspection action on
stderr, with durable outcome explicitly unconfirmed. It then propagates the
original error. An in-memory successful status or completion log can precede
a failed final save; inspect the database before deciding how to recover.
Inspection may find no record or an earlier checkpoint. A second plain
`rpacore run` starts a new transaction with a new ID; it does not resume the
previous record. For application-owned same-ID continuation, follow the
[disposable recovery recipe](tutorial.md#same-id-recovery-from-a-disposable-scaffold).

`SystemExit` and `KeyboardInterrupt` propagate directly without a generated
receipt or abort diagnostic. An exit code alone does not confirm persistence;
use read-only transaction inspection after an interrupted run.

Receipts expose local project/storage paths but omit state, arguments, config
values, artifact contents, and exception payloads. Framework and CLI exception
logs still follow the [security guidance](security.md). These behaviors apply
to future scaffolds; existing projects require no migration. Arbitrary
entrypoints continue to own their output and exit semantics.

RPA Core distributions include the framework's `LICENSE` and `NOTICE`. The
generated project does not copy those files or add a package license field,
because the generated automation is user-owned project code. Add your own
license or provenance files when you publish or share it.

Exit codes:

- `0`: project created
- `1`: project creation failed after filesystem work started
- `2`: target path already exists or input is invalid

## `rpacore run`

Finds `rpacore.toml` from the current directory, resolves `[project].entrypoint`,
and calls that Python callable. RPA Core does not discover steps or build a
pipeline from configuration; user code owns transaction wiring. Resolution
temporarily prioritizes the manifest's project directory and replaces a cached
entrypoint package only when it belongs to another project. The resolver never
purges modules outside the entrypoint's top-level package, although ordinary
Python imports may cache external dependencies. The process working directory
is unchanged. To run it unattended on a timer or keep a worker alive, see
[Running on a Schedule](scheduling.md).

For generated entrypoints, see the
[generated-run output contract](#rpacore-init-project_name) for stdout receipts,
stderr logs, and unconfirmed-durability diagnostics.

Exit codes:

- `0`: entrypoint returns `None` or `0`
- `1`: entrypoint raises
- `2`: manifest, entrypoint, or return-value validation fails
- `0` through `255`: propagated when the entrypoint returns an integer in that
  range

## `rpacore version`

Prints the installed package version.

## `rpacore doctor`

Runs privacy-bounded, read-only diagnostics for the local Python/SQLite runtime,
the nearest project manifest, an optional `config.toml`, and selected existing
transaction or queue databases. It never imports the project entrypoint,
creates or migrates a database, changes journal mode, contacts an endpoint, or
reads credentials, transaction state/arguments, exception messages, queue
payloads, artifact contents, or file paths from those records.

```bash
rpacore doctor
rpacore doctor --json
rpacore doctor --transaction-db path/to/rpacore.db
rpacore doctor --queue-db path/to/queue.db
rpacore doctor --config path/to/config.toml --json
```

The default command discovers `rpacore.toml` from the current directory and,
when present, uses its transaction database path and sibling `config.toml`.
Direct `--transaction-db` and `--queue-db` flags select explicit storage;
missing paths fail. `--config` selects an explicit configuration file whose
absence or invalidity fails. A queue database obtained from a valid config,
including one selected with `--config`, is discovered storage. Absent discovered
storage is `not_applicable`: it is unchecked and may not yet exist or may have
been removed. Verify the configured location and recovery/backup for established
deployments before running work that could create a new database. Absence does
not establish health or intact data. Missing default manifest/config inputs are
also `not_applicable`; found unreadable/invalid inputs and existing malformed,
incompatible, directory, or unreadable databases fail. Database checks cover current
schema compatibility, journal mode, SQLite `quick_check`, foreign-key integrity,
and bounded queue counts/claim-binding facts. A current-version schema check
also requires every framework table and column that version creates; extra
tables and columns are ignored, and indexes, column types and constraints are
not compared. The JSON result is doctor format
v1 with `pass`, `warning`, `fail`, or `not_applicable` check statuses. JSON
stdout contains one document only.

Doctor format v1 always emits these check IDs: `runtime.python`,
`runtime.sqlite`, `project.manifest`, `project.config`,
`transactions.schema`, `transactions.journal`, `transactions.quick_check`,
`transactions.foreign_keys`, `queue.schema`, `queue.journal`,
`queue.quick_check`, `queue.foreign_keys`, and `queue.health`. Database schema
details contain `version` when checked. An absent discovered database's schema
check instead has optional `reason="missing_discovered_database"`. A
current-version database that lacks a framework table or column fails its schema
check with summary `<Queue|Transaction> database schema is structurally
incomplete` and `reason="missing_schema_objects"` beside `version`; doctor
emits no table or column names, marks the deeper checks `not_applicable`
(including `queue.health`), and exits `1`. No-selection, deeper skipped checks,
and WAL checks do not carry either reason. Failed manifest
and config checks have optional `cause`: `toml_syntax`, `invalid_shape`,
`invalid_type`, `invalid_value`, `unreadable`, or `unexpected`. TOML syntax errors
also have optional `location`, normalized as `line N, column M` or
`end of document` when the parser supplies a recognized location. Unrecognized
locations are omitted. Human summaries show these same safe causes/locations,
without validator messages, offending values, or source excerpts.
Journal details contain `mode`; queue-health details
contain scalar `pending_items`, `in_progress_items`, `successful_items`,
`failed_items`, `unknown_status_items`, `bound_items`, and, when available,
`oldest_age_seconds`. When a SQLite header reports WAL, Doctor does not open the
database at all: it reports a journal warning and marks deeper checks
`not_applicable` to preserve WAL sidecars. A WAL database is not structurally checked.

The `transactions.schema` or `queue.schema` check can also carry an advisory
`{"code": "network_database_path"}` in `details.advisories` when its selected
database is on network storage. Doctor recognises a Windows UNC path and a
mapped or remote drive, and on Linux a mount of type `nfs`, `nfs4`, `cifs`,
`smb3`, `afs`, `ceph`, `lustre`, `fuse.sshfs` or `fuse.glusterfs`. macOS and
other platforms expose no standard-library filesystem type, so doctor is silent
there. The advisory turns a `pass` or `not_applicable` schema status into
`warning` and leaves a `fail` as `fail`, still carrying the advisory; the check's
other details, including `version` and `reason`, are kept. An absent discovered
database on a network path is therefore `warning` with
`reason="missing_discovered_database"` kept. The advisory never changes the exit
code and never shows the path, server, share or drive letter. No warning is not
proof that a database is on a local disk.

A valid `project.config` can report `warning` with optional
`details.advisories`. A typo entry has exactly
`code="possible_framework_key_typo"`, a known dotted `suggested_key`, and
positive integer `count` (the number of unrecognized names suggesting that
setting). Typo entries are sorted by suggested key and come first. Other
entries follow in this order:

- `{"code": "transaction_path_mismatch"}` warns that explicit config and
  manifest transaction paths differ; it contains no paths.
- `{"code": "notification_cleartext_transport", "setting": "<setting>"}` warns
  that notification content would travel without encryption. `setting` is
  `notification.email.security` or `notification.webhook.url`.
- `{"code": "notification_section_invalid", "setting": "<setting>"}` warns that
  `build_notifiers` would reject the section. `setting` is
  `notification.email` or `notification.webhook`.

The notification entries carry only the setting name: no configured value, and
no credential is read. Human summaries show every suggestion/count and name each
notification setting, and explain manifest storage authority for generated or
CLI-managed projects versus explicit library storage choice.

With valid environment overrides, `project.config` keeps its status and details
gain `details.overrides`, the sorted overridden setting names, while its summary
states how many apply. A refused override instead fails the check with
`details.cause` (`invalid_type` or `invalid_value`) and `details.variables`, the
sorted variable names, and doctor exits `1`. Neither field ever holds a value.
When the manifest's sibling `config.toml` is absent but `RPACORE__` variables
are set, doctor checks the overrides against the built-in defaults instead of
reporting `not_applicable`. Doctor reads its own process environment, so run it
under the same account and environment as the robot it inspects.
Clean config checks without overrides retain their existing empty details.

These are [nonfatal heuristics](config.md#static-guidance-before-execution),
not evidence that an application's config is unused. Unknown keys remain valid;
doctor emits no unknown names, values or raw paths. It cannot validate callable
availability, definition identity or step wiring without running user code.
An internal diagnostic failure instead returns exit `1`, leaves stdout empty
even with `--json`, and reports `Could not complete doctor diagnostics` on
stderr. It does not label that framework failure as an invalid config file or
emit exception details.

Exit codes:

- `0`: no failing checks (warnings are operator action items, not failures)
- `1`: one or more checks failed
- `2`: invalid command syntax

## Queue Commands

```bash
rpacore queue list --db path/to/queue.db --json
rpacore queue show ITEM_ID --config path/to/config.toml
rpacore queue attempts [ITEM_ID] --db path/to/queue.db --json
rpacore queue poison [ITEM_ID] --db path/to/queue.db --json
rpacore queue list --status pending --status failed --limit 20 --cursor TOKEN
```

The inspection commands (`list`, `show`, `attempts`, `poison` and `stats`) inspect existing storage without creating, migrating,
reclaiming expired leases, quarantining malformed payloads, or repairing it.
The queue schema must already be current, and all framework components must be
compatible. WAL databases are refused before SQLite is opened, preserving their
sidecars; locks and hot journals requiring recovery fail visibly. Migrate or
recover through the owning application before inspecting.

Every command accepts `--db`, `--config`, and `--json`. Selection order is:

1. `--db` selects a working-directory-relative or absolute queue database and
   bypasses all manifest/config loading, even when `--config` is supplied.
2. Otherwise `--config` selects a working-directory-relative or absolute config
   and needs no project manifest.
3. Otherwise discover the nearest `rpacore.toml` searching upward from the
   working directory, validate it without importing the entrypoint, and use its
   sibling `config.toml`.

The selected config must contain `[queue].db_path`; relative queue paths resolve
against that config's directory. A config selected with `--config`, or discovered
through the manifest, is loaded with its `RPACORE__` environment overrides;
`--db` bypasses config loading and takes precedence over them. There is no
implicit working-directory config or queue fallback. Missing selection,
malformed manifest, missing/unreadable/invalid config and missing selected
storage fail with `1`. Unlike `doctor --queue-db`, queue inspection uses `--db`,
bypasses config completely when it is supplied, and always fails for missing
selected storage.

`list` accepts repeated `--status` values forming a union of `pending`,
`in_progress`, `successful`, and `failed`; omission selects all items. `show`
requires an ID; `attempts` and `poison` accept an optional exact ID selector.
IDs are opaque nonblank strings; hex, hyphenated and application IDs are valid.
An absent `show` item returns `1`; empty queries, including events for unknown
IDs, succeed with `0`.

The three page commands accept `--limit` (default 100, range 1–1000) and
`--cursor`. Each invocation returns one page without auto-draining. Items sort
by persisted `(created_at, id)` text ascending, without UTC normalization;
events sort by sequence ascending. Human output identifies truncation and gives
the continuation token. Continue with the same filters while `has_more` is true.
Each page is a point-in-time read, not a global snapshot: claims can remove
eligible rows; new/backdated rows or items entering a filter behind the cursor
require a fresh traversal. Complete audit enumeration needs quiescent storage.

Invalid status, limit or blank ID arguments return `2` before storage selection.
Malformed, unsupported, wrong-kind or changed-filter cursors return `1`, as do
storage, decoding and serialization failures. Failures leave stdout empty;
bounded error categories and corrective guidance go to stderr without raw
config, stored diagnostic content or exception messages. Item decode failures
do not quarantine data; attempts/poison can still be inspected independently.

### Queue add

```bash
rpacore queue add --reference CASE-1 --payload-json '{"a": 1}' --priority 5 --db path/to/queue.db
rpacore queue add --from-file items.jsonl --once --create --db path/to/queue.db --json
```

`add` stores one item from `--reference`, or every item of a JSON-lines file from
`--from-file` (exactly one of the two). It accepts `--payload-json` (a JSON
object, default `{}`), `--priority` (an integer from -100 to 100, default 0) and
`--deadline` (ISO-8601 with an offset or `Z`) for one item, plus `--once`,
`--create`, `--db`, `--config` and `--json`. `--payload-json`, `--priority` and
`--deadline` cannot be combined with `--from-file`.

Each file line is one JSON object with exactly the keys `reference` (required,
non-blank string), `payload` (object, default `{}`), `priority` (integer -100 to
100, default 0) and `deadline` (ISO-8601 with an offset or `Z`, or null).
Unknown keys, repeated keys at any depth, `NaN`/`Infinity` and invalid values
are refused. Blank lines are skipped but still counted, so a reported line
number matches the file. A file is limited to 10,000 item lines and 64 MiB; it
must be UTF-8 (a BOM is allowed), and a UTF-16 byte-order mark is refused with a
message asking for UTF-8. The whole file is parsed and validated before storage
is selected, and its items are inserted in one transaction. Without `--once`,
either every line is added or none is; with `--once`, added and skipped lines
are reported while the batch still commits atomically. Items get `created_at`
values increasing by line order, so items of equal priority and deadline are
claimed in file order.

Without `--once`, a line is added even when its reference already exists. With
`--once`, a reference already present in any status is skipped and reported,
including a repeat later in the same file. This makes reruns safe: a reference
that already ended (successful or failed) still counts as queued, so to add it
again run without `--once`; to retry a failed item instead, return it with
`queue requeue`. Because `--once` matches any status, an item that ends between
two runs does not let the second run add its reference again.

Storage is selected like the other queue commands (`--db`, then `--config`,
then the nearest `rpacore.toml`). A selected database file that does not exist
is refused unless `--create` is given, which creates the queue database and
adds the items. Constructing the
writable queue can initialize a queue component in an existing compatible file,
migrate a supported older queue schema, and convert WAL to the supported
rollback journal. Back up storage and stop workers before that. A database
recording a future schema version is refused unchanged.

Exit codes: `2` for argument and file-content errors before storage selection;
`1` for selection, storage, insert and output failures; `0` on success,
including skipped items. For one item, human output names the added item or
the skipped reference; for a file, it prints the added and skipped counts and
one line per skipped line number and reference. A reference holding control
characters is shown with Python-style escapes (`\n`, `\x1b`) so each record
stays on one line; `--json` writes the `queue:add` envelope below with the
exact reference.

On Windows PowerShell 5.1, `--payload-json '{"a": 1}'` loses its double quotes
before the program receives it, so the value is refused as invalid JSON. Use
`--from-file` there, or escape the quotes for that shell.

### Queue stats

```bash
rpacore queue stats --db path/to/queue.db
rpacore queue stats --config path/to/config.toml --json
```

`stats` prints counts of `pending`, `in_progress`, `successful` and `failed`
items and their total; pending `due`, `delayed` and `retrying` figures; the
oldest pending `created_at` and its age; the next `available_at` among delayed
pending items; the oldest in-progress `claimed_at` and its age; and the count of
poisoned failed items. Ages are whole seconds from the timestamp to the read
time, rounded down and never negative. Human output labels each figure, shows
`(none)` for an absent timestamp or age, and renders ages as
`D days HH:MM:SS`; `--json` writes the `queue:stats` envelope below with ages as
integer seconds.

`stats` is read-only. It opens existing storage through a read-only connection,
requires the current queue schema, refuses WAL databases before opening SQLite,
and never creates, migrates, claims or repairs anything; the database and its
sidecars are left byte-for-byte unchanged. It accepts `--db`, `--config` and
`--json` with the same selection order as the other queue commands. Exit codes:
`0` on success, `1` for selection, storage or output failures, and `2` for
invalid command syntax.

### Queue administration

```bash
rpacore queue complete ITEM_ID --reason "External completion verified" --confirm --db path/to/queue.db
rpacore queue fail ITEM_ID --reason "Operator resolved as terminal failure" --confirm --config path/to/config.toml --json
rpacore queue requeue ITEM_ID --reason "Upstream data fixed" --confirm --db path/to/queue.db
```

Use these administrative overrides after verifying the item's external outcome.
All three require an opaque nonblank ID, a nonblank `--reason` and `--confirm`.
Missing/invalid arguments or absent confirmation return `2` with empty stdout
and stderr guidance before any manifest, config or database access. There is no
interactive prompt or preview. IDs are preserved exactly; human acknowledgements
quote them and escape control characters. The trimmed reason is stored in the
durable audit and is never echoed in acknowledgements or application errors.

`complete` wraps `force_complete()`: it marks the item `successful` and preserves
its retry count. `fail` wraps `force_fail(retry=False)`: it marks the item
terminally `failed` and increments that count; it does not requeue work. Both
preserve payload and transaction binding, clear claim ownership/token and
`available_at`, close an active attempt as `admin_override`, and append one
reasoned administrative event. They need no worker token. Invalidating a claim
cannot stop already-running step code or undo external side effects; these
commands do not rewrite a transaction's checkpoint or certify external success.

`requeue` wraps `SqliteQueue.requeue(...)`: it returns a `failed` item to
`pending`, always resetting `retry_count` to 0 and clearing claim ownership,
claim token and `available_at`, while preserving its payload, priority, deadline
and transaction binding, and appends one reasoned administrative event. Only a
`failed` item can be requeued: an item whose status is not `failed` fails with
exit `1` and `is not failed` on stderr, and a failed item whose stored payload
cannot be decoded fails with exit `1` and `payload is poisoned` on stderr; in
both cases stdout stays empty and the item is unchanged. An unknown ID fails
with exit `1`. On success the CLI prints
`Administrative requeue applied for queue item '<id>'` and exits `0`; with
`--json` it prints the acknowledgement shape below with
`command: "queue:requeue"`. The reset applies on the next delivery: the
business-failed step and the steps its failure skipped run once more only in a
`run_queue_loop` run with `transaction_db_path` and a provider that can
consume the flag (`SqliteQueue`, or a callable `consume_fresh_attempt`), which
resumes the item's bound transaction; without `transaction_db_path` a new
transaction is built and the fresh-attempt flag is ignored, and with no
callable `consume_fresh_attempt` the flag is likewise ignored.

Storage selection follows the precedence above, including `--db` bypass of
config even when both flags are supplied. A selected database must be an
existing regular file; missing files and directories fail with `1` without
creating storage. No project entrypoint or credential provider is invoked.
`complete` and `fail` do not decode item payloads before applying the
override; `requeue` decodes only to refuse a poisoned payload.

After confirmation, construction uses the existing writable `SqliteQueue`
policy. It can initialize a queue component in an existing compatible file,
migrate supported old schemas, and persistently convert WAL to DELETE
journaling. Journal conversion precedes schema setup and is outside the schema
migration transaction. These initialization effects can remain even when the
item is missing or a later mutation fails. Stop workers and back up storage
before migration or WAL conversion. Future/unknown component schemas are still
rejected before mutation; inspection commands retain their read-only policy.

Exit `0` acknowledges the administrative API's successful return. Missing IDs,
selection, storage and mutation errors return `1`, with empty stdout and bounded
stderr guidance. The acknowledgement is prepared before mutation and emitted
after it, without a later item/audit read; it does not assert the current state
under concurrent activity. Human output names the operation and quoted ID;
JSON uses the acknowledgement shape below.

An interruption or output failure after commit can leave the override applied
without a complete acknowledgement. Do not retry automatically: repeated
`complete`/`fail` calls append another event, repeated `fail` increments
retry count again, and a repeated `requeue` is refused as `is not failed`
with no new event. Inspect
state and use the Python API `SqliteQueue.list_admin_events(item_id)` before
retrying an unacknowledged call. There is no admin-event CLI command;
`queue show` alone cannot establish whether that call applied.

### Queue purge

```bash
rpacore queue purge --older-than 30d --dry-run --db path/to/queue.db
rpacore queue purge --older-than 30d --confirm --reason "Nightly retention" \
  --transaction-db path/to/rpacore.db --db path/to/queue.db --json
```

`purge` deletes finished queue items older than a cutoff, with their attempts,
administrative events and poison events, and reports what it deleted. It is a
write path: `--dry-run` reports what would be deleted and changes nothing, and
`--confirm` performs the deletion.

| Option | Meaning |
| --- | --- |
| `--older-than <N>d` or `<N>h` | Required retention duration; N is a positive integer, at most 36500 days or 876000 hours. The cutoff is the start time minus the duration and is printed in the result. |
| `--status VALUE` | Repeat for a union of `successful` and `failed`, the default when omitted. A `pending` or `in_progress` item is never eligible. |
| `--dry-run` | Report counts only. Exactly one of `--dry-run` and `--confirm` is required. |
| `--confirm` | Delete. Requires a nonblank `--reason`. |
| `--reason TEXT` | Recorded in the durable purge record; required with `--confirm`, unused on a dry run, and never printed. |
| `--vacuum` | After the last batch, run `VACUUM` on every database the run deleted from. Refused with `--dry-run`. |
| `--transaction-db PATH` | Transaction database whose finished bound transactions are deleted with their items. |
| `--db PATH`, `--config PATH` | Queue database selection, as for the other queue commands. |
| `--json` | Write the `queue:purge` envelope instead of human lines. |

Storage selection: the queue database follows `--db`, then `--config`, then the
nearest project manifest and its sibling `config.toml`. The transaction database
is `--transaction-db` when given; otherwise, with `--config`, the config's
`transaction_db_path`; in project mode, the manifest's
`[storage].transaction_db_path`; and none when only `--db` is given. A config
selected with `--config` is loaded with its `RPACORE__` environment overrides,
so an override supplies a path the file omits; `--transaction-db` and `--db` take
precedence over the environment. Every selected database file must already
exist; a missing file is refused and none is created.

An item is eligible only when its status is `successful` or `failed` and its
stored finish time is strictly earlier than the cutoff. Its bound transaction is
deleted in the same commit only when it too is `successful` or `failed` and no
remaining queue item references it; otherwise it is kept and counted. Without a
transaction database every bound item's transaction is counted as kept. Work is
deleted in bounded batches so running workers keep the write lock.

Exit codes: `0` on success; `1` for storage, batch or record failures (earlier
batches may already be deleted and recorded, and rerunning is safe) and when a
requested `VACUUM` failed after a committed purge; `2` for invalid arguments,
before any storage is selected.

### Queue machine-readable compatibility

Queue JSON has its own `schema_version: 3`, independent of transaction/export
formats; every queue command (inspection and administrative acknowledgements)
emits schema 3. Page envelopes have exactly these fields:

```json
{"schema_version":3,"command":"queue:list","limit":100,"records":[],"has_more":false,"next_cursor":null}
```

`command` is `queue:list`, `queue:attempts` or `queue:poison`; `limit` is an
integer, `records` an array, `has_more` a boolean and `next_cursor` a string when
more records exist, otherwise null. Show has exactly `schema_version`,
`command: "queue:show"`, and `item` (one item projection).

Administrative acknowledgements are three command-specific schema-3 shapes.
They contain exactly these fields:

```json
{"schema_version":3,"command":"queue:complete","item_id":"ITEM_ID","applied":true}
```

`queue:fail` and `queue:requeue` use the same fields with their own
`command` values. `item_id` is the
exact string supplied, and `applied` is the boolean `true`. There is no status,
payload, claim token, reason or subsequent audit-record projection.

`queue add` and `queue stats` use the same schema version with their own closed
shapes:

```json
{"schema_version":3,"command":"queue:add","added":[{"line":null,"id":"ITEM_ID","reference":"REF"}],"skipped":[{"line":null,"reference":"REF"}]}
```

`added` and `skipped` list every input item in its order; `line` is the 1-based
file line, or null for a single item. `queue stats` emits:

```json
{"schema_version":3,"command":"queue:stats","generated_at":"2026-10-22T12:00:00.000000+00:00","counts":{"pending":0,"in_progress":0,"successful":0,"failed":0,"total":0},"pending":{"due":0,"delayed":0,"retrying":0,"oldest_created_at":null,"oldest_age_seconds":null,"next_available_at":null},"in_progress":{"oldest_claimed_at":null,"oldest_age_seconds":null},"failed":{"poisoned":0}}
```

Every stats timestamp is an ISO-8601 UTC string with six fractional digits, or
null; ages are integer seconds or null. `counts.total` is the sum of the four
status counts. The add and stats shapes are checked against
`tests/fixtures/record-contracts/cli-queue-add-v3.json` and
`tests/fixtures/record-contracts/cli-queue-stats-v3.json`.

`queue purge` uses the same schema version with its own closed shape:

```json
{"schema_version":3,"command":"queue:purge","dry_run":false,"finished_before":"2026-11-19T12:00:00.000000+00:00","statuses":["failed","successful"],"databases":[{"component":"queue","deleted":{"queue_admin_events":1,"queue_attempts":2,"queue_items":1,"queue_poison_events":0},"purge_id":1,"free_bytes":4096,"vacuumed":false,"vacuum_error":null}],"kept":{"referenced":1,"unverified":0,"unfinished":1}}
```

`databases` holds one object per database the run recorded, including a section
with zero counts when it examined a database but deleted nothing: `component` is
`queue` or `transactions`; `deleted` counts
every table of that component, zero included; `purge_id` is this run's durable
record id, null on a dry run; `free_bytes` is the file's free space after the
run; `vacuumed` says whether a requested `VACUUM` succeeded, and `vacuum_error`
names the exception type when it failed. `kept` counts finished transactions
left because a remaining item references them (`referenced`), because no queue
was given to check them (`unverified`), or because they are not finished
(`unfinished`). The shape is checked against
`tests/fixtures/record-contracts/cli-queue-purge-v3.json`.

| Record | Exact fields and types |
| --- | --- |
| Item (`list` and `show`) | `id`, `reference`, `status`, `created_at`, `claimed_by`, `transaction_id`: strings; `retry_count`, `priority`: integers; `claimed_at`, `available_at`, `deadline`, `finished_at`: string or null. `status` is `pending`, `in_progress`, `successful` or `failed`. Empty worker/transaction strings mean unassigned/unbound. `priority` ranges from -100 to 100; `deadline` and `finished_at` are ISO-8601 strings or null. `finished_at` is the terminal item's finish time, null while pending or in progress. |
| Attempt | `sequence`: integer; `item_id`, `claimed_by`, `started_at`: strings; `finished_at`: string or null; `outcome`: string or null. Outcomes are `successful`, `retry_scheduled`, `failed`, `lease_expired`, `admin_override`; null denotes an open attempt. |
| Poison event | `sequence`: integer; `item_id`, `error_type`, `created_at`: strings. `error_type` is the recorded parser error type, not an error message. |

Timestamps are ISO-8601 strings from persisted records. Projections omit payloads,
claim tokens, configuration and raw error messages in both human and JSON output.
Allowlisted references, IDs and worker names can still contain application data;
protect captured output. Full library records carry payloads/tokens. Cursors
contain no payload or token and are versioned continuation positions, not
authorization or completeness guarantees. Framework fields are closed for each
version; consumers should check `schema_version`. Checked compatibility examples
live under `tests/fixtures/record-contracts/cli-queue-*-v3.json`; v2 and v1 files
remain historical examples. Consumers upgrading from v2 must accept
`schema_version: 3` from every queue command, read the added item `priority`
(integer) and `deadline` (ISO-8601 string or null) fields, and keep their
attempt, poison-event and acknowledgement handling unchanged — those fields are
identical to schema 2. The cursor format is unchanged and compatible: cursors
saved under schema 2 (cursor format v1) are still accepted, `queue list` keeps
`(created_at, id)` order, and library pages still report format 2.

Human list/show output includes `available_at` (the next eligible UTC instant),
`priority`, and `deadline`, with `(none)` when no delay or deadline is
outstanding (`Priority:`/`Deadline:` lines in `queue show`; `priority=`/
`deadline=` on each `queue list` line). `queue show` also prints a `Finished:`
line, `(none)` for an item that has not finished. A pending item can be delayed: it is
still listed and does not become claimed merely because inspection observes it.
A drain-once worker may have returned normally while delayed work remains;
invoke it again at or after this instant through your
[scheduler or supervisor](scheduling.md).

## Transaction Commands

Transaction commands inspect the SQLite database at `[storage].transaction_db_path`
from `rpacore.toml`. Pass `--db path/to/rpacore.db` to use a specific database.
Inspection opens an existing database through SQLite's read-only URI mode. It
does not create a missing database, migrate an older schema, rewrite a future
schema marker, or change journal mode. A WAL database is refused before SQLite
opens it, since a read-only open would leave `-wal` and `-shm` sidecars; convert
it with `migrate_transaction_database` first. Missing or incompatible databases
fail with an actionable diagnostic; upgrade storage with
`migrate_transaction_database` or through the owning application version before
inspecting it. With workers stopped and a backup taken, one command upgrades the
file and prints what changed:

```bash
python -c "from rpacore import migrate_transaction_database as m; print(m('rpacore.db'))"
```

```bash
rpacore transaction list
rpacore transaction list --json
rpacore transaction show <transaction_id>
rpacore transaction show <transaction_id> --json
rpacore transaction export --format json
rpacore transaction export --format ndjson
```

`transaction list` returns the latest 100 selected summaries by default.
`--limit N` accepts any positive cap, including values above 1,000; each query
fetches at most 1,000 summaries before loading full records read-only.

List options:

| Option | Meaning |
| --- | --- |
| `--status VALUE` | Repeat for a union of `pending`, `in_progress`, `successful`, `failed`, `skipped`. |
| `--since TIME`, `--until TIME` | Inclusive ISO-8601 creation bounds with an offset or `Z`; normalized to UTC. |
| `--reference TEXT` | Exact reference. |
| `--metadata KEY=JSON` | Repeat for exact top-level metadata matches; JSON types remain distinct. |
| `--run-id TEXT` | Shorthand for the string-valued `run_id` metadata match. Creates no run ID or grouping entity. |
| `--cursor TOKEN` | Continue the same filters from the previous page. |

Different filters combine with AND. Repeated metadata keys are usage errors,
including repeated `--run-id` or `run_id` supplied through both `--metadata` and
`--run-id`.
`--run-id example` and `--metadata 'run_id="example"'` share cursor semantics.
In PowerShell, quote the entire `KEY=JSON` argument so the JSON reaches the CLI
unchanged. Naive/invalid timestamps, inverted windows, invalid statuses and
non-JSON-safe metadata return `2` before storage access; validation diagnostics
omit metadata values. Invalid/changed-filter cursors and storage, record or
serialization failures return `1` with diagnostics on stderr and no partial
JSON stdout. Normal completion returns `0`.

```bash
rpacore transaction list --run-id example --status failed --limit 20 --json
rpacore transaction list --run-id example --status failed --limit 20 --cursor TOKEN --json
rpacore transaction list --since 2026-10-15T09:00:00-03:00 --until 2026-10-15T12:00:00Z
rpacore transaction export --transaction-id ID --format json
```

Human list/show display the captured outcome category, retry disposition, and
failure code (including `unknown` and an empty code). These values are read
from the transaction, never inferred from its last step or exception text.
Human `transaction show` also prints, under each step exception, a
`class: <original_exception_class>` line — `class: (not recorded)` when the
recorded class is empty (the common case is an exception predating schema
v11) — and, only when the recorded cause list is non-empty, a
`causes: <classes joined by ", ">` line listing the cause classes nearest
first. A
failed transaction can contain a later successful step. `--run-id` is only an
exact match against application metadata; applications choose their own values.
Human continuation instructions apply whether the database was selected with
`--db` or resolved from the project manifest.

### Transaction purge

```bash
rpacore transaction purge --older-than 90d --dry-run --db path/to/rpacore.db --no-queue
rpacore transaction purge --older-than 90d --confirm --reason "Retention" \
  --db path/to/rpacore.db --queue-db path/to/queue.db --json
```

`purge` deletes `successful` and `failed` transactions older than a cutoff,
with their steps, exceptions, history, metadata and artifacts. A transaction's
age uses its stored finish time, or its creation time when that is empty. A
`pending`, `in_progress` or `skipped` transaction, and a finished one with
neither a finish nor a creation time, is never deleted.

It takes the same `--older-than`, `--status`, `--dry-run`, `--confirm`,
`--reason`, `--vacuum` and `--json` options as
[`queue purge`](#queue-purge), plus:

| Option | Meaning |
| --- | --- |
| `--db PATH` | Transaction database, as for the other transaction commands. |
| `--queue-db PATH` | Queue database used to keep a transaction that an item still references. |
| `--no-queue` | Declare that no SQLite queue ever bound transactions in this database. |

`--queue-db` and `--no-queue` are exclusive, and `--db` requires one of them.
`--db` and `--queue-db` take precedence over a discovered configuration and its
`RPACORE__` environment overrides.
Without either flag, project mode uses the project's configured queue database.
The queue matters because a transaction referenced by a remaining item must
survive so that item's requeue can resume it; with no queue, rpacore cannot
check that reference, so a transaction carrying a nonempty queue item binding is
kept and counted as unverified. Use `--no-queue` only when no SQLite queue ever
bound work in this database. A referenced transaction is kept and counted; an
orphan that no item names is deleted.

Exit codes are the same as `queue purge`: `0` on success; `1` for storage, batch
or record failures and for a failed `VACUUM` after a committed purge; `2` for
invalid arguments, before any storage is selected.

### Machine-readable compatibility

List and show now emit `schema_version: 4` to expose stored outcome truth
alongside the closed canonical transaction-v4 record. These framework
fields are closed and independently versioned from the nested transaction:

```json
{
  "schema_version": 4,
  "command": "transaction:list",
  "limit": 100,
  "transactions": [],
  "has_more": false,
  "next_cursor": null
}
```

Each list entry has exactly `transaction` (canonical transaction-v4) and
`outcome` (`category`, `retry_disposition`, `failure_code`, all strings).
Show has exactly `schema_version`, `command` (`transaction:show`), `transaction`,
and `outcome` with the same meanings. The v4 envelope has the same fields as v3;
only the nested transaction changed, from format v3 to v4. Consumers migrating
from CLI v3 must accept `schema_version: 4` and the two new fields of each step
exception, `original_exception_class` and `cause_exception_classes`. Consumers
still on CLI v2 must also unwrap list entries as `entry.transaction` and read
the outcome beside the record. There is no compatibility-mode flag.

`transaction purge` uses the same schema version with the `transaction:purge`
command and the same envelope fields as `queue purge`, with `databases` holding
only `transactions` sections (or the shared file's sections when the queue and
transaction databases are the same file). Its shape is checked against
`tests/fixtures/record-contracts/cli-transaction-purge-v4.json`.

The SQLite transaction schema is 12 and export is format v3; query/cursor-v1 is
unchanged. A database still at schema 10 (or any older schema) is upgraded with
`migrate_transaction_database` before read-only inspection works; see
[Migrations](durability.md#migrations).

Continue using the same filters and the returned `next_cursor` while
`has_more` is true. Human list output supplies the token and continuation
instructions. Selected summaries count against `--limit`; concurrent cleanup
can shorten the rendered list, without refilling it or building a cursor from
rendered records. Null/naive legacy creation times sort after timestamped rows
and do not match time windows. Pages are current reads, not one global snapshot.

Human output is for operators. `--json` and `export` output are parseable on
stdout; diagnostics go to stderr. List and all-record export select records
through the same normalized-UTC cursor pages as `query_transactions()`. Queries
release their connections before full-record loads, avoiding an inspection-wide
read lock against checkpoints. Inserts before the cursor do not appear later;
inserts after it can appear in a later page. A selected summary deleted before
its record load is omitted. All-record export has no list cap.

`transaction export --transaction-id ID` loads exactly that ID read-only.
Blank/whitespace-only IDs return `2` before storage access; other IDs are passed
unchanged. A missing/deleted ID or unavailable/incompatible database returns `1`
with empty stdout; it never falls back to all records or a successful empty
export. Both JSON and NDJSON are export format v3. See the
[Export Format Reference](export-format.md) for buffering and sensitive data.
