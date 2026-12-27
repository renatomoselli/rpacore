# Configuration Reference

RPA Core uses two small TOML files.

## `rpacore.toml`

`rpacore.toml` is the project manifest consumed by the CLI. For a generated or
CLI-managed project, its transaction path is the storage authority for the
generated entrypoint, default transaction commands, and default doctor checks:

```toml
[project]
entrypoint = "main:main"

[storage]
transaction_db_path = "rpacore.db"
```

`[project].entrypoint` is a `module:callable` string. The callable is invoked by
`rpacore run`.

Relative paths are resolved relative to the manifest file.

## `config.toml`

`config.toml` is loaded by user code with `load_config()`:

```toml
max_retries = 2
retry_delay = 0.0
retry_backoff = 1.0
log_level = "INFO"
log_format = "text"
transaction_db_path = "rpacore.db"
screenshot_dir = ""
credential_provider = "env"

[queue]
db_path = "queue.db"
lease_timeout = 30
max_retries = 3
retry_delay = 1.0
retry_backoff = 2.0
```

Relative `transaction_db_path`, `screenshot_dir`, and `queue.db_path` values are
resolved relative to the config file. The exact empty `screenshot_dir = ""`
value remains unchanged and disables automatic screenshots. Whitespace-only
values and the SQLite `:memory:` sentinel, with or without surrounding
whitespace, are invalid screenshot directories.
Absolute paths and parent-directory components remain supported operator-owned
filesystem paths; config path resolution is not a filesystem sandbox.
Direct library calls may use `config.toml`'s `transaction_db_path`; RPA Core
does not infer that an arbitrary entrypoint uses its config. New generated
projects instead keep their declared transaction path only in `rpacore.toml`.

### Environment overrides

`load_config` can override any documented scalar setting of `config.toml` with
an environment variable, so one machine can run with another queue path, log
level or SMTP host without editing the file. A variable name is `RPACORE__`
followed by the setting path in upper case, with each `.` written as `__`:
`log_level` is `RPACORE__LOG_LEVEL`, `queue.db_path` is
`RPACORE__QUEUE__DB_PATH`, and `notification.email.to_addrs` is
`RPACORE__NOTIFICATION__EMAIL__TO_ADDRS`.

The `RPACORE__` prefix is reserved for these settings. A variable whose
upper-cased name starts with `RPACORE__` but is not exactly one of the names
below is an error, not an ignored setting: `load_config` raises `ValueError`
listing the unknown names before it reads the file. Variables without the
prefix, such as the `RPACORE_CRED_*` credentials or `RPACORE_LOG_LEVEL`, are
ignored.

| Variable | Setting | Kind |
| --- | --- | --- |
| `RPACORE__MAX_RETRIES` | `max_retries` | `integer` |
| `RPACORE__RETRY_DELAY` | `retry_delay` | `number` |
| `RPACORE__RETRY_BACKOFF` | `retry_backoff` | `number` |
| `RPACORE__LOG_LEVEL` | `log_level` | `text` |
| `RPACORE__LOG_FORMAT` | `log_format` | `text` |
| `RPACORE__TRANSACTION_DB_PATH` | `transaction_db_path` | `path` |
| `RPACORE__SCREENSHOT_DIR` | `screenshot_dir` | `path` |
| `RPACORE__CREDENTIAL_PROVIDER` | `credential_provider` | `text` |
| `RPACORE__QUEUE__DB_PATH` | `queue.db_path` | `path` |
| `RPACORE__QUEUE__LEASE_TIMEOUT` | `queue.lease_timeout` | `integer` |
| `RPACORE__QUEUE__MAX_RETRIES` | `queue.max_retries` | `integer` |
| `RPACORE__QUEUE__RETRY_DELAY` | `queue.retry_delay` | `number` |
| `RPACORE__QUEUE__RETRY_BACKOFF` | `queue.retry_backoff` | `number` |
| `RPACORE__NOTIFICATION__EMAIL__HOST` | `notification.email.host` | `text` |
| `RPACORE__NOTIFICATION__EMAIL__PORT` | `notification.email.port` | `integer` |
| `RPACORE__NOTIFICATION__EMAIL__FROM_ADDR` | `notification.email.from_addr` | `text` |
| `RPACORE__NOTIFICATION__EMAIL__TO_ADDRS` | `notification.email.to_addrs` | `text` |
| `RPACORE__NOTIFICATION__EMAIL__TIMEOUT` | `notification.email.timeout` | `integer` |
| `RPACORE__NOTIFICATION__EMAIL__ATTACH_SCREENSHOTS` | `notification.email.attach_screenshots` | `boolean` |
| `RPACORE__NOTIFICATION__EMAIL__SECURITY` | `notification.email.security` | `text` |
| `RPACORE__NOTIFICATION__EMAIL__AUTH` | `notification.email.auth` | `boolean` |
| `RPACORE__NOTIFICATION__EMAIL__USERNAME` | `notification.email.username` | `text` |
| `RPACORE__NOTIFICATION__EMAIL__NOTIFY_ON` | `notification.email.notify_on` | `text` |
| `RPACORE__NOTIFICATION__EMAIL__SUMMARY` | `notification.email.summary` | `boolean` |
| `RPACORE__NOTIFICATION__EMAIL__SUMMARY_INTERVAL` | `notification.email.summary_interval` | `number` |
| `RPACORE__NOTIFICATION__EMAIL__SUMMARY_EVERY_ITEMS` | `notification.email.summary_every_items` | `integer` |
| `RPACORE__NOTIFICATION__WEBHOOK__URL` | `notification.webhook.url` | `text` |
| `RPACORE__NOTIFICATION__WEBHOOK__TIMEOUT` | `notification.webhook.timeout` | `integer` |
| `RPACORE__NOTIFICATION__WEBHOOK__INCLUDE_TRANSACTION` | `notification.webhook.include_transaction` | `boolean` |
| `RPACORE__NOTIFICATION__WEBHOOK__INCLUDE_REPORT` | `notification.webhook.include_report` | `boolean` |
| `RPACORE__NOTIFICATION__WEBHOOK__NOTIFY_ON` | `notification.webhook.notify_on` | `text` |
| `RPACORE__NOTIFICATION__WEBHOOK__SUMMARY` | `notification.webhook.summary` | `boolean` |
| `RPACORE__NOTIFICATION__WEBHOOK__SUMMARY_INTERVAL` | `notification.webhook.summary_interval` | `number` |
| `RPACORE__NOTIFICATION__WEBHOOK__SUMMARY_EVERY_ITEMS` | `notification.webhook.summary_every_items` | `integer` |

`text` and `path` values are used verbatim, with no quotes and no trimming, so
spaces, `#`, `=`, commas and non-ASCII characters are kept. `integer`, `number`
and `boolean` values are TOML literals of that kind (`3`, `0x1F`, `2.5`, `1e3`,
`true` or `false`); surrounding whitespace, a `#` comment and a line break are
refused. `to_addrs` is `text` because the email notifier already accepts a
comma-separated string.

Precedence, most specific first: an explicit CLI storage flag (`--db`,
`--transaction-db`, `--queue-db`) > the environment > `config.toml` > the
built-in default. An override sets one value; it never removes a key from the
file.

A relative `path` override (`transaction_db_path`, `queue.db_path` or a
non-empty `screenshot_dir`) is resolved against the directory of the config
file given to `load_config`, whether or not that file exists. That directory is
the project root of a generated project, so a scheduled task started elsewhere
still finds its paths. An absolute path and an empty `screenshot_dir` are kept
as given.

When at least one variable overrides `[queue]`, `[notification.email]` or
`[notification.webhook]`, `load_config` checks that whole section with the
same rules `SqliteQueue` or `build_notifiers` applies, without opening a
database or reading a credential. An override that creates or completes a
section must therefore leave the whole section valid, and a failure is
reported at load, not later at first use.

A refused override raises `TypeError` or `ValueError`. A value the parser
refuses names the variable and the expected kind; a validation failure names
the setting, its rule and the variable that set it. Neither the message nor its
traceback contains the value, and `rpacore doctor` lists only the overridden
setting names (`details.overrides`) or the failing variable names
(`details.variables`), never values. Doctor reads its own process environment,
which can differ from a scheduled robot's: run it under the same account and
environment as the robot to see the configuration the robot loads.

On Windows, environment names are case-insensitive (`os.environ` upper-cases
them), so `rpacore__log_level` is read as `RPACORE__LOG_LEVEL`; elsewhere a
lower-case spelling is an unknown name and fails. Windows cannot set a variable
to the empty string for a child process, so an empty value can be applied only
through `load_config(..., environ={...})`.

Generated projects keep their transaction storage in `rpacore.toml`
(`[storage].transaction_db_path`). An `RPACORE__TRANSACTION_DB_PATH` override
does not change it: the generated entrypoint uses the manifest's path, and
`rpacore doctor` reports a differing override as `transaction_path_mismatch`.

### Which code consumes a setting?

Loading configuration does not automatically configure execution. Application
code makes these choices explicitly:

| Consumer | What it does |
| --- | --- |
| `load_config` | Loads, validates known values, preserves custom keys and normalizes paths. |
| Generated `main.py` | Builds Engine, logger and credential provider from config; uses manifest transaction storage. |
| Library application | Chooses Engine options, provider and checkpoint storage; may use config's transaction path. |
| `SqliteQueue(config["queue"])` | Consumes queue settings when that section is passed to its constructor. |
| `build_notifiers(config, credentials)` | Consumes notification sections only when called; the application chooses when to dispatch. |

Root `max_retries`, `retry_delay` and `retry_backoff` configure Engine retries
only when supplied to Engine. Queue `max_retries` instead controls queue
redelivery; `lease_timeout` controls claim lifetime. Queue `retry_delay` and
`retry_backoff` control durable delivery timing, independently of the root Engine
settings. Passing `config=` to `execute_transaction` makes it available to
steps; it does not build an Engine or select storage or a credential provider.

Queue delay defaults to 1 second and backoff to 2. For delivery retry number `n`
(starting at 1), the delay is `min(86400, retry_delay * retry_backoff ** (n - 1))`
seconds. Both values accept finite numbers excluding booleans; delay must be
between 0 and 86400 and backoff at least 1. Positive delays have a minimum of one
microsecond and round up to whole microseconds to avoid early eligibility.
Set `[queue].retry_delay = 0` to retain immediate redelivery.
These settings are validated by `SqliteQueue` before opening storage; loading a
TOML section alone does not instantiate a queue or validate its retry policy.

Retryable failure, lease expiry and `force_fail(retry=True)` within the retry
budget persist the next eligible UTC instant; past the budget,
`force_fail(retry=True)` raises `ValueError` naming `requeue`, and `requeue`
returns the failed item to pending immediately. Changing the constructor
settings does not alter existing
`available_at` values. A drain-once runner returns when no work is currently eligible; arrange
a later invocation through your
[external scheduler or supervisor](scheduling.md). It does not
wait for delayed pending items. Queue-backed examples and applications that
previously drained all retries in one invocation must adopt later invocations or
explicitly select zero delay; their files are not changed automatically.

### Credential selection in existing projects

New generated entrypoints construct the configured `env` or `keyring` provider
and inject it before durable work. Existing projects remain user-owned code.
To adopt this behavior, add the factory import and explicit injection to your
entrypoint, keeping its other execution arguments:

```python
from rpacore import build_credential_provider, execute_transaction

credentials = build_credential_provider(str(config["credential_provider"]))
execute_transaction(
    transaction,
    config=config,
    credentials=credentials,
    engine=engine,
    transaction_db_path=manifest.transaction_db_path,
)
```

This example uses the existing transaction, Engine and manifest from a generated
entrypoint; keep your application's own checkpoint choice if it differs.
Provider construction reads no secret. A step reads a credential only by calling
`ctx.credentials.get(name)`; actual keyring access requires the optional
`rpacore[keyring]` package. The generated greeting needs no secret and performs
no credential read. Library callers that omit `credentials=` still use env.

### Static guidance before execution

`rpacore doctor` suggests likely misspellings at the root and within `queue`,
`notification`, `notification.email` and `notification.webhook`. It compares
unknown names only with known siblings using a deterministic similarity cutoff
of 0.80. Root table names are compared too: `[notifications]` can suggest
`notification`, but its contents are not analyzed. Doctor inspects nested keys
only under the recognized contexts above; it does not descend into arbitrary
application tables or misspelled sections. Intentional custom keys or table
names can resemble framework names, and unrelated typos can be missed; keys
are never rejected or corrected by this heuristic.

Doctor also warns when an explicitly supplied config transaction path differs
from a valid manifest's path after resolving each relative to its own file.
An omitted default or equivalent path does not warn. This does not change which
database is inspected, including with an explicit database override. A library
application may intentionally choose the config path.

Doctor also checks the notification sections without reading a credential or
printing a configured value. Each notification advisory has a `setting` field
naming the setting concerned:

- `notification_cleartext_transport` means the report content would travel
  without encryption. Its `setting` is `notification.email.security` when
  `[notification.email].security` is `"none"`, or `notification.webhook.url`
  when the webhook URL uses `http` for a host that is not loopback. A value of
  the wrong type adds no such advisory.
- `notification_section_invalid` means `build_notifiers` would reject the
  section, so the process would stop when it builds its notifiers even though
  the file is valid TOML. Its `setting` is `notification.email` or
  `notification.webhook`. Doctor runs the same checks as the notifiers'
  constructors (types, allowed values, the combinations described in
  [Notification settings](#notification-settings), header rules and the
  `https` rule). It does not say which rule failed, because that text could
  repeat a configured value, and it does not check that a referenced credential
  exists.

Warnings are nonfatal. Human summaries and JSON advisories contain only known
suggested setting names, counts, notification setting names and a
path-ownership explanation, without unknown key names, values or paths. Doctor
never imports the entrypoint or reads credentials. It cannot certify callable
availability, definition identity, step wiring, or whether application code
invokes any config consumer above.

Transaction and queue database paths must name non-empty filesystem paths.
Blank paths and `:memory:` with or without surrounding whitespace are rejected
because RPA Core opens multiple SQLite connections for checkpoints, inspection,
queue transitions, and heartbeats; SQLite in-memory databases would give those
connections unrelated state. Both databases belong on a fixed local disk of
one machine; see [Storage Location](durability.md#storage-location).

### Notification settings

Notification settings are optional.

`dispatch` automatically retries recognized transient transport failures up to
three total attempts, with 1- and 2-second waits. No retry setting is required
or supported. Direct notifier `send` calls remain single-attempt. See the
[notification API contract](api.md#credentials-logging-reports-and-notifications)
for retryable errors, failure accounting and best-effort delivery limits.

```toml
[notification.email]
host = "smtp.example.com"
port = 587
from_addr = "rpacore@example.com"
to_addrs = ["admin@example.com"]
attach_screenshots = true
notify_on = "always"
summary = true
summary_interval = 3600
summary_every_items = 100

[notification.webhook]
url = "https://hooks.example.com/rpacore"
include_transaction = false
include_report = false
timeout = 10
notify_on = "always"
summary = true
summary_interval = 3600
summary_every_items = 100
```

Email delivery verifies the server certificate and host name, in both TLS
modes below, before any SMTP credential or message is sent. Servers using a
private or self-signed certificate authority must install that CA in the trust
store used by the Python runtime. RPA Core does not provide a switch to disable
TLS verification.

#### Item report policies and run summaries

Both notification sections accept four policy keys. With none of them set, the
notifier keeps the earlier behavior: one report for every claimed item that
produces a report, and no run summaries.

| Key | Values and default | Validation |
| --- | --- | --- |
| `notify_on` | `"always"` (default), `"failure"`, or `"never"` | Must be a string with exact, lowercase spelling. `"never"` requires `summary = true`. |
| `summary` | `true` or `false` (default) | Must be a TOML boolean. |
| `summary_interval` | Seconds between periodic summaries; unset by default | Must be a finite integer or float greater than 0, not a boolean, and requires `summary = true`. |
| `summary_every_items` | Settled items per periodic summary; unset by default | Must be an integer of at least 1, not a boolean, and requires `summary = true`. |

Invalid values and combinations raise `TypeError` or `ValueError` when the
notifier is constructed, with an error naming
`notification.<section>.<key>`. A section with `notify_on = "never"` and
`summary = true` sends summaries but no item reports.

For `notify_on = "always"`, both queue runners send the item report after
report generation, before `after_item` and before the final queue transition.
For `notify_on = "failure"`, they wait until after `after_item` and after
`fail()` returns. They send only when `fail()` returns
`QueueAttemptOutcome.FAILED`, or `None` from a custom provider that cannot
attest the outcome. Thus "failure" means a terminal or unattested queue
outcome, not every failed attempt: completed items and attempts with
`QueueAttemptOutcome.RETRY_SCHEDULED` send no failure-only report. Confirmed
lease loss and a `fail()` call that raises also send none. An application
calling `dispatch` directly has no queue outcome, so its failure-only rule is
instead `report.status is Status.FAILED`.

With `summary = true`, each notifier owns a separate in-memory summary window
for each runner invocation. A final summary is sent before `on_finish` when
the run settles at least one item, even if a periodic summary just emptied the
current window; that final report can therefore have `processed = 0`. A normal
run that settles no items sends none. When a run raises an ordinary `Exception`,
its final summary is sent even with an empty window and carries `run_error`.
If `MemoryError`, `KeyboardInterrupt` or `SystemExit` is already propagating
when final delivery would begin, no final summary is sent. A fatal signal raised
during summary delivery or `on_finish` propagates without retracting summaries
already sent. An invalid notifier policy sends no final summary.

Both `run_queue_loop` and `run_queue_worker` honor both periodic schedules.
No periodic summary is sent for an empty window:

- `summary_interval = S` sends a nonempty window once an item settles at least
  S seconds after the window opened, before another item is claimed.
- `summary_every_items = N` sends when the Nth item in the window settles,
  before another item is claimed. If the count and interval are due together,
  only one summary is sent.
- An idle `run_queue_worker` also wakes at the interval deadline for a
  nonempty window and sends it without waiting for another item. An interval
  that elapses with no settled items sends no heartbeat or empty periodic
  summary.

A periodic summary's next window opens at its `window_ended_at`. If an
interval window stays empty past one or more deadlines, its start advances by whole
intervals to the latest aligned start not after its next item's settlement.
Schedules are measured from run start and previous window bounds, not fixed
wall-clock times. Different notifiers can use different policies and
schedules; each receives only its own windows. There is no aggregation across
workers or processes.

Summaries count completed, retry-scheduled, terminally failed,
transition-unknown and lease-lost items. They list at most the first 50
terminal or unattested failures in settle order and report the number omitted;
the runner retains no more than 50 failure entries per notifier window. Each
listed failure's error text and a final summary's `run_error` are clipped to
500 characters, with an ellipsis when truncated. Counts still include every
settled item.

Summary windows and their failure lists exist only in memory. A crash or
restart loses an open window and any final summary that was not sent; there is
no durable summary store, outbox, recovery or replay. Delivery uses the same
best-effort transport retry and containment rules as item reports.

#### Email connection and login

`security` chooses how the connection is protected and `auth` whether the
robot logs in. With neither key set, delivery connects to `port` (587 by
default), completes STARTTLS and logs in as `from_addr`, as in earlier
releases.

| `security` | `auth` | Default `port` | Session |
| --- | --- | --- | --- |
| `"starttls"` (default) | `true` (default) | 587 | Verified STARTTLS, then login |
| `"starttls"` | `false` | 587 | Verified STARTTLS, no login |
| `"ssl"` | `true` | 465 | TLS from the first byte, then login |
| `"ssl"` | `false` | 465 | TLS from the first byte, no login |
| `"none"` | `false`, written explicitly | 25 | No encryption, no login |

`security = "starttls"` fails the send when the server does not offer STARTTLS;
it never continues unencrypted. `security = "ssl"` opens the connection with
TLS and sends no `STARTTLS` command. A configured `port` always wins over the
default for the mode. An attempt that cannot verify the server is not retried.

`security = "none"` sends the message without any encryption, even when the
server offers STARTTLS. Because a login is never sent without TLS, it is
accepted only together with `auth = false`; writing both keys is the explicit
opt-in for a trusted internal relay. `security = "none"` alone, or with
`auth = true`, is rejected when notifiers are built, with an error naming
`notification.email.auth`. Use it only on a network you control; see
[Security and Privacy](security.md#notifications-and-network-calls).

`username` is the SMTP login name and defaults to `from_addr`. Set it when your
provider's login is not the sender address, for example the literal `apikey`
that some services expect with an API key as the password. The envelope sender
and the `From` header always stay `from_addr`. It must be a non-empty ASCII
string, and it is not allowed with `auth = false`, because no login is sent.

```toml
# TLS from the first byte, with a login name that is not the sender
[notification.email]
host = "smtp.example.com"
from_addr = "rpacore@example.com"
to_addrs = ["admin@example.com"]
security = "ssl"
username = "apikey"
```

```toml
# A trusted internal relay: no encryption and no login
[notification.email]
host = "relay.example.com"
from_addr = "rpacore@example.com"
to_addrs = ["admin@example.com"]
security = "none"
auth = false
```

The password always comes from the `smtp_password` credential, read on each
send. It must be an ASCII string: a missing, non-string or non-ASCII value
fails the send before any connection opens, with an error that names
`smtp_password` and shows none of its characters. With `auth = false` the
credential is never read. Building the notifiers also raises `TypeError` or
`ValueError`, naming the key, for a `security` other than `"starttls"`,
`"ssl"` or `"none"` (the match is exact, including case), an `auth` that is
not `true` or `false`, a `username` that is not a non-empty ASCII string, and
the combinations above.

SMTP login supports a password or API key only. OAuth login (XOAUTH2) is not
supported, so a mailbox that accepts only OAuth cannot be used directly; a
relay configured with `auth = false`, or a provider with password or API-key
login, works.

#### Webhook delivery

`url` is required. It is a string, or a reference to a credential that holds the
URL. Webhook URLs must use `http` or `https`, without a user name or password.
Local and private hosts are allowed because webhook endpoints are trusted
operator configuration. Treat webhook targets as sensitive. `include_transaction` adds the existing canonical
transaction JSON v4 payload. `include_report` separately adds report format v4;
it is disabled by default because it includes diagnostic metadata, artifact
paths, and exception details. Enabling either option does not alter the default
webhook fields.

#### Webhook URL from a credential

For services such as Slack the webhook URL is itself the credential. Keep it out
of `config.toml` with a reference:

```toml
credential_provider = "env"

[notification.webhook]
url = { credential = "slack_webhook_url" }
```

With the environment credential provider, set the URL of a
[Slack incoming webhook](https://docs.slack.dev/messaging/sending-messages-using-incoming-webhooks/)
in `RPACORE_CRED_SLACK_WEBHOOK_URL`.

Sending to Slack is untested. Slack documents the `text` field, which the payload
carries, but no real Slack webhook has received rpacore's other fields. Send a
test report before relying on it.

The table holds exactly the key `credential`. The credential is read on every
attempt, never when notifiers are built or doctor inspects the file, so a
rotated URL applies to the next send. `WebhookNotifier(config)` without
`credentials` raises `ValueError`. A send fails before any connection opens,
with an error that names the credential and no part of its value, when the
credential is missing, is not a string, is empty, contains whitespace, a control
or a non-ASCII character, has no host, has an invalid port or a percent-encoded
host, uses a scheme other than `http` or `https`, or embeds a user name or
password; `dispatch` makes one attempt and reports the failure.

The URL must use `https`, unless the host is `localhost`, an address in `127.0.0.0/8` or `::1`; a loopback `http`
request ignores proxy settings from the environment.

A plain string keeps the earlier rules. No error prints it. One that the HTTP
client refuses (an inner space, a control character, a non-ASCII path or a port
that is not a number) fails the send with an error naming
`notification.webhook.url`. `RPACORE__NOTIFICATION__WEBHOOK__URL` sets a plain
URL and replaces a reference in the file.

For a plain or referenced URL, a failed send shows `<redacted>` in place of the
URL, the path with its query and the bare path. Response headers and body are not
edited; see
[Security and Privacy](security.md#notifications-and-network-calls) for every
limit.

#### Webhook headers and signatures

Without `headers` and `hmac_secret`, a webhook request carries the same
headers and body as in earlier releases. A webhook never follows a redirect:
any 3xx answer is a failed delivery, so configure the final URL.

`headers` adds request headers to the POST. Each entry is a plain string or a
reference to a credential. A reference, `{ credential = "<name>", prefix = "<text>" }`,
is read from the credential provider on every send, never when notifiers are
built, and the header value is `prefix` followed by the credential's value. An
absent `prefix` means empty, and a `prefix` may end in spaces.

```toml
[notification.webhook]
url = "https://hooks.example.com/rpacore"

[notification.webhook.headers]
X-Environment = "production"
Authorization = { credential = "webhook_token", prefix = "Bearer " }
```

The rules for `headers` are checked when notifiers are built. The error names
`notification.webhook.headers` and the header, never its value.

- A header name must be an HTTP token, and two names may not differ only by
  letter case.
- `Connection`, `Content-Length`, `Content-Type`, `Host`,
  `Proxy-Authorization`, `Transfer-Encoding`, `webhook-id`,
  `webhook-timestamp` and `webhook-signature` are reserved, in any letter case.
  Other names, such as `User-Agent`, replace the transport's default.
- A plain `Authorization` or `Cookie` value is refused, so a pasted secret is
  never accepted from `config.toml`: use a credential reference. Other plain
  values are stored in the file, so keep secrets out of them.
- Plain values and a `prefix` must be printable ASCII. A plain value may not
  start or end with a space, and a `prefix` may not start with one.
- A reference table allows only the keys `credential` and `prefix`, both
  strings.

A credential used as a header value must be a non-empty string of printable
ASCII without leading or trailing whitespace. A missing credential, or one in
another form, fails the send before any connection opens, with an error that
names the credential and not its value; `dispatch` makes one attempt and
reports the failure. A reference needs the credential provider:
`build_notifiers` passes its own, and `WebhookNotifier(config)` constructed
without `credentials` raises `ValueError` when `url`, a header or `hmac_secret`
references a credential.

A header that references a credential requires an `https` URL, so the secret
never leaves the machine unencrypted. The `https` certificate and host name are
verified before the request is sent. The only exception is a loopback host:
`localhost`, an address in `127.0.0.0/8`, or `::1`. With a plain `url`, other
`http` hosts, including `0.0.0.0`, `localhost.example.com` and
`::ffff:127.0.0.1`, make building the notifiers raise `ValueError` naming
`notification.webhook.url`; a referenced URL is checked on each send instead.
For a loopback `http` URL with a credential header, the request ignores proxy
settings from the environment and connects directly. Plain headers and
`hmac_secret` do not need `https`, because plain values are not secret and the
signing secret is never sent; the report content still travels unencrypted over
`http`.

`hmac_secret = { credential = "<name>" }` signs each POST so the receiver can
verify the sender and detect changes and replays. The table holds exactly the
key `credential`, which names a credential holding a secret of the form
`whsec_` followed by the base64 of 24 to 64 bytes (padding may be left out).
Anything else fails the send before any connection opens, naming the
credential and the expected form, not the value.

```toml
[notification.webhook]
url = "https://hooks.example.com/rpacore"
hmac_secret = { credential = "webhook_signing_secret" }
```

Generate a secret with the standard library, store the printed value in your
credential provider under the name used above, and give the same value to the
receiver:

```text
python -c "import base64, secrets; print('whsec_' + base64.b64encode(secrets.token_bytes(32)).decode())"
```

The signature follows the Standard Webhooks scheme, so its published
verification libraries accept it. Each signed POST carries three headers, whose
names are not configurable:

- `webhook-id`: `msg_` and 32 hexadecimal digits, derived from the body. Every
  attempt for the same report carries the same id, so a receiver can drop
  duplicates; a different report carries a different id.
- `webhook-timestamp`: the time of the attempt, in whole Unix seconds.
- `webhook-signature`: `v1,` and the base64 HMAC-SHA256 of
  `<webhook-id>.<webhook-timestamp>.<body>`, over the exact bytes sent and
  keyed with the decoded secret.

Receivers should check the timestamp and deduplicate by `webhook-id`; see
[Security and Privacy](security.md#notifications-and-network-calls).
