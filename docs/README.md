# RPA Core Documentation

RPA Core is a local-first Python framework for deterministic, durable
automation. Users write ordinary Python steps, wire them into a transaction,
and choose when to persist checkpoints. Documentation at a release tag matches
that release; the default branch may describe changes intended for the next
release.

Start here:

- [Tutorial](tutorial.md): install RPA Core, scaffold a project, write a step,
  run it, inspect persisted transactions, and resume work.
- [Durability and Storage](durability.md): transaction persistence, checkpoint
  timing, schema versions, migrations, recovery, and queue persistence.
- [API Reference](api.md): supported top-level imports from `rpacore`.
- [CLI Reference](cli.md): `rpacore init`, `run`, `doctor`, `version`, and
  transaction inspection/export, read-only queue inspection, and confirmed
  queue administration commands.
- [Running on a Schedule](scheduling.md): wrappers, task definitions and
  services that run `rpacore run` and a queue worker from the operating
  system's scheduler.
- [Configuration Reference](config.md): `rpacore.toml`, `config.toml`, path
  resolution, queue settings, notifications, and credentials.
- [Project Manifest Reference](project-manifest.md): `rpacore.toml` schema and
  CLI entrypoint resolution.
- [Export Format Reference](export-format.md): JSON and NDJSON transaction
  export envelopes and data-sensitivity notes.
- [Security and Privacy](security.md): local trust model, sensitive data
  surfaces, credentials, paths, notifications, and review checklist.
- [Supply Chain](supply-chain.md): dependency inventory, artifact checks,
  publishing posture, and dependency update policy.
- [Governance and Release Process](governance.md): decision records, review
  areas, required checks, release ownership, examples-repo alignment, and
  compatibility policy.
- [Repository Settings](repository-settings.md): public repository metadata,
  branch protection, required checks, and issue/security routes.
- [Release Rehearsal](release-rehearsal.md): freeze inputs, release manifest,
  required checks, examples validation, and release approval.
- [Testing Steps](testing.md): plain pytest patterns for user-authored steps.
- [Extension Points](extension-points.md): supported hooks for queue providers,
  credentials, notifications, transition sinks, and runner callbacks, and the
  queue-provider conformance kit.
- [Public Submodule Policy](public-submodules.md): supported import boundary for
  application code.
- [Migrating from v0.2 to v0.3](v0.3-migration.md): breaking vocabulary,
  record-version, scaffold, and SQLite migration changes.
- [Migrating from v0.3 to v0.4](v0.4-migration.md): queue schema and record
  versions, queue retry timing, and scaffold and configuration changes.
- [Migrating from v0.4 to v0.5](v0.5-migration.md): read-only inspection
  defaults, explicit transaction database migration, naive `since` errors,
  fatal signals passing through resource scopes, and missing configuration no
  longer being retried.
- [Runtime Dependency Decisions](runtime-dependencies.md): runtime, optional,
  and development dependency posture.
- [Non-Goals](non-goals.md): deferred features and rejected runtime behavior.

The runtime has no AI dependency and does not call AI services. AI tools can help
author automation code, but execution remains deterministic Python.
