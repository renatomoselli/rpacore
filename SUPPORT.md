# Support

RPA Core is a local Python framework. Support covers the framework, documented
public APIs, packaging, generated project scaffolds, and public documentation.

## Supported Versions

The `0.4.x` release line receives compatibility and security fixes as
maintainer availability permits. Local forks are not supported release lines.

## Supported Platforms

RPA Core supports standard CPython 3.11, 3.12, 3.13, and 3.14 on Windows and
Ubuntu Linux. Some user automations or optional dependencies may be
platform-specific.

## Where To Ask

- Use GitHub issues for reproducible bugs, documentation problems, and feature
  proposals.
- Use GitHub private vulnerability reporting for security issues, as described
  in [SECURITY.md](SECURITY.md).
- Use discussions or issues for general questions when that route is enabled.

## Boundaries

The project does not provide a service-level agreement for user automations or
third-party systems. Issues in user-authored automation code, third-party
websites, desktop applications, credentials, network services, or optional
libraries may be redirected when they are outside the framework boundary.

Integrations built on extension points are user code. See
[Extension Points](docs/extension-points.md) for the supported hooks. A
framework bug report must reproduce with the conformance kit
(`rpacore.testing.check_queue_provider`) or a minimal case before it is
treated as a framework bug. The kit's checks are the conformance guarantee for
a custom queue provider, not a frozen integrator API: they check the
documented obligations, without promising any particular integrator system's
behavior.

## Compatibility Policy

Before v1.0, compatibility is still conservative: documented public APIs,
storage schemas, export formats, and CLI behavior should not break without a
documented correctness, security, or release-blocking reason. Additive changes
should include tests and public documentation.

- patch releases should preserve documented public APIs, CLI behavior, storage
  schemas, export formats, and generated-project persistence patterns
- minor releases may add documented APIs or behavior, but should avoid breaking
  existing users without a documented migration reason
- breaking changes before v1.0 require a changelog entry, public migration
  guidance, and focused validation results

Deprecations should remain documented for at least one patch release when that
is practical. A deprecation can be shortened only for correctness, security,
data-loss, or release-blocking reasons.

SQLite schemas and JSON/NDJSON export formats use explicit version fields.
Readers should reject newer unsupported versions loudly rather than silently
misinterpreting data. Additive fields are preferred when they preserve existing
records and documented parsing behavior.

Optional dependencies and platform-specific examples are supported only within
their documented scope. A problem in an optional library, browser driver,
desktop application, external service, or manual account may be redirected when
the RPA Core framework contract is not the failing component.

See [Governance and Release Process](docs/governance.md) for the decision and
release-readiness process behind compatibility-impacting changes.
