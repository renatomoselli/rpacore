# Public Submodule Policy

The supported import boundary is the top-level `rpacore` package.

Use:

```python
from rpacore import Engine, ExecutionTransition, Transaction, resolve_config_paths
```

Avoid importing from implementation submodules in application code unless a
future release explicitly documents that submodule as public.

This policy keeps the compatibility surface small while still allowing the
package internals to stay organized by module. The complete supported symbol list
is in [API Reference](api.md).

Queue inspection follows the same boundary: import `QueuePage`, `get_queue_item`,
`query_queue_items`, `query_queue_attempts`, `query_queue_poison_events`,
`QueueStats` and `query_queue_stats` from
`rpacore`. The `_queue_read`, `_queue_cli`, `_queue_stats` and `_queue_add_cli`
modules are private implementation
details. Delivery timing in `_queue_retry` is private as well; applications use
`SqliteQueue` settings and the top-level `QueueItem.available_at` field.

The long-running worker follows the same boundary: `rpacore._worker` is a
private implementation detail. Import `run_queue_worker`, `QueueWorkerSummary`
and `QueueWorkerStopReason` from `rpacore`.

Retention follows the same boundary: import `purge_queue_items`,
`purge_transactions`, `PurgeResult` and `PurgedDatabase` from `rpacore`. The
`_purge`, `_purge_rules` and `_purge_cli` modules are private implementation
details, as are the purge record tables behind them.

`rpacore.testing` is a public submodule even though it is not re-exported from
the top-level package. Import `check_queue_provider` from `rpacore.testing` to
check a custom `QueueProvider` against the obligations `run_queue_loop` relies
on; see [Testing helpers](api.md#testing-helpers) and
[Extension Points](extension-points.md).
