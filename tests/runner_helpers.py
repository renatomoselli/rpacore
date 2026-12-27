"""Shared drivers for tests that run one item through either queue runner."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from rpacore import run_queue_worker
from rpacore.credentials import EnvCredentialProvider
from rpacore.engine import Engine
from rpacore.runner import run_queue_loop


def run_runner(
    runner: Callable[..., Any],
    queue: Any,
    build: Callable[..., Any],
    db_path: object,
    **options: Any,
) -> Any:
    """Run ``run_queue_loop`` or ``run_queue_worker`` with local checkpoints."""
    if runner is run_queue_worker:
        options = {"max_items": 1, "poll_interval": 0.01, **options}
    else:
        assert runner is run_queue_loop
    return runner(
        queue,
        Engine(),
        build,
        {},
        EnvCredentialProvider(),
        worker_id="worker-1",
        transaction_db_path=str(db_path),
        **options,
    )


def record_transitions(queue: Any) -> list[tuple[str, object]]:
    """Record every ``complete`` and ``fail`` asked of ``queue``, with ``retry``."""
    calls: list[tuple[str, object]] = []
    complete, fail = queue.complete, queue.fail

    def record_complete(item_id: Any, **kwargs: Any) -> Any:
        calls.append(("complete", None))
        return complete(item_id, **kwargs)

    def record_fail(item_id: Any, **kwargs: Any) -> Any:
        calls.append(("fail", kwargs["retry"]))
        return fail(item_id, **kwargs)

    queue.complete = record_complete
    queue.fail = record_fail
    return calls
