"""Shared helpers for transition-sink tests."""

from __future__ import annotations

from rpacore._kernel import _TransitionSinkError
from rpacore.context import ProcessContext
from rpacore.engine import Engine


def assert_no_sink_wrapper(exc: BaseException) -> None:
    seen: set[int] = set()
    stack: list[BaseException | None] = [exc]
    while stack:
        current = stack.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        assert not isinstance(current, _TransitionSinkError)
        stack.extend([current.__context__, current.__cause__])


class OldSignatureEngine(Engine):
    """Engine subclass whose ``run`` accepts only the checkpoint keyword."""

    def run(self, ctx: ProcessContext, *, checkpoint=None) -> None:  # type: ignore[override]
        super().run(ctx, checkpoint=checkpoint)
