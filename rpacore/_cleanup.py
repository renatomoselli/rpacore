"""Cleanup precedence shared by the runners and one-off execution."""

from __future__ import annotations

from contextlib import AbstractContextManager

# Cleanup precedence for a resource scope:
# - no active error: a cleanup error propagates
# - active fatal signal: the signal propagates whatever __exit__ returns, and a
#   cleanup error becomes a note on it
# - any other active error: a fatal cleanup error replaces it; for an ordinary
#   cleanup error each caller keeps its own rule:
#   - execute_transaction: the cleanup error replaces it
#   - run_queue_loop: the cleanup error replaces it, except that an Exception
#     becomes a note on a sink error
#   - run_queue_worker: the cleanup error becomes a note on it
_FATAL_SIGNALS: tuple[type[BaseException], ...] = (
    MemoryError,
    KeyboardInterrupt,
    SystemExit,
)


def _fatal_outranks(candidate: BaseException, active: BaseException) -> bool:
    """Whether a fatal ``candidate`` should replace ``active``."""
    return isinstance(candidate, _FATAL_SIGNALS) and not isinstance(
        active, _FATAL_SIGNALS
    )


def _add_cleanup_failure_note(
    active_error: BaseException,
    cleanup_name: str,
    cleanup_error: BaseException,
) -> None:
    """Record a secondary cleanup failure without replacing an active fatal signal.

    Raises the text error instead when reading the cleanup error's text raises a
    fatal signal and ``active_error`` is not itself fatal.
    """
    try:
        text = str(cleanup_error)
    except BaseException as text_error:
        if _fatal_outranks(text_error, active_error):
            raise
        text = "<exception str() failed>"
    active_error.add_note(
        f"{cleanup_name} cleanup also raised "
        f"{type(cleanup_error).__name__}: {text}"
    )


def _exit_scope_for_fatal(
    scope: AbstractContextManager[object],
    signal: BaseException,
) -> None:
    """Exit ``scope`` under a fatal signal, keeping a cleanup failure as a note.

    The caller raises ``signal`` afterwards, so nothing here raises it or
    touches its ``__cause__``.
    """
    try:
        scope.__exit__(type(signal), signal, signal.__traceback__)
    except BaseException as cleanup_error:  # noqa: BLE001 - a cleanup failure is a note on the main signal, which stays primary
        if cleanup_error is not signal:
            _add_cleanup_failure_note(signal, "resource_scope", cleanup_error)
