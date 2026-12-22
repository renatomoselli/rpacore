"""Cleanup precedence shared by the runners and one-off execution."""

from __future__ import annotations

from contextlib import AbstractContextManager

# Cleanup precedence:
# - no active error + cleanup error: propagate the cleanup error
# - active fatal error + cleanup error: preserve the fatal error and attach
#   the cleanup error as a note
# - any other active error + cleanup error: each caller keeps its own rule;
#   run_queue_loop and execute_transaction may let the cleanup error replace
#   an ordinary or sink error, and the worker attaches a note instead
# - fatal error + truthy resource_scope.__exit__: propagate the fatal error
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
    except BaseException as cleanup_error:
        if cleanup_error is not signal:
            _add_cleanup_failure_note(signal, "resource_scope", cleanup_error)
