"""Shared fakes for tests of cleanup precedence."""

from __future__ import annotations


class NotFatalText(BaseException):
    """A BaseException that is not one of the fatal signals."""


class UnreadableCleanup(RuntimeError):
    """A cleanup error whose text cannot be read: ``__str__`` raises."""

    def __init__(self, text_error: BaseException) -> None:
        super().__init__("unreadable")
        self.text_error = text_error

    def __str__(self) -> str:
        raise self.text_error


TEXT_ERROR_TYPES = (
    RuntimeError,
    MemoryError,
    KeyboardInterrupt,
    SystemExit,
    NotFatalText,
)


def cleanup_notes(error: BaseException) -> list[str]:
    """The resource-scope cleanup notes recorded on ``error``."""
    return [
        note
        for note in getattr(error, "__notes__", [])
        if note.startswith("resource_scope cleanup also raised")
    ]
