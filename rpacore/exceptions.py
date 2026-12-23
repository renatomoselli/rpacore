"""Exception types for rpacore.

Two categories:
- BusinessException: expected rule violation (does not halt remaining steps by default)
- SystemException: technical failure (halts the current execution pass)
"""

from datetime import datetime, timezone

from rpacore.outcome import validate_failure_code


class ExecutionValidationError(ValueError):
    """Permanent invalid transaction or step wiring detected before execution."""


class DefinitionIdentityError(ExecutionValidationError):
    """Missing, invalid, changed, or incompatible automation definition identity."""


class BusinessException(Exception):
    """Expected business rule violation.

    Represents a known, anticipated error — e.g., invalid data,
    missing required field, rule not met. Does not halt remaining steps by
    default.
    """

    def __init__(
        self,
        message: str,
        *,
        action: str = "",
        retry_number: int = 0,
        occurred_at: datetime | None = None,
        screenshot_path: str = "",
        halts_remaining_steps: bool = False,
        code: str = "",
    ) -> None:
        super().__init__(message)
        self.action: str = action
        self.retry_number: int = retry_number
        self.occurred_at: datetime = occurred_at or datetime.now(timezone.utc)
        self.screenshot_path: str = screenshot_path
        self.halts_remaining_steps: bool = halts_remaining_steps
        self.code: str = validate_failure_code(code)
        self.original_exception_class: str = ""
        self.cause_exception_classes: tuple[str, ...] = ()


class SystemException(Exception):
    """Unexpected technical failure.

    Represents a system-level error — e.g., network timeout,
    application crash, file not found. Always halts the current execution pass.
    """

    def __init__(
        self,
        message: str,
        *,
        action: str = "",
        retry_number: int = 0,
        occurred_at: datetime | None = None,
        screenshot_path: str = "",
        code: str = "",
    ) -> None:
        super().__init__(message)
        self.action: str = action
        self.retry_number: int = retry_number
        self.occurred_at: datetime = occurred_at or datetime.now(timezone.utc)
        self.screenshot_path: str = screenshot_path
        self.code: str = validate_failure_code(code)
        self.original_exception_class: str = ""
        self.cause_exception_classes: tuple[str, ...] = ()

    @property
    def halts_remaining_steps(self) -> bool:
        return True


class ConfigurationError(SystemException):
    """Missing or invalid configuration.

    A technical failure that the Engine does not retry: the same configuration
    would fail the same way.
    """


_CAUSE_CHAIN_LIMIT = 16
_UNKNOWN_NAME = "<unknown>"


# These helpers read exceptions raised by user code, so every attribute read is
# guarded: describing a failure must never prevent it from being recorded.
def _class_name_part(cls: type[BaseException], attribute: str) -> str:
    try:
        value = getattr(cls, attribute)
    except Exception:  # noqa: BLE001 - describing a failure must never prevent it from being recorded
        return _UNKNOWN_NAME
    return value if isinstance(value, str) else _UNKNOWN_NAME


def _qualified_class_name(cls: type[BaseException]) -> str:
    return f"{_class_name_part(cls, '__module__')}.{_class_name_part(cls, '__qualname__')}"


def _message_type_name(cls: type[BaseException]) -> str:
    """Name a class as CPython's traceback does."""
    if _class_name_part(cls, "__module__") in ("builtins", "__main__"):
        return _class_name_part(cls, "__qualname__")
    return _qualified_class_name(cls)


def _exception_text(exc: BaseException) -> str:
    """Return str(exc), or CPython's traceback placeholder when it raises."""
    try:
        return str(exc)
    except Exception:  # noqa: BLE001 - returns the traceback placeholder instead of hiding the failure
        return "<exception str() failed>"


def _unexpected_failure_message(exc: BaseException) -> str:
    type_name = _message_type_name(type(exc))
    message = _exception_text(exc)
    return f"{type_name}: {message}" if message else type_name


def _next_in_chain(exc: BaseException) -> BaseException | None:
    """Return the exception CPython's traceback would show as the cause of exc."""
    try:
        cause = exc.__cause__
        if cause is not None or exc.__suppress_context__:
            return cause
        return exc.__context__
    except Exception:  # noqa: BLE001 - an unreadable cause chain yields None; the failure is still reported
        return None


def _cause_class_names(exc: BaseException) -> tuple[str, ...]:
    """Name the causes of exc, nearest first, stopping at a cycle or the limit."""
    chain = [exc]
    while len(chain) <= _CAUSE_CHAIN_LIMIT:
        cause = _next_in_chain(chain[-1])
        if cause is None or any(cause is seen for seen in chain):
            break
        chain.append(cause)
    return tuple(_qualified_class_name(type(cause)) for cause in chain[1:])


def _record_exception_classes(
    recorded: BusinessException | SystemException, raised: BaseException
) -> None:
    recorded.original_exception_class = _qualified_class_name(type(raised))
    recorded.cause_exception_classes = _cause_class_names(raised)


def _exception_class_error(exc: object) -> str | None:
    """Describe the first invalid recorded-class field, or return None when valid."""
    original = getattr(exc, "original_exception_class", None)
    if not isinstance(original, str):
        return (
            "original_exception_class expected str; "
            f"got {type(original).__name__} value={original!r}"
        )
    causes = getattr(exc, "cause_exception_classes", None)
    if not isinstance(causes, tuple) or not all(isinstance(cause, str) for cause in causes):
        return (
            "cause_exception_classes expected tuple of str; "
            f"got {type(causes).__name__} value={causes!r}"
        )
    return None


def _exception_class_lines(original_class: object, cause_classes: object) -> list[str]:
    """Return the human-readable class line and, when recorded, the causes line."""
    lines = [f"class: {original_class or '(not recorded)'}"]
    if isinstance(cause_classes, (list, tuple)) and cause_classes:
        lines.append(f"causes: {', '.join(map(str, cause_classes))}")
    return lines
