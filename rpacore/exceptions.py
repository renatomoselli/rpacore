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


_CAUSE_CHAIN_LIMIT = 16


def _module_and_qualname(cls: type[BaseException]) -> tuple[str, str]:
    def _safe_read(name: str) -> str:
        try:
            value = getattr(cls, name)
        except Exception:
            return "<unknown>"
        return value if isinstance(value, str) else "<unknown>"

    return _safe_read("__module__"), _safe_read("__qualname__")


def _qualified_class_name(cls: type[BaseException]) -> str:
    module, qualname = _module_and_qualname(cls)
    return f"{module}.{qualname}"


def _message_type_name(cls: type[BaseException]) -> str:
    module, qualname = _module_and_qualname(cls)
    if module in ("builtins", "__main__"):
        return qualname
    return f"{module}.{qualname}"


def _unexpected_failure_message(exc: BaseException) -> str:
    type_name = _message_type_name(type(exc))
    try:
        message = str(exc)
    except Exception:
        return f"{type_name}: <exception str() failed>"
    if message:
        return f"{type_name}: {message}"
    return type_name


def _cause_class_names(exc: BaseException) -> tuple[str, ...]:
    names: list[str] = []
    # Keep walked exceptions alive so no id() in seen can be reused mid-walk.
    _walk_keepalive: list[BaseException] = [exc]
    seen = {id(exc)}
    current: BaseException = exc
    while len(names) < _CAUSE_CHAIN_LIMIT:
        try:
            cause = current.__cause__
            if cause is not None:
                nxt = cause
            elif current.__suppress_context__:
                nxt = None
            else:
                nxt = current.__context__
        except Exception:
            break
        if nxt is None or id(nxt) in seen:
            break
        seen.add(id(nxt))
        _walk_keepalive.append(nxt)
        names.append(_qualified_class_name(type(nxt)))
        current = nxt
    return tuple(names)


def _exception_class_display(
    original_class: object, cause_classes: object
) -> tuple[str, str | None]:
    """Return (class label, joined causes) for recorded exception classes."""
    label = (
        original_class
        if isinstance(original_class, str) and original_class
        else "(not recorded)"
    )
    if isinstance(cause_classes, (list, tuple)) and cause_classes:
        causes_text = ", ".join(str(cause) for cause in cause_classes)
    else:
        causes_text = None
    return label, causes_text


def _invalid_exception_class_field(exc: object) -> str | None:
    """Return the first invalid recorded-class field name, or None when valid."""
    if not isinstance(getattr(exc, "original_exception_class", None), str):
        return "original_exception_class"
    causes = getattr(exc, "cause_exception_classes", None)
    if not isinstance(causes, tuple) or not all(
        isinstance(cause, str) for cause in causes
    ):
        return "cause_exception_classes"
    return None


def _record_exception_classes(
    recorded: BusinessException | SystemException, raised: BaseException
) -> None:
    recorded.original_exception_class = _qualified_class_name(type(raised))
    recorded.cause_exception_classes = _cause_class_names(raised)
