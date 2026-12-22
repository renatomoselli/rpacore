"""ProcessContext — shared execution context passed to every step."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TypeVar, overload

from rpacore.config_validation import ExpectedType, require_config as validate_required
from rpacore.credentials import CredentialProvider, EnvCredentialProvider
from rpacore.exceptions import BusinessException, ConfigurationError, SystemException
from rpacore.transaction import Artifact, Transaction


T = TypeVar("T")


def _state_failure(
    action: str, business_failure: bool, halts_remaining_steps: bool
) -> Callable[[str], BusinessException | SystemException]:
    """Validate the classification flags and return the exception constructor."""
    for name, value in (
        ("business_failure", business_failure),
        ("halts_remaining_steps", halts_remaining_steps),
    ):
        if not isinstance(value, bool):
            raise TypeError(f"{name} must be a bool, got {type(value).__name__}")
    if halts_remaining_steps and not business_failure:
        raise ValueError("halts_remaining_steps requires business_failure=True")
    if business_failure:
        return lambda message: BusinessException(
            message, action=action, halts_remaining_steps=halts_remaining_steps
        )
    return lambda message: SystemException(message, action=action)


@dataclass
class ProcessContext:
    """Carries all state a step may need during execution.

    Attributes:
        transaction:  The active transaction being executed.
        config:       Framework configuration (from config.toml / load_config()).
        state:        Durable transaction state persisted with the transaction.
        resources:    Ephemeral runtime objects available only during this run.
        credentials:  Provider for named credentials. Defaults to EnvCredentialProvider.
    """

    transaction: Transaction
    config: dict[str, object] = field(default_factory=dict)
    resources: dict[str, object] = field(default_factory=dict)
    credentials: CredentialProvider = field(default_factory=EnvCredentialProvider)

    @property
    def state(self) -> dict[str, object]:
        """Return the transaction's durable JSON-safe state mapping."""
        return self.transaction.state

    def add_artifact(
        self,
        name: str,
        path: str,
        *,
        kind: str = "",
        metadata: dict[str, object] | None = None,
    ) -> Artifact:
        """Register a generated file path as a durable transaction artifact."""
        artifact = Artifact(
            name=name,
            path=path,
            kind=kind,
            metadata={} if metadata is None else metadata,
        )
        self.transaction.artifacts.append(artifact)
        return artifact

    @overload
    def require_state(
        self,
        key: str,
        expected_type: type[T],
        *,
        action: str = "",
        business_failure: bool = False,
        halts_remaining_steps: bool = False,
    ) -> T: ...


    @overload
    def require_state(
        self,
        key: str,
        expected_type: tuple[type, ...] | None = None,
        *,
        action: str = "",
        business_failure: bool = False,
        halts_remaining_steps: bool = False,
    ) -> object: ...

    def require_state(
        self,
        key: str,
        expected_type: ExpectedType | None = None,
        *,
        action: str = "",
        business_failure: bool = False,
        halts_remaining_steps: bool = False,
    ) -> object:
        """Return required durable state or raise an actionable exception.

        By default a failure is a retryable ``SystemException``. Pass
        ``business_failure=True`` to raise ``BusinessException`` instead, and
        ``halts_remaining_steps=True`` to stop later steps in the same pass;
        without the halt, later steps still run after a business failure.
        ``halts_remaining_steps=True`` requires ``business_failure=True``.
        """
        fail = _state_failure(action, business_failure, halts_remaining_steps)
        return self._require_value(
            self.state,
            key,
            expected_type,
            source="state",
            fail=fail,
        )

    @overload
    def optional_state(
        self,
        key: str,
        expected_type: type[T],
        default: T,
        *,
        action: str = "",
        business_failure: bool = False,
        halts_remaining_steps: bool = False,
    ) -> T: ...


    @overload
    def optional_state(
        self,
        key: str,
        expected_type: tuple[type, ...],
        default: object,
        *,
        action: str = "",
        business_failure: bool = False,
        halts_remaining_steps: bool = False,
    ) -> object: ...

    def optional_state(
        self,
        key: str,
        expected_type: ExpectedType,
        default: object,
        *,
        action: str = "",
        business_failure: bool = False,
        halts_remaining_steps: bool = False,
    ) -> object:
        """Return optional durable state or default, validating present values.

        ``business_failure`` and ``halts_remaining_steps`` behave as in
        ``require_state``; a present value of the wrong type follows the chosen
        failure class. Without ``halts_remaining_steps=True``, later steps still
        run after a business failure.
        """
        fail = _state_failure(action, business_failure, halts_remaining_steps)
        if key not in self.state:
            return default
        return self._require_value(
            self.state,
            key,
            expected_type,
            source="state",
            fail=fail,
        )

    @overload
    def require_config(
        self,
        key: str,
        expected_type: type[T],
        *,
        action: str = "",
    ) -> T: ...


    @overload
    def require_config(
        self,
        key: str,
        expected_type: tuple[type, ...] | None = None,
        *,
        action: str = "",
    ) -> object: ...

    def require_config(
        self,
        key: str,
        expected_type: ExpectedType | None = None,
        *,
        action: str = "",
    ) -> object:
        """Return required configuration or raise ``ConfigurationError``.

        Missing or mistyped configuration raises ``ConfigurationError``, a
        ``SystemException`` the Engine never retries, with code
        ``rpacore.validation.config``. An application raising the class itself
        keeps its own code, empty when it gives none.
        """
        return self._require_value(
            self.config,
            key,
            expected_type,
            source="config",
            fail=lambda message: ConfigurationError(
                message, action=action, code="rpacore.validation.config"
            ),
        )

    @staticmethod
    def _require_value(
        values: dict[str, object],
        key: str,
        expected_type: ExpectedType | None,
        *,
        source: str,
        fail: Callable[[str], BusinessException | SystemException],
    ) -> object:
        if key not in values:
            raise fail(f"Missing required {source} key: {key}")
        try:
            if expected_type is None:
                return values[key]
            if isinstance(expected_type, tuple):
                return validate_required(values, key, expected_type)
            return validate_required(values, key, expected_type)
        except KeyError as exc:
            raise fail(f"Missing required {source} key: {key}") from exc
        except (TypeError, ValueError) as exc:
            raise fail(str(exc)) from exc
