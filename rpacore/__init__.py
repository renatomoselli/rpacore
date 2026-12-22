"""rpacore — RPA Core."""

from importlib import metadata


def _resolve_version() -> str:
    try:
        return metadata.version("rpacore")
    except metadata.PackageNotFoundError:
        return "0.0.0+local"


__version__ = _resolve_version()

from rpacore.config import load_config
from rpacore.config_validation import ConfigField, optional_config, require_config, require_section, validate_config
from rpacore.context import ProcessContext
from rpacore.credentials import CredentialNotFoundError, CredentialProvider, EnvCredentialProvider, KeyringCredentialProvider, build_credential_provider
from rpacore.engine import Engine
from rpacore.exceptions import BusinessException, ConfigurationError, DefinitionIdentityError, ExecutionValidationError, SystemException
from rpacore.execution import execute_transaction
from rpacore.logger import bind_log_context, configure_logger, get_logger
from rpacore.manifest import (
    ProjectManifest,
    find_project_manifest,
    load_project_manifest,
    resolve_project_entrypoint,
)
from rpacore.notify import EmailNotifier, NotificationPolicy, Notifier, WebhookNotifier, build_notifiers, dispatch
from rpacore.outcome import OutcomeCategory, RetryDisposition
from rpacore.paths import atomic_output_path, resolve_config_path, resolve_config_paths
from rpacore.persistence import (
    TransactionDatabaseMigration,
    TransactionFenceError,
    TransactionPage,
    TransactionSummary,
    list_transactions,
    load_transaction,
    migrate_transaction_database,
    query_transactions,
    save_transaction,
)
from rpacore._queue_read import (
    QueuePage,
    get_queue_item,
    query_queue_attempts,
    query_queue_items,
    query_queue_poison_events,
)
from rpacore._queue_stats import QueueStats, query_queue_stats
from rpacore._purge import (
    PurgeResult,
    PurgedDatabase,
    purge_queue_items,
    purge_transactions,
)
from rpacore._worker import QueueWorkerStopReason, QueueWorkerSummary, run_queue_worker
from rpacore.queue import (
    QueueAdminEvent,
    QueueAttempt,
    QueueAttemptOutcome,
    QueueItem,
    QueueLeaseLostError,
    QueuePoisonEvent,
    QueueProvider,
    QueueStatus,
    SqliteQueue,
)
from rpacore.recovery import resume_transaction
from rpacore.report import ArtifactReport, OutcomeReport, ReportRecord, StepReport, TransactionReport, generate_report, render_html, render_json, render_text
from rpacore._run_summary import RunSummaryFailure, RunSummaryReport
from rpacore.runner import QueueRunSummary, run_queue_loop
from rpacore.serialization import TRANSACTION_FORMAT_VERSION, serialize_transaction
from rpacore.step import Step
from rpacore.status import Status
from rpacore.transaction import Artifact, HistoryEntry, HistoryEvent, Transaction
from rpacore.transition import ExecutionTransition

__all__ = [
    "Artifact",
    "ArtifactReport",
    "BusinessException",
    "ConfigField",
    "ConfigurationError",
    "CredentialNotFoundError",
    "CredentialProvider",
    "DefinitionIdentityError",
    "EmailNotifier",
    "Engine",
    "EnvCredentialProvider",
    "ExecutionTransition",
    "ExecutionValidationError",
    "HistoryEntry",
    "HistoryEvent",
    "KeyringCredentialProvider",
    "NotificationPolicy",
    "Notifier",
    "OutcomeCategory",
    "OutcomeReport",
    "ProcessContext",
    "ProjectManifest",
    "PurgeResult",
    "PurgedDatabase",
    "QueueAdminEvent",
    "QueueAttempt",
    "QueueAttemptOutcome",
    "QueueItem",
    "QueueLeaseLostError",
    "QueuePage",
    "QueuePoisonEvent",
    "QueueProvider",
    "QueueRunSummary",
    "QueueStats",
    "QueueStatus",
    "QueueWorkerStopReason",
    "QueueWorkerSummary",
    "ReportRecord",
    "RetryDisposition",
    "RunSummaryFailure",
    "RunSummaryReport",
    "SqliteQueue",
    "Status",
    "Step",
    "StepReport",
    "SystemException",
    "TRANSACTION_FORMAT_VERSION",
    "Transaction",
    "TransactionDatabaseMigration",
    "TransactionFenceError",
    "TransactionPage",
    "TransactionReport",
    "TransactionSummary",
    "WebhookNotifier",
    "atomic_output_path",
    "bind_log_context",
    "build_credential_provider",
    "build_notifiers",
    "configure_logger",
    "dispatch",
    "execute_transaction",
    "find_project_manifest",
    "generate_report",
    "get_logger",
    "get_queue_item",
    "list_transactions",
    "load_config",
    "load_project_manifest",
    "load_transaction",
    "migrate_transaction_database",
    "optional_config",
    "purge_queue_items",
    "purge_transactions",
    "query_queue_attempts",
    "query_queue_items",
    "query_queue_poison_events",
    "query_queue_stats",
    "query_transactions",
    "render_html",
    "render_json",
    "render_text",
    "require_config",
    "require_section",
    "resolve_config_path",
    "resolve_config_paths",
    "resolve_project_entrypoint",
    "resume_transaction",
    "run_queue_loop",
    "run_queue_worker",
    "save_transaction",
    "serialize_transaction",
    "validate_config",
]
