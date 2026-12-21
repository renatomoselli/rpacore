"""Shared concrete SQLite connection, schema-helper and compatibility policy."""

from __future__ import annotations

import sqlite3
import stat
from pathlib import Path, PurePath
from typing import Literal

from rpacore._validation import type_error, value_error


SCHEMA_VERSION_TABLE = "rpacore_schema_versions"
TRANSACTION_SCHEMA_VERSION = 12
QUEUE_SCHEMA_VERSION = 8
_SUPPORTED_SCHEMA_COMPONENTS = {
    "transactions": (TRANSACTION_SCHEMA_VERSION, "transaction"),
    "queue": (QUEUE_SCHEMA_VERSION, "queue"),
}


def validate_durable_sqlite_path(db_path: str, *, field: str) -> str:
    """Return a durable SQLite path or reject transient multi-connection paths."""
    if not isinstance(db_path, str):
        raise type_error(field, "str", db_path)
    if not db_path.strip():
        raise value_error(field, "non-empty SQLite file path", db_path)
    if db_path.strip() == ":memory:":
        raise value_error(field, "SQLite file path (not :memory:)", db_path)
    return db_path


def require_existing_sqlite_file(db_path: str, *, field: str) -> Path:
    """Return the resolved path of an existing database file without opening it."""
    validated = validate_durable_sqlite_path(db_path, field=field)
    resolved = Path(validated).resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"SQLite database not found: {resolved}")
    return resolved


def sqlite_file_uri(resolved: PurePath, *, mode: Literal["ro", "rw"]) -> str:
    """Build the SQLite URI for a resolved database file.

    SQLite accepts only an empty or ``localhost`` authority, so a URI with a
    server part (a UNC path) moves it into the path as ``file:////server/...``.
    Drive-letter and POSIX URIs already start with ``file:///`` and are kept
    byte-identical.
    """
    uri = resolved.as_uri()
    if not uri.startswith("file:///"):
        uri = "file:////" + uri.removeprefix("file://")
    return f"{uri}?mode={mode}"


def connect_sqlite(
    db_path: str,
    *,
    field: str,
    readonly: bool = False,
    create: bool = True,
) -> sqlite3.Connection:
    """Open a validated SQLite file with common connection-local safety settings.

    ``create=False`` opens an existing file read-write (``mode=rw``) so a path
    that disappears after the existence check raises instead of creating a file.
    ``readonly=True`` never creates and ignores ``create``.
    """
    validated = validate_durable_sqlite_path(db_path, field=field)
    if readonly or not create:
        resolved = require_existing_sqlite_file(validated, field=field)
        connection = sqlite3.connect(
            sqlite_file_uri(resolved, mode="ro" if readonly else "rw"),
            uri=True,
            timeout=1,
        )
    else:
        connection = sqlite3.connect(validated, timeout=1)
    connection.execute("PRAGMA foreign_keys = ON")
    connection.row_factory = sqlite3.Row
    return connection


def table_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    """Return a framework-owned table's column names under any row factory."""
    rows = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
    # table_info rows are (cid, name, type, notnull, dflt_value, pk).
    return {row[1] for row in rows}


def ensure_column(
    conn: sqlite3.Connection,
    table_name: str,
    column_name: str,
    definition: str,
) -> None:
    """Add a column only when it is absent, so a re-run migration step is a no-op."""
    if column_name not in table_columns(conn, table_name):
        conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {definition}")


def ensure_schema_version_table(conn: sqlite3.Connection) -> None:
    """Create the shared component version table if it does not exist.

    SQLite stores this statement's text verbatim in ``sqlite_master``, so its
    whitespace is part of every created database and must not be reformatted.
    """
    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA_VERSION_TABLE} (
            component TEXT PRIMARY KEY,
            version   INTEGER NOT NULL
        )
    """)


def component_schema_version(
    connection: sqlite3.Connection,
    component: str,
) -> int:
    """Read a component version without creating or changing schema objects."""
    return qualified_schema_version(connection, "main", component)


def qualified_schema_version(
    connection: sqlite3.Connection,
    schema: str,
    component: str,
) -> int:
    """Read a component version from ``main`` or an attached schema.

    Never creates or changes schema objects; a schema without the shared
    version table reports 0.
    """
    table_exists = connection.execute(
        f"SELECT 1 FROM {schema}.sqlite_master WHERE type = 'table' AND name = ?",
        (SCHEMA_VERSION_TABLE,),
    ).fetchone()
    if table_exists is None:
        return 0
    row = connection.execute(
        f"SELECT version FROM {schema}.{SCHEMA_VERSION_TABLE} WHERE component = ?",
        (component,),
    ).fetchone()
    return 0 if row is None else int(row[0])


def ensure_database_compatibility(connection: sqlite3.Connection) -> None:
    """Reject any future or unknown framework component before file mutation."""
    table_exists = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (SCHEMA_VERSION_TABLE,),
    ).fetchone()
    if table_exists is None:
        return
    rows = connection.execute(
        f"SELECT component, version FROM {SCHEMA_VERSION_TABLE} ORDER BY component"
    ).fetchall()
    for row in rows:
        component = str(row["component"])
        version = int(row["version"])
        supported = _SUPPORTED_SCHEMA_COMPONENTS.get(component)
        if supported is None:
            raise RuntimeError(
                f"Unsupported SQLite schema component {component!r}; "
                "this database requires a newer RPA Core version"
            )
        supported_version, label = supported
        if version > supported_version:
            raise RuntimeError(
                f"Unsupported {label} schema version {version}; "
                f"expected at most {supported_version}"
            )


def ensure_supported_schema(
    connection: sqlite3.Connection,
    *,
    component: str,
    supported_version: int,
    label: str | None = None,
) -> int:
    """Reject future component schemas before any migration or journal mutation."""
    current_version = component_schema_version(connection, component)
    if current_version > supported_version:
        display_name = label if label is not None else component
        raise RuntimeError(
            f"Unsupported {display_name} schema version {current_version}; "
            f"expected at most {supported_version}"
        )
    return current_version


def require_current_schema(
    connection: sqlite3.Connection,
    *,
    component: str,
    supported_version: int,
    label: str | None = None,
    remedy: str | None = None,
) -> None:
    """Require an inspection database to already use the current schema.

    ``remedy`` is appended to the message as the caller's upgrade hint; callers
    that pass nothing keep the plain diagnostic.
    """
    current_version = component_schema_version(connection, component)
    if current_version != supported_version:
        display_name = label if label is not None else component
        message = (
            f"Unsupported {display_name} schema version {current_version}; "
            f"expected {supported_version}; inspection does not migrate databases"
        )
        if remedy is not None:
            message += f"; {remedy}"
        raise RuntimeError(message)


def configure_rollback_journal(connection: sqlite3.Connection) -> str:
    """Use rollback journal until supported runtimes contain the WAL-reset fix."""
    journal_mode = str(
        connection.execute("PRAGMA journal_mode = DELETE").fetchone()[0]
    ).lower()
    if journal_mode != "delete":
        raise RuntimeError(
            f"Could not configure safe SQLite rollback journal; got {journal_mode!r}"
        )
    return journal_mode


def require_delete_journal_mode(
    connection: sqlite3.Connection,
    schema: str = "main",
    *,
    label: str = "Journal mode check",
) -> None:
    """Require SQLite's rollback (DELETE) journal mode on one schema.

    A WAL database is refused: the supported stdlib SQLite runtimes can lose
    committed data to the multi-connection WAL-reset race.
    """
    journal_mode = str(
        connection.execute(f"PRAGMA {schema}.journal_mode").fetchone()[0]
    ).lower()
    if journal_mode != "delete":
        raise RuntimeError(
            f"{label} requires rollback journal mode; got {journal_mode!r}"
        )


def database_header_journal_mode(db_path: str, *, field: str) -> str:
    """Read the SQLite header without opening a connection or WAL sidecar."""
    validated = validate_durable_sqlite_path(db_path, field=field)
    resolved = Path(validated).resolve()
    if not stat.S_ISREG(resolved.stat().st_mode):
        raise OSError("Database path is not a regular file")
    with resolved.open("rb") as database_file:
        header = database_file.read(100)
    if header[:16] != b"SQLite format 3\x00":
        return "not_sqlite"
    return "wal" if header[18:20] == b"\x02\x02" else "delete"


def require_rollback_journal_header(
    db_path: str,
    *,
    field: str,
    label: str,
    reader: str,
    remedy: str | None = None,
) -> None:
    """Refuse a non-SQLite or WAL file before SQLite opens it.

    Reads only the 100-byte header, so no ``-wal`` or ``-shm`` sidecar is
    created. ``reader`` names the operation that will not open the file and
    ``remedy`` is appended as the caller's upgrade hint.
    """
    journal_mode = database_header_journal_mode(db_path, field=field)
    if journal_mode == "not_sqlite":
        raise RuntimeError(
            f"{label.capitalize()} database is not an SQLite database: {db_path}"
        )
    if journal_mode == "wal":
        message = (
            f"{label.capitalize()} database uses the WAL journal, "
            f"which {reader} does not open: {db_path}"
        )
        if remedy is not None:
            message += f"; {remedy}"
        raise RuntimeError(message)
