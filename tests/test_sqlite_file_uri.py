"""SQLite file URIs: read-only opens work on UNC paths (URI-01 to URI-05)."""

from __future__ import annotations

import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path, PureWindowsPath
from urllib.parse import unquote, urlsplit

import pytest

from rpacore import (
    QueueItem,
    SqliteQueue,
    Transaction,
    purge_queue_items,
    query_queue_items,
    save_transaction,
)
from rpacore._sqlite import connect_sqlite, sqlite_file_uri
from rpacore.doctor import collect_doctor_result
from rpacore.persistence import query_transactions
from tests.test_purge_queue import _bind_item, _finished_item, _queue
from tests.test_purge_transactions import _seed, _transaction_db

NOW = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
CUTOFF = NOW - timedelta(days=30)


def _share_readable() -> bool:
    """Whether the local administrative share of the temp drive can be read."""
    if sys.platform != "win32":
        return False
    drive = Path(tempfile.gettempdir()).drive
    if not drive:
        return False
    try:
        return Path(f"\\\\localhost\\{drive[0]}$").is_dir()
    except OSError:
        return False


windows_only = pytest.mark.skipif(
    sys.platform != "win32", reason="needs Windows UNC paths"
)
needs_admin_share = pytest.mark.skipif(
    not _share_readable(),
    reason="the local administrative share \\\\localhost\\<drive>$ is not readable",
)


def _admin_share(path: Path) -> str:
    """Address one file through the local administrative share of its drive."""
    drive = path.drive
    relative = path.relative_to(f"{drive}\\")
    return f"\\\\localhost\\{drive[0]}$\\{relative}"


def _extended_unc(path: Path) -> str:
    return "\\\\?\\UNC\\" + _admin_share(path)[2:]


def _extended_drive(path: Path) -> str:
    return "\\\\?\\" + str(path)


def _make_probe(path: Path) -> None:
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY, value TEXT)")
        conn.execute("INSERT INTO probe (value) VALUES ('kept')")


def _assert_opens(address: str, local: Path, *, readonly: bool) -> None:
    arguments = {"readonly": True} if readonly else {"create": False}
    conn = connect_sqlite(address, field="db_path", **arguments)
    try:
        assert conn.execute("SELECT value FROM probe").fetchone()[0] == "kept"
        if readonly:
            with pytest.raises(sqlite3.OperationalError):
                conn.execute("INSERT INTO probe (value) VALUES ('refused')")
        else:
            conn.execute("INSERT INTO probe (value) VALUES ('written')")
            conn.commit()
    finally:
        conn.close()
    with sqlite3.connect(local) as check:
        values = {row[0] for row in check.execute("SELECT value FROM probe")}
    assert ("written" in values) is not readonly


_OPEN_MODES = pytest.mark.parametrize(
    "readonly",
    [True, False],
    ids=["URI-01-readonly", "URI-01-create-false"],
)


@windows_only
@needs_admin_share
@pytest.mark.parametrize(
    "addressing",
    [_admin_share, _extended_unc],
    ids=["URI-01-share-unc", "URI-01-share-extended-unc"],
)
@_OPEN_MODES
def test_uri_01_share_forms(tmp_path, addressing, readonly):
    local = tmp_path / "shared.db"
    _make_probe(local)
    _assert_opens(addressing(local), local, readonly=readonly)


@windows_only
@_OPEN_MODES
def test_uri_01_extended_drive_form(tmp_path, readonly):
    local = tmp_path / "extended.db"
    _make_probe(local)
    _assert_opens(_extended_drive(local), local, readonly=readonly)


_URI_02_NAMES = [
    ("plain", "plain.db"),
    ("space", "with space.db"),
    ("hash", "hash#name.db"),
    ("percent", "percent%name.db"),
    ("non-ascii", "non-ascii-\u00e9\u4e2d.db"),
]


@pytest.mark.parametrize(
    "name",
    [name for _, name in _URI_02_NAMES],
    ids=[f"URI-02-{label}" for label, _ in _URI_02_NAMES],
)
@pytest.mark.parametrize("mode", ["ro", "rw"], ids=["URI-02-ro", "URI-02-rw"])
def test_uri_02_local_uri_is_unchanged(tmp_path, name, mode):
    path = (tmp_path / name).resolve()
    _make_probe(path)
    assert sqlite_file_uri(path, mode=mode) == f"{path.as_uri()}?mode={mode}"
    conn = connect_sqlite(
        str(path), field="db_path", readonly=mode == "ro", create=False
    )
    try:
        assert conn.execute("SELECT value FROM probe").fetchone()[0] == "kept"
    finally:
        conn.close()


@pytest.mark.parametrize(
    "mode", ["ro", "rw"], ids=["URI-01-direct-unc-ro", "URI-01-direct-unc-rw"]
)
def test_uri_01_direct_unc_rewrite(mode):
    # PureWindowsPath exercises the rewrite on every platform, without a share.
    path = PureWindowsPath(r"\\server\share\db.sqlite")
    assert sqlite_file_uri(path, mode=mode) == (
        f"file:////server/share/db.sqlite?mode={mode}"
    )


def test_uri_01_direct_unc_quoting_survives():
    path = PureWindowsPath("\\\\server\\share\\a b#c%d-\u00e9\u4e2d.db")
    uri = sqlite_file_uri(path, mode="ro")
    parts = urlsplit(uri)
    assert parts.netloc == ""
    assert unquote(parts.path) == str(path).replace("\\", "/")
    assert parts.query == "mode=ro"


@pytest.mark.parametrize(
    "mode", ["ro", "rw"], ids=["URI-02-direct-local-ro", "URI-02-direct-local-rw"]
)
def test_uri_02_direct_local_uri_is_as_uri(tmp_path, mode):
    path = (tmp_path / "local.db").resolve()
    assert sqlite_file_uri(path, mode=mode) == f"{path.as_uri()}?mode={mode}"


def _sidecar_snapshot(path: Path) -> dict[str, bytes | None]:
    snapshot: dict[str, bytes | None] = {}
    for suffix in ("", "-journal", "-wal", "-shm"):
        candidate = Path(f"{path}{suffix}")
        snapshot[suffix] = candidate.read_bytes() if candidate.exists() else None
    return snapshot


@windows_only
@needs_admin_share
@pytest.mark.parametrize(
    "component", ["transactions", "queue"], ids=["URI-03-transactions", "URI-03-queue"]
)
def test_uri_03_doctor_reads_unc_without_changing_files(
    tmp_path, monkeypatch, component
):
    monkeypatch.chdir(tmp_path)
    local = tmp_path / f"{component}.db"
    if component == "queue":
        SqliteQueue({"db_path": str(local)}).add(
            QueueItem(reference="doctor", payload={})
        )
        arguments = {"queue_db_path": _admin_share(local)}
    else:
        save_transaction(Transaction(reference="doctor"), str(local))
        arguments = {"transaction_db_path": _admin_share(local)}
    before = _sidecar_snapshot(local)
    names_before = sorted(path.name for path in tmp_path.iterdir())

    result = collect_doctor_result(**arguments)

    assert _sidecar_snapshot(local) == before
    assert sorted(path.name for path in tmp_path.iterdir()) == names_before
    assert result.exit_code == 0
    checks = {check.id: check for check in result.checks}
    assert checks[f"{component}.journal"].status == "pass"
    assert checks[f"{component}.quick_check"].status == "pass"
    assert checks[f"{component}.foreign_keys"].status == "pass"
    assert checks[f"{component}.schema"].status != "fail"
    if component == "queue":
        assert checks["queue.health"].status == "pass"


def _counts(result) -> tuple:
    return (
        [(section.component, dict(section.deleted)) for section in result.databases],
        result.kept_referenced,
        result.kept_unverified,
        result.kept_unfinished,
    )


@windows_only
@needs_admin_share
@pytest.mark.parametrize(
    "queue_remote, transaction_remote",
    [(False, False), (True, True), (False, True), (True, False)],
    ids=[
        "URI-04-all-local",
        "URI-04-both-remote",
        "URI-04-local-queue-remote-transactions",
        "URI-04-remote-queue-local-transactions",
    ],
)
def test_uri_04_queue_purge_dry_run_matches_local(
    tmp_path, queue_remote, transaction_remote
):
    queue = _queue(tmp_path, NOW - timedelta(days=40))
    transaction_path = Path(_transaction_db(tmp_path))
    _seed(str(transaction_path), "tx-old")
    item_id = _finished_item(queue, "old")
    _bind_item(queue, item_id, "tx-old")
    queue_path = Path(queue.db_path)

    databases = [queue_path, transaction_path]
    before = {path.name: _sidecar_snapshot(path) for path in databases}
    names_before = sorted(path.name for path in tmp_path.iterdir())

    local = purge_queue_items(
        str(queue_path),
        finished_before=CUTOFF,
        transaction_db_path=str(transaction_path),
        dry_run=True,
    )
    addressed = purge_queue_items(
        _admin_share(queue_path) if queue_remote else str(queue_path),
        finished_before=CUTOFF,
        transaction_db_path=(
            _admin_share(transaction_path) if transaction_remote else str(transaction_path)
        ),
        dry_run=True,
    )

    assert local.dry_run is True and addressed.dry_run is True
    assert _counts(addressed) == _counts(local)
    assert local.databases[0].deleted["queue_items"] == 1
    assert {path.name: _sidecar_snapshot(path) for path in databases} == before
    assert sorted(path.name for path in tmp_path.iterdir()) == names_before


@windows_only
@needs_admin_share
@pytest.mark.parametrize(
    "reader", ["transactions", "queue"], ids=["URI-05-transactions", "URI-05-queue"]
)
@pytest.mark.parametrize("limit", [None, 1], ids=["URI-05-full", "URI-05-paged"])
def test_uri_05_inspection_matches_local(tmp_path, reader, limit):
    options = {} if limit is None else {"limit": limit}
    expected = 2 if limit is None else limit
    if reader == "transactions":
        path = tmp_path / "transactions.db"
        save_transaction(Transaction(reference="first"), str(path))
        save_transaction(Transaction(reference="second"), str(path))
        local = query_transactions(str(path), **options)
        remote = query_transactions(_admin_share(path), **options)
        assert len(local.transactions) == expected
        assert remote.transactions == local.transactions
        assert remote.has_more == local.has_more
    else:
        path = tmp_path / "queue.db"
        queue = SqliteQueue({"db_path": str(path)})
        queue.add(QueueItem(reference="first", payload={"n": 1}))
        queue.add(QueueItem(reference="second", payload={"n": 2}))
        local = query_queue_items(str(path), **options)
        remote = query_queue_items(_admin_share(path), **options)
        assert len(local.records) == expected
        assert remote.records == local.records
        assert remote.has_more == local.has_more
    if limit is not None:
        assert local.has_more is True
