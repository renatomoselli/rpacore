"""Doctor advisory for network database paths (NET-01 to NET-12)."""

from __future__ import annotations

import json
import os
import posixpath
import sqlite3
import sys
import types
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest

import rpacore._storage_location as storage_location
from rpacore import SqliteQueue, Transaction, save_transaction
from rpacore._sqlite import QUEUE_SCHEMA_VERSION, TRANSACTION_SCHEMA_VERSION
from rpacore._storage_location import (
    is_network_path,
    linux_network_device,
    windows_network_path,
)
from rpacore.doctor import collect_doctor_result
from tests.cli_helpers import run_cli
from tests.network_helpers import (
    admin_share,
    device_unc,
    extended_unc,
    forward_slash_unc,
    linux_only,
    needs_admin_share,
    network_drive,
    subst_drive,
    windows_only,
)


_FIXTURE = Path(__file__).parent / "fixtures" / "record-contracts" / "doctor-v1.json"
_ADVISORY = {"code": "network_database_path"}
_SCHEMA_CHECKS = ("transactions.schema", "queue.schema")
_LOCAL_DRIVE = 3
_REMOTE_DRIVE = 4


def _on_network(path: str) -> bool:
    return True


def _on_local_disk(path: str) -> bool:
    return False


def _must_not_run(*args: object) -> object:
    pytest.fail("the location was already decided")


def _check(result, check_id: str):
    return next(check for check in result.checks if check.id == check_id)


def _has_advisory(result, check_id: str) -> bool:
    advisories = _check(result, check_id).details.get("advisories")
    assert advisories in (None, [_ADVISORY])
    return advisories is not None


# Databases in each state doctor can report, as the arguments that select them.


def _queue_db(path: Path) -> Path:
    SqliteQueue({"db_path": str(path)})
    return path


def _transaction_db(path: Path) -> Path:
    save_transaction(Transaction(reference="doctor"), str(path))
    return path


def _current_queue(folder: Path) -> dict[str, str]:
    return {"queue_db_path": str(_queue_db(folder / "queue.db"))}


def _current_transactions(folder: Path) -> dict[str, str]:
    return {"transaction_db_path": str(_transaction_db(folder / "transactions.db"))}


def _absent_discovered_queue(folder: Path) -> dict[str, str]:
    config = folder / "config.toml"
    config.write_text(
        f"[queue]\ndb_path={json.dumps(str(folder / 'absent.db'))}\n", encoding="utf-8"
    )
    return {"config_path": str(config)}


def _wal_queue(folder: Path) -> dict[str, str]:
    path = _queue_db(folder / "wal.db")
    conn = sqlite3.connect(path)
    assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    conn.close()
    return {"queue_db_path": str(path)}


def _missing_transactions(folder: Path) -> dict[str, str]:
    return {"transaction_db_path": str(folder / "missing.db")}


def _incompatible_queue(folder: Path) -> dict[str, str]:
    path = folder / "incompatible.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE unrelated(value)")
    conn.close()
    return {"queue_db_path": str(path)}


def _incomplete_queue(folder: Path) -> dict[str, str]:
    path = folder / "incomplete.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        "CREATE TABLE rpacore_schema_versions "
        "(component TEXT PRIMARY KEY, version INTEGER NOT NULL);"
        f"INSERT INTO rpacore_schema_versions VALUES ('queue', {QUEUE_SCHEMA_VERSION});"
    )
    conn.close()
    return {"queue_db_path": str(path)}


@dataclass(frozen=True)
class _State:
    """One database state, with what doctor reports for it on a local disk."""

    label: str
    select: Callable[[Path], dict[str, str]]
    status: str
    details: dict[str, object]
    exit_code: int = 0
    component: str = "queue"


_STATES = (
    _State("queue-current", _current_queue, "pass", {"version": QUEUE_SCHEMA_VERSION}),
    _State(
        "transactions-current",
        _current_transactions,
        "pass",
        {"version": TRANSACTION_SCHEMA_VERSION},
        component="transactions",
    ),
    _State(
        "absent-discovered",
        _absent_discovered_queue,
        "not_applicable",
        {"reason": "missing_discovered_database"},
    ),
    _State("wal", _wal_queue, "not_applicable", {}),
    _State(
        "missing-explicit",
        _missing_transactions,
        "fail",
        {},
        exit_code=1,
        component="transactions",
    ),
    _State("incompatible", _incompatible_queue, "fail", {}, exit_code=1),
    _State(
        "incomplete",
        _incomplete_queue,
        "fail",
        {"version": QUEUE_SCHEMA_VERSION, "reason": "missing_schema_objects"},
        exit_code=1,
    ),
)


def _every_state(requirement: str):
    return pytest.mark.parametrize(
        "state", _STATES, ids=[f"{requirement}-{state.label}" for state in _STATES]
    )


def _local_and_advised(state: _State, tmp_path: Path, monkeypatch):
    """Return doctor's results for one state, without and with the advisory."""
    monkeypatch.chdir(tmp_path)
    arguments = state.select(tmp_path)
    return tuple(
        collect_doctor_result(network_probe=probe, **arguments)
        for probe in (_on_local_disk, _on_network)
    )


# NET-01 and NET-12: a UNC path is recognised from its text alone.


@pytest.mark.parametrize(
    "address",
    [
        pytest.param(r"\\server\share\queue.db", id="NET-12-share"),
        pytest.param("//server/share/queue.db", id="NET-12-forward-slash"),
        pytest.param(r"\\?\UNC\server\share\queue.db", id="NET-12-extended"),
        pytest.param(r"\\?\unc\server\share\queue.db", id="NET-12-extended-lowercase"),
        pytest.param(r"\\.\UNC\server\share\queue.db", id="NET-12-device"),
    ],
)
def test_net_12_unc_text_needs_no_other_fact(address: str) -> None:
    assert windows_network_path(address, drive_type=_must_not_run, resolve=_must_not_run)


@pytest.mark.parametrize(
    "address",
    [
        pytest.param(r"C:\work\queue.db", id="NET-10-drive"),
        pytest.param("C:/work/queue.db", id="NET-10-drive-forward-slash"),
        pytest.param(r"\\?\C:\work\queue.db", id="NET-10-extended-drive"),
        pytest.param(r"\\.\C:\work\queue.db", id="NET-10-device-drive"),
    ],
)
def test_net_10_local_drive_forms_are_not_unc(address: str) -> None:
    assert not windows_network_path(
        address, drive_type=lambda root: _LOCAL_DRIVE, resolve=lambda path: path
    )


@needs_admin_share
@pytest.mark.parametrize(
    "addressing",
    [
        pytest.param(admin_share, id="NET-01-share"),
        pytest.param(forward_slash_unc, id="NET-01-forward-slash"),
        pytest.param(extended_unc, id="NET-01-extended"),
        pytest.param(device_unc, id="NET-01-device"),
    ],
)
def test_net_01_real_unc_path_carries_the_advisory(
    tmp_path, monkeypatch, addressing: Callable[[Path], str]
) -> None:
    monkeypatch.chdir(tmp_path)
    result = collect_doctor_result(
        queue_db_path=addressing(_queue_db(tmp_path / "queue.db"))
    )
    assert _has_advisory(result, "queue.schema")
    assert _check(result, "queue.schema").status == "warning"
    assert result.exit_code == 0


# NET-02: a drive whose type is 4 is a network path, with or without the file.


@pytest.mark.parametrize(
    "path,root",
    [
        pytest.param(r"Q:\queue.db", "Q:\\", id="NET-02-drive"),
        pytest.param(r"\\?\Q:\queue.db", "\\\\?\\Q:\\", id="NET-02-extended-drive"),
    ],
)
def test_net_02_remote_drive_is_never_resolved(path: str, root: str) -> None:
    drive_types = {root: _REMOTE_DRIVE}
    assert windows_network_path(
        path, drive_type=drive_types.__getitem__, resolve=_must_not_run
    )


@windows_only
@pytest.mark.parametrize(
    "exists",
    [pytest.param(True, id="NET-02-existing"), pytest.param(False, id="NET-02-absent")],
)
def test_net_02_remote_drive_carries_the_advisory(
    tmp_path, monkeypatch, exists: bool
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        storage_location, "_windows_drive_type", lambda root: _REMOTE_DRIVE
    )
    path = tmp_path / "queue.db"
    if exists:
        _queue_db(path)
    assert _has_advisory(collect_doctor_result(queue_db_path=str(path)), "queue.schema")


# NET-03: a path that is not a network path as written but resolves to one.


@pytest.mark.parametrize(
    "given,resolved",
    [
        pytest.param(r"C:\link\queue.db", r"\\server\share\queue.db", id="NET-03-link"),
        pytest.param(r"R:\queue.db", r"\\server\share\queue.db", id="NET-03-subst"),
        pytest.param("queue.db", r"\\server\share\queue.db", id="NET-03-relative"),
        pytest.param(r"C:\link\queue.db", r"Q:\queue.db", id="NET-03-link-to-drive"),
    ],
)
def test_net_03_resolved_path_is_judged(given: str, resolved: str) -> None:
    drive_types = {"C:\\": _LOCAL_DRIVE, "R:\\": _LOCAL_DRIVE, "Q:\\": _REMOTE_DRIVE}
    assert windows_network_path(
        given,
        drive_type=drive_types.__getitem__,
        resolve={given: resolved}.__getitem__,
    )


@needs_admin_share
@pytest.mark.parametrize(
    "reported_type",
    [
        # Windows reports the subst drive itself as remote.
        pytest.param(None, id="NET-03-real-drive-type"),
        # With a local type, only resolving the drive can find the share.
        pytest.param(_LOCAL_DRIVE, id="NET-03-real-resolution"),
    ],
)
def test_net_03_real_subst_drive_over_a_share(
    tmp_path, monkeypatch, reported_type: int | None
) -> None:
    monkeypatch.chdir(tmp_path)
    _queue_db(tmp_path / "queue.db")
    with subst_drive(admin_share(tmp_path)) as drive:
        for root in (f"{drive}\\", f"\\\\?\\{drive}\\"):
            assert storage_location._windows_drive_type(root) == _REMOTE_DRIVE
        if reported_type is not None:
            monkeypatch.setattr(
                storage_location, "_windows_drive_type", lambda root: reported_type
            )
        result = collect_doctor_result(queue_db_path=f"{drive}\\queue.db")
    assert _has_advisory(result, "queue.schema")


# NET-04: on Linux, the device of the database or nearest parent names the mount.


@pytest.mark.parametrize(
    "filesystem,expected",
    [
        pytest.param(name, True, id=f"NET-04-{name}")
        for name in (
            "nfs",
            "nfs4",
            "cifs",
            "smb3",
            "afs",
            "ceph",
            "lustre",
            "fuse.sshfs",
            "fuse.glusterfs",
        )
    ]
    + [
        pytest.param(name, False, id=f"NET-04-{name}-is-silent")
        for name in ("ext4", "9p", "fuse.other")
    ],
)
def test_net_04_filesystem_types(filesystem: str, expected: bool) -> None:
    mountinfo = f"36 35 8:1 / /mnt rw,noatime - {filesystem} source rw\n"
    assert linux_network_device("8:1", mountinfo) is expected


_MOUNTINFO = (
    "22 1 8:3 / / rw,relatime shared:1 - ext4 /dev/sda3 rw\n"
    "30 22 0:69 / /mnt/host rw shared:105 master:2 unbindable - 9p drvfs rw\n"
    "31 22 0:70 / /mnt/share rw shared:106 propagated_from:104 - nfs4 server:/export rw\n"
)


@pytest.mark.parametrize(
    "device,expected",
    [
        pytest.param("0:70", True, id="NET-04-optional-fields-network"),
        pytest.param("0:69", False, id="NET-04-optional-fields-local"),
        pytest.param("0:7", False, id="NET-04-device-is-not-a-prefix"),
        pytest.param("9:9", False, id="NET-04-device-without-a-mount"),
    ],
)
def test_net_04_device_selects_the_mount(device: str, expected: bool) -> None:
    assert linux_network_device(device, _MOUNTINFO) is expected


@pytest.mark.parametrize(
    "line",
    [
        pytest.param("36 35 8:1 / /mnt rw nfs source rw", id="NET-04-no-separator"),
        pytest.param("36 35 8:1 / /mnt rw - ", id="NET-04-no-type"),
        pytest.param(" - nfs source rw", id="NET-04-no-mount-fields"),
        pytest.param("8:1 / rw - nfs source rw", id="NET-04-short-mount-fields"),
        pytest.param("", id="NET-04-empty-line"),
    ],
)
def test_net_04_malformed_line_is_ignored(line: str) -> None:
    good = "36 35 8:1 / /mnt rw - nfs source rw"
    assert not linux_network_device("8:1", f"{line}\n")
    assert linux_network_device("8:1", f"{line}\n{good}\n")


def _fake_linux(monkeypatch, *, existing: dict[str, tuple[int, int]], links=None) -> None:
    """Give the probe a Linux file system made of paths, devices and links."""

    def stat(path: str) -> object:
        if path not in existing:
            raise FileNotFoundError(path)
        return types.SimpleNamespace(st_dev=existing[path])

    links = links or {}
    fake_os = types.SimpleNamespace(
        stat=stat,
        major=lambda device: device[0],
        minor=lambda device: device[1],
        path=types.SimpleNamespace(
            dirname=posixpath.dirname, realpath=lambda path: links.get(path, path)
        ),
    )
    monkeypatch.setattr(storage_location, "sys", types.SimpleNamespace(platform="linux"))
    monkeypatch.setattr(storage_location, "os", fake_os)
    monkeypatch.setattr(storage_location, "_read_mountinfo", lambda: _MOUNTINFO)


@pytest.mark.parametrize(
    "path,expected",
    [
        pytest.param("/mnt/share/queue.db", True, id="NET-04-existing"),
        pytest.param("/mnt/share/absent.db", True, id="NET-04-absent"),
        pytest.param("/mnt/share/a/b/absent.db", True, id="NET-04-absent-folders"),
        pytest.param("/srv/absent.db", False, id="NET-04-absent-local"),
        pytest.param("/srv/link.db", True, id="NET-04-link-to-absent"),
        pytest.param("queue.db", True, id="NET-04-relative"),
    ],
)
def test_net_04_nearest_existing_path_is_judged(
    monkeypatch, path: str, expected: bool
) -> None:
    local, share = (8, 3), (0, 70)
    _fake_linux(
        monkeypatch,
        existing={
            "/": local,
            "/srv": local,
            "/mnt/share": share,
            "/mnt/share/queue.db": share,
        },
        links={
            "/srv/link.db": "/mnt/share/absent.db",
            "queue.db": "/mnt/share/queue.db",
        },
    )
    assert is_network_path(path) is expected


@linux_only
def test_net_04_real_link_to_an_absent_file_is_judged_at_its_target(tmp_path) -> None:
    # /proc is always a mount of its own, so its device differs from the link's.
    link = tmp_path / "queue.db"
    link.symlink_to("/proc/rpacore-absent/queue.db")
    device = storage_location._nearest_existing_device(str(link))
    assert device == os.stat("/proc").st_dev
    assert device != os.stat(tmp_path).st_dev


# NET-05: every selection source is judged, and each database on its own.


def _write_manifest(folder: Path, transaction_db_path: Path) -> None:
    (folder / "rpacore.toml").write_text(
        '[project]\nentrypoint="main:main"\n[storage]\n'
        f"transaction_db_path={json.dumps(str(transaction_db_path))}\n",
        encoding="utf-8",
    )


@pytest.mark.parametrize(
    "source,judged",
    [
        pytest.param("flags", ["transactions.db", "queue.db"], id="NET-05-flags"),
        pytest.param("transaction-flag", ["transactions.db"], id="NET-05-transaction-flag"),
        pytest.param("queue-flag", ["queue.db"], id="NET-05-queue-flag"),
        pytest.param("manifest", ["transactions.db"], id="NET-05-manifest"),
        # Doctor selects no transaction database from config.toml alone.
        pytest.param("config", ["queue.db"], id="NET-05-config"),
        pytest.param(
            "environment", ["transactions.db", "queue.db"], id="NET-05-environment"
        ),
        pytest.param("nothing", [], id="NET-05-nothing"),
    ],
)
def test_net_05_each_selected_database_is_judged(
    tmp_path, monkeypatch, source: str, judged: list[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    queue = _queue_db(tmp_path / "queue.db")
    transactions = _transaction_db(tmp_path / "transactions.db")
    arguments: dict[str, str] = {}
    if source in ("flags", "transaction-flag"):
        arguments["transaction_db_path"] = str(transactions)
    if source in ("flags", "queue-flag"):
        arguments["queue_db_path"] = str(queue)
    if source in ("manifest", "environment"):
        _write_manifest(tmp_path, transactions)
    if source == "environment":
        monkeypatch.setenv("RPACORE__QUEUE__DB_PATH", str(queue))
    if source == "config":
        config = tmp_path / "selected.toml"
        config.write_text(
            f"transaction_db_path={json.dumps(str(transactions))}\n"
            f"[queue]\ndb_path={json.dumps(str(queue))}\n",
            encoding="utf-8",
        )
        arguments["config_path"] = str(config)
    probed: list[str] = []

    def probe(path: str) -> bool:
        probed.append(Path(path).name)
        return True

    result = collect_doctor_result(network_probe=probe, **arguments)

    assert probed == judged
    for check_id, name in zip(_SCHEMA_CHECKS, ("transactions.db", "queue.db")):
        assert _has_advisory(result, check_id) is (name in judged)


@pytest.mark.parametrize(
    "remote",
    [
        pytest.param("transactions", id="NET-05-only-transactions-remote"),
        pytest.param("queue", id="NET-05-only-queue-remote"),
    ],
)
def test_net_05_databases_are_independent(tmp_path, monkeypatch, remote: str) -> None:
    monkeypatch.chdir(tmp_path)
    result = collect_doctor_result(
        network_probe=lambda path: Path(path).stem == remote,
        **_current_queue(tmp_path),
        **_current_transactions(tmp_path),
    )
    for check_id in _SCHEMA_CHECKS:
        assert _has_advisory(result, check_id) is (check_id == f"{remote}.schema")


# NET-06 to NET-08: what the advisory changes, for every state of a database.


@_every_state("NET-06")
def test_net_06_status_details_and_summary(tmp_path, monkeypatch, state: _State) -> None:
    local, advised = _local_and_advised(state, tmp_path, monkeypatch)
    before = _check(local, f"{state.component}.schema")
    after = _check(advised, f"{state.component}.schema")
    label = {"queue": "Queue", "transactions": "Transaction"}[state.component]

    assert (before.status, before.details) == (state.status, state.details)
    assert after.status == ("fail" if state.status == "fail" else "warning")
    assert after.details == {**state.details, "advisories": [_ADVISORY]}
    assert after.summary == (
        f"{before.summary}; {label} database is on a network path, which is unsupported: "
        "move it to a local disk of the machine that runs the project"
    )


@_every_state("NET-07")
def test_net_07_result_stays_doctor_format_v1(
    tmp_path, monkeypatch, state: _State
) -> None:
    local, advised = _local_and_advised(state, tmp_path, monkeypatch)
    payload = json.loads(json.dumps(advised.to_dict()))
    fixture = json.loads(_FIXTURE.read_text(encoding="utf-8"))

    assert payload.keys() == fixture.keys()
    assert payload["doctor_format_version"] == fixture["doctor_format_version"] == 1
    assert [check["id"] for check in payload["checks"]] == [
        check["id"] for check in fixture["checks"]
    ]
    for check in payload["checks"]:
        assert check.keys() == fixture["checks"][0].keys()
        assert check["status"] in {"pass", "warning", "fail", "not_applicable"}
    changed = [
        after.id
        for before, after in zip(local.checks, advised.checks, strict=True)
        if before != after
    ]
    assert changed == [f"{state.component}.schema"]


@_every_state("NET-08")
def test_net_08_exit_code_is_unchanged(tmp_path, monkeypatch, state: _State) -> None:
    local, advised = _local_and_advised(state, tmp_path, monkeypatch)
    assert local.exit_code == advised.exit_code == state.exit_code


# NET-09: no path, server, share or drive reaches the output.


def _doctor_output(address: str, cwd: Path) -> str:
    """Return doctor's human and JSON output for a queue that carries the advisory."""
    human = run_cli("doctor", "--queue-db", address, cwd=cwd)
    machine = run_cli("doctor", "--queue-db", address, "--json", cwd=cwd)
    assert human.returncode == machine.returncode == 0
    assert human.stderr == machine.stderr == ""
    assert "on a network path" in human.stdout
    assert "network_database_path" in machine.stdout
    return human.stdout + machine.stdout


@needs_admin_share
def test_net_09_output_hides_server_share_and_file(tmp_path) -> None:
    folder = tmp_path / "private-folder"
    folder.mkdir()
    address = admin_share(_queue_db(folder / "private-name.sqlite"))
    server, share = address[2:].split("\\")[:2]

    output = _doctor_output(address, tmp_path)

    for secret in (server, share, "private-folder", "private-name"):
        assert secret not in output


@_every_state("NET-09")
def test_net_09_no_state_shows_the_location(tmp_path, monkeypatch, state: _State) -> None:
    folder = tmp_path / "private-folder"
    folder.mkdir()
    _, advised = _local_and_advised(state, folder, monkeypatch)
    text = json.dumps(advised.to_dict())
    for secret in ("private-folder", ".db", tmp_path.name):
        assert secret not in text


# NET-10: the real probe is silent for local storage.


def _assert_real_probe_is_silent(folder: str) -> None:
    arguments = {
        "queue_db_path": os.path.join(folder, "queue.db"),
        "transaction_db_path": os.path.join(folder, "transactions.db"),
    }
    # Asked directly, because doctor would hide a probe that raises.
    for path in arguments.values():
        assert is_network_path(path) is False
    real = collect_doctor_result(**arguments)
    silent = collect_doctor_result(network_probe=_on_local_disk, **arguments)
    assert real == silent
    assert [_check(real, check_id).status for check_id in _SCHEMA_CHECKS] == ["pass"] * 2


@pytest.mark.parametrize(
    "through_subst",
    [
        pytest.param(False, id="NET-10-direct"),
        pytest.param(True, id="NET-10-subst", marks=windows_only),
    ],
)
def test_net_10_real_probe_is_silent_on_local_storage(
    tmp_path, monkeypatch, through_subst: bool
) -> None:
    monkeypatch.chdir(tmp_path)
    _current_queue(tmp_path)
    _current_transactions(tmp_path)
    if through_subst:
        with subst_drive(str(tmp_path)) as drive:
            _assert_real_probe_is_silent(f"{drive}\\")
    else:
        _assert_real_probe_is_silent(str(tmp_path))


# NET-11: an undetermined location keeps the result doctor gives without a probe.


def _raising_probe(path: str) -> bool:
    raise RuntimeError("network facts are unavailable")


@pytest.mark.parametrize(
    "path,probe",
    [
        pytest.param("queue.db", _raising_probe, id="NET-11-raising-probe"),
        pytest.param("", _must_not_run, id="NET-11-blank"),
        pytest.param("  ", _must_not_run, id="NET-11-spaces"),
        pytest.param(":memory:", _must_not_run, id="NET-11-memory"),
    ],
)
def test_net_11_undetermined_location_adds_nothing(
    tmp_path, monkeypatch, path: str, probe: Callable[[str], bool]
) -> None:
    monkeypatch.chdir(tmp_path)
    _queue_db(tmp_path / "queue.db")
    result = collect_doctor_result(queue_db_path=path, network_probe=probe)
    assert result == collect_doctor_result(
        queue_db_path=path, network_probe=_on_local_disk
    )
    assert not _has_advisory(result, "queue.schema")


def test_net_11_platform_without_a_rule_is_silent(monkeypatch) -> None:
    monkeypatch.setattr(storage_location, "sys", types.SimpleNamespace(platform="darwin"))
    assert is_network_path(r"\\server\share\queue.db") is False


# C1: an opt-in real mapped drive, because it changes the user's drive letters.

mapped_drive_opt_in = pytest.mark.skipif(
    sys.platform != "win32" or os.environ.get("RPACORE_TEST_MAPPED_DRIVE") != "1",
    reason="set RPACORE_TEST_MAPPED_DRIVE=1 on Windows to map a drive letter",
)


@mapped_drive_opt_in
def test_real_mapped_drive_warns_exits_zero_and_hides_the_letter(tmp_path) -> None:
    _queue_db(tmp_path / "queue.db")
    share, folder = admin_share(tmp_path).split("$\\", 1)
    with network_drive(f"{share}$") as drive:
        output = _doctor_output(f"{drive}\\{folder}\\queue.db", tmp_path)
    assert drive not in output
