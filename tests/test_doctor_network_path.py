"""Doctor advisory for network database paths (NET-01, NET-05 to NET-11)."""

from __future__ import annotations

import json
import os
import posixpath
import sqlite3
import subprocess
import sys
import tempfile
import types
from collections.abc import Callable
from pathlib import Path

import pytest

import rpacore._storage_location as storage_location
from rpacore import SqliteQueue, Transaction, save_transaction
from rpacore._sqlite import QUEUE_SCHEMA_VERSION
from rpacore._storage_location import (
    is_network_path,
    linux_network_device,
    windows_network_path,
)
from rpacore.doctor import collect_doctor_result
from tests.cli_helpers import run_cli


_FIXTURE = Path(__file__).parent / "fixtures" / "record-contracts" / "doctor-v1.json"
_ADVISORY = {"code": "network_database_path"}
_SUFFIX = (
    "; {label} database is on a network path, which is unsupported: "
    "move it to a local disk of the machine that runs the project"
)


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
linux_only = pytest.mark.skipif(
    sys.platform != "linux", reason="needs Linux mount information"
)


def _temp_dir_is_network() -> bool:
    if sys.platform != "linux":
        return False
    try:
        return is_network_path(tempfile.gettempdir())
    except (OSError, ValueError):
        return False


needs_local_temp = pytest.mark.skipif(
    _temp_dir_is_network(), reason="the temporary directory is on network storage"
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


def _unc_forms(path: Path) -> dict[str, str]:
    share = _admin_share(path)
    return {
        "share": share,
        "forward-slash": share.replace("\\", "/"),
        "extended-unc": "\\\\?\\UNC\\" + share[2:],
        "device-unc": "\\\\.\\UNC\\" + share[2:],
    }


def _queue_db(path: Path) -> Path:
    SqliteQueue({"db_path": str(path)})
    return path


def _transaction_db(path: Path) -> Path:
    save_transaction(Transaction(reference="doctor"), str(path))
    return path


def _check(result, check_id: str):
    return next(check for check in result.checks if check.id == check_id)


def _advisories(check) -> list[object]:
    return list(check.details.get("advisories", []))


def _assert_advisory(baseline, result, check_id: str, label: str) -> None:
    before = _check(baseline, check_id)
    after = _check(result, check_id)
    assert after.status == ("fail" if before.status == "fail" else "warning")
    assert after.summary == before.summary + _SUFFIX.format(label=label)
    expected_details = dict(before.details)
    expected_details["advisories"] = [_ADVISORY]
    assert after.details == expected_details
    assert [c for c in result.checks if c.id != check_id] == [
        c for c in baseline.checks if c.id != check_id
    ]


# NET-01: a UNC path is recognised from its text.


@pytest.mark.parametrize(
    "address,expected",
    [
        (r"\\server\share\queue.db", True),
        ("//server/share/queue.db", True),
        (r"\\?\UNC\server\share\queue.db", True),
        (r"\\?\unc\server\share\queue.db", True),
        (r"\\.\UNC\server\share\queue.db", True),
        (r"\\?\C:\work\queue.db", False),
        (r"C:\work\queue.db", False),
    ],
    ids=[
        "NET-01-unc-backslash",
        "NET-01-unc-forward-slash",
        "NET-01-unc-extended",
        "NET-01-unc-extended-lowercase",
        "NET-01-unc-device",
        "NET-01-extended-drive-is-local",
        "NET-01-drive-is-local",
    ],
)
@windows_only
def test_net_01_unc_text_rule(address: str, expected: bool) -> None:
    assert is_network_path(address) is expected


def test_net_01_relative_path_is_not_unc_by_text() -> None:
    assert storage_location._unc_by_text("queue.db") is False
    resolved: list[str] = []

    def resolve(path: str) -> str:
        resolved.append(path)
        return r"C:\work\queue.db"

    assert (
        windows_network_path("queue.db", drive_type=lambda root: 3, resolve=resolve)
        is False
    )
    # A UNC answer from the text rule would have returned before resolving.
    assert resolved == ["queue.db"]


@windows_only
@needs_admin_share
@pytest.mark.parametrize(
    "form",
    ["share", "forward-slash", "extended-unc", "device-unc"],
    ids=[
        "NET-01-form-share",
        "NET-01-form-forward-slash",
        "NET-01-form-extended-unc",
        "NET-01-form-device-unc",
    ],
)
def test_net_01_each_unc_form_carries_the_advisory(tmp_path, form: str) -> None:
    address = _unc_forms(_queue_db(tmp_path / "queue.db"))[form]
    schema = _check(collect_doctor_result(queue_db_path=address), "queue.schema")
    assert schema.status == "warning"
    assert _advisories(schema) == [_ADVISORY]


# NET-05: each selection source is judged, and the databases are independent.


@windows_only
@needs_admin_share
@pytest.mark.parametrize(
    "source",
    ["flag", "manifest", "config", "env"],
    ids=["NET-05-flag", "NET-05-manifest", "NET-05-config", "NET-05-env"],
)
def test_net_05_each_selection_source_reaches_the_advisory(
    tmp_path, monkeypatch, source: str
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    queue_address = _admin_share(_queue_db(tmp_path / "queue.db"))
    transaction_address = _admin_share(_transaction_db(tmp_path / "transactions.db"))
    arguments: dict[str, str] = {}
    expected = {"queue.schema", "transactions.schema"}
    if source == "flag":
        monkeypatch.chdir(tmp_path)
        arguments = {
            "queue_db_path": queue_address,
            "transaction_db_path": transaction_address,
        }
    elif source == "manifest":
        (project / "rpacore.toml").write_text(
            '[project]\nentrypoint="main:main"\n[storage]\ntransaction_db_path='
            f"{json.dumps(transaction_address)}\n",
            encoding="utf-8",
        )
        monkeypatch.chdir(project)
        expected = {"transactions.schema"}
    elif source == "config":
        config = project / "config.toml"
        config.write_text(
            f"transaction_db_path={json.dumps(transaction_address)}\n"
            f"[queue]\ndb_path={json.dumps(queue_address)}\n",
            encoding="utf-8",
        )
        monkeypatch.chdir(tmp_path)
        arguments = {"config_path": str(config)}
        # Doctor selects no transaction database from config.toml without a manifest.
        expected = {"queue.schema"}
    else:
        local_transaction = _transaction_db(tmp_path / "local-transactions.db")
        (project / "rpacore.toml").write_text(
            '[project]\nentrypoint="main:main"\n[storage]\ntransaction_db_path='
            f"{json.dumps(str(local_transaction))}\n",
            encoding="utf-8",
        )
        monkeypatch.setenv("RPACORE__QUEUE__DB_PATH", queue_address)
        monkeypatch.chdir(project)
        expected = {"queue.schema"}
    result = collect_doctor_result(**arguments)
    for check_id in ("queue.schema", "transactions.schema"):
        check = _check(result, check_id)
        if check_id in expected:
            assert check.status == "warning"
            assert _advisories(check) == [_ADVISORY]
        else:
            assert "advisories" not in check.details


@pytest.mark.parametrize(
    "selected",
    ["both", "queue", "transaction", "none"],
    ids=[
        "NET-05-independent-both",
        "NET-05-independent-queue",
        "NET-05-independent-transaction",
        "NET-05-independent-none",
    ],
)
def test_net_05_databases_are_judged_independently(
    tmp_path, monkeypatch, selected: str
) -> None:
    monkeypatch.chdir(tmp_path)
    queue_path = _queue_db(tmp_path / "queue.db")
    transaction_path = _transaction_db(tmp_path / "transactions.db")
    probed: list[str] = []

    def probe(path: str) -> bool:
        probed.append(path)
        return True

    arguments: dict[str, str] = {}
    if selected in ("both", "queue"):
        arguments["queue_db_path"] = str(queue_path)
    if selected in ("both", "transaction"):
        arguments["transaction_db_path"] = str(transaction_path)
    result = collect_doctor_result(network_probe=probe, **arguments)

    expected_paths = []
    if selected in ("both", "transaction"):
        expected_paths.append(str(transaction_path))
    if selected in ("both", "queue"):
        expected_paths.append(str(queue_path))
    assert probed == expected_paths
    for check_id, chosen in (
        ("queue.schema", selected in ("both", "queue")),
        ("transactions.schema", selected in ("both", "transaction")),
    ):
        check = _check(result, check_id)
        if chosen:
            assert check.status == "warning"
            assert _advisories(check) == [_ADVISORY]
        else:
            assert "advisories" not in check.details


# NET-06: the status rule, the kept details and the exact summary suffix.


@windows_only
@needs_admin_share
@pytest.mark.parametrize(
    "case",
    ["pass", "transaction-pass", "not-applicable", "wal", "fail-missing", "fail-incompatible"],
    ids=[
        "NET-06-pass",
        "NET-06-transaction-pass",
        "NET-06-not-applicable-with-reason",
        "NET-06-wal",
        "NET-06-fail-missing",
        "NET-06-fail-incompatible",
    ],
)
def test_net_06_status_rule_details_and_summary(tmp_path, monkeypatch, case: str) -> None:
    monkeypatch.chdir(tmp_path)
    connection = None
    arguments: dict[str, str] = {}
    component, label = "queue", "Queue"
    if case == "pass":
        arguments["queue_db_path"] = _admin_share(_queue_db(tmp_path / "queue.db"))
    elif case == "transaction-pass":
        component, label = "transactions", "Transaction"
        arguments["transaction_db_path"] = _admin_share(
            _transaction_db(tmp_path / "transactions.db")
        )
    elif case == "not-applicable":
        config = tmp_path / "config.toml"
        config.write_text(
            f"[queue]\ndb_path={json.dumps(_admin_share(tmp_path / 'absent.db'))}\n",
            encoding="utf-8",
        )
        arguments["config_path"] = str(config)
    elif case == "wal":
        queue_path = _queue_db(tmp_path / "wal.db")
        connection = sqlite3.connect(queue_path)
        assert connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        connection.execute("CREATE TABLE wal_probe(value)")
        connection.commit()
        arguments["queue_db_path"] = _admin_share(queue_path)
    elif case == "fail-missing":
        arguments["queue_db_path"] = _admin_share(tmp_path / "missing.db")
    else:
        path = tmp_path / "incompatible.db"
        with sqlite3.connect(path) as conn:
            conn.execute("CREATE TABLE unrelated(value)")
        arguments["queue_db_path"] = _admin_share(path)
    try:
        baseline = collect_doctor_result(network_probe=lambda path: False, **arguments)
        result = collect_doctor_result(**arguments)
    finally:
        if connection is not None:
            connection.close()

    check_id = f"{component}.schema"
    before = _check(baseline, check_id)
    if case in ("pass", "transaction-pass"):
        assert before.status == "pass" and "version" in before.details
    elif case == "not-applicable":
        assert before.status == "not_applicable"
        assert before.details == {"reason": "missing_discovered_database"}
    elif case == "wal":
        assert before.status == "not_applicable"
        assert _check(baseline, "queue.journal").details == {"mode": "wal"}
    else:
        assert before.status == "fail"
    _assert_advisory(baseline, result, check_id, label)
    after = _check(result, check_id)
    if case == "not-applicable":
        assert after.details["reason"] == "missing_discovered_database"
        assert "absent and unchecked" in after.summary


@pytest.mark.parametrize(
    "case",
    ["queue-pass", "transaction-pass", "queue-fail-structure", "queue-fail-missing"],
    ids=[
        "NET-06-local-queue-pass",
        "NET-06-local-transaction-pass",
        "NET-06-local-queue-fail-structure",
        "NET-06-local-queue-fail-missing",
    ],
)
def test_net_06_local_database_with_injected_probe(
    tmp_path, monkeypatch, case: str
) -> None:
    monkeypatch.chdir(tmp_path)
    component, label = "queue", "Queue"
    if case == "queue-pass":
        arguments = {"queue_db_path": str(_queue_db(tmp_path / "queue.db"))}
    elif case == "transaction-pass":
        component, label = "transactions", "Transaction"
        arguments = {
            "transaction_db_path": str(_transaction_db(tmp_path / "transactions.db"))
        }
    elif case == "queue-fail-structure":
        path = tmp_path / "incomplete.db"
        with sqlite3.connect(path) as conn:
            conn.execute(
                "CREATE TABLE rpacore_schema_versions "
                "(component TEXT PRIMARY KEY, version INTEGER NOT NULL)"
            )
            conn.execute(
                "INSERT INTO rpacore_schema_versions VALUES ('queue', ?)",
                (QUEUE_SCHEMA_VERSION,),
            )
        arguments = {"queue_db_path": str(path)}
    else:
        arguments = {"queue_db_path": str(tmp_path / "missing.db")}

    baseline = collect_doctor_result(network_probe=lambda path: False, **arguments)
    result = collect_doctor_result(network_probe=lambda path: True, **arguments)

    check_id = f"{component}.schema"
    before = _check(baseline, check_id)
    after = _check(result, check_id)
    assert before.status == ("pass" if case.endswith("-pass") else "fail")
    _assert_advisory(baseline, result, check_id, label)
    assert after.status == ("warning" if before.status == "pass" else "fail")
    for key in ("version", "reason"):
        if key in before.details:
            assert after.details[key] == before.details[key]
    if case == "queue-fail-structure":
        assert before.details["reason"] == "missing_schema_objects"


# NET-07: the JSON result stays doctor format v1.


def _assert_doctor_v1_payload(result, baseline, check_id: str) -> None:
    payload = result.to_dict()
    fixture = json.loads(_FIXTURE.read_text(encoding="utf-8"))
    assert set(payload) == set(fixture) == {"doctor_format_version", "framework_version", "checks"}
    assert payload["doctor_format_version"] == fixture["doctor_format_version"] == 1
    assert tuple(check["id"] for check in payload["checks"]) == tuple(
        check["id"] for check in fixture["checks"]
    )
    assert [set(check) for check in payload["checks"]] == [
        set(check) for check in fixture["checks"]
    ]
    assert {check["status"] for check in payload["checks"]} <= {
        "pass",
        "warning",
        "fail",
        "not_applicable",
    }
    assert json.loads(json.dumps(payload)) == payload
    schema = next(check for check in payload["checks"] if check["id"] == check_id)
    assert schema["details"]["advisories"] == [_ADVISORY]
    assert [c for c in result.checks if c.id != check_id] == [
        c for c in baseline.checks if c.id != check_id
    ]


@windows_only
@needs_admin_share
@pytest.mark.parametrize("case", ["pass", "fail"], ids=["NET-07-pass", "NET-07-fail"])
def test_net_07_json_stays_doctor_format_v1(tmp_path, monkeypatch, case: str) -> None:
    monkeypatch.chdir(tmp_path)
    queue_path = _queue_db(tmp_path / "queue.db")
    address = _admin_share(queue_path if case == "pass" else tmp_path / "missing.db")
    result = collect_doctor_result(queue_db_path=address)
    baseline = collect_doctor_result(
        queue_db_path=address, network_probe=lambda path: False
    )
    _assert_doctor_v1_payload(result, baseline, "queue.schema")


@pytest.mark.parametrize(
    "case",
    ["queue-pass", "transaction-pass", "queue-fail"],
    ids=[
        "NET-07-injected-queue-pass",
        "NET-07-injected-transaction-pass",
        "NET-07-injected-queue-fail",
    ],
)
def test_net_07_json_format_contract_with_injected_probe(
    tmp_path, monkeypatch, case: str
) -> None:
    monkeypatch.chdir(tmp_path)
    component = "queue"
    if case == "queue-pass":
        arguments = {"queue_db_path": str(_queue_db(tmp_path / "queue.db"))}
    elif case == "transaction-pass":
        component = "transactions"
        arguments = {
            "transaction_db_path": str(_transaction_db(tmp_path / "transactions.db"))
        }
    else:
        arguments = {"queue_db_path": str(tmp_path / "missing.db")}
    result = collect_doctor_result(network_probe=lambda path: True, **arguments)
    baseline = collect_doctor_result(
        network_probe=lambda path: False, **arguments
    )
    _assert_doctor_v1_payload(result, baseline, f"{component}.schema")


# NET-08: the advisory never changes the exit code.


@pytest.mark.parametrize(
    "case,expected",
    [
        ("healthy", 0),
        ("absent-discovered", 0),
        ("missing-explicit", 1),
        ("incompatible", 1),
    ],
    ids=[
        "NET-08-healthy",
        "NET-08-absent-discovered",
        "NET-08-missing-explicit",
        "NET-08-incompatible",
    ],
)
def test_net_08_exit_code_is_unchanged_by_the_advisory(
    tmp_path, monkeypatch, case: str, expected: int
) -> None:
    monkeypatch.chdir(tmp_path)
    if case == "healthy":
        arguments = {"queue_db_path": str(_queue_db(tmp_path / "queue.db"))}
    elif case == "absent-discovered":
        config = tmp_path / "config.toml"
        config.write_text(
            f"[queue]\ndb_path={json.dumps(str(tmp_path / 'absent.db'))}\n",
            encoding="utf-8",
        )
        arguments = {"config_path": str(config)}
    elif case == "missing-explicit":
        arguments = {"transaction_db_path": str(tmp_path / "missing.db")}
    else:
        path = tmp_path / "incompatible.db"
        with sqlite3.connect(path) as conn:
            conn.execute("CREATE TABLE unrelated(value)")
        arguments = {"queue_db_path": str(path)}

    results = {
        forced: collect_doctor_result(
            network_probe=lambda candidate, forced=forced: forced, **arguments
        )
        for forced in (False, True)
    }
    assert results[False].exit_code == results[True].exit_code == expected
    component = "transactions" if case == "missing-explicit" else "queue"
    assert "advisories" not in _check(results[False], f"{component}.schema").details
    schema = _check(results[True], f"{component}.schema")
    assert _advisories(schema) == [_ADVISORY]
    assert schema.status == ("fail" if expected else "warning")


# NET-09: no path, server, share or drive reaches the output.

_PRIVACY_MARKER = "net09-private-marker"


@windows_only
@needs_admin_share
def test_net_09_real_share_output_hides_server_share_and_file(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)
    directory = tmp_path / f"{_PRIVACY_MARKER}-directory"
    directory.mkdir()
    filename = f"{_PRIVACY_MARKER}-database.sqlite"
    _queue_db(directory / filename)
    address = _admin_share(directory / filename)
    server, share = address[2:].split("\\")[:2]
    markers = (directory.name, filename, server, share)

    human = run_cli("doctor", "--queue-db", address, cwd=tmp_path)
    machine = run_cli("doctor", "--queue-db", address, "--json", cwd=tmp_path)

    assert human.returncode == machine.returncode == 0
    assert human.stderr == machine.stderr == ""
    for kind, output in (("human", human.stdout), ("json", machine.stdout)):
        for marker in markers:
            assert marker not in output, (kind, marker)
    schema = next(
        check for check in json.loads(machine.stdout)["checks"]
        if check["id"] == "queue.schema"
    )
    assert schema["status"] == "warning"
    assert schema["details"]["advisories"] == [_ADVISORY]
    advisory_text = schema["summary"] + json.dumps(schema["details"])
    for marker in markers:
        assert marker not in advisory_text


def test_net_09_injected_probe_hides_the_marker_path(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    directory = tmp_path / f"{_PRIVACY_MARKER}-injected-directory"
    directory.mkdir()
    path = _queue_db(directory / f"{_PRIVACY_MARKER}-injected.sqlite")

    result = collect_doctor_result(
        queue_db_path=str(path), network_probe=lambda candidate: True
    )

    schema = _check(result, "queue.schema")
    assert _advisories(schema) == [_ADVISORY]
    text = schema.summary + json.dumps(schema.details) + json.dumps(result.to_dict())
    for marker in (str(path), Path(path).drive, directory.name, path.name):
        assert marker not in text


# NET-10: a local database gives the same checks from the real probe as from a silent one.


def _mapped_drives() -> set[str]:
    """Drive letters, as ``X:``, that the subst command already maps."""
    listed = subprocess.run(["subst"], capture_output=True, text=True, check=False)
    return {
        line.split("=>", 1)[0].strip().upper()
        for line in listed.stdout.splitlines()
        if "=>" in line
    }


def _net_use_drives() -> set[str]:
    """Drive letters, as ``X:``, that the net use command already claims."""
    listed = subprocess.run(
        ["net", "use"], capture_output=True, text=True, check=False
    )
    return {
        token.upper()
        for line in listed.stdout.splitlines()
        for token in line.split()
        if len(token) == 2 and token[0].isalpha() and token[1] == ":"
    }


_DRIVE_NO_ROOT_DIR = 1


def _free_drive() -> str | None:
    mapped = _mapped_drives()
    if sys.platform == "win32":
        mapped |= _net_use_drives()
    for letter in "ZYXWVUTSRQPONMLKJIHG":
        drive = f"{letter}:"
        if drive in mapped:
            continue
        if sys.platform == "win32" and (
            storage_location._windows_drive_type(drive + "\\") != _DRIVE_NO_ROOT_DIR
        ):
            continue
        if not Path(f"{drive}\\").exists():
            return drive
    return None


def _map_drive(drive: str, folder: str) -> bool:
    """Map a drive letter to a folder; True when the mapping was created."""
    created = subprocess.run(
        ["subst", drive, folder], capture_output=True, text=True, check=False
    )
    return created.returncode == 0


def _unmap_drive(drive: str) -> None:
    subprocess.run(
        ["subst", drive, "/D"], capture_output=True, text=True, check=False
    )


def _subst_available() -> bool:
    """Whether a free drive letter can be subst-mapped to a local folder."""
    if sys.platform != "win32":
        return False
    drive = None
    folder = None
    mapped = False
    try:
        drive = _free_drive()
        if drive is None:
            return False
        folder = tempfile.mkdtemp()
        mapped = _map_drive(drive, folder)
        return mapped
    except Exception:
        return False
    finally:
        if mapped:
            assert drive is not None and folder is not None
            _unmap_drive(drive)
            os.rmdir(folder)


needs_subst = pytest.mark.skipif(
    not _subst_available(),
    reason="no free drive letter can be subst-mapped to a local folder",
)


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("direct", id="NET-10-direct"),
        pytest.param("subst", marks=needs_subst, id="NET-10-subst"),
    ],
)
def test_net_10_real_probe_matches_a_silent_probe_on_local_storage(
    tmp_path, monkeypatch, case: str
) -> None:
    monkeypatch.chdir(tmp_path)
    folder = tmp_path / "project"
    folder.mkdir()
    queue_path = _queue_db(folder / "queue.db")
    transaction_path = _transaction_db(folder / "transactions.db")
    names = {"queue_db_path": queue_path.name, "transaction_db_path": transaction_path.name}

    if case == "subst":
        drive = _free_drive()
        assert drive is not None
        assert _map_drive(drive, str(folder))
        try:
            arguments = {key: f"{drive}\\{name}" for key, name in names.items()}
            real = collect_doctor_result(**arguments)
            silent = collect_doctor_result(
                network_probe=lambda path: False, **arguments
            )
        finally:
            _unmap_drive(drive)
    else:
        arguments = {key: str(folder / name) for key, name in names.items()}
        probed: list[str] = []

        def spy(path: str) -> bool:
            probed.append(path)
            return is_network_path(path)

        real = collect_doctor_result(network_probe=spy, **arguments)
        silent = collect_doctor_result(network_probe=lambda path: False, **arguments)
        assert len(probed) == len(names) == 2
        assert set(probed) == set(arguments.values())

    assert real.checks == silent.checks


# NET-11: an undetermined location keeps today's result.


@pytest.mark.parametrize(
    "case",
    ["raising-probe", "blank", "memory", "unlisted-platform"],
    ids=[
        "NET-11-raising-probe",
        "NET-11-blank-path",
        "NET-11-memory-path",
        "NET-11-unlisted-platform",
    ],
)
def test_net_11_undetermined_location_matches_a_silent_probe(
    tmp_path, monkeypatch, case: str
) -> None:
    monkeypatch.chdir(tmp_path)
    calls: list[str] = []

    def recording(path: str) -> bool:
        calls.append(path)
        return False

    def raising(path: str) -> bool:
        calls.append(path)
        raise OSError("network facts are unavailable")

    if case == "blank":
        arguments = {"queue_db_path": ""}
        probe = recording
    elif case == "memory":
        arguments = {"queue_db_path": ":memory:"}
        probe = recording
    else:
        arguments = {"queue_db_path": str(_queue_db(tmp_path / "queue.db"))}
        probe = raising if case == "raising-probe" else is_network_path
    if case == "unlisted-platform":
        monkeypatch.setattr(
            storage_location, "sys", types.SimpleNamespace(platform="darwin")
        )
        # The platform branch is taken even for text that is UNC on Windows.
        assert is_network_path(r"\\server\share\queue.db") is False

    expected = collect_doctor_result(
        network_probe=lambda candidate: False, **arguments
    )
    result = collect_doctor_result(network_probe=probe, **arguments)

    assert result.checks == expected.checks
    assert all("advisories" not in check.details for check in result.checks)
    if case == "raising-probe":
        assert calls == [arguments["queue_db_path"]]
    elif case in ("blank", "memory"):
        assert calls == []


# NET-02: a drive whose type is 4 is a network path, with or without the file.


def _constant_drive_type(value: int) -> Callable[[str], int]:
    def drive_type(root: str) -> int:
        return value

    return drive_type


@windows_only
@pytest.mark.parametrize(
    "exists",
    [
        pytest.param(True, id="NET-02-remote-drive-existing"),
        pytest.param(False, id="NET-02-remote-drive-absent"),
    ],
)
def test_net_02_remote_drive_carries_the_advisory(
    tmp_path, monkeypatch, exists: bool
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        storage_location, "_windows_drive_type", _constant_drive_type(4)
    )
    path = tmp_path / "queue.db"
    if exists:
        _queue_db(path)

    result = collect_doctor_result(queue_db_path=str(path))

    schema = _check(result, "queue.schema")
    assert _advisories(schema) == [_ADVISORY]
    assert schema.status == ("warning" if exists else "fail")


@windows_only
def test_net_02_local_drive_has_no_advisory(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        storage_location, "_windows_drive_type", _constant_drive_type(3)
    )
    path = _queue_db(tmp_path / "queue.db")

    result = collect_doctor_result(queue_db_path=str(path))

    assert "advisories" not in _check(result, "queue.schema").details


def test_net_02_remote_drive_is_not_resolved() -> None:
    def fail(path: str) -> str:
        pytest.fail("a remote drive must answer before realpath runs")

    assert (
        windows_network_path(
            r"Q:\queue.db", drive_type=_constant_drive_type(4), resolve=fail
        )
        is True
    )


# NET-03: a path that is not network by itself but resolves to one.


@pytest.mark.parametrize(
    "given,resolved,drive_types",
    [
        (r"C:\link\queue.db", r"\\server\share\queue.db", {"C:\\": 3}),
        (r"R:\queue.db", r"\\server\share\queue.db", {"R:\\": 3}),
        ("queue.db", r"\\server\share\queue.db", {}),
        (r"C:\link\queue.db", r"Q:\queue.db", {"C:\\": 3, "Q:\\": 4}),
    ],
    ids=[
        "NET-03-link",
        "NET-03-subst-over-unc",
        "NET-03-relative-in-network-dir",
        "NET-03-resolved-mapped-drive",
    ],
)
def test_net_03_resolved_path_is_judged(
    given: str, resolved: str, drive_types: dict[str, int]
) -> None:
    assert (
        windows_network_path(
            given,
            drive_type=lambda root: drive_types.get(root, 3),
            resolve=lambda path: resolved,
        )
        is True
    )


def test_net_03_resolved_unc_skips_the_resolved_drive_type() -> None:
    resolved: list[str] = []

    def resolve(path: str) -> str:
        resolved.append(path)
        return r"\\server\share\queue.db"

    def drive_type(root: str) -> int:
        if root != "C:\\":
            pytest.fail("a resolved UNC path must be recognised by text first")
        return 3

    assert (
        windows_network_path(
            r"C:\work\queue.db", drive_type=drive_type, resolve=resolve
        )
        is True
    )
    assert resolved == [r"C:\work\queue.db"]


def test_net_03_raising_resolver_propagates() -> None:
    def resolve(path: str) -> str:
        raise OSError("cannot resolve")

    with pytest.raises(OSError, match="cannot resolve"):
        windows_network_path(
            r"C:\work\queue.db",
            drive_type=_constant_drive_type(3),
            resolve=resolve,
        )


@windows_only
@needs_admin_share
@needs_subst
def test_net_03_real_subst_over_unc_carries_the_advisory(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)
    folder = tmp_path / "subst-target"
    folder.mkdir()
    _queue_db(folder / "queue.db")
    drive = _free_drive()
    assert drive is not None
    assert _map_drive(drive, _admin_share(folder))
    try:
        result = collect_doctor_result(queue_db_path=f"{drive}\\queue.db")

        schema = _check(result, "queue.schema")
        assert schema.status == "warning"
        assert _advisories(schema) == [_ADVISORY]

        # A subst drive over a UNC target reports type 4, so the real probe
        # above can answer before resolving. With the same real mapping and a
        # local drive type, only realpath can recognise the network target:
        # an abspath resolver would leave it local.
        monkeypatch.setattr(
            storage_location, "_windows_drive_type", _constant_drive_type(3)
        )
        resolved = _check(
            collect_doctor_result(queue_db_path=f"{drive}\\queue.db"), "queue.schema"
        )
        assert _advisories(resolved) == [_ADVISORY]
    finally:
        _unmap_drive(drive)


# NET-12: UNC text alone answers, before any drive type or resolution.


@pytest.mark.parametrize(
    "address",
    [
        r"\\server\share\queue.db",
        "//server/share/queue.db",
        r"\\?\UNC\server\share\queue.db",
        r"\\.\UNC\server\share\queue.db",
    ],
    ids=[
        "NET-12-share",
        "NET-12-forward-slash",
        "NET-12-extended-unc",
        "NET-12-device-unc",
    ],
)
def test_net_12_unc_text_is_recognised_without_other_facts(address: str) -> None:
    def fail(*args: object) -> object:
        pytest.fail("UNC text must be recognised without asking the drive or resolving")

    assert windows_network_path(address, drive_type=fail, resolve=fail) is True


def _temp_drive_is_fixed() -> bool:
    if sys.platform != "win32":
        return False
    drive = Path(tempfile.gettempdir()).drive
    if not drive:
        return False
    return storage_location._windows_drive_type(drive + "\\") == 3


needs_fixed_test_drive = pytest.mark.skipif(
    not _temp_drive_is_fixed(),
    reason="the temporary directory's drive is not a fixed local drive",
)


@windows_only
@needs_fixed_test_drive
def test_net_02_real_drive_type_on_the_test_drive(tmp_path) -> None:
    drive = Path(tmp_path).drive
    assert drive
    assert storage_location._windows_drive_type(drive + "\\") == 3
    assert is_network_path(str(tmp_path / "queue.db")) is False


def test_net_02_probe_resolves_with_realpath(monkeypatch) -> None:
    resolved: list[str] = []

    def realpath(path: str) -> str:
        resolved.append(path)
        return r"C:\local\queue.db"

    monkeypatch.setattr(
        storage_location, "sys", types.SimpleNamespace(platform="win32")
    )
    monkeypatch.setattr(
        storage_location,
        "os",
        types.SimpleNamespace(path=types.SimpleNamespace(realpath=realpath)),
    )
    monkeypatch.setattr(
        storage_location, "_windows_drive_type", _constant_drive_type(3)
    )

    assert is_network_path(r"C:\work\queue.db") is False
    assert resolved == [r"C:\work\queue.db"]


# NET-04: on Linux, the device of the database or nearest parent names the mount.

_NETWORK_FILESYSTEMS = [
    "nfs",
    "nfs4",
    "cifs",
    "smb3",
    "afs",
    "ceph",
    "lustre",
    "fuse.sshfs",
    "fuse.glusterfs",
]


@pytest.mark.parametrize(
    "filesystem,expected",
    [(filesystem, True) for filesystem in _NETWORK_FILESYSTEMS]
    + [("ext4", False), ("9p", False)],
    ids=[f"NET-04-type-{filesystem}" for filesystem in _NETWORK_FILESYSTEMS]
    + ["NET-04-local-ext4", "NET-04-local-9p"],
)
def test_net_04_filesystem_types(filesystem: str, expected: bool) -> None:
    mountinfo = f"36 35 8:1 / /mnt rw,noatime - {filesystem} /dev/root rw\n"
    assert linux_network_device("8:1", mountinfo) is expected


@pytest.mark.parametrize(
    "device,expected",
    [("0:70", True), ("0:69", False)],
    ids=["NET-04-optional-fields-network", "NET-04-optional-fields-local"],
)
def test_net_04_optional_fields_before_separator(device: str, expected: bool) -> None:
    mountinfo = (
        "123 45 0:69 / /mnt/host rw,relatime shared:105 master:2 "
        "propagated_from:104 unbindable - 9p drvfs rw\n"
        "124 45 0:70 / /data rw,relatime shared:106 - nfs4 server:/export rw\n"
    )
    assert linux_network_device(device, mountinfo) is expected


@pytest.mark.parametrize(
    "mountinfo",
    [
        "36 35 8:1 / /mnt rw,noatime nfs /dev/root rw\n",
        "36 35 8:1 / /mnt rw,noatime - \n",
    ],
    ids=["NET-04-malformed-no-separator", "NET-04-malformed-no-type"],
)
def test_net_04_malformed_line_is_ignored(mountinfo: str) -> None:
    assert linux_network_device("8:1", mountinfo) is False


@pytest.mark.parametrize(
    "device,expected",
    [("8:2", False), ("8:1", True)],
    ids=["NET-04-no-matching-device", "NET-04-matching-device"],
)
def test_net_04_device_must_match(device: str, expected: bool) -> None:
    mountinfo = "36 35 8:1 / /mnt rw,noatime - nfs /dev/root rw\n"
    assert linux_network_device(device, mountinfo) is expected


_NFS_MOUNTINFO = "40 35 8:3 / / rw,noatime - nfs server:/export rw\n"


def _inject_linux_facts(
    monkeypatch,
    *,
    stat: Callable[[str], object],
    abspath: Callable[[str], str],
    mountinfo: str = _NFS_MOUNTINFO,
) -> None:
    monkeypatch.setattr(
        storage_location, "sys", types.SimpleNamespace(platform="linux")
    )
    monkeypatch.setattr(
        storage_location,
        "os",
        types.SimpleNamespace(
            stat=stat,
            major=lambda device: device // 1000,
            minor=lambda device: device % 1000,
            path=types.SimpleNamespace(dirname=posixpath.dirname, abspath=abspath),
        ),
    )
    monkeypatch.setattr(storage_location, "_read_mountinfo", lambda: mountinfo)


def test_net_04_absent_database_stats_the_nearest_existing_parent(
    tmp_path, monkeypatch
) -> None:
    directory = tmp_path / "project"
    directory.mkdir()
    absent = (directory / "queue.db").as_posix()
    statted: list[str] = []

    def stat(path: str) -> object:
        statted.append(path)
        if path == absent:
            raise FileNotFoundError(path)
        return types.SimpleNamespace(st_dev=8003)

    _inject_linux_facts(monkeypatch, stat=stat, abspath=lambda path: path)

    assert is_network_path(absent) is True
    assert statted == [absent, directory.as_posix()]


def test_net_04_relative_database_stats_the_working_directory(monkeypatch) -> None:
    statted: list[str] = []

    def stat(path: str) -> object:
        statted.append(path)
        if path == "/network/queue.db":
            raise FileNotFoundError(path)
        return types.SimpleNamespace(st_dev=8003)

    def abspath(path: str) -> str:
        return path if path.startswith("/") else posixpath.join("/network", path)

    _inject_linux_facts(monkeypatch, stat=stat, abspath=abspath)

    assert is_network_path("queue.db") is True
    assert statted == ["/network/queue.db", "/network"]


def test_net_04_existing_database_stats_only_its_path(monkeypatch) -> None:
    statted: list[str] = []

    def stat(path: str) -> object:
        statted.append(path)
        return types.SimpleNamespace(st_dev=8003)

    _inject_linux_facts(monkeypatch, stat=stat, abspath=lambda path: path)

    assert is_network_path("/data/queue.db") is True
    assert statted == ["/data/queue.db"]


def test_net_04_unreadable_mountinfo_propagates(monkeypatch) -> None:
    _inject_linux_facts(
        monkeypatch,
        stat=lambda path: types.SimpleNamespace(st_dev=8003),
        abspath=lambda path: path,
    )

    def unreadable() -> str:
        raise OSError("mountinfo is unreadable")

    monkeypatch.setattr(storage_location, "_read_mountinfo", unreadable)

    with pytest.raises(OSError, match="mountinfo is unreadable"):
        is_network_path("/data/queue.db")


def test_net_04_unlisted_device_is_silent_like_a_silent_probe(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.chdir(tmp_path)
    path = _queue_db(tmp_path / "queue.db")
    _inject_linux_facts(
        monkeypatch,
        stat=lambda candidate: types.SimpleNamespace(st_dev=8003),
        abspath=lambda candidate: candidate,
        mountinfo="36 35 8:1 / / rw,noatime - ext4 /dev/root rw\n",
    )

    assert is_network_path(str(path)) is False
    real = collect_doctor_result(queue_db_path=str(path))
    silent = collect_doctor_result(
        queue_db_path=str(path), network_probe=lambda candidate: False
    )
    assert real.checks == silent.checks


def test_net_04_parent_walk_to_the_root_propagates(monkeypatch) -> None:
    def stat(path: str) -> object:
        raise FileNotFoundError(path)

    _inject_linux_facts(monkeypatch, stat=stat, abspath=lambda path: path)

    with pytest.raises(FileNotFoundError):
        is_network_path("/missing/queue.db")


def test_net_04_several_missing_levels_are_statted_in_order(
    tmp_path, monkeypatch
) -> None:
    directory = tmp_path / "project"
    directory.mkdir()
    absent = (directory / "missing" / "deeper" / "queue.db").as_posix()
    statted: list[str] = []

    def stat(path: str) -> object:
        statted.append(path)
        if path != directory.as_posix():
            raise FileNotFoundError(path)
        return types.SimpleNamespace(st_dev=8003)

    _inject_linux_facts(monkeypatch, stat=stat, abspath=lambda path: path)

    assert is_network_path(absent) is True
    assert statted == [
        absent,
        (directory / "missing" / "deeper").as_posix(),
        (directory / "missing").as_posix(),
        directory.as_posix(),
    ]


@pytest.mark.parametrize(
    "mountinfo",
    [" - nfs /dev/root rw\n", "8:1 / rw - nfs /dev/root rw\n"],
    ids=["NET-04-short-line-no-fields", "NET-04-short-line-two-fields"],
)
def test_net_04_line_without_enough_fields_is_ignored(mountinfo: str) -> None:
    assert linux_network_device("8:1", mountinfo) is False


@pytest.mark.parametrize(
    "path",
    ["", "   ", ":memory:"],
    ids=["NET-04-blank-rejected", "NET-04-spaces-rejected", "NET-04-memory-rejected"],
)
def test_net_04_transient_paths_are_rejected_before_stat(path: str) -> None:
    with pytest.raises(ValueError):
        storage_location._device_number(path)


@linux_only
@needs_local_temp
def test_net_04_real_probe_is_silent_for_tmp_path(tmp_path) -> None:
    assert is_network_path(str(tmp_path / "queue.db")) is False


# C1: an opt-in real mapped drive, with no requirement ID in its name.

_mapped_drive_requested = os.environ.get("RPACORE_TEST_MAPPED_DRIVE") == "1"
mapped_drive_opt_in = pytest.mark.skipif(
    not _mapped_drive_requested,
    reason="set RPACORE_TEST_MAPPED_DRIVE=1 to map a drive letter",
)


def _map_network_drive(drive: str, share: str) -> bool:
    mapped = subprocess.run(
        ["net", "use", drive, share, "/persistent:no"],
        capture_output=True,
        text=True,
        check=False,
    )
    return mapped.returncode == 0


def _unmap_network_drive(drive: str) -> None:
    subprocess.run(
        ["net", "use", drive, "/delete", "/yes"],
        capture_output=True,
        text=True,
        check=False,
    )


@mapped_drive_opt_in
def test_real_mapped_drive_warns_exits_zero_and_hides_the_letter(
    tmp_path, monkeypatch
) -> None:
    if sys.platform != "win32":
        pytest.fail("mapping a drive needs Windows")
    monkeypatch.chdir(tmp_path)
    local_drive = Path(tmp_path).drive
    assert local_drive
    share = f"\\\\localhost\\{local_drive[0]}$"
    drive = _free_drive()
    if drive is None:
        pytest.fail("no free drive letter to map")
    if not _map_network_drive(drive, share):
        pytest.fail(f"could not map {drive} to the local administrative share")
    try:
        relative = tmp_path.relative_to(f"{local_drive}\\")
        _queue_db(tmp_path / "queue.db")
        address = f"{drive}\\{relative}\\queue.db"

        result = collect_doctor_result(queue_db_path=address)

        schema = _check(result, "queue.schema")
        assert schema.status == "warning"
        assert _advisories(schema) == [_ADVISORY]
        assert result.exit_code == 0
        human = run_cli("doctor", "--queue-db", address, cwd=tmp_path)
        machine = run_cli("doctor", "--queue-db", address, "--json", cwd=tmp_path)
        assert human.returncode == machine.returncode == 0
        for output in (human.stdout, machine.stdout):
            assert drive not in output
    finally:
        _unmap_network_drive(drive)
