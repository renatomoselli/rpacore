"""Doctor advisory for network database paths (NET-01, NET-05, NET-06, NET-07)."""

from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
from pathlib import Path

import pytest

from rpacore import SqliteQueue, Transaction, save_transaction
from rpacore._sqlite import QUEUE_SCHEMA_VERSION
from rpacore._storage_location import is_network_path
from rpacore.doctor import collect_doctor_result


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
        ("queue.db", False),
    ],
    ids=[
        "NET-01-unc-backslash",
        "NET-01-unc-forward-slash",
        "NET-01-unc-extended",
        "NET-01-unc-extended-lowercase",
        "NET-01-unc-device",
        "NET-01-extended-drive-is-local",
        "NET-01-drive-is-local",
        "NET-01-relative-is-local",
    ],
)
@windows_only
def test_net_01_unc_text_rule(address: str, expected: bool) -> None:
    assert is_network_path(address) is expected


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
