"""Checked compatibility examples for versioned machine-readable records."""

from __future__ import annotations

import base64
import json
import logging
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType, SimpleNamespace

import pytest

import rpacore._purge_cli as purge_cli
import rpacore._queue_stats as queue_stats
import rpacore.cli as cli_module
import rpacore._transaction_cli as transaction_cli
from rpacore import (
    ExecutionTransition,
    PurgedDatabase,
    PurgeResult,
    QueueItem,
    QueueStatus,
    SqliteQueue,
    Status,
    Step,
    SystemException,
    Transaction,
    generate_report,
    query_transactions,
    render_html,
    render_text,
    save_transaction,
    serialize_transaction,
)
from rpacore.doctor import DoctorCheck, DoctorResult
from rpacore.logger import JsonFormatter


_FIXTURES = Path(__file__).parent / "fixtures" / "record-contracts"
_DOCTOR_CHECK_IDS = (
    "runtime.python",
    "runtime.sqlite",
    "project.manifest",
    "project.config",
    "transactions.schema",
    "transactions.journal",
    "transactions.quick_check",
    "transactions.foreign_keys",
    "queue.schema",
    "queue.journal",
    "queue.quick_check",
    "queue.foreign_keys",
    "queue.health",
)


def _json_fixture(name: str) -> dict[str, object]:
    return json.loads((_FIXTURES / name).read_text(encoding="utf-8"))


def _fixture_transaction(*, transaction_id: str = "transaction-v3", hour: int = 12) -> Transaction:
    return Transaction(
        id=transaction_id,
        reference="fixture",
        definition_identity="fixture/v3",
        status=Status.SUCCESSFUL,
        created_at=datetime(2026, 7, 27, hour, 0, tzinfo=timezone.utc),
        state={"invoice": "001"},
        metadata={"customer": "acme"},
    )


def _fixture_failed_transaction() -> Transaction:
    """Build the v4 fixture transaction: one failed step carrying class and causes."""
    stamp = datetime(2026, 7, 27, 12, 0, tzinfo=timezone.utc)
    exc = SystemException("KeyError: 'missing_key'", occurred_at=stamp)
    exc.original_exception_class = "builtins.KeyError"
    exc.cause_exception_classes = (
        "builtins.ConnectionResetError",
        "builtins.OSError",
    )
    step = Step("validate", 1)
    step.status = Status.FAILED
    step.exceptions = [exc]
    return Transaction(
        id="transaction-v4",
        reference="fixture",
        definition_identity="fixture/v4",
        status=Status.FAILED,
        created_at=stamp,
        state={"invoice": "001"},
        metadata={"customer": "acme"},
        steps=[step],
    )


def _corrupt_exception(exc: SystemException, case: str) -> None:
    if case == "deleted-original":
        del exc.original_exception_class
    elif case == "deleted-causes":
        del exc.cause_exception_classes
    elif case == "none-original":
        setattr(exc, "original_exception_class", None)
    elif case == "list-causes":
        setattr(exc, "cause_exception_classes", ["builtins.OSError"])
    elif case == "int-cause":
        setattr(exc, "cause_exception_classes", (1,))
    else:
        raise ValueError(f"unknown corruption case: {case!r}")


def _make_legacy(exc: SystemException) -> None:
    exc.original_exception_class = ""
    exc.cause_exception_classes = ()


def _normalize_export(payload: dict[str, object]) -> dict[str, object]:
    payload = dict(payload)
    payload["framework_version"] = "fixture-framework"
    payload["exported_at"] = "fixture-exported-at"
    return payload


def test_checked_examples_are_json_and_have_the_frozen_framework_envelopes() -> None:
    transaction_v3 = _json_fixture("transaction-v3.json")
    assert tuple(transaction_v3) == (
        "transaction_format_version", "id", "reference", "definition_identity",
        "status", "retry_count", "created_at", "started_at", "finished_at",
        "state", "metadata", "steps", "history", "artifacts",
    )
    assert transaction_v3["transaction_format_version"] == 3
    transaction_v4 = _json_fixture("transaction-v4.json")
    assert set(transaction_v4) == set(transaction_v3)
    assert transaction_v4["transaction_format_version"] == 4

    # CLI-v2 fixtures remain historical contracts; live CLI assertions use v4 below.
    for name, version_key, version in (
        ("cli-transaction-list-v2.json", "schema_version", 2),
        ("cli-transaction-show-v2.json", "schema_version", 2),
        ("export-json-v2.json", "export_format_version", 2),
        ("report-v2-complete.json", "report_format_version", 2),
        ("report-v2-incomplete.json", "report_format_version", 2),
        ("report-v3-complete.json", "report_format_version", 3),
        ("report-v3-incomplete.json", "report_format_version", 3),
        ("cli-transaction-list-v4.json", "schema_version", 4),
        ("cli-transaction-show-v4.json", "schema_version", 4),
        ("export-json-v3.json", "export_format_version", 3),
        ("report-v4-complete.json", "report_format_version", 4),
        ("report-v4-incomplete.json", "report_format_version", 4),
        ("transition-v2.json", "schema_version", 2),
        ("log-v3.json", "log_format_version", 3),
        ("doctor-v1.json", "doctor_format_version", 1),
    ):
        assert _json_fixture(name)[version_key] == version

    ndjson = json.loads((_FIXTURES / "export-ndjson-v2.ndjson").read_text(encoding="utf-8"))
    assert ndjson["export_format_version"] == 2
    assert ndjson["transaction_format_version"] == 3
    ndjson_v3 = json.loads((_FIXTURES / "export-ndjson-v3.ndjson").read_text(encoding="utf-8"))
    assert ndjson_v3["export_format_version"] == 3
    assert ndjson_v3["transaction_format_version"] == 4
    assert tuple(check["id"] for check in _json_fixture("doctor-v1.json")["checks"]) == _DOCTOR_CHECK_IDS


def test_transaction_v4_fixture_matches_the_live_serializer() -> None:
    assert serialize_transaction(_fixture_failed_transaction()) == _json_fixture(
        "transaction-v4.json"
    )


def test_query_cursor_v1_fixture_remains_accepted_and_rejects_future_versions(tmp_path: Path) -> None:
    db_path = tmp_path / "transactions.db"
    save_transaction(_fixture_transaction(transaction_id="transaction-v1"), str(db_path))
    save_transaction(_fixture_transaction(transaction_id="older", hour=11), str(db_path))
    cursor = (_FIXTURES / "query-cursor-v1.txt").read_text(encoding="utf-8").strip()

    page = query_transactions(str(db_path), cursor=cursor)
    assert [summary.id for summary in page.transactions] == ["older"]

    decoded = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
    decoded["version"] = 2
    future_cursor = base64.urlsafe_b64encode(
        json.dumps(decoded, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).decode("ascii").rstrip("=")
    with pytest.raises(ValueError, match="unsupported transaction query version"):
        query_transactions(str(db_path), cursor=future_cursor)


def test_queue_v3_fixtures_match_all_live_commands(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db_path = tmp_path / "queue.db"
    stamp = datetime(2026, 10, 22, 12, tzinfo=timezone.utc)
    SqliteQueue({"db_path": str(db_path)}).add(QueueItem(
        id="queue-fixture", reference="fixture", payload={"secret": "payload-secret"},
        status=QueueStatus.IN_PROGRESS, retry_count=1, created_at=stamp,
        claimed_at=stamp, claimed_by="fixture-worker", claim_token="token-secret",
        transaction_id="transaction-fixture", priority=9,
        deadline=datetime(2026, 10, 22, 13, tzinfo=timezone.utc),
    ))
    SqliteQueue({"db_path": str(db_path)}).add(QueueItem(
        id="queue-delayed", reference="fixture-delayed", payload={},
        created_at=stamp + timedelta(seconds=1), priority=-3,
        available_at=stamp + timedelta(seconds=2),
    ))
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO queue_attempts (item_id, claim_token, claimed_by, started_at) VALUES (?, ?, ?, ?)",
            ("queue-fixture", "token-secret", "fixture-worker", stamp.isoformat()),
        )
        conn.execute(
            "INSERT INTO queue_poison_events (item_id, error_type, created_at) VALUES (?, ?, ?)",
            ("queue-fixture", "JSONDecodeError", stamp.isoformat()),
        )
    before = db_path.read_bytes()
    for command in ("list", "show", "attempts", "poison"):
        selector = ["queue-delayed"] if command == "show" else []
        assert cli_module.main(["queue", command, *selector, "--db", str(db_path), "--json"]) == 0
        output = capsys.readouterr()
        assert not output.err
        assert json.loads(output.out) == _json_fixture(f"cli-queue-{command}-v3.json")
        historical = _json_fixture(f"cli-queue-{command}-v1.json")
        assert historical["schema_version"] == 1
        old_items = [historical["item"]] if command == "show" else historical.get("records", [])
        assert all("available_at" not in item for item in old_items)
        previous = _json_fixture(f"cli-queue-{command}-v2.json")
        assert previous["schema_version"] == 2
        previous_items = [previous["item"]] if command == "show" else previous.get("records", [])
        assert all("priority" not in item and "deadline" not in item for item in previous_items)
        assert db_path.read_bytes() == before


@pytest.mark.parametrize("command", ["complete", "fail"])
def test_queue_admin_v3_fixtures_match_live_output(tmp_path: Path, capsys: pytest.CaptureFixture[str], command: str) -> None:
    db_path = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db_path)}).add(QueueItem(id="queue-fixture", reference="fixture", payload={}))
    assert cli_module.main([
        "queue", command, "queue-fixture", "--db", str(db_path),
        "--reason", "operator verified outcome", "--confirm", "--json",
    ]) == 0
    output = capsys.readouterr()
    assert not output.err
    assert json.loads(output.out) == _json_fixture(f"cli-queue-{command}-v3.json")
    assert _json_fixture(f"cli-queue-{command}-v2.json")["schema_version"] == 2


def test_queue_add_v3_fixture_matches_live_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path = tmp_path / "queue.db"
    SqliteQueue({"db_path": str(db_path)})
    assert cli_module.main([
        "queue", "add", "--reference", "fixture-add", "--db", str(db_path), "--json",
    ]) == 0
    output = capsys.readouterr()
    assert not output.err
    payload = json.loads(output.out)
    item_id = payload["added"][0]["id"]
    assert SqliteQueue({"db_path": str(db_path)}).get_item(item_id) is not None
    payload["added"][0]["id"] = "queue-add-fixture"
    assert payload == _json_fixture("cli-queue-add-v3.json")


def test_queue_stats_v3_fixture_matches_live_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "queue.db"
    stamp = datetime(2026, 10, 22, 12, tzinfo=timezone.utc)
    monkeypatch.setattr(
        queue_stats, "_clock",
        SimpleNamespace(now_utc=lambda: datetime(2026, 12, 1, tzinfo=timezone.utc)),
    )
    queue = SqliteQueue({"db_path": str(db_path)})
    queue.add(QueueItem(
        id="pending-due", reference="fixture-due", payload={}, created_at=stamp,
        available_at=stamp + timedelta(seconds=1),
    ))
    queue.add(QueueItem(
        id="pending-delayed", reference="fixture-delayed", payload={},
        created_at=stamp + timedelta(seconds=2), retry_count=2,
        available_at=datetime(2099, 1, 1, tzinfo=timezone.utc),
    ))
    queue.add(QueueItem(
        id="running", reference="fixture-running", payload={},
        status=QueueStatus.IN_PROGRESS, created_at=stamp + timedelta(seconds=3),
        claimed_at=stamp + timedelta(minutes=5), claimed_by="fixture-worker",
        claim_token="token",
    ))
    queue.add(QueueItem(
        id="done", reference="fixture-done", payload={},
        status=QueueStatus.SUCCESSFUL, created_at=stamp + timedelta(seconds=4),
    ))
    queue.add(QueueItem(
        id="failed-poisoned", reference="fixture-poisoned", payload={},
        status=QueueStatus.FAILED, created_at=stamp + timedelta(seconds=5),
    ))
    queue.add(QueueItem(
        id="failed-plain", reference="fixture-failed", payload={},
        status=QueueStatus.FAILED, created_at=stamp + timedelta(seconds=6),
    ))
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO queue_poison_events (item_id, error_type, created_at) VALUES (?, ?, ?)",
            ("failed-poisoned", "JSONDecodeError", stamp.isoformat()),
        )

    assert cli_module.main(["queue", "stats", "--db", str(db_path), "--json"]) == 0

    output = capsys.readouterr()
    assert not output.err
    payload = json.loads(output.out)
    # Normalize the read time and the ages it determines, as queue add does its id.
    payload["generated_at"] = "fixture-generated-at"
    payload["pending"]["oldest_age_seconds"] = "fixture-age"
    payload["in_progress"]["oldest_age_seconds"] = "fixture-age"
    assert payload == _json_fixture("cli-queue-stats-v3.json")


def _purge_result(
    *,
    dry_run: bool,
    statuses: tuple[str, ...],
    databases: tuple[PurgedDatabase, ...],
    kept: tuple[int, int, int],
) -> PurgeResult:
    return PurgeResult(
        dry_run=dry_run,
        finished_before=datetime(2026, 11, 19, 12, tzinfo=timezone.utc),
        statuses=statuses,
        databases=databases,
        kept_referenced=kept[0],
        kept_unverified=kept[1],
        kept_unfinished=kept[2],
    )


def test_queue_purge_v3_fixture_matches_live_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "queue.db"
    db_path.write_bytes(b"")
    result = _purge_result(
        dry_run=False,
        statuses=("successful", "failed"),
        databases=(
            PurgedDatabase(
                component="queue",
                deleted=MappingProxyType({
                    "queue_items": 1,
                    "queue_attempts": 2,
                    "queue_admin_events": 1,
                    "queue_poison_events": 0,
                }),
                purge_id=1,
                free_bytes=4096,
            ),
            PurgedDatabase(
                component="transactions",
                deleted=MappingProxyType({
                    "transactions": 1,
                    "steps": 1,
                    "exceptions": 1,
                    "transaction_history": 2,
                    "transaction_metadata": 1,
                    "transaction_artifacts": 0,
                }),
                purge_id=2,
                free_bytes=8192,
            ),
        ),
        kept=(1, 0, 1),
    )
    monkeypatch.setattr(purge_cli, "purge_queue_items", lambda *args, **kwargs: result)

    assert cli_module.main([
        "queue", "purge", "--older-than", "1d", "--confirm", "--reason", "retention",
        "--db", str(db_path), "--json",
    ]) == 0

    output = capsys.readouterr()
    assert not output.err
    fixture = _json_fixture("cli-queue-purge-v3.json")
    assert json.loads(output.out) == fixture
    assert output.out.strip() == json.dumps(fixture, sort_keys=True, separators=(",", ":"))


def test_transaction_purge_v4_fixture_matches_live_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "transactions.db"
    db_path.write_bytes(b"")
    result = _purge_result(
        dry_run=True,
        statuses=("successful",),
        databases=(
            PurgedDatabase(
                component="transactions",
                deleted=MappingProxyType({
                    "transactions": 1,
                    "steps": 1,
                    "exceptions": 0,
                    "transaction_history": 2,
                    "transaction_metadata": 1,
                    "transaction_artifacts": 1,
                }),
                purge_id=None,
                free_bytes=0,
            ),
        ),
        kept=(2, 1, 0),
    )
    monkeypatch.setattr(purge_cli, "purge_transactions", lambda *args, **kwargs: result)

    assert cli_module.main([
        "transaction", "purge", "--older-than", "1d", "--dry-run",
        "--status", "successful", "--db", str(db_path), "--no-queue", "--json",
    ]) == 0

    output = capsys.readouterr()
    assert not output.err
    fixture = _json_fixture("cli-transaction-purge-v4.json")
    assert json.loads(output.out) == fixture
    assert output.out.strip() == json.dumps(fixture, sort_keys=True, separators=(",", ":"))


def test_report_v4_complete_and_incomplete_fixtures_match_live_output() -> None:
    complete = generate_report(_fixture_failed_transaction()).record
    assert complete is not None
    complete_payload = complete.to_dict()
    complete_payload["generated_at"] = "fixture-generated-at"
    assert complete_payload == _json_fixture("report-v4-complete.json")

    incomplete_transaction = _fixture_transaction()
    incomplete_transaction.state = {"not_json": object()}
    incomplete = generate_report(incomplete_transaction).record
    assert incomplete is not None
    incomplete_payload = incomplete.to_dict()
    incomplete_payload["generated_at"] = "fixture-generated-at"
    assert incomplete_payload == _json_fixture("report-v4-incomplete.json")


def test_json_log_v3_fixture_matches_live_output() -> None:
    record = logging.LogRecord(
        "rpacore.fixture", logging.INFO, __file__, 1, "fixture message", (), None
    )
    record.created = datetime(2026, 7, 27, 12, 0, tzinfo=timezone.utc).timestamp()
    record.event = "fixture.event"  # type: ignore[attr-defined]
    assert json.loads(JsonFormatter().format(record)) == _json_fixture("log-v3.json")


def test_transition_v2_fixture_matches_live_record() -> None:
    transition = ExecutionTransition(
        schema_version=2,
        transition_id="transition-001",
        sequence=3,
        occurred_at="2026-07-27T12:00:01+00:00",
        event="step_succeeded",
        transaction_id="transaction-v3",
        transaction_reference="fixture",
        definition_identity="fixture/v3",
        transaction_status="in_progress",
        execution_pass=1,
        step_name="fixture-step",
        step_execution_order=1,
        step_status="successful",
        outcome_category="unknown",
        failure_code="",
        retry_recommended=None,
        checkpoint_state={"invoice": "001"},
    )

    assert transition.to_record() == _json_fixture("transition-v2.json")


def test_doctor_v1_fixture_matches_the_record_producer() -> None:
    fixture = _json_fixture("doctor-v1.json")
    checks = tuple(
        DoctorCheck(
            id=check["id"], status=check["status"], summary=check["summary"], details=check["details"]
        )
        for check in fixture["checks"]
    )
    payload = DoctorResult(checks).to_dict()
    payload["framework_version"] = "fixture-framework"
    assert payload == fixture


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-05"])
def test_EXC_05_serialization_v4_exception_fields(_exc_id) -> None:
    record = serialize_transaction(_fixture_failed_transaction())
    assert record["transaction_format_version"] == 4
    assert set(record) == set(_json_fixture("transaction-v3.json"))
    steps = record["steps"]
    assert isinstance(steps, list)
    assert set(steps[0]) == {"name", "execution_order", "status", "arguments", "exceptions"}
    exceptions = steps[0]["exceptions"]
    assert set(exceptions[0]) == {
        "type", "message", "action", "retry_number", "occurred_at",
        "screenshot_path", "halts_remaining_steps",
        "original_exception_class", "cause_exception_classes",
    }
    entry = exceptions[0]
    assert entry["original_exception_class"] == "builtins.KeyError"
    assert entry["cause_exception_classes"] == [
        "builtins.ConnectionResetError",
        "builtins.OSError",
    ]
    assert all(isinstance(name, str) for name in entry["cause_exception_classes"])


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-20"])
def test_EXC_20_report_v4_exception_fields(_exc_id) -> None:
    report = generate_report(_fixture_failed_transaction())
    assert report.record is not None
    payload = report.record.to_dict()
    assert payload["report_format_version"] == 4
    assert payload["complete"] is True
    v3_entry = _json_fixture("report-v3-complete.json")["steps"][0]["exceptions"][0]
    entry = payload["steps"][0]["exceptions"][0]
    assert set(entry) == set(v3_entry) | {
        "original_exception_class",
        "cause_exception_classes",
    }
    assert entry["original_exception_class"] == "builtins.KeyError"
    assert entry["cause_exception_classes"] == [
        "builtins.ConnectionResetError",
        "builtins.OSError",
    ]
    transaction_record = payload["transaction_record"]
    assert transaction_record["transaction_format_version"] == 4

    incomplete_transaction = _fixture_transaction()
    incomplete_transaction.state = {"not_json": object()}
    incomplete = generate_report(incomplete_transaction).record
    assert incomplete is not None
    assert incomplete.to_dict()["report_format_version"] == 4


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("with-causes", id="EXC-21-with-causes"),
        pytest.param("without-causes", id="EXC-21-without-causes"),
        pytest.param("legacy", id="EXC-21-legacy"),
        pytest.param("html-special", id="EXC-21-html-special"),
    ],
)
def test_EXC_21_report_text_and_html_class_lines(case: str) -> None:
    transaction = _fixture_failed_transaction()
    exc = transaction.steps[0].exceptions[0]
    if case == "without-causes":
        exc.cause_exception_classes = ()
    elif case == "legacy":
        _make_legacy(exc)
    elif case == "html-special":
        exc.original_exception_class = "x.<script>Boom</script>"
        exc.cause_exception_classes = ("y.<b>Cause</b>",)
    report = generate_report(transaction)
    text = render_text(report)
    html = render_html(report)
    if case == "with-causes":
        assert "class: builtins.KeyError" in text
        assert "causes: builtins.ConnectionResetError, builtins.OSError" in text
        assert "class: builtins.KeyError" in html
        assert "causes: builtins.ConnectionResetError, builtins.OSError" in html
    elif case == "without-causes":
        assert "class: builtins.KeyError" in text
        assert "causes:" not in text
        assert "class: builtins.KeyError" in html
        assert "causes:" not in html
    elif case == "legacy":
        assert "class: (not recorded)" in text
        assert "causes:" not in text
        assert "class: (not recorded)" in html
        assert "causes:" not in html
    else:
        assert "class: x.<script>Boom</script>" in text
        assert "causes: y.<b>Cause</b>" in text
        assert "&lt;script&gt;Boom&lt;/script&gt;" in html
        assert "&lt;b&gt;Cause&lt;/b&gt;" in html
        assert "<script>Boom" not in html
        assert "<b>Cause</b>" not in html


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-22"])
def test_EXC_22_cli_json_v4_fixtures_match_live_output(
    _exc_id, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path = tmp_path / "transactions.db"
    transaction = _fixture_failed_transaction()
    save_transaction(transaction, str(db_path))

    assert cli_module.main(["transaction", "list", "--db", str(db_path), "--json"]) == 0
    listed = json.loads(capsys.readouterr().out)
    assert listed == _json_fixture("cli-transaction-list-v4.json")
    assert set(listed) == set(_json_fixture("cli-transaction-list-v3.json"))
    assert listed["schema_version"] == 4
    assert listed["transactions"][0]["transaction"]["transaction_format_version"] == 4

    assert cli_module.main(["transaction", "show", transaction.id, "--db", str(db_path), "--json"]) == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown == _json_fixture("cli-transaction-show-v4.json")
    assert set(shown) == set(_json_fixture("cli-transaction-show-v3.json"))
    assert shown["schema_version"] == 4
    assert shown["transaction"]["transaction_format_version"] == 4


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-23"])
def test_EXC_23_export_v3_fixtures_match_live_output(_exc_id, capsys: pytest.CaptureFixture[str]) -> None:
    transaction = _fixture_failed_transaction()

    transaction_cli._write_transaction_export([transaction], export_format="json")
    exported = _normalize_export(json.loads(capsys.readouterr().out))
    assert exported == _json_fixture("export-json-v3.json")
    assert set(exported) == set(_json_fixture("export-json-v2.json"))
    assert exported["export_format_version"] == 3
    assert exported["transactions"][0]["transaction_format_version"] == 4

    transaction_cli._write_transaction_export([transaction], export_format="ndjson")
    record = _normalize_export(json.loads(capsys.readouterr().out))
    assert record == json.loads(
        (_FIXTURES / "export-ndjson-v3.ndjson").read_text(encoding="utf-8")
    )
    assert set(record) == set(
        json.loads((_FIXTURES / "export-ndjson-v2.ndjson").read_text(encoding="utf-8"))
    )
    assert record["export_format_version"] == 3
    assert record["transaction_format_version"] == 4


@pytest.mark.parametrize("_exc_id", [0], ids=["EXC-24"])
def test_EXC_24_legacy_exception_surfaces(_exc_id, capsys: pytest.CaptureFixture[str]) -> None:
    transaction = _fixture_failed_transaction()
    exc = transaction.steps[0].exceptions[0]
    _make_legacy(exc)

    serialized = serialize_transaction(transaction)
    serialized_entry = serialized["steps"][0]["exceptions"][0]
    assert serialized_entry["original_exception_class"] == ""
    assert serialized_entry["cause_exception_classes"] == []

    report = generate_report(transaction)
    assert report.record is not None
    report_entry = report.record.to_dict()["steps"][0]["exceptions"][0]
    assert report_entry["original_exception_class"] == ""
    assert report_entry["cause_exception_classes"] == []

    transaction_cli._write_transaction_export([transaction], export_format="json")
    exported = json.loads(capsys.readouterr().out)
    export_entry = exported["transactions"][0]["steps"][0]["exceptions"][0]
    assert export_entry["original_exception_class"] == ""
    assert export_entry["cause_exception_classes"] == []


@pytest.mark.parametrize(
    ("case", "field"),
    [
        pytest.param("deleted-original", "original_exception_class", id="EXC-25-deleted-attr"),
        pytest.param("none-original", "original_exception_class", id="EXC-25-none-original"),
        pytest.param("list-causes", "cause_exception_classes", id="EXC-25-list-causes"),
        pytest.param("int-cause", "cause_exception_classes", id="EXC-25-tuple-with-int"),
        pytest.param("deleted-causes", "cause_exception_classes", id="EXC-25-deleted-causes"),
    ],
)
def test_EXC_25_durable_data_validation_refuses_bad_class_fields(
    tmp_path: Path, case: str, field: str
) -> None:
    transaction = _fixture_failed_transaction()
    exc = transaction.steps[0].exceptions[0]
    _corrupt_exception(exc, case)
    path = f"transaction.steps['validate'].exceptions[0].{field}"
    with pytest.raises(TypeError) as caught:
        transaction.validate_durable_data()
    assert path in str(caught.value)

    db_path = tmp_path / "transactions.db"
    with pytest.raises(TypeError) as caught:
        save_transaction(transaction, str(db_path))
    assert path in str(caught.value)
    rows = 0
    if db_path.exists():
        with sqlite3.connect(db_path) as conn:
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
            if "transactions" in tables:
                rows = conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]
    assert rows == 0


def test_EXC_25_durable_data_validation_names_later_positions() -> None:
    transaction = _fixture_failed_transaction()
    second_exc = SystemException("KeyError: 'missing_key'")
    second_exc.original_exception_class = "builtins.KeyError"
    second_exc.cause_exception_classes = ("builtins.OSError",)
    transaction.steps[0].exceptions.append(second_exc)
    _corrupt_exception(second_exc, "deleted-causes")

    with pytest.raises(TypeError) as caught:
        transaction.validate_durable_data()
    assert (
        "transaction.steps['validate'].exceptions[1].cause_exception_classes"
        in str(caught.value)
    )

    transaction = _fixture_failed_transaction()
    later_exc = SystemException("io down")
    later_exc.original_exception_class = "builtins.OSError"
    later_exc.cause_exception_classes = ()
    later = Step("charge", 2)
    later.status = Status.FAILED
    later.exceptions = [later_exc]
    transaction.steps.append(later)
    _corrupt_exception(later_exc, "none-original")

    with pytest.raises(TypeError) as caught:
        transaction.validate_durable_data()
    assert (
        "transaction.steps['charge'].exceptions[0].original_exception_class"
        in str(caught.value)
    )


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("deleted-original", id="EXC-31-deleted-attr"),
        pytest.param("none-original", id="EXC-31-none-original"),
        pytest.param("list-causes", id="EXC-31-list-causes"),
        pytest.param("int-cause", id="EXC-31-tuple-with-int"),
    ],
)
def test_EXC_31_report_bad_class_fields_incomplete_record(case: str) -> None:
    transaction = _fixture_failed_transaction()
    exc = transaction.steps[0].exceptions[0]
    _corrupt_exception(exc, case)

    report = generate_report(transaction)
    assert report.record is not None
    payload = report.record.to_dict()
    assert payload["report_format_version"] == 4
    assert payload["complete"] is False
    assert payload["errors"] == [
        {"code": "rpacore.report.record_serialization_failed", "type": "TypeError"}
    ]
    assert payload["steps"] == []


def test_EXC_31_later_step_bad_field_incomplete_record() -> None:
    transaction = _fixture_failed_transaction()
    later_exc = SystemException("io down")
    later_exc.original_exception_class = "builtins.OSError"
    later_exc.cause_exception_classes = ()
    later = Step("charge", 2)
    later.status = Status.FAILED
    later.exceptions = [later_exc]
    transaction.steps.append(later)
    _corrupt_exception(later_exc, "list-causes")

    report = generate_report(transaction)
    assert report.record is not None
    payload = report.record.to_dict()
    assert payload["complete"] is False
    assert payload["errors"] == [
        {"code": "rpacore.report.record_serialization_failed", "type": "TypeError"}
    ]
    assert payload["steps"] == []


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("deleted-original", id="EXC-31-manual-deleted-attr"),
        pytest.param("list-causes", id="EXC-31-manual-list-causes"),
    ],
)
def test_EXC_31_manual_report_bad_fields_render_header_only(case: str) -> None:
    from rpacore.report import StepReport, TransactionReport, render_json

    exc = SystemException("rule broke")
    exc.original_exception_class = "tests.manual.RuleBroke"
    exc.cause_exception_classes = ("builtins.OSError",)
    _corrupt_exception(exc, case)
    report = TransactionReport(
        transaction_id="manual-exc31",
        reference="manual",
        status=Status.FAILED,
        retry_count=0,
        steps=[
            StepReport(
                name="validate",
                execution_order=1,
                status=Status.FAILED,
                icon="✗",
                exceptions=[exc],
            )
        ],
    )

    payload = json.loads(render_json(report))

    assert payload["report_format_version"] == 4
    assert payload["complete"] is False
    assert payload["errors"] == [
        {"code": "rpacore.report.record_serialization_failed", "type": "TypeError"}
    ]
    assert payload["steps"] == []
    assert "record_serialization_failed" in render_text(report)
    assert "record_serialization_failed" in render_html(report)
