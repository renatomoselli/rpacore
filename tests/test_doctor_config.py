"""Configuration guidance must stay static, nonfatal and privacy bounded."""

import json
import os
import sqlite3
import tomllib
from pathlib import Path

import pytest

from rpacore import load_config, save_transaction, Transaction
from tests.cli_helpers import run_cli


# Complete notification sections: the minimum build_notifiers accepts.
EMAIL_SECTION = 'host="smtp.example.test"\nfrom_addr="a@example.test"\nto_addrs=["b@example.test"]\n'
WEBHOOK_SECTION = 'url="https://hooks.example.test/x"\n'


def project_files(tmp_path):
    project = tmp_path / "private-project"
    project.mkdir()
    (project / "rpacore.toml").write_text(
        '[project]\nentrypoint="main:main"\n[storage]\ntransaction_db_path="manifest.db"\n',
        encoding="utf-8",
    )
    (project / "main.py").write_text(
        'from pathlib import Path\nPath("IMPORTED").touch()\nraise RuntimeError("private-value")\n',
        encoding="utf-8",
    )
    return project


def snapshot(root):
    return {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def config_check(result):
    assert result.stderr == ""
    payload = json.loads(result.stdout)
    assert payload["doctor_format_version"] == 1
    checks = [c for c in payload["checks"] if c["id"] == "project.config"]
    assert len(checks) == 1
    return checks[0]


@pytest.mark.parametrize("source,target,count", [
    ('max_retry=7\n', "max_retries", 1),
    ('max_retrie=7\nmax_retriess=8\nmax_retries=2\n', "max_retries", 2),
    ('[queue]\nlease_timout=300\n', "queue.lease_timeout", 1),
    (f'[notification.email]\n{EMAIL_SECTION}attach_screenshot=true\n', "notification.email.attach_screenshots", 1),
    (f'[notification.webhook]\n{WEBHOOK_SECTION}include_transacton=true\n', "notification.webhook.include_transaction", 1),
    ('[notificaton]\nmax_retry=7\n', "notification", 1),
    ('[notifications]\nmax_retry=7\n', "notification", 1),
    ('[notification.emails]\nattach_screenshot=true\n', "notification.email", 1),
])
def test_typo_guidance_preserves_config_and_never_echoes_unknowns(tmp_path, source, target, count):
    project = project_files(tmp_path)
    path = project / "config.toml"
    path.write_text(source, encoding="utf-8")
    loaded = load_config(path)
    for key, value in tomllib.loads(source).items():
        assert loaded[key] == value
    before = snapshot(project)
    result = run_cli("doctor", "--json", cwd=project)
    assert result.returncode == 0
    check = config_check(result)
    assert check["status"] == "warning"
    assert check["details"] == {"advisories": [{
        "code": "possible_framework_key_typo", "suggested_key": target, "count": count,
    }]}
    assert target in check["summary"] and str(count) in check["summary"]
    human = run_cli("doctor", cwd=project)
    assert human.returncode == 0 and human.stderr == ""
    assert check["summary"] in human.stdout
    assert str(project) not in result.stdout + human.stdout
    assert snapshot(project) == before


def test_combined_order_counts_privacy_and_separate_failure(tmp_path):
    project = project_files(tmp_path)
    (project / "config.toml").write_text(
        'transaction_db_path="private-value.db"\nmax_retry=71\nmax_retrie=72\n'
        'private_key="private-value"\n[queue]\nlease_timout=300\n'
        f'[notification.webhook]\n{WEBHOOK_SECTION}include_transacton=true\n', encoding="utf-8",
    )
    before = snapshot(project)
    expected = [
        {"code": "possible_framework_key_typo", "suggested_key": "max_retries", "count": 2},
        {"code": "possible_framework_key_typo", "suggested_key": "notification.webhook.include_transaction", "count": 1},
        {"code": "possible_framework_key_typo", "suggested_key": "queue.lease_timeout", "count": 1},
        {"code": "transaction_path_mismatch"},
    ]
    for flags, exit_code in [((), 0), (("--transaction-db", str(project / "missing.db")), 1)]:
        result = run_cli("doctor", *flags, "--json", cwd=project)
        assert result.returncode == exit_code
        check = config_check(result)
        assert check["details"] == {"advisories": expected}
        human = run_cli("doctor", *flags, cwd=project)
        assert human.returncode == exit_code and check["summary"] in human.stdout
        assert "manifest" in human.stdout and "library" in human.stdout
        for hidden in ("max_retry", "max_retrie=", "lease_timout", "include_transacton", "private_key", "private-value", str(project)):
            assert hidden not in result.stdout + human.stdout
    assert snapshot(project) == before


def test_known_and_custom_contexts_keep_clean_shape(tmp_path):
    project = project_files(tmp_path)
    (project / "config.toml").write_text(
        'max_retries=2\n[application]\nmax_retry=3\n[queue]\nlog_levl="app"\n'
        'lease_timeout=30\n[notification.email]\nhost="private-value"\nfrom_addr="a@example.test"\nto_addrs=["b@example.test"]\n'
        '[notification.webhook]\nurl="https://private.invalid"\n', encoding="utf-8",
    )
    check = config_check(run_cli("doctor", "--json", cwd=project))
    assert check == {"id": "project.config", "status": "pass", "summary": "Configuration file is valid", "details": {}}


@pytest.mark.parametrize("kind", ["different", "equivalent", "absolute", "omitted", "case"])
def test_source_relative_paths_and_inspection_override(tmp_path, kind):
    if kind == "case" and os.name != "nt":
        pytest.skip("Native Windows case equivalence")
    project = project_files(tmp_path)
    nested = project / "nested"
    nested.mkdir()
    config_dir = tmp_path / "config-dir"
    config_dir.mkdir()
    config = config_dir / "settings.toml"
    target = project / "manifest.db"
    value = {"different": "other.db", "equivalent": "../private-project/./manifest.db",
             "absolute": target.as_posix(), "case": target.as_posix().upper(), "omitted": None}[kind]
    config.write_text("" if value is None else f'transaction_db_path="{value}"\n', encoding="utf-8")
    selected = project / "selected.db"
    save_transaction(Transaction(reference="static"), str(selected))
    before = snapshot(tmp_path)
    result = run_cli("doctor", "--config", str(config), "--transaction-db", str(selected), "--json", cwd=nested)
    assert result.returncode == 0
    check = config_check(result)
    assert check["details"] == ({"advisories": [{"code": "transaction_path_mismatch"}]} if kind == "different" else {})
    assert next(c for c in json.loads(result.stdout)["checks"] if c["id"] == "transactions.schema")["status"] == "pass"
    assert snapshot(tmp_path) == before


def test_config_without_valid_manifest_does_not_compare_paths(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text('transaction_db_path="absent.db"\n', encoding="utf-8")
    before = snapshot(tmp_path)
    assert config_check(run_cli("doctor", "--config", str(config), "--json", cwd=tmp_path))["details"] == {}
    (tmp_path / "rpacore.toml").write_text('[project]\nentrypoint="invalid"\n', encoding="utf-8")
    result = run_cli("doctor", "--config", str(config), "--json", cwd=tmp_path)
    assert result.returncode == 1 and config_check(result)["details"] == {}
    assert snapshot(tmp_path) == {**before, Path("rpacore.toml"): (tmp_path / "rpacore.toml").read_bytes()}


def test_warning_preserves_live_wal_and_guards_runtime_access(tmp_path, monkeypatch):
    import rpacore.credentials as credentials
    import socket
    from rpacore.doctor import collect_doctor_result

    project = project_files(tmp_path)
    (project / "config.toml").write_text('max_retry=3\ncredential_provider="keyring"\n', encoding="utf-8")
    database = project / "manifest.db"
    save_transaction(Transaction(reference="static"), str(database))
    connection = sqlite3.connect(database)
    try:
        assert connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        connection.execute("CREATE TABLE advisory_probe(value)")
        connection.commit()
        assert Path(str(database) + "-wal").exists() and Path(str(database) + "-shm").exists()
        before = snapshot(project)
        def forbidden(*args, **kwargs):
            raise AssertionError("Doctor must not access runtime services")
        monkeypatch.setattr(credentials.EnvCredentialProvider, "get", forbidden)
        monkeypatch.setattr(credentials.KeyringCredentialProvider, "get", forbidden)
        monkeypatch.setattr(credentials, "build_credential_provider", forbidden)
        monkeypatch.setattr(socket, "create_connection", forbidden)
        monkeypatch.chdir(project)
        result = collect_doctor_result()
        assert result.exit_code == 0
        assert next(c for c in result.checks if c.id == "project.config").status == "warning"
        assert next(c for c in result.checks if c.id == "transactions.journal").status == "warning"
        assert snapshot(project) == before
    finally:
        connection.close()


@pytest.mark.parametrize("failure", ["typo", "path"])
def test_advisory_defects_are_framework_failures_without_private_output(tmp_path, monkeypatch, capsys, failure):
    import rpacore._doctor_config as config_module
    import rpacore.cli as cli_module
    from rpacore.doctor import collect_doctor_result

    project = project_files(tmp_path)
    (project / "config.toml").write_text('transaction_db_path="different.db"\nmax_retry=3\n', encoding="utf-8")
    before = snapshot(project)
    monkeypatch.chdir(project)
    def defective(*args, **kwargs):
        raise RuntimeError("private-framework-marker")
    if failure == "typo":
        monkeypatch.setattr(config_module, "_typo_advisories", defective)
    else:
        real_resolve = Path.resolve
        def resolve(path, *args, **kwargs):
            if path == project / "different.db":
                return defective()
            return real_resolve(path, *args, **kwargs)
        monkeypatch.setattr(Path, "resolve", resolve)
    with pytest.raises(RuntimeError, match="private-framework-marker"):
        collect_doctor_result()
    for args in (["doctor"], ["doctor", "--json"]):
        assert cli_module.main(args) == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err == "rpacore: Could not complete doctor diagnostics\n"
    assert snapshot(project) == before


def test_direct_discovery_projects_combined_advisories_from_one_result(tmp_path):
    from rpacore._doctor_config import discover_config
    from rpacore import load_project_manifest

    project = project_files(tmp_path)
    path = project / "config.toml"
    path.write_text('transaction_db_path="different.db"\nmax_retry=3\nmax_retrie=4\n[queue]\nlease_timout=300\n', encoding="utf-8")
    config, checks = discover_config(config_path=str(path), manifest=load_project_manifest(project))
    assert config["max_retries"] == 0 and config["max_retry"] == 3
    assert len(checks) == 1
    check = checks[0]
    assert check.id == "project.config" and check.status == "warning"
    assert check.details == {"advisories": [
        {"code": "possible_framework_key_typo", "suggested_key": "max_retries", "count": 2},
        {"code": "possible_framework_key_typo", "suggested_key": "queue.lease_timeout", "count": 1},
        {"code": "transaction_path_mismatch"},
    ]}
    assert check.summary == (
        "Inspect 2 unrecognized key(s) near max_retries for a possible typo; "
        "Inspect 1 unrecognized key(s) near queue.lease_timeout for a possible typo; "
        "Explicit config transaction path differs from the manifest; generated/CLI-managed projects use "
        "manifest storage, while library applications choose their storage explicitly"
    )


@pytest.mark.parametrize("context,consumer", [
    ("notification.email", "EmailNotifier"), ("notification.webhook", "WebhookNotifier"),
])
def test_notification_advisory_keys_follow_real_consumer_access(context, consumer):
    import rpacore.notify as notify
    from rpacore._doctor_config import _CONTEXT_KEYS

    accessed = set()
    class Settings(dict):
        def get(self, key, default=None):
            accessed.add(key)
            return super().get(key, default)
    class NoCredentials:
        def get(self, name):
            raise AssertionError("Construction must not read credentials")
    section = Settings(host="smtp.invalid", from_addr="a@invalid", to_addrs=["b@invalid"], url="https://invalid")
    config = {"notification": {context.split(".")[-1]: section}}
    if consumer == "EmailNotifier":
        notify.EmailNotifier(config, NoCredentials())
    else:
        notify.WebhookNotifier(config)
    assert accessed == set(_CONTEXT_KEYS[context])


def test_queue_advisory_keys_follow_real_consumer_access(tmp_path, monkeypatch):
    import rpacore.queue as queue_module
    from rpacore._doctor_config import _CONTEXT_KEYS

    accessed = set()
    original = queue_module.optional_config
    def record(config, field, *args, **kwargs):
        accessed.add(field.removeprefix("queue."))
        return original(config, field, *args, **kwargs)
    monkeypatch.setattr(queue_module, "optional_config", record)

    class Settings(dict):
        def get(self, key, default=None):
            accessed.add(key)
            return super().get(key, default)

    queue_module.SqliteQueue(Settings(db_path=str(tmp_path / "queue.db")))
    assert accessed == set(_CONTEXT_KEYS["queue"])
    assert accessed == {"db_path", "lease_timeout", "max_retries", "retry_delay", "retry_backoff"}


# P10-175 notification transports: typo hints, cleartext transport, invalid sections.


def discover(tmp_path, source):
    from rpacore._doctor_config import discover_config

    path = tmp_path / "config.toml"
    path.write_text(source, encoding="utf-8")
    config, checks = discover_config(config_path=str(path), manifest=None)
    assert config is not None and len(checks) == 1
    return checks[0]


def advisories_of(check):
    return check.details.get("advisories", [])


@pytest.mark.parametrize("source,target", [
    (f'[notification.email]\n{EMAIL_SECTION}usernme="x"\n', "notification.email.username"),
    (f'[notification.email]\n{EMAIL_SECTION}securty="ssl"\n', "notification.email.security"),
    (f'[notification.email]\n{EMAIL_SECTION}auths=false\n', "notification.email.auth"),
    (f'[notification.webhook]\n{WEBHOOK_SECTION}header={{X="y"}}\n', "notification.webhook.headers"),
    (f'[notification.webhook]\n{WEBHOOK_SECTION}hmac_secrt="x"\n', "notification.webhook.hmac_secret"),
], ids=[
    "NTF-25-username", "NTF-25-security", "NTF-25-auth", "NTF-25-headers", "NTF-25-hmac_secret",
])
def test_new_notification_keys_are_suggested_through_the_typo_advisory(tmp_path, source, target):
    check = discover(tmp_path, source)
    assert check.status == "warning"
    assert check.details == {"advisories": [{
        "code": "possible_framework_key_typo", "suggested_key": target, "count": 1,
    }]}


def test_ntf_25_new_keys_are_only_suggested_for_their_own_section(tmp_path):
    check = discover(tmp_path, f'[notification.email]\n{EMAIL_SECTION}hmac_secrt="x"\nheader="x"\n'
                               f'[notification.webhook]\n{WEBHOOK_SECTION}usernme="x"\nsecurty="x"\n')
    assert check.status == "pass" and check.details == {}


CLEARTEXT_EMAIL = {"code": "notification_cleartext_transport", "setting": "notification.email.security"}
CLEARTEXT_WEBHOOK = {"code": "notification_cleartext_transport", "setting": "notification.webhook.url"}


@pytest.mark.parametrize("source,expected", [
    (f'[notification.email]\n{EMAIL_SECTION}security="none"\nauth=false\n', [CLEARTEXT_EMAIL]),
    ('[notification.webhook]\nurl="http://hooks.example.test/x"\n', [CLEARTEXT_WEBHOOK]),
    (f'[notification.email]\n{EMAIL_SECTION}security="none"\nauth=false\n'
     '[notification.webhook]\nurl="http://hooks.example.test/x"\n', [CLEARTEXT_EMAIL, CLEARTEXT_WEBHOOK]),
    ('[notification.webhook]\nurl="http://[::ffff:127.0.0.1]/x"\n', [CLEARTEXT_WEBHOOK]),
], ids=["NTF-26-email", "NTF-26-webhook", "NTF-26-both", "NTF-26-ipv4-mapped-loopback-is-remote"])
def test_cleartext_transport_is_reported_per_setting(tmp_path, source, expected):
    check = discover(tmp_path, source)
    assert check.status == "warning"
    assert advisories_of(check) == expected
    assert check.summary == "; ".join(
        f"{item['setting']} sends notification content without encryption" for item in expected
    )


@pytest.mark.parametrize("url", [
    "http://localhost/x", "http://127.0.0.1:8000/x", "http://127.9.9.9/x", "http://[::1]:8000/x",
    "https://hooks.example.test/x", "https://203.0.113.9/x",
], ids=lambda url: f"NTF-26-no-advisory-{url.split('//')[1].split('/')[0]}")
def test_loopback_and_https_webhooks_give_no_cleartext_advisory(tmp_path, url):
    check = discover(tmp_path, f'[notification.webhook]\nurl="{url}"\n')
    assert check.status == "pass" and check.details == {}


@pytest.mark.parametrize("security", ["starttls", "ssl"], ids=["NTF-26-starttls", "NTF-26-ssl"])
def test_encrypted_email_gives_no_cleartext_advisory(tmp_path, security):
    check = discover(tmp_path, f'[notification.email]\n{EMAIL_SECTION}security="{security}"\n')
    assert check.status == "pass" and check.details == {}


@pytest.mark.parametrize("section", [
    '[notification.email]\nsecurity=5\n',
    '[notification.email]\nsecurity=["none"]\n',
    '[notification.email]\nsecurity=true\n',
    '[notification.webhook]\nurl=5\n',
    '[notification.webhook]\nurl=["http://hooks.example.test/x"]\n',
    '[notification.webhook]\nurl={host="hooks.example.test"}\n',
], ids=["NTF-26-int", "NTF-26-list", "NTF-26-bool", "NTF-26-url-int", "NTF-26-url-list", "NTF-26-url-table"])
def test_wrong_types_give_no_cleartext_advisory(tmp_path, section):
    codes = [item["code"] for item in advisories_of(discover(tmp_path, section))]
    assert codes == ["notification_section_invalid"]


def test_ntf_26_json_and_human_output_never_hold_the_configured_host(tmp_path):
    project = project_files(tmp_path)
    (project / "config.toml").write_text(
        '[notification.webhook]\nurl="http://leak-host.example.test:9/leak-path?token=leak-token"\n',
        encoding="utf-8",
    )
    before = snapshot(project)
    result = run_cli("doctor", "--json", cwd=project)
    human = run_cli("doctor", cwd=project)
    assert result.returncode == 0 and human.returncode == 0
    check = config_check(result)
    assert check["status"] == "warning"
    assert check["details"] == {"advisories": [CLEARTEXT_WEBHOOK]}
    assert check["summary"] == "notification.webhook.url sends notification content without encryption"
    assert check["summary"] in human.stdout
    for hidden in ("leak-host", "leak-path", "leak-token", str(project)):
        assert hidden not in result.stdout + human.stdout + result.stderr + human.stderr
    assert snapshot(project) == before


def test_ntf_26_email_output_never_holds_configured_values(tmp_path):
    project = project_files(tmp_path)
    (project / "config.toml").write_text(
        '[notification.email]\nhost="leak-smtp.example.test"\nfrom_addr="leak-from@example.test"\n'
        'to_addrs=["leak-to@example.test"]\nsecurity="none"\nauth=false\n', encoding="utf-8",
    )
    before = snapshot(project)
    result = run_cli("doctor", "--json", cwd=project)
    human = run_cli("doctor", cwd=project)
    assert result.returncode == 0 and human.returncode == 0
    check = config_check(result)
    assert check["details"] == {"advisories": [CLEARTEXT_EMAIL]}
    assert check["summary"] in human.stdout
    for hidden in ("leak-smtp", "leak-from", "leak-to", str(project)):
        assert hidden not in result.stdout + human.stdout + result.stderr + human.stderr
    assert snapshot(project) == before


def invalid(setting):
    return {"code": "notification_section_invalid", "setting": setting}


@pytest.mark.parametrize("source,expected", [
    ('[notification.email]\nfrom_addr="a@example.test"\nto_addrs=["b@example.test"]\n', [invalid("notification.email")]),
    (f'[notification.email]\n{EMAIL_SECTION}security="none"\n', [CLEARTEXT_EMAIL, invalid("notification.email")]),
    ('[notification.email]\nhost=5\n', [invalid("notification.email")]),
    ('[notification.webhook]\ntimeout=30\n', [invalid("notification.webhook")]),
    ('[notification.webhook]\nurl="https://hooks.example.test/x"\n[notification.webhook.headers]\n'
     'Authorization="Bearer plain-text-secret"\n', [invalid("notification.webhook")]),
    ('[notification.email]\nhost=""\n[notification.webhook]\nurl=""\n',
     [invalid("notification.email"), invalid("notification.webhook")]),
    ('[notification]\nemail=5\n', [invalid("notification.email")]),
    ('[notification.webhook]\nurl="https://user:pw@hooks.example.test/x"\n', [invalid("notification.webhook")]),
    ('[notification.webhook]\nurl="http://user:pw@hooks.example.test/x"\n',
     [CLEARTEXT_WEBHOOK, invalid("notification.webhook")]),
    ('[notification.webhook]\nurl="http://hooks.example.test/x"\n[notification.webhook.headers]\n'
     'X-Token={credential="webhook_token"}\n', [CLEARTEXT_WEBHOOK, invalid("notification.webhook")]),
    (f'[notification.email]\n{EMAIL_SECTION}security="ssl"\nauth=false\nusername="login"\n',
     [invalid("notification.email")]),
    (f'[notification.email]\n{EMAIL_SECTION}security="none"\nauth=false\nusername="login"\n',
     [CLEARTEXT_EMAIL, invalid("notification.email")]),
], ids=[
    "NTF-31-email-missing-host", "NTF-31-email-none-without-auth", "NTF-31-email-host-type",
    "NTF-31-webhook-missing-url", "NTF-31-webhook-plain-authorization", "NTF-31-both", "NTF-31-email-not-a-table",
    "NTF-31-webhook-userinfo", "NTF-31-webhook-userinfo-cleartext", "NTF-31-webhook-credential-over-http",
    "NTF-31-email-no-auth-with-username", "NTF-31-email-none-no-auth-with-username",
])
def test_sections_that_build_notifiers_would_reject_are_reported(tmp_path, source, expected):
    check = discover(tmp_path, source)
    assert check.status == "warning"
    assert advisories_of(check) == expected
    assert check.summary == "; ".join(
        f"{item['setting']} sends notification content without encryption"
        if item["code"] == "notification_cleartext_transport"
        else f"{item['setting']} would be rejected when notifiers are built"
        for item in expected
    )


def test_ntf_31_invalid_advisory_follows_typos_path_mismatch_and_cleartext(tmp_path):
    from rpacore._doctor_config import discover_config
    from rpacore import load_project_manifest

    project = project_files(tmp_path)
    path = project / "config.toml"
    path.write_text(
        'transaction_db_path="different.db"\nmax_retry=3\n'
        '[notification.email]\nsecurity="none"\n'
        '[notification.webhook]\nurl="http://hooks.example.test/x"\nhmac_secrt="x"\n', encoding="utf-8",
    )
    _, checks = discover_config(config_path=str(path), manifest=load_project_manifest(project))
    assert checks[0].details["advisories"] == [
        {"code": "possible_framework_key_typo", "suggested_key": "max_retries", "count": 1},
        {"code": "possible_framework_key_typo", "suggested_key": "notification.webhook.hmac_secret", "count": 1},
        {"code": "transaction_path_mismatch"},
        CLEARTEXT_EMAIL,
        CLEARTEXT_WEBHOOK,
        invalid("notification.email"),
    ]


def test_ntf_31_secret_pasted_as_plain_text_authorization_never_reaches_output(tmp_path):
    project = project_files(tmp_path)
    (project / "config.toml").write_text(
        '[notification.webhook]\nurl="https://hooks.example.test/x"\n'
        '[notification.webhook.headers]\nAuthorization="Bearer leak-secret-value"\n', encoding="utf-8",
    )
    before = snapshot(project)
    result = run_cli("doctor", "--json", cwd=project)
    human = run_cli("doctor", cwd=project)
    assert result.returncode == 0 and human.returncode == 0
    check = config_check(result)
    assert check["details"] == {"advisories": [invalid("notification.webhook")]}
    assert check["summary"] == "notification.webhook would be rejected when notifiers are built"
    assert check["summary"] in human.stdout
    for hidden in ("leak-secret-value", "Bearer", "Authorization", str(project)):
        assert hidden not in result.stdout + human.stdout + result.stderr + human.stderr
    assert snapshot(project) == before


@pytest.mark.parametrize("source", [
    f'[notification.email]\n{EMAIL_SECTION}',
    f'[notification.email]\n{EMAIL_SECTION}security="ssl"\nusername="login"\n',
    f'[notification.email]\n{EMAIL_SECTION}security="ssl"\nauth=false\n',
    '[notification.webhook]\nurl="https://hooks.example.test/x"\n'
    '[notification.webhook.headers]\nX-Token={credential="webhook_token", prefix="Bearer "}\n',
    '[notification.webhook]\nurl="https://hooks.example.test/x"\n'
    '[notification.webhook.hmac_secret]\ncredential="webhook_signing"\n',
    '[notification.webhook]\nurl="https://hooks.example.test/x"\n'
    '[notification.webhook.headers]\nX-Token={credential="webhook_token"}\n'
    '[notification.webhook.hmac_secret]\ncredential="webhook_signing"\n'
    f'[notification.email]\n{EMAIL_SECTION}',
], ids=[
    "NTF-31-valid-email", "NTF-31-valid-email-ssl-username", "NTF-31-valid-email-no-auth",
    "NTF-31-valid-credential-header", "NTF-31-valid-hmac-secret", "NTF-31-valid-both",
])
def test_valid_sections_give_no_invalid_advisory_and_read_no_credential(tmp_path, source):
    # The stand-in provider raises on any read, which would escape discover.
    check = discover(tmp_path, source)
    assert check.status == "pass" and check.details == {}


def test_ntf_31_url_userinfo_never_reaches_output(tmp_path):
    project = project_files(tmp_path)
    (project / "config.toml").write_text(
        '[notification.webhook]\nurl="http://leak-user:leak-pass@leak-host.example.test/x"\n', encoding="utf-8",
    )
    result = run_cli("doctor", "--json", cwd=project)
    human = run_cli("doctor", cwd=project)
    assert result.returncode == 0 and human.returncode == 0
    check = config_check(result)
    assert check["details"] == {"advisories": [CLEARTEXT_WEBHOOK, invalid("notification.webhook")]}
    for hidden in ("leak-user", "leak-pass", "leak-host", str(project)):
        assert hidden not in result.stdout + human.stdout + result.stderr + human.stderr


def test_ntf_31_absent_sections_are_not_checked(tmp_path):
    for source in ("", "[notification]\n", '[notification.email]\n' + EMAIL_SECTION):
        check = discover(tmp_path, source)
        assert check.status == "pass" and check.details == {}
    only_email = discover(tmp_path, '[notification.email]\nhost=5\n')
    assert advisories_of(only_email) == [invalid("notification.email")]


# P10-176 notification policies: key typo hints and invalid policy sections.


@pytest.mark.parametrize("section", ["email", "webhook"])
@pytest.mark.parametrize("unknown,value,suggested", [
    ("notfy_on", '"failure"', "notify_on"),
    ("sumary", "true", "summary"),
    ("summary_intervall", "60", "summary_interval"),
    ("summary_every_item", "1", "summary_every_items"),
], ids=[
    "NPL-27-notify_on", "NPL-27-summary", "NPL-27-summary_interval", "NPL-27-summary_every_items",
])
def test_notification_policy_key_typos_are_suggested(tmp_path, section, unknown, value, suggested):
    project = project_files(tmp_path)
    base = EMAIL_SECTION if section == "email" else WEBHOOK_SECTION
    (project / "config.toml").write_text(
        f"[notification.{section}]\n{base}{unknown}={value}\n", encoding="utf-8",
    )
    result = run_cli("doctor", "--json", cwd=project)
    assert result.returncode == 0
    check = config_check(result)
    assert check["status"] == "warning"
    assert check["details"] == {"advisories": [{
        "code": "possible_framework_key_typo",
        "suggested_key": f"notification.{section}.{suggested}",
        "count": 1,
    }]}


@pytest.mark.parametrize("section", ["email", "webhook"])
@pytest.mark.parametrize("policy", [
    'notify_on="failures"\n',
    "summary_interval=60\n",
    f"summary_interval={10**400}\n",
], ids=[
    "NPL-28-notify_on",
    "NPL-28-summary_interval-without-summary",
    "NPL-28-summary_interval-oversized-integer",
])
def test_invalid_notification_policies_are_nonfatal_doctor_advisories(tmp_path, section, policy):
    project = project_files(tmp_path)
    base = EMAIL_SECTION if section == "email" else WEBHOOK_SECTION
    (project / "config.toml").write_text(
        f"[notification.{section}]\n{base}{policy}", encoding="utf-8",
    )
    result = run_cli("doctor", "--json", cwd=project)
    assert result.returncode == 0
    check = config_check(result)
    assert check["status"] == "warning"
    assert check["details"] == {"advisories": [invalid(f"notification.{section}")]}
    assert check["summary"] == f"notification.{section} would be rejected when notifiers are built"


@pytest.mark.parametrize("section", ["email", "webhook"], ids=[
    "NPL-28-valid-email", "NPL-28-valid-webhook",
])
def test_valid_notification_policy_sections_give_no_invalid_advisory(tmp_path, section):
    project = project_files(tmp_path)
    base = EMAIL_SECTION if section == "email" else WEBHOOK_SECTION
    policy = 'notify_on="failure"\nsummary=true\nsummary_interval=60\nsummary_every_items=10\n'
    (project / "config.toml").write_text(
        f"[notification.{section}]\n{base}{policy}", encoding="utf-8",
    )
    result = run_cli("doctor", "--json", cwd=project)
    assert result.returncode == 0
    check = config_check(result)
    assert check["status"] == "pass" and check["details"] == {}
