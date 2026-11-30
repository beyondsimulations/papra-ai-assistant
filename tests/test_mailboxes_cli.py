"""Mailbox status is narrow IMAP evidence, never a credential export."""
import argparse
import json
import sqlite3

import pytest

from papra_suite.config import load_config
from papra_suite.logging_setup import SECRET_REGISTRY
from papra_suite.store import Store
from tests.test_config import BASE_ENV


@pytest.fixture
def context(tmp_path):
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    store = Store(tmp_path / "state.db")
    store.migrate()
    org = store.create_org(papra_org_id="remote-org", name="Org")
    mailbox = store.create_mailbox(org_id=org, host="imap.example", port=993,
                                   username="person@example", password="mailbox-private")
    yield store, config, mailbox
    store.close()


def status(store, config):
    from papra_suite.mailbox_health import mailbox_status
    return mailbox_status(store, config)


def run(config, *argv):
    from papra_suite.mailboxes_cli import add_subparser, run_mailboxes
    parser = argparse.ArgumentParser()
    add_subparser(parser.add_subparsers(dest="command", required=True))
    return run_mailboxes(config, parser.parse_args(["mailboxes", "status", *argv]))


def test_success_failure_threshold_replay_and_recovery(context, monkeypatch):
    store, config, mailbox = context
    assert status(store, config)["mailboxes"][0]["state"] == "never_polled"
    monkeypatch.setattr("papra_suite.store._now", lambda: "first")
    store.record_poll_success(mailbox, last_seen_uid=0, uidvalidity="1")
    row = status(store, config)["mailboxes"][0]
    assert row["state"] == "healthy"
    assert row["last_poll_at"] == row["last_success_at"] == "first"
    monkeypatch.setattr("papra_suite.store._now", lambda: "second")
    for count in range(1, 4):
        store.record_poll_failure(mailbox, "IMAP failed")
        row = status(store, config)["mailboxes"][0]
        assert row["state"] == ("failing" if count < 3 else "disabled_after_failures")
        assert row["last_poll_at"] == "second"
        assert row["last_success_at"] == "first"
        assert row["consecutive_failures"] == count
    store.reset_mailbox_cursor(mailbox, confirmed=True)
    assert store.get_mailbox(mailbox).last_success_at == "first"
    store.record_poll_success(mailbox, last_seen_uid=0, uidvalidity="1")
    row = status(store, config)["mailboxes"][0]
    assert row["last_success_at"] == "second"
    assert row["state"] == "healthy" and row["last_error"] is None


def test_paused_unknown_and_never_success_not_fabricated(context):
    store, config, mailbox = context
    store.record_poll_failure(mailbox, "failed first")
    assert store.get_mailbox(mailbox).last_success_at is None
    store.reset_mailbox_cursor(mailbox, confirmed=True)
    assert store.get_mailbox(mailbox).last_success_at is None
    assert status(store, config)["mailboxes"][0]["state"] == "failing"
    store._conn.execute("UPDATE mailboxes SET last_poll_succeeded=NULL WHERE id=?",
                        (mailbox,))
    store._conn.commit()
    assert status(store, config)["mailboxes"][0]["state"] == "unknownhistorical"
    store._conn.execute("UPDATE mailboxes SET enabled=0 WHERE id=?", (mailbox,))
    store._conn.commit()
    assert status(store, config)["mailboxes"][0]["state"] == "paused"


def test_projection_redacts_without_global_registration_including_legacy_errors(context):
    store, config, mailbox = context
    other = store.create_mailbox(org_id=store.get_mailbox(mailbox).org_id,
                                 host="imap.other", port=993, username="other",
                                 password="other-private")
    secret_values = ["mailbox-private", "other-private", config.papra_api_key,
                     config.llm_api_key, config.admin_password]
    store.record_poll_failure(mailbox, "\n\x1b" + " ".join(secret_values) + "!" * 1000)
    # A second mailbox has never polled; its password still must be registered.
    assert store.get_mailbox(other).last_poll_at is None
    saved = SECRET_REGISTRY._secrets.copy()
    SECRET_REGISTRY._secrets.clear()
    try:
        payload = status(store, config)
    finally:
        SECRET_REGISTRY._secrets = saved
    encoded = json.dumps(payload)
    assert all(value not in encoded for value in secret_values)
    row = payload["mailboxes"][0]
    assert set(row) == {"id", "org_id", "host", "username", "enabled", "poll_interval_s",
                        "last_poll_at", "last_success_at", "consecutive_failures",
                        "last_error", "state", "epoch_block_reason",
                        "epoch_block_observed", "epoch_blocked_at"}
    errors = [r["last_error"] for r in payload["mailboxes"] if r["last_error"]]
    assert len(errors[0]) <= 300
    assert "\n" not in errors[0] and "\x1b" not in errors[0]


def test_cli_json_text_empty_invocation_and_dispatch(context, capsys, monkeypatch):
    store, config, mailbox = context
    store.record_poll_success(mailbox, last_seen_uid=0, uidvalidity=None)
    assert run(config, "--json") == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["scope"] == "imap_poll_only"
    assert payload["configuration"] == "configured"
    assert payload["invocation_config"]["allowlist_paused"] is False
    assert run(config) == 0
    assert "IMAP" in capsys.readouterr().out
    paused = load_config({**BASE_ENV, "DATA_DIR": str(config.data_dir),
                          "PAPRA_ALLOWED_SENDERS": ""})
    assert run(paused) == 0
    assert "invocation config: ingestion paused" in capsys.readouterr().out
    store.delete_mailbox(mailbox)
    assert run(config, "--json") == 0
    assert json.loads(capsys.readouterr().out)["configuration"] == "not_configured"
    from papra_suite import __main__, mailboxes_cli
    monkeypatch.setattr(__main__, "load_config", lambda: config)
    monkeypatch.setattr("sys.argv", ["papra-suite", "mailboxes", "status", "--json"])
    monkeypatch.setattr(mailboxes_cli, "run_mailboxes", lambda c, a: 17)
    assert __main__.main() == 17


@pytest.mark.parametrize("broken", ["missing", "corrupt", "old"])
def test_unavailable_readout_is_safe_and_does_not_create_or_migrate(tmp_path, capsys, broken):
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    path = tmp_path / "state.db"
    if broken == "corrupt":
        path.write_text("not sqlite " + config.admin_password)
    elif broken == "old":
        with sqlite3.connect(path) as conn:
            conn.execute("CREATE TABLE mailboxes(id TEXT)")
    before = path.read_bytes() if path.exists() else None
    assert run(config, "--json") == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["configuration"] == "unavailable"
    assert config.admin_password not in json.dumps(payload)
    assert (path.read_bytes() if path.exists() else None) == before


def test_projection_read_error_degrades_without_exception_text(context, monkeypatch):
    store, config, mailbox = context
    def broken(**kwargs):
        raise sqlite3.OperationalError(config.admin_password)
    monkeypatch.setattr(store, "list_mailboxes", broken)
    payload = status(store, config)
    assert payload["configuration"] == "unavailable"
    assert config.admin_password not in json.dumps(payload)


def test_old_schema_with_rows_is_unavailable_before_reading_mailboxes(tmp_path, capsys):
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    path = tmp_path / "state.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE mailboxes(id TEXT)")
        conn.execute("INSERT INTO mailboxes VALUES (?)", (config.admin_password,))
    before = path.read_bytes()
    assert run(config, "--json") == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["unavailable"] == "mailbox schema needs `papra-suite check` migration"
    assert config.admin_password not in json.dumps(payload)
    assert path.read_bytes() == before


def test_read_only_store_handles_escaped_paths_and_refuses_writes(tmp_path):
    path = tmp_path / "state ?#%.db"
    writer = Store(path)
    writer.migrate()
    reader = Store(path, read_only=True)
    try:
        assert "last_success_at" in reader.table_columns("mailboxes")
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            reader._conn.execute("CREATE TABLE forbidden(id TEXT)")
    finally:
        reader.close()
        writer.close()


def test_read_only_store_does_not_create_missing_parent_or_database(tmp_path):
    path = tmp_path / "absent" / "state.db"
    with pytest.raises(sqlite3.OperationalError):
        Store(path, read_only=True)
    assert not path.parent.exists()


def test_status_reads_modern_store_while_writer_transaction_is_live(context, capsys):
    writer, config, mailbox = context
    writer.record_poll_success(mailbox, last_seen_uid=0, uidvalidity=None)
    writer._conn.execute("BEGIN IMMEDIATE")
    try:
        assert run(config, "--json") == 0
        assert json.loads(capsys.readouterr().out)["mailboxes"][0]["state"] == "healthy"
    finally:
        writer._conn.rollback()


def test_database_removed_after_exists_check_is_not_recreated(context, capsys, monkeypatch):
    writer, config, mailbox = context
    writer.close()
    path = config.data_dir / "state.db"

    def removed(path, **kwargs):
        path.unlink()
        return Store(path, **kwargs)

    monkeypatch.setattr("papra_suite.mailboxes_cli.Store", removed)
    assert run(config, "--json") == 2
    assert json.loads(capsys.readouterr().out)["configuration"] == "unavailable"
    assert not path.exists()


@pytest.mark.parametrize("output", ["projection", "json", "text"])
@pytest.mark.parametrize("length", [499, 500, 501])
def test_legacy_error_storage_boundary_withholds_truncated_details(
        context, capsys, output, length):
    store, config, mailbox = context
    secret = "private-mailbox-password-0123456789"
    raw = (("IMAP failure:" + " " * 470 + secret)[:length] if length >= 500
           else "IMAP failure:" + secret + " " * (length - 13 - len(secret)))
    store._conn.execute("UPDATE mailboxes SET password=?, last_error=? WHERE id=?",
                        (secret, raw, mailbox))
    store._conn.commit()
    if output == "projection":
        rendered = json.dumps(status(store, config))
    else:
        assert run(config, *(["--json"] if output == "json" else [])) == 0
        rendered = capsys.readouterr().out
    assert "private-mailbox" not in rendered
    if length >= 500:
        assert "stored diagnostic may be truncated; details withheld" in rendered


def test_store_redacts_complete_secret_before_persistence_bound(context):
    store, config, mailbox = context
    secret = "private-mailbox-password-0123456789"
    store._conn.execute("UPDATE mailboxes SET password=? WHERE id=?", (secret, mailbox))
    store._conn.commit()
    saved = SECRET_REGISTRY._secrets.copy()
    SECRET_REGISTRY._secrets.clear()
    try:
        store.record_poll_failure(mailbox, "IMAP failure:" + " " * 470 + secret)
    finally:
        SECRET_REGISTRY._secrets = saved
    error = store.get_mailbox(mailbox).last_error
    assert "private-mailbox" not in error
    assert "[REDACTED]" in error


@pytest.mark.parametrize("same_clock", [False, True])
def test_replay_preserves_latest_failed_outcome(context, monkeypatch, same_clock):
    store, config, mailbox = context
    monkeypatch.setattr("papra_suite.store._now", lambda: "first")
    store.record_poll_success(mailbox, last_seen_uid=0, uidvalidity=None)
    assert store.get_mailbox(mailbox).last_poll_succeeded is True
    monkeypatch.setattr("papra_suite.store._now", lambda: "first" if same_clock else "second")
    store.record_poll_failure(mailbox, "failure")
    store.reset_mailbox_cursor(mailbox, confirmed=True)
    row = store.get_mailbox(mailbox)
    assert row.last_poll_succeeded is False
    assert row.last_error is None and row.consecutive_failures == 0
    assert status(store, config)["mailboxes"][0]["state"] == "failing"
    store.record_poll_success(mailbox, last_seen_uid=0, uidvalidity=None)
    assert store.get_mailbox(mailbox).last_poll_succeeded is True
    assert status(store, config)["mailboxes"][0]["state"] == "healthy"


@pytest.mark.parametrize("json_output", [False, True])
def test_status_stat_permission_error_is_safe(context, monkeypatch, capsys, json_output):
    from pathlib import Path
    store, config, mailbox = context
    def denied(self):
        raise PermissionError("stat-secret-canary")
    monkeypatch.setattr(Path, "exists", denied)
    assert run(config, *(["--json"] if json_output else [])) == 2
    rendered = capsys.readouterr().out
    assert "PermissionError" in rendered
    assert "stat-secret-canary" not in rendered


def test_projected_columns_only_schema_is_unavailable(tmp_path, capsys):
    from papra_suite.mailbox_health import _FIELDS
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    path = tmp_path / "state.db"
    columns = [*_FIELDS, "password"]
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE mailboxes (" + ", ".join(columns) + ")")
        conn.execute("INSERT INTO mailboxes VALUES (" + ",".join("?" for _ in columns)
                     + ")", ["schema-secret-canary"] * len(columns))
    before = path.read_bytes()
    assert run(config, "--json") == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["unavailable"] == "mailbox schema needs `papra-suite check` migration"
    assert "schema-secret-canary" not in json.dumps(payload)
    assert path.read_bytes() == before
