"""Offline onboarding contracts with real SQLite and network-boundary fakes."""
import argparse
import imaplib
import json

import pytest

from papra_suite.config import load_config
from papra_suite.store import Store
from tests.test_config import BASE_ENV


@pytest.fixture
def ctx(tmp_path):
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    store = Store(tmp_path / "state.db")
    store.migrate()
    yield store, config
    store.close()


def cli(config, *argv):
    from papra_suite.mailboxes_cli import add_subparser, run_mailboxes
    parser = argparse.ArgumentParser()
    add_subparser(parser.add_subparsers(dest="command", required=True))
    return run_mailboxes(config, parser.parse_args(["mailboxes", *argv]))


@pytest.fixture
def remote(monkeypatch):
    calls = []

    async def listing(self, org_id, **kwargs):
        calls.append((org_id, kwargs))
        return [], 0

    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", listing)
    return calls


def options(**overrides):
    return dict(host="imap.example", port=993, username="user", password="new-secret",
                ssl_mode="ssl", poll_interval_s=300, papra_org_id="remote", org_name="Org",
                **overrides)


async def test_paused_creation_restart_replay_failures(ctx, remote, monkeypatch):
    from papra_suite.mailbox_health import mailbox_status
    from papra_suite.mailbox_ops import onboard_mailbox
    store, config = ctx
    mailbox_id = await onboard_mailbox(store, ctx[1], **options())
    monkeypatch.setattr("papra_suite.store._now", lambda: "equal-clock")
    for _ in range(5):
        store.record_poll_failure(mailbox_id, "failure")
        assert not store.get_mailbox(mailbox_id).enabled
    assert mailbox_status(store, config)["mailboxes"][0]["state"] == "paused"
    before_reset = store.get_mailbox(mailbox_id)
    store.reset_mailbox_cursor(mailbox_id, confirmed=True)
    reset = store.get_mailbox(mailbox_id)
    assert reset.operator_paused is True
    assert reset.enabled is False
    assert reset.last_seen_uid == before_reset.last_seen_uid
    assert reset.uidvalidity == before_reset.uidvalidity
    assert reset.last_poll_at == before_reset.last_poll_at
    assert reset.last_poll_succeeded == before_reset.last_poll_succeeded
    assert reset.last_success_at == before_reset.last_success_at
    store.record_poll_failure(mailbox_id, "failure")
    row = store.get_mailbox(mailbox_id)
    assert row.operator_paused and not row.enabled
    assert row.last_seen_uid is row.uidvalidity is row.last_success_at is None
    reopened = Store(config.data_dir / "state.db")
    try:
        assert reopened.get_mailbox(mailbox_id).operator_paused
        assert reopened.list_mailboxes(enabled_only=True) == []
    finally:
        reopened.close()
    assert remote == [("remote", {"page_size": 1})]


@pytest.mark.parametrize("field,value", [("host", ""), ("host", "x\n"),
    ("username", "\x1buser"), ("port", 0), ("port", 65536), ("poll_interval_s", 0),
    ("ssl_mode", "bogus"), ("password", ""), ("papra_org_id", "bad\n"),
    ("org_name", " ")])
async def test_invalid_fields_make_no_rows(ctx, remote, field, value):
    from papra_suite.mailbox_ops import OnboardingError, onboard_mailbox
    store, _ = ctx
    params = options()
    params[field] = value
    with pytest.raises(OnboardingError):
        await onboard_mailbox(store, ctx[1], **params)
    assert store.list_orgs() == []
    assert store.list_mailboxes() == []
    assert remote == []


async def test_org_resolution_and_access_fail_before_changes(ctx, remote, monkeypatch):
    from papra_suite.mailbox_ops import OnboardingError, onboard_mailbox
    store, _ = ctx
    params = options()
    params.pop("papra_org_id")
    params.pop("org_name")
    with pytest.raises(OnboardingError):
        await onboard_mailbox(store, ctx[1], org_id="unknown", **params)
    org = store.create_org(papra_org_id="remote", name="Org")
    with pytest.raises(OnboardingError):
        await onboard_mailbox(store, ctx[1], **{**options(), "org_name": "Overwrite"})
    assert store.get_org(org).name == "Org"

    async def denied(*args, **kwargs):
        raise RuntimeError("server reflected new-secret")
    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", denied)
    with pytest.raises(OnboardingError, match="organisation_access_failed"):
        await onboard_mailbox(store, ctx[1], **options())
    assert store.list_mailboxes() == []
    assert len(store.list_orgs()) == 1


@pytest.mark.parametrize("failure", [None, "login", "examine"])
@pytest.mark.parametrize("json_mode", [False, True])
def test_probe_examine_logout_no_mutations_or_secret_echo(ctx, monkeypatch, capsys,
                                                        failure, json_mode):
    store, config = ctx
    org = store.create_org(papra_org_id="remote", name="Org")
    mid = store.create_mailbox(org_id=org, host="imap.example", port=993,
                               username="user", password="new-secret")
    calls = []

    class IMAP:
        def __init__(self, *args, **kwargs):
            calls.append("connect")
        def login(self, *args):
            calls.append("login")
            if failure == "login":
                raise imaplib.IMAP4.error("new-secret " + config.papra_api_key)
        def select(self, folder, *, readonly=False):
            assert folder == "INBOX" and readonly is True
            calls.append("examine")
            return ("NO" if failure == "examine" else "OK"), [b"new-secret"]
        def logout(self):
            calls.append("logout")

    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4_SSL", IMAP)
    before = {name: (config.data_dir / name).read_bytes()
              for name in ("state.db", "state.db-wal")}
    assert cli(config, "test", mid, *(["--json"] if json_mode else [])) == (
        2 if failure else 0)
    output = capsys.readouterr()
    assert "new-secret" not in output.out + output.err
    assert config.papra_api_key not in output.out + output.err
    assert calls == (["connect", "login", "logout"] if failure == "login" else
                     ["connect", "login", "examine", "logout"])
    assert {name: (config.data_dir / name).read_bytes() for name in before} == before


@pytest.mark.parametrize("use_env", [False, True])
def test_cli_add_password_safe_and_separate_from_imap(ctx, remote, monkeypatch, capsys, use_env):
    store, config = ctx
    monkeypatch.setattr("papra_suite.mail.MailboxSession.connect",
                        lambda self: pytest.fail("add must not connect IMAP"))
    monkeypatch.setattr("getpass.getpass", lambda prompt: "new-secret")
    monkeypatch.setenv("MAIL_SECRET", "new-secret")
    args = ["add", "--host", "imap.example", "--username", "user",
            "--papra-org-id", "remote", "--org-name", "Org", "--json"]
    if use_env:
        args += ["--password-env", "MAIL_SECRET"]
    assert cli(config, *args) == 0
    payload = json.loads(capsys.readouterr().out)
    assert set(payload) == {"mailbox_id", "org_id", "state"}
    assert payload["state"] == "paused"
    assert store.get_mailbox(payload["mailbox_id"]).operator_paused
    assert remote == [("remote", {"page_size": 1})]


def test_missing_password_env_fixed_error(ctx, remote, monkeypatch, capsys):
    store, config = ctx
    monkeypatch.delenv("MISSING_SECRET", raising=False)
    assert cli(config, "add", "--host", "imap", "--username", "user",
               "--papra-org-id", "remote", "--org-name", "Org",
               "--password-env", "MISSING_SECRET", "--json") == 2
    assert json.loads(capsys.readouterr().out)["error"] == "password_unavailable"
    assert store.list_mailboxes() == store.list_orgs() == []


async def test_existing_local_mapping_is_remote_checked(ctx, remote):
    from papra_suite.mailbox_ops import onboard_mailbox
    store, config = ctx
    org = store.create_org(papra_org_id="remote", name="Original")
    params = options()
    params.pop("papra_org_id")
    params.pop("org_name")
    mid = await onboard_mailbox(store, config, org_id=org, **params)
    assert store.get_mailbox(mid).org_id == org
    assert store.get_org(org).name == "Original"
    assert remote == [("remote", {"page_size": 1})]


@pytest.mark.parametrize("response", [({}, 0), (["bad"], 1), ([], -1), ([], True)])
async def test_malformed_remote_listing_rejected_without_writes(ctx, monkeypatch, response):
    from papra_suite.mailbox_ops import OnboardingError, onboard_mailbox
    store, config = ctx

    async def listing(*args, **kwargs):
        return response
    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", listing)
    with pytest.raises(OnboardingError, match="organisation_access_failed"):
        await onboard_mailbox(store, config, **options())
    assert store.list_orgs() == store.list_mailboxes() == []


async def test_mapping_and_mailbox_are_atomic(ctx, remote):
    import sqlite3

    from papra_suite.mailbox_ops import onboard_mailbox
    store, config = ctx
    store._conn.execute("CREATE TRIGGER fail_mailbox BEFORE INSERT ON mailboxes "
                        "BEGIN SELECT RAISE(ABORT, 'injected insert failure'); END")
    store._conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        await onboard_mailbox(store, config, **options())
    assert store.list_orgs() == store.list_mailboxes() == []


async def test_paused_enabled_selection_and_direct_poll_defense(ctx, remote, monkeypatch):
    from papra_suite.mail import poll_mailbox_once
    from papra_suite.mailbox_ops import onboard_mailbox
    from papra_suite.pipeline import _poll_loop
    store, config = ctx
    mid = await onboard_mailbox(store, config, **options())
    # Even an inconsistent legacy/manual enabled bit must not bypass explicit pause.
    store._conn.execute("UPDATE mailboxes SET enabled=1 WHERE id=?", (mid,))
    store._conn.commit()
    assert store.list_mailboxes(enabled_only=True) == []
    mailbox = store.get_mailbox(mid)
    monkeypatch.setattr("papra_suite.mail.MailboxSession.connect",
                        lambda self: pytest.fail("explicitly paused must not connect"))
    await _poll_loop(store, None, mailbox, allowlist=config.allowed_senders)
    result = await poll_mailbox_once(store, None, mailbox, store.get_org(mailbox.org_id),
                                     allowlist=config.allowed_senders)
    assert result.ingestion_paused
    assert store.get_mailbox(mid).last_poll_at is None


def test_007_preserves_all_legacy_fields_without_inferring_pause(tmp_path):
    from tests.test_store_migrations import build_store_at_version
    path = build_store_at_version(tmp_path / "state.db", 6)
    store = Store(path)
    try:
        org = store.create_org(papra_org_id="remote", name="Org")
        store.create_mailbox(org_id=org, host="imap", port=993,
                             username="user", password="legacy")
        store._conn.execute("UPDATE mailboxes SET enabled=0, last_seen_uid=42, "
                            "uidvalidity='epoch', consecutive_failures=3, "
                            "last_error='old', last_success_at='success', "
                            "last_poll_at='attempt', last_poll_succeeded=0")
        store._conn.commit()
        before = dict(store._conn.execute("SELECT * FROM mailboxes").fetchone())
        store.migrate()
        after = dict(store._conn.execute("SELECT * FROM mailboxes").fetchone())
        assert after.pop("operator_paused") == 0
        for field in ("activated_at", "activation_uidvalidity", "activation_uid_next",
                      "epoch_block_reason", "epoch_block_observed", "epoch_blocked_at",
                      "epoch_verification_token"):
            assert after.pop(field) is None
        assert after == before
        row = store.list_mailboxes()[0]
        assert row.operator_paused is False and row.enabled is False
        store.reset_mailbox_cursor(row.id, confirmed=True)
        assert store.get_mailbox(row.id).enabled  # legacy replay contract unchanged
    finally:
        store.close()


@pytest.mark.parametrize("json_mode", [False, True])
def test_add_failure_never_reflects_config_other_mailbox_or_server_secrets(
        ctx, monkeypatch, capsys, json_mode):
    store, config = ctx
    org = store.create_org(papra_org_id="remote", name="Org")
    store.create_mailbox(org_id=org, host="imap", port=993, username="other",
                         password="legacy-canary")
    secrets = ["new-secret", "legacy-canary", config.papra_api_key,
               config.llm_api_key, config.admin_password]
    monkeypatch.setenv("MAIL_SECRET", "new-secret")

    async def denied(*args, **kwargs):
        raise RuntimeError("server reflected " + " ".join(secrets))
    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", denied)
    assert cli(config, "add", "--host", "imap", "--username", "user",
               "--papra-org-id", "remote", "--org-name", "Org", "--password-env",
               "MAIL_SECRET", *(["--json"] if json_mode else [])) == 2
    captured = capsys.readouterr()
    assert not any(secret in captured.out + captured.err for secret in secrets)
    assert len(store.list_mailboxes()) == 1


@pytest.mark.parametrize("command", ["add", "test"])
def test_main_dispatch_new_commands(ctx, monkeypatch, command):
    import sys

    from papra_suite.__main__ import main
    store, config = ctx
    monkeypatch.setattr("papra_suite.__main__.load_config", lambda: config)
    args = (["--host", "imap", "--username", "user", "--papra-org-id", "remote"]
            if command == "add" else ["mailbox-id"])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "mailboxes", command, *args])
    seen = []
    monkeypatch.setattr("papra_suite.mailboxes_cli.run_mailboxes",
                        lambda conf, args: seen.append(args.mailboxes_command) or 0)
    assert main() == 0
    assert seen == [command]


def test_config_error_on_new_commands_does_not_echo_secrets(ctx, monkeypatch, capsys):
    import sys

    from papra_suite.__main__ import main
    from papra_suite.config import ConfigError
    monkeypatch.setattr(sys, "argv", ["papra-suite", "mailboxes", "test", "id"])

    def invalid():
        raise ConfigError("reflected-config-secret")
    monkeypatch.setattr("papra_suite.__main__.load_config", invalid)
    assert main() == 2
    output = capsys.readouterr()
    assert "reflected-config-secret" not in output.out + output.err


def test_explicit_pause_is_inserted_atomically_and_legacy_default_remains(ctx):
    store, _ = ctx
    org = store.create_org(papra_org_id="remote", name="Org")
    params = dict(org_id=org, host="imap", port=993, username="user", password="private")
    legacy = store.create_mailbox(**params)
    assert store.get_mailbox(legacy).enabled
    assert not store.get_mailbox(legacy).operator_paused
    store._conn.execute("CREATE TRIGGER reject_enabled_paused BEFORE INSERT ON mailboxes "
                        "WHEN NEW.operator_paused=1 AND NEW.enabled!=0 "
                        "BEGIN SELECT RAISE(ABORT, 'pause was not atomic'); END")
    store._conn.commit()
    paused = store.create_mailbox(**params, operator_paused=True)
    assert store.get_mailbox(paused).operator_paused
    assert not store.get_mailbox(paused).enabled


def test_probe_missing_database_creates_nothing(tmp_path, capsys):
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path / "absent")})
    assert cli(config, "test", "missing", "--json") == 2
    assert json.loads(capsys.readouterr().out) == {"error": "mailbox_operation_failed"}
    assert not config.data_dir.exists()


@pytest.mark.parametrize("password", [
    "realpass\r\nZ1 LOGIN user realpass\r\nZ2 DELETE Archive\r\nZ3 NOOP",
    "secret\r", "secret\n", "secret\x00"])
async def test_password_delimiters_rejected_before_remote_or_writes(ctx, monkeypatch, password):
    from papra_suite.mailbox_ops import OnboardingError, onboard_mailbox
    store, config = ctx
    calls = []
    monkeypatch.setattr("papra_suite.mailbox_ops.PapraClient",
                        lambda *a, **k: calls.append("papra"))
    monkeypatch.setattr("papra_suite.mail.MailboxSession.connect",
                        lambda self: calls.append("imap"))
    with pytest.raises(OnboardingError, match="^invalid_mailbox_fields$"):
        await onboard_mailbox(store, config, **{**options(), "password": password})
    assert calls == []
    assert store.list_orgs() == store.list_mailboxes() == []


@pytest.mark.parametrize("field", ["username", "password"])
@pytest.mark.parametrize("delimiter", ["\r", "\n", "\x00"])
@pytest.mark.parametrize("ssl_mode", ["ssl", "starttls", "plain"])
@pytest.mark.parametrize("json_mode", [False, True])
def test_legacy_unsafe_credentials_fail_before_connection(
        ctx, monkeypatch, capsys, field, delimiter, ssl_mode, json_mode):
    store, config = ctx
    org = store.create_org(papra_org_id="remote", name="Org")
    credentials = dict(username="user", password="legacy-secret")
    credentials[field] += delimiter + "injected-canary"
    mid = store.create_mailbox(org_id=org, host="imap", port=993,
                               ssl_mode=ssl_mode, **credentials)
    calls = []
    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4_SSL",
                        lambda *a, **k: calls.append("ssl"))
    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4",
                        lambda *a, **k: calls.append("plain"))
    before = {name: (config.data_dir / name).read_bytes()
              for name in ("state.db", "state.db-wal")}
    assert cli(config, "test", mid, *(["--json"] if json_mode else [])) == 2
    captured = capsys.readouterr()
    assert captured.err == ""
    assert captured.out == ('{"ok": false, "error": "imap_connection_failed"}\n'
                            if json_mode else "ok=False\terror=imap_connection_failed\n")
    assert calls == []
    assert {name: (config.data_dir / name).read_bytes() for name in before} == before


@pytest.mark.parametrize("password", ['  päss密碼 \t"\\ ', "   "])
async def test_valid_password_is_preserved_exactly(ctx, remote, monkeypatch, password):
    from papra_suite.mailbox_ops import onboard_mailbox
    store, config = ctx
    mid = await onboard_mailbox(store, config, **{**options(), "password": password})
    assert store.get_mailbox(mid).password == password
    calls = []

    class IMAP:
        def __init__(self, *args, **kwargs):
            pass
        def login(self, username, supplied):
            calls.append((username, supplied))
        def select(self, *args, **kwargs):
            return "OK", []
        def logout(self):
            pass

    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4_SSL", IMAP)
    assert cli(config, "test", mid, "--json") == 0
    assert calls == [("user", password)]


@pytest.mark.parametrize("json_mode", [False, True])
def test_getpass_echo_fallback_fails_closed(ctx, remote, monkeypatch, capsys, json_mode):
    import getpass
    import warnings

    store, config = ctx

    def fallback(prompt):
        warnings.warn("Password input may be echoed.", getpass.GetPassWarning, stacklevel=2)
        pytest.fail("must stop before fallback input")

    monkeypatch.setattr("getpass.getpass", fallback)
    assert cli(config, "add", "--host", "imap", "--username", "user",
               "--papra-org-id", "remote", "--org-name", "Org",
               *(["--json"] if json_mode else [])) == 2
    captured = capsys.readouterr()
    assert captured.err == ""
    assert captured.out == ('{"error": "password_unavailable"}\n' if json_mode
                            else "error=password_unavailable\n")
    assert remote == []
    assert store.list_orgs() == store.list_mailboxes() == []


@pytest.mark.parametrize("password", ["secret\r\nZ2 DELETE Archive", "secret\x00"])
@pytest.mark.parametrize("json_mode", [False, True])
def test_cli_unsafe_password_does_not_initialize_store(
        tmp_path, remote, monkeypatch, capsys, password, json_mode):
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path / "absent")})
    # POSIX environment values cannot contain NUL; exercise getpass for that input.
    if "\x00" in password:
        monkeypatch.setattr("getpass.getpass", lambda prompt: password)
        password_args = []
    else:
        monkeypatch.setenv("MAIL_SECRET", password)
        password_args = ["--password-env", "MAIL_SECRET"]
    assert cli(config, "add", "--host", "imap", "--username", "user",
               "--papra-org-id", "remote", "--org-name", "Org",
               *password_args, *(["--json"] if json_mode else [])) == 2
    captured = capsys.readouterr()
    assert captured.err == ""
    assert captured.out == ('{"error": "invalid_mailbox_fields"}\n' if json_mode
                            else "error=invalid_mailbox_fields\n")
    assert remote == []
    assert not config.data_dir.exists()
