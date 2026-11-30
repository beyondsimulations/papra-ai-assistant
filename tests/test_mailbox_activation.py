"""Explicit offline activation: real SQLite, socketless IMAP boundary fakes."""
import errno
import imaplib
import json
from dataclasses import asdict

import pytest

from papra_suite.config import load_config
from papra_suite.instance_lock import instance_lock
from papra_suite.store import Store
from tests.test_config import BASE_ENV
from tests.test_mailbox_onboarding import cli


@pytest.fixture
def ctx(tmp_path):
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    store = Store(tmp_path / "state.db")
    store.migrate()
    org = store.create_org(papra_org_id="remote", name="Org")
    mid = store.create_mailbox(org_id=org, host="imap", port=993,
                               username="user", password="activation-secret",
                               operator_paused=True)
    yield store, config, mid
    store.close()


@pytest.fixture
def wire(monkeypatch):
    class IMAP:
        values = {"UIDVALIDITY": [b"123"], "UIDNEXT": [b"43"]}
        calls = []
        fail = None
        hook = None

        def __init__(self, *args, **kwargs):
            self.calls.append("connect")
            if self.fail == "connect":
                raise OSError("activation-secret")

        def login(self, *args):
            self.calls.append("login")
            if self.fail == "login":
                raise imaplib.IMAP4.error("activation-secret")

        def select(self, folder, *, readonly=False):
            assert folder == "INBOX" and readonly is True
            self.calls.append("examine")
            if self.fail == "examine":
                return "NO", [b"activation-secret"]
            if type(self).hook:
                type(self).hook()
            return "OK", [b"42"]

        def response(self, name):
            self.calls.append(name)
            return name, self.values[name]

        def logout(self):
            self.calls.append("logout")

    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4_SSL", IMAP)
    return IMAP


def activate(config, mid):
    from papra_suite.mailbox_ops import activate_mailbox
    return activate_mailbox(config, mid)


@pytest.mark.parametrize("uid_next", [1, 43, 4294967295])
@pytest.mark.parametrize("prefixed", [False, True])
def test_snapshot_persists_and_is_not_poll(ctx, wire, uid_next, prefixed):
    store, config, mid = ctx
    wire.values = {key: [(key + " " if prefixed else "").encode() + str(value).encode()]
                   for key, value in [("UIDVALIDITY", 123), ("UIDNEXT", uid_next)]}
    assert activate(config, mid) == {"mailbox_id": mid, "state": "activated",
                                    "polling": "next_serve_start"}
    reopened = Store(config.data_dir / "state.db")
    try:
        row = reopened.get_mailbox(mid)
        assert row.enabled and not row.operator_paused
        assert row.activation_uidvalidity == row.uidvalidity == "123"
        assert row.activation_uid_next == uid_next
        assert row.last_seen_uid == uid_next - 1
        assert row.activated_at
        assert row.last_poll_at is row.last_success_at is row.last_poll_succeeded is None
    finally:
        reopened.close()
    assert wire.calls == ["connect", "login", "examine", "UIDVALIDITY", "UIDNEXT", "logout"]
    before = store.get_mailbox(mid)
    assert activate(config, mid) == {"error": "mailbox_not_activatable"}
    assert store.get_mailbox(mid) == before
    assert wire.calls.count("connect") == 1


@pytest.mark.parametrize("key", ["UIDVALIDITY", "UIDNEXT"])
@pytest.mark.parametrize("value", [None, [], [None], [b""], [b"0"], [b"4294967296"],
    [b"-1"], [b"+1"], [b"1.0"], [b"junk 123"], [b"123 junk"], [b"123\r\n"],
    [b"UIDNEXT junk 123"], [b"1", b"2"], ["123"], [b"\xff"], [b" 123"]])
def test_strict_metadata_refuses_without_mutations(ctx, wire, key, value):
    store, config, mid = ctx
    before = store.get_mailbox(mid)
    wire.values = {**wire.values, key: value}
    assert activate(config, mid) == {"error": "activation_snapshot_failed"}
    assert store.get_mailbox(mid) == before
    assert wire.calls[-1] == "logout"


@pytest.mark.parametrize("failure", ["connect", "login", "examine"])
def test_connection_failure_fixed_and_logout(ctx, wire, failure):
    store, config, mid = ctx
    wire.fail = failure
    before = store.get_mailbox(mid)
    assert activate(config, mid) == {"error": "activation_snapshot_failed"}
    assert store.get_mailbox(mid) == before
    if failure != "connect":
        assert wire.calls[-1] == "logout"


@pytest.mark.parametrize("change", ["enabled=1", "operator_paused=0", "last_seen_uid=0",
    "uidvalidity='123'", "last_poll_at='attempt'", "last_success_at='success'",
    "last_poll_succeeded=0", "consecutive_failures=1", "activated_at='once'",
    "activation_uidvalidity='123'", "activation_uid_next=1"])
def test_ineligible_before_network_and_cas_no_clobber(ctx, wire, change):
    store, config, mid = ctx
    store._conn.execute("UPDATE mailboxes SET " + change + " WHERE id=?", (mid,))
    store._conn.commit()
    before = store.get_mailbox(mid)
    assert activate(config, mid) == {"error": "mailbox_not_activatable"}
    assert store.get_mailbox(mid) == before
    assert wire.calls == []


@pytest.mark.parametrize("change", ["last_seen_uid=19", "password='changed'",
                                    "last_poll_at='concurrent'", "enabled=1"])
def test_stale_snapshot_cas_no_clobber(ctx, wire, change):
    store, config, mid = ctx
    captured = []

    def concurrent():
        store._conn.execute("UPDATE mailboxes SET " + change + " WHERE id=?", (mid,))
        store._conn.commit()
        captured.append(store.get_mailbox(mid))
    wire.hook = concurrent
    assert activate(config, mid) == {"error": "mailbox_not_activatable"}
    assert store.get_mailbox(mid) == captured[0]
    assert wire.calls[-1] == "logout"


def test_two_store_snapshots_one_winner_and_validation(ctx):
    store, config, mid = ctx
    other = Store(config.data_dir / "state.db")
    try:
        first, second = store.get_mailbox(mid), other.get_mailbox(mid)
        assert store.activate_mailbox_boundary(first, uidvalidity="123", uid_next=43)
        saved = store.get_mailbox(mid)
        assert not other.activate_mailbox_boundary(second, uidvalidity="124", uid_next=44)
        assert store.get_mailbox(mid) == saved
        for epoch, next_uid in [("0", 1), ("junk 1", 1), ("١", 1), ("1", 0),
                                ("1", True), ("1", 4294967296)]:
            with pytest.raises(ValueError):
                store.activate_mailbox_boundary(second, uidvalidity=epoch, uid_next=next_uid)
        assert store.get_mailbox(mid) == saved
    finally:
        other.close()


def test_running_serve_refuses_before_open_or_migration(ctx, wire, monkeypatch):
    _, config, mid = ctx
    lock = config.data_dir / "serve.lock"
    lock.write_text("persistent metadata")
    inode = lock.stat().st_ino
    monkeypatch.setattr("papra_suite.mailbox_ops.Store",
                        lambda *a, **k: pytest.fail("must lock before opening Store"))
    with instance_lock(config.data_dir):
        assert activate(config, mid) == {"error": "serve_running"}
    assert wire.calls == []
    assert lock.read_text() == "persistent metadata"
    assert lock.stat().st_ino == inode


def test_unknown_mailbox_no_network(ctx, wire):
    _, config, _ = ctx
    assert activate(config, "missing") == {"error": "unknown_mailbox"}
    assert wire.calls == []


@pytest.mark.parametrize("field", ["username", "password"])
@pytest.mark.parametrize("delimiter", ["\r", "\n", "\x00"])
def test_credentials_refused_before_socket(ctx, wire, field, delimiter):
    store, config, mid = ctx
    store._conn.execute(f"UPDATE mailboxes SET {field}=? WHERE id=?", ("secret" + delimiter, mid))
    store._conn.commit()
    before = store.get_mailbox(mid)
    assert activate(config, mid) == {"error": "activation_snapshot_failed"}
    assert wire.calls == []
    assert store.get_mailbox(mid) == before


@pytest.mark.parametrize("json_mode", [False, True])
@pytest.mark.parametrize("failure", [None, "login"])
def test_cli_explicit_activation_safe_output(ctx, wire, capsys, json_mode, failure):
    _, config, mid = ctx
    wire.fail = failure
    assert cli(config, "activate", mid, *(["--json"] if json_mode else [])) == (2 if failure else 0)
    captured = capsys.readouterr()
    assert "activation-secret" not in captured.out + captured.err
    assert config.papra_api_key not in captured.out + captured.err
    if json_mode:
        assert json.loads(captured.out) == ({"error": "activation_snapshot_failed"} if failure
            else {"mailbox_id": mid, "state": "activated", "polling": "next_serve_start"})
    else:
        assert ("activation_snapshot_failed" if failure else "next_serve_start") in captured.out


def test_migration_008_preserves_old_rows_and_legacy_enabled(tmp_path):
    from tests.test_store_migrations import build_store_at_version
    path = build_store_at_version(tmp_path / "state.db", 7)
    store = Store(path)
    try:
        org = store.create_org(papra_org_id="remote", name="Org")
        store.create_mailbox(org_id=org, host="imap", port=993, username="u", password="p")
        store._conn.execute("UPDATE mailboxes SET last_seen_uid=42, uidvalidity='epoch', "
                            "last_poll_at='attempt', last_success_at='success'")
        store._conn.commit()
        before = dict(store._conn.execute("SELECT * FROM mailboxes").fetchone())
        store.migrate()
        after = dict(store._conn.execute("SELECT * FROM mailboxes").fetchone())
        for field in ("activated_at", "activation_uidvalidity", "activation_uid_next",
                      "epoch_block_reason", "epoch_block_observed", "epoch_blocked_at",
                      "epoch_verification_token"):
            assert after.pop(field) is None
        assert after == before
        assert store.list_mailboxes(enabled_only=True)[0].enabled
    finally:
        store.close()


async def test_new_arrivals_date_independent_originals_untouched_and_evidence_immutable(
        ctx, wire, monkeypatch):
    from papra_suite.allowlist import parse_allowlist
    from papra_suite.mail import poll_mailbox_once
    from tests.test_mail_poller import FakeSession, StubClient, build_raw
    store, config, mid = ctx
    assert activate(config, mid)["state"] == "activated"
    evidence = {k: v for k, v in asdict(store.get_mailbox(mid)).items() if k.startswith("activat")}
    # An old Date on a newly arrived forwarded PDF is not an ingestion boundary.
    raw = b"Date: Mon, 1 Jan 2001 00:00:00 +0000\r\n" + build_raw(message_id="<new@x>")
    session = FakeSession(uidvalidity="123", raws=[(1, build_raw()), (42, build_raw()), (43, raw)])
    client = StubClient()
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kwargs: session)
    reopened = Store(config.data_dir / "state.db")
    try:
        row = reopened.get_mailbox(mid)
        result = await poll_mailbox_once(reopened, client, row, reopened.get_org(row.org_id),
                                         allowlist=parse_allowlist("x.com"))
        assert result.documents_uploaded == 1
        assert session.raws_read == session.header_checked == session.seen == [43]
        assert session.deleted == []
        assert reopened.get_mailbox(mid).last_seen_uid == 43
        reopened.record_poll_failure(mid, "failed")
        reopened.reset_mailbox_cursor(mid, confirmed=True)
        assert {k: v for k, v in asdict(reopened.get_mailbox(mid)).items()
                if k.startswith("activat")} == evidence
    finally:
        reopened.close()


def test_commit_failure_rolls_back_and_releases_lock(ctx, wire):
    from papra_suite.instance_lock import InstanceLockError
    store, config, mid = ctx
    before = store.get_mailbox(mid)
    store._conn.execute("CREATE TRIGGER reject_activation AFTER UPDATE ON mailboxes "
                        "WHEN NEW.activated_at IS NOT NULL "
                        "BEGIN SELECT RAISE(ABORT, 'activation-secret'); END")
    store._conn.commit()

    def assert_locked():
        with pytest.raises(InstanceLockError):
            with instance_lock(config.data_dir):
                pytest.fail("activation must hold lock during snapshot")
    wire.hook = assert_locked
    assert activate(config, mid) == {"error": "activation_snapshot_failed"}
    assert store.get_mailbox(mid) == before
    assert wire.calls[-1] == "logout"
    with instance_lock(config.data_dir):
        pass


def test_socketless_imaplib_response_format():
    """Use imaplib's actual response implementation, not a guessed fixture shape."""
    from papra_suite.mail import MailboxSession
    imap = object.__new__(imaplib.IMAP4)
    imap.debug = 0
    imap.untagged_responses = {"UIDVALIDITY": [b"123"], "UIDNEXT": [b"43"]}
    imap.select = lambda folder, *, readonly: ("OK", [b"42"])
    session = MailboxSession(host="imap", port=993, username="u", password="p", ssl_mode="ssl")
    session._imap = imap
    assert session.read_activation_boundary() == ("123", 43)
    # imaplib consumes response codes; a second read must not invent defaults.
    with pytest.raises(ValueError):
        session.read_activation_boundary()


@pytest.mark.parametrize("config_failure", [False, True])
def test_main_activate_dispatch_and_fixed_config_error(ctx, wire, monkeypatch, capsys,
                                                      config_failure):
    from papra_suite.__main__ import main
    from papra_suite.config import ConfigError
    _, config, mid = ctx
    monkeypatch.setattr("sys.argv", ["papra-suite", "mailboxes", "activate", mid, "--json"])

    def load():
        if config_failure:
            raise ConfigError("activation-secret reflected diagnostic")
        return config
    monkeypatch.setattr("papra_suite.__main__.load_config", load)
    assert main() == (2 if config_failure else 0)
    captured = capsys.readouterr()
    assert "activation-secret" not in captured.out + captured.err
    if config_failure:
        assert wire.calls == []
    else:
        assert json.loads(captured.out)["state"] == "activated"


def test_failed_008_migration_rolls_back_all_columns(ctx, monkeypatch):
    import papra_suite.store as module
    from tests.test_store_migrations import build_store_at_version
    _, config, _ = ctx
    path = build_store_at_version(config.data_dir / "v7.db", 7)
    real = module.MIGRATIONS[7]

    def fail(conn):
        real(conn)
        raise RuntimeError("after columns")
    monkeypatch.setattr(module, "MIGRATIONS", [*module.MIGRATIONS[:7], fail])
    store = Store(path)
    try:
        with pytest.raises(RuntimeError, match="after columns"):
            store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 7
        assert not {"activated_at", "activation_uidvalidity", "activation_uid_next"} & set(
            store.table_columns("mailboxes"))
        monkeypatch.setattr(module, "MIGRATIONS", [*module.MIGRATIONS[:7], real,
                                                 module._migration_009_epoch_block])
        store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 9
    finally:
        store.close()


def test_lock_held_by_other_process_refuses_before_v7_migration(ctx, wire):
    import selectors
    import subprocess
    import sys

    from tests.test_store_migrations import build_store_at_version
    store, config, mid = ctx
    store.close()
    path = config.data_dir / "state.db"
    path.unlink()
    build_store_at_version(path, 7)
    before = path.read_bytes()
    code = '''
import sys
from pathlib import Path
from papra_suite.instance_lock import instance_lock
with instance_lock(Path(sys.argv[1])):
    print("locked", flush=True)
    sys.stdin.readline()
'''
    # This is only a lock-holder test process, not a serve/service lifecycle.
    child = subprocess.Popen([sys.executable, "-c", code, str(config.data_dir)],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(child.stdout, selectors.EVENT_READ)
            assert ready.select(timeout=10), "lock holder did not acquire lock"
        assert child.stdout.readline() == "locked\n"
        assert activate(config, mid) == {"error": "serve_running"}
        assert path.read_bytes() == before
        assert wire.calls == []
    finally:
        child.communicate(input="\n", timeout=10)
    assert child.returncode == 0


@pytest.mark.parametrize("key", ["UIDVALIDITY", "UIDNEXT"])
@pytest.mark.parametrize("number", [b"000123", b"01", b"0000000001"])
@pytest.mark.parametrize("named", [False, True])
def test_padded_metadata_refused_before_activation(ctx, wire, key, number, named):
    store, config, mid = ctx
    before = store.get_mailbox(mid)
    wire.values = {**wire.values, key: [(key.encode() + b" " if named else b"") + number]}
    assert activate(config, mid) == {"error": "activation_snapshot_failed"}
    assert store.get_mailbox(mid) == before
    assert wire.calls[-1] == "logout"
    assert set(wire.calls) <= {"connect", "login", "examine", "UIDVALIDITY", "UIDNEXT", "logout"}


@pytest.mark.parametrize("epoch", ["000123", "01", "0000000001"])
def test_store_boundary_rejects_padded_epoch(ctx, epoch):
    store, _, mid = ctx
    before = store.get_mailbox(mid)
    with pytest.raises(ValueError, match="invalid_activation_boundary"):
        store.activate_mailbox_boundary(before, uidvalidity=epoch, uid_next=43)
    assert store.get_mailbox(mid) == before


@pytest.mark.parametrize("stage,code,expected", [
    ("open", errno.EACCES, "activation_lock_unavailable"),
    ("flock", errno.EACCES, "serve_running"),
    ("flock", errno.EAGAIN, "serve_running"),
    ("flock", errno.EIO, "activation_lock_unavailable"),
])
def test_lock_failure_classification_before_store(ctx, wire, monkeypatch, capsys,
                                                 stage, code, expected):
    from pathlib import Path

    import papra_suite.instance_lock as locks
    store, config, mid = ctx
    before = store.get_mailbox(mid)
    calls = []
    original_open = Path.open

    def open_file(path, *args, **kwargs):
        if path == config.data_dir / "serve.lock":
            calls.append("open")
            if stage == "open":
                raise OSError(code, "raw-lock-canary-private-path")
        return original_open(path, *args, **kwargs)

    def flock(*args):
        calls.append("flock")
        raise OSError(code, "raw-lock-canary-private-path")

    monkeypatch.setattr(Path, "open", open_file)
    monkeypatch.setattr(locks.fcntl, "flock", flock)
    monkeypatch.setattr("papra_suite.mailbox_ops.Store",
                        lambda *a, **k: pytest.fail("lock failure must precede Store/migrate"))
    assert cli(config, "activate", mid, "--json") == 2
    output = capsys.readouterr()
    assert json.loads(output.out) == {"error": expected}
    for secret in ("raw-lock-canary-private-path", str(config.data_dir), config.papra_api_key,
                   "activation-secret"):
        assert secret not in output.out + output.err
    assert calls == (["open"] if stage == "open" else ["open", "flock"])
    assert wire.calls == []
    assert store.get_mailbox(mid) == before
