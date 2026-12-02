"""Epoch loss is an operator decision, never an automatic history replay."""

from dataclasses import asdict, replace

import pytest

from papra_suite.mail import poll_mailbox_once
from papra_suite.store import Store
from tests.test_mail_poller import ALLOW, FakeSession, StubClient, build_raw


@pytest.fixture
def ctx(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    oid = store.create_org(papra_org_id="remote", name="Org")
    mid = store.create_mailbox(org_id=oid, host="imap", port=993, username="u", password="p")
    store.record_poll_success(mid, last_seen_uid=42, uidvalidity="111")
    yield store, mid, store.get_org(oid)
    store.close()


@pytest.mark.parametrize("activated", [False, True])
@pytest.mark.parametrize("observed", ["222", None, "", "0", "01", "junk 111", "٤", "4294967296"])
async def test_epoch_loss_blocks_before_any_fetch_and_survives_restart(
    ctx, monkeypatch, activated, observed
):
    store, mid, org = ctx
    if activated:
        store._conn.execute(
            "UPDATE mailboxes SET activated_at='original', activation_uidvalidity='111', "
            "activation_uid_next=40 WHERE id=?",
            (mid,),
        )
        store._conn.commit()
    before = store.get_mailbox(mid)
    session = FakeSession(uidvalidity=observed, raws=[(1, build_raw())])
    session.fetch_since = lambda *a: pytest.fail("no UID SEARCH or FETCH")
    session.mark_seen = lambda *a: pytest.fail("no mark")
    session.delete_and_expunge = lambda *a: pytest.fail("no delete/expunge")
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    result = await poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW)
    assert result.ingestion_paused and result.error
    assert result.documents_uploaded == result.messages_scanned == 0
    row = store.get_mailbox(mid)
    assert row.epoch_block_reason == (
        "uidvalidity_changed" if observed == "222" else "uidvalidity_invalid"
    )
    assert row.epoch_block_observed == ("222" if observed == "222" else None)
    assert row.epoch_blocked_at and not row.enabled and not row.operator_paused
    assert row.last_poll_succeeded is False and row.last_poll_at
    for field in (
        "last_seen_uid",
        "uidvalidity",
        "last_success_at",
        "activated_at",
        "activation_uidvalidity",
        "activation_uid_next",
    ):
        assert getattr(row, field) == getattr(before, field)
    other = Store(store.db_path)
    try:
        session.connect = lambda: pytest.fail("blocked even with stale caller snapshot")
        again = await poll_mailbox_once(other, StubClient(), before, org, allowlist=ALLOW)
        assert again.ingestion_paused and again.error == row.epoch_block_reason
        assert other.get_mailbox(mid) == row
        other._conn.execute("UPDATE mailboxes SET enabled=1 WHERE id=?", (mid,))
        other._conn.commit()
        assert other.list_mailboxes(enabled_only=True) == []
    finally:
        other.close()


@pytest.mark.parametrize("confirmed", [False, None, "yes", 1])
def test_replay_requires_literal_confirmation_without_writes(ctx, confirmed):
    store, mid, _ = ctx
    before = store.get_mailbox(mid)
    with pytest.raises(ValueError, match="confirmation_required"):
        store.reset_mailbox_cursor(mid, confirmed=confirmed)
    assert store.get_mailbox(mid) == before


def test_block_closed_against_stale_success_failure_and_reset(ctx):
    store, mid, _ = ctx
    before = store.get_mailbox(mid)
    assert store.block_mailbox_epoch(before, observed="222", reason="uidvalidity_changed")
    blocked = store.get_mailbox(mid)
    assert not store.block_mailbox_epoch(before, observed="333", reason="uidvalidity_changed")
    store.record_poll_success(mid, last_seen_uid=999, uidvalidity="222")
    assert store.get_mailbox(mid) == blocked
    store.record_poll_failure(mid, "ordinary failure")
    after = store.get_mailbox(mid)
    assert not after.enabled and after.epoch_block_reason == blocked.epoch_block_reason
    assert after.uidvalidity == "111" and after.last_seen_uid == 42
    with pytest.raises(ValueError, match="epoch_recovery_required"):
        store.reset_mailbox_cursor(mid, confirmed=True)
    assert store.get_mailbox(mid) == after


def test_block_cas_does_not_overwrite_changed_snapshot(ctx):
    store, mid, _ = ctx
    stale = store.get_mailbox(mid)
    store.record_poll_success(mid, last_seen_uid=43, uidvalidity="111")
    saved = asdict(store.get_mailbox(mid))
    assert not store.block_mailbox_epoch(stale, observed="222", reason="uidvalidity_changed")
    assert asdict(store.get_mailbox(mid)) == saved


@pytest.fixture
def recovery(ctx, monkeypatch):
    from papra_suite.config import load_config
    from tests.test_config import BASE_ENV

    store, mid, org = ctx
    store.block_mailbox_epoch(store.get_mailbox(mid), observed="222", reason="uidvalidity_changed")
    config = load_config({**BASE_ENV, "DATA_DIR": str(store.db_path.parent)})

    class Probe:
        epoch = "333"
        next_uid = 51
        calls = []
        hook = None

        def __init__(self, **kw):
            pass

        def connect(self):
            self.calls.append("connect")

        def read_activation_boundary(self):
            self.calls.append("examine")
            if type(self).hook:
                type(self).hook()
            return self.epoch, self.next_uid

        def close(self):
            self.calls.append("logout")

    monkeypatch.setattr("papra_suite.mailbox_ops.MailboxSession", Probe)
    return store, config, mid, org, Probe


@pytest.mark.parametrize(
    "scope", [{"skip_existing": True}, {"from_uid": 0}, {"from_uid": 20}, {"from_uid": 50}]
)
@pytest.mark.parametrize("paused", [False, True])
def test_recovery_fresh_confirmation_and_explicit_scope_preserves_evidence(recovery, scope, paused):
    from papra_suite.mailbox_ops import recover_mailbox

    store, config, mid, _, probe = recovery
    store._conn.execute(
        "UPDATE mailboxes SET operator_paused=?, activated_at='original', "
        "activation_uidvalidity='111', activation_uid_next=40 WHERE id=?",
        (int(paused), mid),
    )
    store._conn.commit()
    before = store.get_mailbox(mid)
    assert recover_mailbox(config, mid, confirmed_epoch="222", **scope) == {
        "error": "uidvalidity_confirmation_mismatch"
    }
    assert store.get_mailbox(mid) == before
    result = recover_mailbox(config, mid, confirmed_epoch="333", **scope)
    assert result == {
        "mailbox_id": mid,
        "state": "paused" if paused else "recovered",
        "polling": "paused" if paused else "next_serve_start",
    }
    row = store.get_mailbox(mid)
    assert row.uidvalidity == "333" and row.last_seen_uid == scope.get("from_uid", 50)
    assert row.enabled is (not paused) and row.operator_paused is paused
    assert row.epoch_block_reason is row.epoch_block_observed is row.epoch_blocked_at is None
    for field in (
        "activated_at",
        "activation_uidvalidity",
        "activation_uid_next",
        "last_poll_at",
        "last_success_at",
        "last_poll_succeeded",
        "last_error",
        "consecutive_failures",
    ):
        assert getattr(row, field) == getattr(before, field)
    assert probe.calls == ["connect", "examine", "logout"] * 2
    probe.calls.clear()
    assert recover_mailbox(config, mid, confirmed_epoch="333", **scope) == {
        "error": "mailbox_not_epoch_blocked"
    }
    assert probe.calls == []


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"from_uid": -1},
        {"from_uid": 51},
        {"from_uid": True},
        {"from_uid": 0, "skip_existing": True},
    ],
)
def test_recovery_scope_refused_without_db_changes(recovery, kwargs):
    from papra_suite.mailbox_ops import recover_mailbox

    store, config, mid, _, _ = recovery
    before = store.get_mailbox(mid)
    assert (
        recover_mailbox(config, mid, confirmed_epoch="333", **kwargs)["error"]
        == "invalid_recovery_scope"
    )
    assert store.get_mailbox(mid) == before


def test_recovery_lock_and_cas(recovery, monkeypatch):
    from papra_suite.instance_lock import instance_lock
    from papra_suite.mailbox_ops import recover_mailbox

    store, config, mid, _, probe = recovery
    with instance_lock(config.data_dir):
        assert recover_mailbox(config, mid, confirmed_epoch="333", skip_existing=True) == {
            "error": "serve_running"
        }
    assert probe.calls == []
    saved = []

    def concurrent():
        store._conn.execute("UPDATE mailboxes SET password='changed' WHERE id=?", (mid,))
        store._conn.commit()
        saved.append(store.get_mailbox(mid))

    probe.hook = concurrent
    assert recover_mailbox(config, mid, confirmed_epoch="333", skip_existing=True) == {
        "error": "recovery_snapshot_changed"
    }
    assert store.get_mailbox(mid) == saved[0]
    assert probe.calls[-1] == "logout"


def test_replay_cli_unconfirmed_before_writable_open(ctx, monkeypatch, capsys):
    from papra_suite.__main__ import main
    from tests.test_main import _replay_env

    store, mid, _ = ctx
    _replay_env(monkeypatch, store.db_path.parent, capsys)
    monkeypatch.setattr(
        "papra_suite.store.Store.__init__", lambda *a, **kw: pytest.fail("no Store open")
    )
    monkeypatch.setattr("sys.argv", ["papra-suite", "replay", "--mailbox-id", mid])
    assert main() == 2
    assert "--confirm-replay" in capsys.readouterr().err


def test_replay_cli_lock_before_writable_open(ctx, monkeypatch, capsys):
    from papra_suite.__main__ import main
    from papra_suite.instance_lock import instance_lock
    from tests.test_main import _replay_env

    store, mid, _ = ctx
    _replay_env(monkeypatch, store.db_path.parent, capsys)
    monkeypatch.setattr(
        "sys.argv", ["papra-suite", "replay", "--mailbox-id", mid, "--confirm-replay"]
    )
    with instance_lock(store.db_path.parent):
        assert main() == 2
    assert "serve_running" in capsys.readouterr().err


@pytest.mark.parametrize(
    "payload",
    [
        None,
        [],
        [None],
        [b""],
        [b"0"],
        [b"01"],
        [b"junk 111"],
        [b"UIDVALIDITY junk 111"],
        [b"111\r\n"],
        [b"4294967296"],
        [b"111", b"222"],
        ["111"],
        [b"\xff"],
    ],
)
async def test_real_session_invalid_metadata_blocks_before_uid(ctx, monkeypatch, payload):
    store, mid, org = ctx

    class Wire:
        def login(self, *args):
            pass

        def select(self, *args):
            return "OK", [b"1"]

        def response(self, name):
            return name, payload

        def uid(self, *args):
            pytest.fail("no UID operations")

        def logout(self):
            pass

    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4_SSL", lambda *a, **kw: Wire())
    row = store.get_mailbox(mid)
    result = await poll_mailbox_once(store, StubClient(), row, org, allowlist=ALLOW)
    assert result.error == "uidvalidity_invalid" and result.ingestion_paused
    assert store.get_mailbox(mid).epoch_block_reason == "uidvalidity_invalid"


async def test_block_persistence_failure_still_never_fetches(ctx, monkeypatch):
    store, mid, org = ctx
    before = store.get_mailbox(mid)
    session = FakeSession(uidvalidity="222")
    session.fetch_since = lambda *a: pytest.fail("no fetch on failed block write")
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)

    def fail(*a, **kw):
        raise OSError("private-response")

    monkeypatch.setattr(store, "block_mailbox_epoch", fail)
    result = await poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW)
    assert result.error == "uidvalidity_changed" and result.ingestion_paused
    row = store.get_mailbox(mid)
    assert row.epoch_verification_token
    assert replace(row, epoch_verification_token=None) == before
    assert session.closed


@pytest.mark.parametrize("old_schema", [False, True])
def test_replay_dryrun_readonly_no_database_bytes_or_journal_change(tmp_path, old_schema):
    from papra_suite.config import load_config
    from papra_suite.replay_cli import replay_mailbox
    from tests.test_config import BASE_ENV
    from tests.test_store_migrations import build_store_at_version

    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    path = tmp_path / "state.db"
    if old_schema:
        build_store_at_version(path, 8)
    store = Store(path)
    if not old_schema:
        store.migrate()
    oid = store.create_org(papra_org_id="remote", name="Org")
    mid = store.create_mailbox(
        org_id=oid,
        host="private-host",
        port=993,
        username="private-user",
        password="private-password",
    )
    store.close()
    import sqlite3

    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    result = replay_mailbox(config, mid, dry_run=True)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before
    if old_schema:
        assert result == {"error": "mailbox_schema_needs_migration"}
    else:
        assert result["dry_run"] is True
    assert "private" not in str(result)


@pytest.mark.parametrize("format_json", [False, True])
def test_recovery_cli_secret_reflection_fixed_failure(ctx, monkeypatch, capsys, format_json):
    from papra_suite.config import load_config
    from tests.test_config import BASE_ENV
    from tests.test_mailbox_onboarding import cli

    store, mid, _ = ctx
    config = load_config({**BASE_ENV, "DATA_DIR": str(store.db_path.parent)})
    store.block_mailbox_epoch(store.get_mailbox(mid), observed=None, reason="uidvalidity_invalid")
    canaries = [
        config.papra_api_key,
        config.llm_api_key,
        config.admin_password,
        "mailbox-canary-private",
    ]
    store._conn.execute("UPDATE mailboxes SET password=? WHERE id=?", (canaries[-1], mid))
    store._conn.commit()
    before = store.get_mailbox(mid)

    class Wire:
        def __init__(self, **kw):
            pass

        def connect(self):
            pass

        def read_activation_boundary(self):
            raise ValueError(" ".join(canaries))

        def close(self):
            pass

    monkeypatch.setattr("papra_suite.mailbox_ops.MailboxSession", Wire)
    command = ["recover", mid, "--confirm-uidvalidity", "333", "--skip-existing"]
    if format_json:
        command.append("--json")
    assert cli(config, *command) == 2
    captured = capsys.readouterr()
    assert not any(secret in captured.out + captured.err for secret in canaries)
    assert "recovery_snapshot_failed" in captured.out
    assert store.get_mailbox(mid) == before


async def test_recovery_explicit_new_epoch_history_accepts_old_date(recovery, monkeypatch):
    from papra_suite.mailbox_ops import recover_mailbox

    store, config, mid, org, _ = recovery
    before = store.get_mailbox(mid)
    assert recover_mailbox(config, mid, confirmed_epoch="333", from_uid=0)["state"] == "recovered"
    # UID scope, not message Date, is the operator's explicit history choice.
    raw = build_raw().replace(b"Subject:", b"Date: Mon, 01 Jan 2001 00:00:00 +0000\r\nSubject:")
    session = FakeSession(uidvalidity="333", raws=[(1, raw)])
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    result = await poll_mailbox_once(
        store, StubClient(), store.get_mailbox(mid), org, allowlist=ALLOW
    )
    assert result.documents_uploaded == 1 and result.error is None
    row = store.get_mailbox(mid)
    assert row.last_seen_uid == 1 and row.last_poll_succeeded is True
    assert row.last_success_at and row.activated_at == before.activated_at


def test_recovery_sqlite_abort_keeps_full_snapshot(recovery):
    from papra_suite.mailbox_ops import recover_mailbox

    store, config, mid, _, _ = recovery
    before = store.get_mailbox(mid)
    store._conn.execute(
        "CREATE TRIGGER abort_recovery BEFORE UPDATE OF uidvalidity ON mailboxes "
        "BEGIN SELECT RAISE(ABORT, 'no commit'); END"
    )
    store._conn.commit()
    assert recover_mailbox(config, mid, confirmed_epoch="333", skip_existing=True) == {
        "error": "recovery_snapshot_failed"
    }
    assert store.get_mailbox(mid) == before


@pytest.mark.parametrize("response", [None, (), ([], [b"111"]), ("UIDVALIDITY", [b"111"], "extra")])
async def test_malformed_response_envelope_is_persisted_invalid_epoch(ctx, monkeypatch, response):
    from papra_suite.mail import MailboxSession

    store, mid, org = ctx

    class Wire:
        def select(self, *a):
            return "OK", []

        def response(self, *a):
            return response

        def logout(self):
            pass

    session = MailboxSession(host="imap", port=993, username="u", password="p", ssl_mode="ssl")
    session._imap = Wire()
    session.connect = lambda: None
    session.fetch_since = lambda *a: pytest.fail("no fetch")
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    result = await poll_mailbox_once(
        store, StubClient(), store.get_mailbox(mid), org, allowlist=ALLOW
    )
    assert result.error == "uidvalidity_invalid" and result.ingestion_paused
    assert store.get_mailbox(mid).epoch_block_reason == "uidvalidity_invalid"


async def test_pipeline_guard_even_inconsistent_enabled_bit(ctx, monkeypatch):
    from papra_suite.pipeline import _poll_loop

    store, mid, _ = ctx
    store.block_mailbox_epoch(store.get_mailbox(mid), observed="222", reason="uidvalidity_changed")
    store._conn.execute("UPDATE mailboxes SET enabled=1 WHERE id=?", (mid,))
    store._conn.commit()
    monkeypatch.setattr(
        "papra_suite.mail.poll_mailbox_once",
        lambda *a, **kw: pytest.fail("pipeline must not poll blocked rows"),
    )
    await _poll_loop(store, None, store.get_mailbox(mid), allowlist=ALLOW)


def test_migration_009_preserves_full_legacy_snapshot_and_rolls_back(tmp_path, monkeypatch):
    import papra_suite.store as module
    from tests.test_store_migrations import build_store_at_version

    path = build_store_at_version(tmp_path / "state.db", 8)
    store = Store(path)
    try:
        oid = store.create_org(papra_org_id="remote", name="Org")
        mid = store.create_mailbox(org_id=oid, host="imap", port=993, username="u", password="p")
        store._conn.execute(
            "UPDATE mailboxes SET uidvalidity='v1', last_seen_uid=42, "
            "activated_at='original', activation_uidvalidity='v1', "
            "activation_uid_next=40, last_success_at='success', "
            "last_poll_at='attempt', last_poll_succeeded=0, "
            "operator_paused=1, enabled=0, last_error='original failure' WHERE id=?",
            (mid,),
        )
        store._conn.commit()
        before = dict(store._conn.execute("SELECT * FROM mailboxes").fetchone())
        real = module.MIGRATIONS[8]

        def fail(conn):
            real(conn)
            raise RuntimeError("after epoch columns")

        monkeypatch.setattr(module, "MIGRATIONS", [*module.MIGRATIONS[:8], fail])
        with pytest.raises(RuntimeError, match="after epoch columns"):
            store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 8
        assert dict(store._conn.execute("SELECT * FROM mailboxes").fetchone()) == before
        monkeypatch.setattr(module, "MIGRATIONS", [*module.MIGRATIONS[:8], real])
        store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 9
        after = dict(store._conn.execute("SELECT * FROM mailboxes").fetchone())
        for name in ("epoch_block_reason", "epoch_block_observed", "epoch_blocked_at",
                     "epoch_verification_token"):
            assert after.pop(name) is None
        assert after == before
        assert store.get_mailbox(mid).uidvalidity == "v1"
    finally:
        store.close()


@pytest.mark.parametrize("format_json", [False, True])
def test_epoch_health_priority_and_all_new_fields_redacted(ctx, capsys, format_json):
    from argparse import Namespace

    from papra_suite.config import load_config
    from papra_suite.mailbox_health import mailbox_status
    from papra_suite.mailboxes_cli import run_mailboxes
    from tests.test_config import BASE_ENV

    store, mid, _ = ctx
    config = load_config({**BASE_ENV, "DATA_DIR": str(store.db_path.parent)})
    secret = config.papra_api_key
    store._conn.execute(
        "UPDATE mailboxes SET epoch_block_reason=?, epoch_block_observed=?, "
        "epoch_blocked_at=?, operator_paused=1, enabled=1 WHERE id=?",
        (secret + "!" * 600, secret, secret, mid),
    )
    store._conn.commit()
    row = mailbox_status(store, config)["mailboxes"][0]
    assert row["state"] == "epoch_blocked"
    assert secret not in str(row)
    assert len(row["epoch_block_reason"]) <= 300
    assert run_mailboxes(config, Namespace(mailboxes_command="status", json=format_json)) == 0
    captured = capsys.readouterr()
    assert secret not in captured.out + captured.err
    assert "epoch_blocked" in captured.out


def test_reset_write_guard_cannot_rewind_or_reenable_concurrent_block(ctx):
    store, mid, _ = ctx
    other = Store(store.db_path)
    blocked = []

    def concurrent(sql):
        if sql.startswith("UPDATE mailboxes SET last_seen_uid"):
            other.block_mailbox_epoch(
                other.get_mailbox(mid), observed="222", reason="uidvalidity_changed"
            )
            blocked.append(other.get_mailbox(mid))

    store._conn.set_trace_callback(concurrent)
    try:
        with pytest.raises(ValueError, match="mailbox_changed|epoch_recovery_required"):
            store.reset_mailbox_cursor(mid, confirmed=True)
        assert blocked and store.get_mailbox(mid) == blocked[0]
    finally:
        store._conn.set_trace_callback(None)
        other.close()


@pytest.mark.parametrize("scope", [[], ["--skip-existing", "--from-uid", "0"]])
def test_recovery_cli_requires_exactly_one_scope_before_open(ctx, monkeypatch, scope):
    from papra_suite.__main__ import main
    from tests.test_main import _replay_env

    store, mid, _ = ctx
    _replay_env(monkeypatch, store.db_path.parent, None)
    monkeypatch.setattr(
        "papra_suite.store.Store.__init__",
        lambda *a, **kw: pytest.fail("no Store open for invalid CLI scope"),
    )
    monkeypatch.setattr(
        "sys.argv",
        ["papra-suite", "mailboxes", "recover", mid, "--confirm-uidvalidity", "333", *scope],
    )
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2

@pytest.mark.parametrize("delete", [False, True])
@pytest.mark.parametrize("epoch", ["111", "222"])
@pytest.mark.parametrize("cursor", [None, 1])
async def test_stale_caller_uses_persisted_boundary(ctx, monkeypatch, delete, epoch, cursor):
    store, mid, org = ctx
    store._conn.execute("UPDATE mailboxes SET delete_after_download=? WHERE id=?", (delete, mid))
    store._conn.commit()
    current = store.get_mailbox(mid)
    stale = replace(current, uidvalidity=None, last_seen_uid=cursor)
    session = FakeSession(uidvalidity=epoch, raws=[(1, build_raw())])
    cursors = []
    original = session.fetch_since
    session.fetch_since = lambda cursor, *a: (cursors.append(cursor), original(cursor, *a))[1]
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    client = StubClient()
    result = await poll_mailbox_once(store, client, stale, org, allowlist=ALLOW)
    assert client.uploads == [] and store.list_jobs() == []
    assert session.seen == session.deleted == session.raws_read == session.header_checked == []
    assert result.messages_scanned == result.documents_uploaded == 0
    assert cursors == ([42] if epoch == "111" else [])
    assert result.ingestion_paused == (epoch == "222")


@pytest.mark.parametrize("failure", ["false", "exception"])
async def test_failed_block_write_leaves_durable_interlock(ctx, monkeypatch, failure):
    store, mid, org = ctx
    before = store.get_mailbox(mid)
    session = FakeSession(uidvalidity="222")
    session.fetch_since = lambda *a: pytest.fail("hazard must not fetch")
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    def fail(*a, **kw):
        if failure == "exception":
            raise OSError("db write failed")
        return False
    monkeypatch.setattr(store, "block_mailbox_epoch", fail)
    result = await poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW)
    assert result.ingestion_paused
    row = store.get_mailbox(mid)
    assert row.epoch_verification_token
    assert row.epoch_block_reason is None
    assert row.last_poll_at == before.last_poll_at
    other = Store(store.db_path)
    try:
        session.uidvalidity = "111"
        session.connect = lambda: pytest.fail("restart must not connect")
        result = await poll_mailbox_once(other, StubClient(), before, org, allowlist=ALLOW)
        assert result.ingestion_paused
        assert other.list_mailboxes(enabled_only=True) == []
        assert other.get_mailbox(mid) == row
    finally:
        other.close()


@pytest.mark.parametrize("epoch", ["111", None])
@pytest.mark.parametrize("pending", [False, True])
def test_same_epoch_late_success_cannot_change_block(ctx, epoch, pending):
    store, mid, _ = ctx
    store._conn.execute("UPDATE mailboxes SET uidvalidity=? WHERE id=?", (epoch, mid))
    store._conn.commit()
    if pending:
        assert store.arm_mailbox_verification(store.get_mailbox(mid), "owner")
    assert store.block_mailbox_epoch(store.get_mailbox(mid), observed="222",
                                     reason="uidvalidity_changed")
    before = store.get_mailbox(mid)
    store.record_poll_success(mid, last_seen_uid=999, uidvalidity=epoch)
    assert store.get_mailbox(mid) == before

@pytest.mark.parametrize("problem", ["missing", "deleted", "org", "read_error", "paused"])
async def test_fresh_row_preflight_refuses_without_network(ctx, monkeypatch, problem):
    store, mid, org = ctx
    stale = store.get_mailbox(mid)
    if problem in {"missing", "deleted"}:
        store.delete_mailbox(mid)
    elif problem == "org":
        oid = store.create_org(papra_org_id="other", name="Other")
        store._conn.execute("UPDATE mailboxes SET org_id=? WHERE id=?", (oid, mid))
        store._conn.commit()
    elif problem == "paused":
        store._conn.execute("UPDATE mailboxes SET operator_paused=1 WHERE id=?", (mid,))
        store._conn.commit()
    else:
        def fail(*a):
            raise OSError("private database diagnostic")
        monkeypatch.setattr(store, "get_mailbox", fail)
    monkeypatch.setattr("papra_suite.mail.MailboxSession",
                        lambda **kw: pytest.fail("no IMAP construction"))
    result = await poll_mailbox_once(store, StubClient(), stale, org, allowlist=ALLOW)
    assert result.error or result.ingestion_paused
    assert result.messages_scanned == result.documents_uploaded == 0
    assert "private" not in (result.error or "")


@pytest.mark.parametrize("failure", ["false", "exception"])
async def test_preflight_write_failure_never_connects(ctx, monkeypatch, failure):
    store, mid, org = ctx
    before = store.get_mailbox(mid)
    def fail(*a):
        if failure == "exception":
            raise OSError("private write error")
        return False
    monkeypatch.setattr(store, "arm_mailbox_verification", fail)
    monkeypatch.setattr("papra_suite.mail.MailboxSession",
                        lambda **kw: pytest.fail("no network before committed arm"))
    result = await poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW)
    assert result.error and not result.ingestion_paused
    assert store.get_mailbox(mid) == before


@pytest.mark.parametrize("cleanup_fails", [False, True])
@pytest.mark.parametrize("stage", ["connect", "probe"])
async def test_connection_failure_cleans_only_owned_token(ctx, monkeypatch, cleanup_fails, stage):
    store, mid, org = ctx
    before = store.get_mailbox(mid)
    session = FakeSession(fail_on_connect=ConnectionError("offline"))
    if stage == "probe":
        session.fail_on_connect = None
        def probe_fail():
            raise ConnectionError("offline")
        session.select_inbox = probe_fail
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    if cleanup_fails:
        def fail(*a, **kw):
            raise OSError("write failed")
        monkeypatch.setattr(store, "finish_mailbox_verification", fail)
    result = await poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW)
    assert result.error == "offline" and session.closed
    row = store.get_mailbox(mid)
    assert bool(row.epoch_verification_token) == cleanup_fails
    if cleanup_fails:
        assert replace(row, epoch_verification_token=None) == before
    else:
        assert row.enabled and row.consecutive_failures == before.consecutive_failures + 1
        session.fail_on_connect = None
        session.select_inbox = lambda: "111"
        result = await poll_mailbox_once(store, StubClient(), row, org, allowlist=ALLOW)
        assert result.error is None
        assert store.get_mailbox(mid).last_poll_succeeded is True


@pytest.mark.parametrize("column,value", [("last_seen_uid", 43), ("host", "new-host")])
@pytest.mark.parametrize("observed", ["111", "222"])
async def test_intervening_change_retains_new_row_and_pending(
    ctx, monkeypatch, column, value, observed
):
    store, mid, org = ctx
    snapshots = []
    session = FakeSession(uidvalidity=observed)
    def select():
        store._conn.execute(f"UPDATE mailboxes SET {column}=? WHERE id=?", (value, mid))
        store._conn.commit()
        snapshots.append(store.get_mailbox(mid))
        return observed
    session.select_inbox = select
    session.fetch_since = lambda *a: pytest.fail("no fetch after changed snapshot")
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    result = await poll_mailbox_once(
        store, StubClient(), store.get_mailbox(mid), org, allowlist=ALLOW
    )
    assert result.ingestion_paused
    assert snapshots[0].epoch_verification_token
    assert store.get_mailbox(mid) == snapshots[0]


async def test_real_loop_block_write_failure_never_autoheals(ctx, monkeypatch):
    from papra_suite.pipeline import _poll_loop
    store, mid, _ = ctx
    session = FakeSession(uidvalidity="222")
    connections = []
    session.connect = lambda: connections.append(True)
    session.fetch_since = lambda *a: pytest.fail("never fetch after failed block")
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    monkeypatch.setattr(store, "block_mailbox_epoch", lambda *a, **kw: False)
    async def sleep(_):
        session.uidvalidity = "111"
    monkeypatch.setattr("papra_suite.pipeline.asyncio.sleep", sleep)
    await _poll_loop(store, StubClient(), store.get_mailbox(mid), allowlist=ALLOW)
    assert connections == [True]
    assert store.get_mailbox(mid).epoch_verification_token
    assert store.get_mailbox(mid).epoch_block_reason is None


def test_pending_owner_success_failure_replay_and_health(ctx):
    from papra_suite.mailbox_health import _poll_state
    store, mid, _ = ctx
    before = store.get_mailbox(mid)
    assert store.arm_mailbox_verification(before, "owner")
    pending = store.get_mailbox(mid)
    assert replace(pending, epoch_verification_token=None) == before
    assert not store.arm_mailbox_verification(pending, "competitor")
    assert not store.finish_mailbox_verification(replace(pending, epoch_verification_token="other"),
                                               observed="111")
    assert not store.finish_mailbox_verification(before, observed="111")
    store.record_poll_success(mid, last_seen_uid=999, uidvalidity="111")
    assert store.get_mailbox(mid) == pending
    assert _poll_state(pending) == "epoch_verification_pending_or_interrupted"
    with pytest.raises(ValueError, match="epoch_recovery_required"):
        store.reset_mailbox_cursor(mid, confirmed=True)
    store.record_poll_failure(mid, "ordinary")
    row = store.get_mailbox(mid)
    assert not row.enabled and row.epoch_verification_token == "owner"
    assert row.last_seen_uid == before.last_seen_uid


@pytest.mark.parametrize("epoch", ["111", None])
async def test_happy_verification_does_not_fabricate_poll_evidence(ctx, monkeypatch, epoch):
    store, mid, org = ctx
    store._conn.execute("UPDATE mailboxes SET uidvalidity=? WHERE id=?", (epoch, mid))
    store._conn.commit()
    before = store.get_mailbox(mid)
    session = FakeSession(uidvalidity="111")
    def select():
        row = store.get_mailbox(mid)
        assert row.epoch_verification_token
        assert replace(row, epoch_verification_token=None) == before
        return "111"
    original = session.fetch_since
    def fetch(*a):
        row = store.get_mailbox(mid)
        assert row.epoch_verification_token is None and row.uidvalidity == "111"
        assert row.epoch_block_reason is None
        assert row.last_poll_at == before.last_poll_at
        assert row.last_success_at == before.last_success_at
        return original(*a)
    session.select_inbox = select
    session.fetch_since = fetch
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    result = await poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW)
    assert result.error is None and not result.ingestion_paused
    assert store.get_mailbox(mid).last_poll_succeeded is True


@pytest.mark.parametrize("paused", [False, True])
def test_orphan_pending_recovery_requires_fresh_confirmation_and_scope(recovery, paused):
    from papra_suite.mailbox_ops import recover_mailbox
    store, config, mid, _, _ = recovery
    store._conn.execute(
        "UPDATE mailboxes SET epoch_block_reason=NULL, epoch_block_observed=NULL, "
        "epoch_blocked_at=NULL, epoch_verification_token='orphan', operator_paused=? WHERE id=?",
        (paused, mid))
    store._conn.commit()
    before = store.get_mailbox(mid)
    assert recover_mailbox(config, mid, confirmed_epoch="333") == {
        "error": "invalid_recovery_scope"}
    assert recover_mailbox(config, mid, confirmed_epoch="111", skip_existing=True) == {
        "error": "uidvalidity_confirmation_mismatch"}
    assert store.get_mailbox(mid) == before
    result = recover_mailbox(config, mid, confirmed_epoch="333", skip_existing=True)
    assert result["state"] == ("paused" if paused else "recovered")
    row = store.get_mailbox(mid)
    assert row.epoch_verification_token is None and row.epoch_block_reason is None
    assert row.uidvalidity == "333" and row.last_seen_uid == 50
    for field in ("operator_paused", "last_success_at", "last_poll_at", "last_poll_succeeded",
                  "activated_at", "activation_uidvalidity", "activation_uid_next"):
        assert getattr(row, field) == getattr(before, field)

async def test_concurrent_direct_poll_refuses_active_owner_pending(ctx, monkeypatch):
    import asyncio
    import threading

    store, mid, org = ctx
    before = store.get_mailbox(mid)
    entered = threading.Event()
    release = threading.Event()
    session = FakeSession(uidvalidity="111")
    def connect():
        entered.set()
        assert release.wait(5)
    session.connect = connect
    creations = []
    def construct(**kw):
        creations.append(kw)
        return session
    monkeypatch.setattr("papra_suite.mail.MailboxSession", construct)
    task = asyncio.create_task(poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW))
    other = Store(store.db_path)
    try:
        assert await asyncio.to_thread(entered.wait, 5)
        pending = other.get_mailbox(mid)
        result = await poll_mailbox_once(other, StubClient(), before, org, allowlist=ALLOW)
        assert result.ingestion_paused and result.error == "epoch_verification_interrupted"
        assert len(creations) == 1 and other.get_mailbox(mid) == pending
    finally:
        release.set()
        result = await task
        other.close()
    assert result.error is None
    assert store.get_mailbox(mid).epoch_verification_token is None


async def test_fresh_configuration_password_registered_before_connect(ctx, monkeypatch):
    from papra_suite.logging_setup import SECRET_REGISTRY
    store, mid, org = ctx
    stale = store.get_mailbox(mid)
    store._conn.execute("UPDATE mailboxes SET host='fresh', password='fresh-secret' WHERE id=?",
                        (mid,))
    store._conn.commit()
    session = FakeSession()
    def construct(**kw):
        assert kw["host"] == "fresh" and kw["password"] == "fresh-secret"
        assert "fresh-secret" not in SECRET_REGISTRY.redact("fresh-secret")
        return session
    monkeypatch.setattr("papra_suite.mail.MailboxSession", construct)
    result = await poll_mailbox_once(store, StubClient(), stale, org, allowlist=ALLOW)
    assert result.error is None

@pytest.mark.parametrize("failure", ["false", "exception"])
async def test_validation_commit_failure_keeps_pending_without_poll_evidence(
    ctx, monkeypatch, failure
):
    store, mid, org = ctx
    before = store.get_mailbox(mid)
    session = FakeSession()
    session.fetch_since = lambda *a: pytest.fail("no fetch before committed validation")
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    def fail(*a, **kw):
        if failure == "exception":
            raise OSError("private commit diagnostic")
        return False
    monkeypatch.setattr(store, "finish_mailbox_verification", fail)
    result = await poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW)
    assert result.ingestion_paused and result.error == "epoch_verification_commit_failed"
    row = store.get_mailbox(mid)
    assert row.epoch_verification_token
    assert replace(row, epoch_verification_token=None) == before
    assert session.closed


@pytest.mark.parametrize("stage", ["connect", "select_inbox"])
async def test_cancelled_during_verification_releases_token_and_closes_session(
    ctx, monkeypatch, stage
):
    import asyncio
    import threading

    store, mid, org = ctx
    before = store.get_mailbox(mid)
    entered = threading.Event()
    release = threading.Event()
    session = FakeSession(uidvalidity="111")

    def block():
        entered.set()
        release.wait(5)
        if stage == "select_inbox":
            return "111"

    setattr(session, stage, block)
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
    task = asyncio.create_task(poll_mailbox_once(store, StubClient(), before, org, allowlist=ALLOW))
    try:
        assert await asyncio.to_thread(entered.wait, 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()

    assert session.closed
    row = store.get_mailbox(mid)
    assert row.epoch_verification_token is None
    assert row.epoch_block_reason is None

    # Mailbox remains pollable on restart
    fresh_session = FakeSession(uidvalidity="111")
    monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: fresh_session)
    result = await poll_mailbox_once(store, StubClient(), row, org, allowlist=ALLOW)
    assert result.error is None
    assert not result.ingestion_paused

