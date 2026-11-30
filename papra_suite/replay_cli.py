"""Explicit offline replay, shared application operation and thin CLI output."""
import sys
from dataclasses import fields

from papra_suite.instance_lock import InstanceLockBusy, InstanceLockError, instance_lock
from papra_suite.logging_setup import register_config_secrets
from papra_suite.store import Mailbox, Store


def replay_mailbox(config, mailbox_id: str, *, from_uid: int | None = None,
                   confirmed: bool = False, dry_run: bool = False) -> dict:
    """Refuse unconfirmed mutation before opening SQLite, even for migration."""
    register_config_secrets(config)
    if not dry_run and confirmed is not True:
        return {"error": "replay requires --confirm-replay"}

    def apply(store):
        # A read-only preview cannot migrate old schemas or change journal mode.
        if not {field.name for field in fields(Mailbox)} <= set(store.table_columns('mailboxes')):
            return {"error": "mailbox_schema_needs_migration"}
        mailbox = store.get_mailbox(mailbox_id)
        if mailbox is None:
            return {"error": "unknown mailbox " + mailbox_id + "; known mailboxes: "
                    + (", ".join(m.id for m in store.list_mailboxes()) or "none")}
        if mailbox.epoch_block_reason is not None or mailbox.epoch_verification_token is not None:
            return {"error": "epoch_recovery_required"}
        if (from_uid is not None and (type(from_uid) is not int or from_uid < 0
                or (mailbox.last_seen_uid is not None and from_uid > mailbox.last_seen_uid))):
            return {"error": "invalid_replay_scope"}
        if not dry_run:
            store.reset_mailbox_cursor(mailbox_id, from_uid=from_uid, confirmed=confirmed)
        return {"previous": mailbox.last_seen_uid, "from_uid": from_uid,
                "paused": mailbox.operator_paused, "was_enabled": mailbox.enabled,
                "dry_run": dry_run}

    try:
        if dry_run:
            store = Store(config.data_dir / 'state.db', read_only=True)
            try:
                return apply(store)
            finally:
                store.close()
        if not config.data_dir.is_dir():
            return {"error": "replay_store_unavailable"}
        with instance_lock(config.data_dir):
            store = Store(config.data_dir / 'state.db')
            try:
                store.migrate()
                return apply(store)
            finally:
                store.close()
    except InstanceLockBusy:
        return {"error": "serve_running"}
    except InstanceLockError:
        return {"error": "replay_lock_unavailable"}
    except Exception:
        return {"error": "replay_store_unavailable"}


def run_replay(config, args) -> int:
    payload = replay_mailbox(config, args.mailbox_id, from_uid=args.from_uid,
                             confirmed=args.confirm_replay, dry_run=args.dry_run)
    if 'error' in payload:
        print('replay refused: ' + payload['error'], file=sys.stderr)
        return 2
    scope = f"mail after uid {args.from_uid}" if args.from_uid is not None else 'the whole mailbox'
    print(f"cursor is {payload['previous']}; replay would re-read {scope}")
    if args.dry_run:
        print('dry run: nothing changed')
        return 0
    print(f"cursor rewound from {payload['previous']} to {args.from_uid}; "
          'already-ingested documents are protected by content dedup')
    if payload['paused']:
        print('mailbox remains paused; replay did not activate it')
    else:
        if not payload['was_enabled']:
            print('mailbox was disabled by repeated poll failures and has been re-enabled')
        print('polling begins on the next serve start; serve must be started explicitly')
    return 0
