"""Explicit offline mailbox operations and nonmutating diagnostics."""
import asyncio
import getpass
import os
import sqlite3
import warnings

from papra_suite.mailbox_health import mailbox_status, unavailable_status
from papra_suite.store import Store


def add_subparser(sub) -> None:
    parser = sub.add_parser("mailboxes", help="inspect persisted IMAP poll status")
    commands = parser.add_subparsers(dest="mailboxes_command", required=True)
    status = commands.add_parser("status", help="read mailbox poll evidence without credentials")
    status.add_argument("--json", action="store_true",
                        help="emit one credential-free JSON document")

    add = commands.add_parser("add", help="validate Papra assignment and create paused mailbox")
    add.add_argument("--host", required=True)
    add.add_argument("--port", type=int, default=993)
    add.add_argument("--username", required=True)
    add.add_argument("--ssl-mode", default="ssl", help="ssl (default), starttls, or explicit plain")
    add.add_argument("--poll-interval-s", type=int, default=300)
    org = add.add_mutually_exclusive_group(required=True)
    org.add_argument("--org-id", help="existing local organisation ID")
    org.add_argument("--papra-org-id", help="existing remote Papra organisation ID")
    add.add_argument("--org-name", help="required for a new local mapping; never renames")
    add.add_argument("--password-env", help="read password from this environment variable")
    add.add_argument("--json", action="store_true")
    test = commands.add_parser("test", help="login and EXAMINE INBOX, without ingestion")
    test.add_argument("mailbox_id")
    test.add_argument("--json", action="store_true")
    activate = commands.add_parser("activate", help="snapshot UID boundary; serve must be stopped")
    activate.add_argument("mailbox_id")
    activate.add_argument("--json", action="store_true")
    recover = commands.add_parser(
        "recover", help="confirm a fresh epoch and scope; serve must be stopped")
    recover.add_argument("mailbox_id")
    recover.add_argument("--confirm-uidvalidity", required=True)
    scope = recover.add_mutually_exclusive_group(required=True)
    scope.add_argument("--skip-existing", action="store_true")
    scope.add_argument("--from-uid", type=int)
    recover.add_argument("--json", action="store_true")


def _run_operation(config, args) -> int:
    from papra_suite.__main__ import _dump_json
    from papra_suite.logging_setup import SECRET_REGISTRY, register_config_secrets
    from papra_suite.mail import has_credential_delimiter
    from papra_suite.mailbox_ops import (
        OnboardingError,
        activate_mailbox,
        onboard_mailbox,
        recover_mailbox,
        test_mailbox_connection,
    )

    register_config_secrets(config)
    store = None
    try:
        path = config.data_dir / "state.db"
        if args.mailboxes_command == "recover":
            payload = recover_mailbox(config, args.mailbox_id,
                                      confirmed_epoch=args.confirm_uidvalidity,
                                      skip_existing=args.skip_existing, from_uid=args.from_uid)
        elif args.mailboxes_command == "activate":
            payload = activate_mailbox(config, args.mailbox_id)
        elif args.mailboxes_command == "test":
            store = Store(path, read_only=True)
            payload = test_mailbox_connection(store, config, args.mailbox_id)
        else:
            if args.password_env is not None:
                password = os.environ.get(args.password_env)
            else:
                # getpass otherwise falls back to echoed stdin without a TTY.
                with warnings.catch_warnings():
                    warnings.simplefilter("error", getpass.GetPassWarning)
                    password = getpass.getpass("IMAP password: ")
            SECRET_REGISTRY.add(password)
            if not password:
                raise OnboardingError("password_unavailable")
            if has_credential_delimiter(password):
                raise OnboardingError("invalid_mailbox_fields")
            store = Store(path)
            store.migrate()
            mailbox_id = asyncio.run(onboard_mailbox(
                store, config, host=args.host, port=args.port, username=args.username,
                password=password, ssl_mode=args.ssl_mode, poll_interval_s=args.poll_interval_s,
                org_id=args.org_id, papra_org_id=args.papra_org_id, org_name=args.org_name))
            payload = {"mailbox_id": mailbox_id,
                       "org_id": store.get_mailbox(mailbox_id).org_id, "state": "paused"}
    except OnboardingError as error:
        payload = {"error": str(error)}
    except (EOFError, KeyboardInterrupt, getpass.GetPassWarning):
        payload = {"error": "password_unavailable"}
    except Exception:
        payload = {"error": "mailbox_operation_failed"}
    finally:
        if store is not None:
            store.close()
    if args.json:
        print(_dump_json(payload))
    else:
        print("\t".join(f"{key}={value}" for key, value in payload.items()))
    return 2 if "error" in payload else 0


def run_mailboxes(config, args) -> int:
    from papra_suite.__main__ import _dump_json, _render_event_value

    if args.mailboxes_command != "status":
        return _run_operation(config, args)
    path = config.data_dir / "state.db"
    store = None
    try:
        if not path.exists():
            payload = unavailable_status("no state store; run `papra-suite check` first")
        else:
            store = Store(path, read_only=True)
            payload = mailbox_status(store, config)
    except (sqlite3.Error, OSError) as error:
        payload = unavailable_status(type(error).__name__)
    finally:
        if store is not None:
            store.close()
    if args.json:
        print(_dump_json(payload))
    else:
        print("IMAP poll evidence only — not end-to-end ingestion health or daemon liveness")
        if payload["configuration"] == "unavailable":
            print(f"mailboxes: unavailable ({payload['unavailable']})")
        else:
            paused = payload["invocation_config"]["allowlist_paused"]
            print("invocation config: ingestion paused (empty allow-list)" if paused
                  else "invocation config: allow-list configured")
            print("invocation config is not proof of the running daemon's configuration")
            if not payload["mailboxes"]:
                print("mailboxes: not configured")
            for row in payload["mailboxes"]:
                print("\t".join(f"{name}={_render_event_value(value)}"
                                for name, value in row.items()))
    return 2 if payload["configuration"] == "unavailable" else 0
