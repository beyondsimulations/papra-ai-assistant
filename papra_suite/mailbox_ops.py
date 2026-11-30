"""Application operations shared by mailbox CLI and future dashboard.

Onboarding checks Papra metadata access, never IMAP or document bodies. It creates
only paused rows; connection testing is separate and never writes poll evidence.
"""
import unicodedata

from papra_suite.instance_lock import InstanceLockBusy, InstanceLockError, instance_lock
from papra_suite.logging_setup import SECRET_REGISTRY, register_config_secrets
from papra_suite.mail import MailboxSession, has_credential_delimiter
from papra_suite.papra_client import PapraClient
from papra_suite.store import VALID_SSL_MODES, Store, mailbox_activation_eligible
from papra_suite.untrusted_text import UNSAFE_CATEGORIES


class OnboardingError(Exception):
    """Fixed public failure codes only, never upstream diagnostic strings."""


def register_secrets(store: Store, config, password: str | None = None) -> None:
    register_config_secrets(config)
    SECRET_REGISTRY.add(password)
    for mailbox in store.list_mailboxes():
        SECRET_REGISTRY.add(mailbox.password)


def _text(value) -> bool:
    return (isinstance(value, str) and bool(value.strip())
            and not any(unicodedata.category(c) in UNSAFE_CATEGORIES for c in value))


def resolve_organisation(store: Store, papra_org_id: str, name: str | None):
    """Validate the path segment and resolve a mapping without silently renaming."""
    if (not _text(papra_org_id) or papra_org_id in {".", ".."}
            or any(c in papra_org_id for c in "/?#%\\")):
        raise OnboardingError("invalid_organisation_id")
    org = store.get_org_by_papra_id(papra_org_id)
    if org is None and not _text(name):
        raise OnboardingError("organisation_name_required")
    if name is not None and (not _text(name) or (org is not None and org.name != name)):
        raise OnboardingError("organisation_name_conflict")
    return org


async def check_organisation_access(config, papra_org_id: str) -> None:
    """Read one existing listing page; never create remote orgs or fetch bodies."""
    try:
        async with PapraClient(config.papra_base_url, config.papra_api_key) as client:
            documents, total = await client.list_documents(papra_org_id, page_size=1)
            if (not isinstance(documents, list) or len(documents) > 1
                    or any(not isinstance(doc, dict) for doc in documents)
                    or (total is not None and (type(total) is not int or total < 0))):
                raise ValueError("invalid listing")
    except Exception:
        raise OnboardingError("organisation_access_failed") from None


async def onboard_mailbox(store: Store, config, *, host: str, port: int,
                          username: str, password: str, ssl_mode: str = "ssl",
                          poll_interval_s: int = 300, org_id: str | None = None,
                          papra_org_id: str | None = None,
                          org_name: str | None = None) -> str:
    register_secrets(store, config, password)
    if (not _text(host) or not _text(username)
            or not isinstance(password, str) or not password
            or has_credential_delimiter(password)
            or type(port) is not int or not 1 <= port <= 65535
            or type(poll_interval_s) is not int or poll_interval_s <= 0
            or ssl_mode not in VALID_SSL_MODES):
        raise OnboardingError("invalid_mailbox_fields")
    if (org_id is None) == (papra_org_id is None):
        raise OnboardingError("invalid_organisation_assignment")
    if org_id is not None:
        if not _text(org_id) or org_name is not None:
            raise OnboardingError("invalid_organisation_assignment")
        org = store.get_org(org_id)
        if org is None:
            raise OnboardingError("unknown_local_organisation")
        papra_org_id = org.papra_org_id
    org = resolve_organisation(store, papra_org_id, org_name)
    await check_organisation_access(config, papra_org_id)
    # All validation/remote checks precede writes. A failed local mailbox insert
    # must not leave a new mapping behind; both INSERTs share one transaction.
    return store.create_onboarded_mailbox(
        papra_org_id=papra_org_id, org_name=org.name if org else org_name,
        host=host, port=port, username=username, password=password,
        ssl_mode=ssl_mode, poll_interval_s=poll_interval_s)


def test_mailbox_connection(store: Store, config, mailbox_id: str) -> dict:
    """Login + EXAMINE + logout; never poll, search, fetch, retire or persist."""
    register_secrets(store, config)
    mailbox = store.get_mailbox(mailbox_id)
    if mailbox is None:
        return {"ok": False, "error": "unknown_mailbox"}
    session = MailboxSession(host=mailbox.host, port=mailbox.port,
                             username=mailbox.username, password=mailbox.password,
                             ssl_mode=mailbox.ssl_mode)
    try:
        session.connect()
        session.probe_inbox_readonly()
        return {"ok": True, "scope": "imap_login_examine_only"}
    except Exception:
        return {"ok": False, "error": "imap_connection_failed"}
    finally:
        session.close()


def activate_mailbox(config, mailbox_id: str) -> dict:
    """Explicit offline operator action; lock before writable open/migration.

    Startup lists enabled mailboxes once. This does not schedule workers: the
    operator must start serve after activation. No implicit worker-context bypass.
    """
    register_config_secrets(config)
    try:
        if not config.data_dir.is_dir():
            return {"error": "activation_store_unavailable"}
        with instance_lock(config.data_dir):
            store = Store(config.data_dir / "state.db")
            try:
                store.migrate()
                register_secrets(store, config)
                mailbox = store.get_mailbox(mailbox_id)
                if mailbox is None:
                    return {"error": "unknown_mailbox"}
                if not mailbox_activation_eligible(mailbox):
                    return {"error": "mailbox_not_activatable"}
                session = MailboxSession(
                    host=mailbox.host, port=mailbox.port, username=mailbox.username,
                    password=mailbox.password, ssl_mode=mailbox.ssl_mode)
                try:
                    session.connect()
                    epoch, uid_next = session.read_activation_boundary()
                    if not store.activate_mailbox_boundary(
                            mailbox, uidvalidity=epoch, uid_next=uid_next):
                        return {"error": "mailbox_not_activatable"}
                    return {"mailbox_id": mailbox_id, "state": "activated",
                            "polling": "next_serve_start"}
                except Exception:
                    return {"error": "activation_snapshot_failed"}
                finally:
                    session.close()
            finally:
                store.close()
    except InstanceLockBusy:
        return {"error": "serve_running"}
    except InstanceLockError:
        return {"error": "activation_lock_unavailable"}
    except Exception:
        return {"error": "activation_store_unavailable"}


def recover_mailbox(config, mailbox_id: str, *, confirmed_epoch: str,
                     skip_existing: bool = False, from_uid: int | None = None) -> dict:
    """Offline epoch recovery: fresh EXAMINE, explicit scope, full-snapshot CAS."""
    from papra_suite.store import validate_uid_boundary

    register_config_secrets(config)
    try:
        validate_uid_boundary(confirmed_epoch, 1)
    except ValueError:
        return {"error": "invalid_uidvalidity_confirmation"}
    if (type(skip_existing) is not bool or skip_existing == (from_uid is not None)
            or (from_uid is not None and (type(from_uid) is not int or from_uid < 0))):
        return {"error": "invalid_recovery_scope"}
    try:
        if not config.data_dir.is_dir():
            return {"error": "recovery_store_unavailable"}
        with instance_lock(config.data_dir):
            store = Store(config.data_dir / "state.db")
            try:
                store.migrate()
                register_secrets(store, config)
                mailbox = store.get_mailbox(mailbox_id)
                if mailbox is None:
                    return {"error": "unknown_mailbox"}
                if mailbox.epoch_block_reason is None and mailbox.epoch_verification_token is None:
                    return {"error": "mailbox_not_epoch_blocked"}
                session = MailboxSession(host=mailbox.host, port=mailbox.port,
                                         username=mailbox.username, password=mailbox.password,
                                         ssl_mode=mailbox.ssl_mode)
                try:
                    session.connect()
                    epoch, uid_next = session.read_activation_boundary()
                    validate_uid_boundary(epoch, uid_next)
                    if epoch != confirmed_epoch:
                        return {"error": "uidvalidity_confirmation_mismatch"}
                    cursor = uid_next - 1 if skip_existing else from_uid
                    if cursor >= uid_next:
                        return {"error": "invalid_recovery_scope"}
                    if not store.recover_mailbox_epoch(mailbox, confirmed_epoch=epoch,
                                                       uid_next=uid_next, from_uid=cursor):
                        return {"error": "recovery_snapshot_changed"}
                    return {"mailbox_id": mailbox_id,
                            "state": "paused" if mailbox.operator_paused else "recovered",
                            "polling": "paused" if mailbox.operator_paused else "next_serve_start"}
                except Exception:
                    return {"error": "recovery_snapshot_failed"}
                finally:
                    session.close()
            finally:
                store.close()
    except InstanceLockBusy:
        return {"error": "serve_running"}
    except InstanceLockError:
        return {"error": "recovery_lock_unavailable"}
    except Exception:
        return {"error": "recovery_store_unavailable"}
