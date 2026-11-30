"""Credential-free persisted IMAP poll evidence for CLI and future dashboard readers.

No liveness or staleness SLA is inferred, and a successful IMAP poll is not proof
of end-to-end ingestion. Invocation configuration is not daemon configuration.
"""
import sqlite3
from dataclasses import fields

from papra_suite.logging_setup import SecretRegistry
from papra_suite.store import Mailbox, Store, sanitize_event_text

# Explicit allow-list, never asdict(Mailbox): adding a model field cannot export it.
_FIELDS = ("id", "org_id", "host", "username", "enabled", "poll_interval_s",
           "last_poll_at", "last_success_at", "consecutive_failures", "last_error",
           "epoch_block_reason", "epoch_block_observed", "epoch_blocked_at")


def _poll_state(mailbox) -> str:
    if mailbox.epoch_block_reason:
        return "epoch_blocked"
    if mailbox.epoch_verification_token:
        return "epoch_verification_pending_or_interrupted"
    if mailbox.operator_paused:
        return "paused"
    if not mailbox.enabled:
        return "disabled_after_failures" if mailbox.consecutive_failures >= 3 else "paused"
    if mailbox.last_poll_succeeded is False:
        return "failing"
    if mailbox.last_poll_succeeded is True:
        return "healthy"
    return "unknownhistorical" if mailbox.last_poll_at else "never_polled"


def unavailable_status(reason: str) -> dict:
    """Reason must be a fixed description or exception class, never exception text."""
    return {"scope": "imap_poll_only", "configuration": "unavailable",
            "unavailable": reason, "mailboxes": None}


def mailbox_status(store: Store, config) -> dict:
    """Read all credentials internally for redaction; return only safe evidence.

    Uses a local central-registry instance, independent of poll/logging startup.
    Register *all* mailbox secrets before projecting even the first legacy error.
    Redaction precedes sanitization/bounding to avoid exposing secret prefixes.
    """
    try:
        if not {field.name for field in fields(Mailbox)} <= set(store.table_columns("mailboxes")):
            return unavailable_status("mailbox schema needs `papra-suite check` migration")
        mailboxes = store.list_mailboxes()
    except sqlite3.Error as error:
        return unavailable_status(type(error).__name__)
    registry = SecretRegistry()
    for secret in (config.papra_api_key, config.llm_api_key, config.admin_password):
        registry.add(secret)
    for mailbox in mailboxes:
        registry.add(mailbox.password)

    def safe(value, *, limit=300):
        if not isinstance(value, str):
            return value
        return sanitize_event_text(registry.redact(value), limit=limit)

    rows = []
    for mailbox in mailboxes:
        row = {name: safe(getattr(mailbox, name)) for name in _FIELDS
               if name != "last_error"}
        # A legacy diagnostic may already contain only part of a secret. Never
        # normalize it into view or guess arbitrary credential prefixes.
        if mailbox.last_error is not None and len(mailbox.last_error) >= 500:
            row["last_error"] = "stored diagnostic may be truncated; details withheld"
        else:
            row["last_error"] = safe(mailbox.last_error)
        row["state"] = _poll_state(mailbox)
        rows.append(row)
    return {"scope": "imap_poll_only",
            "configuration": "configured" if rows else "not_configured",
            "invocation_config": {"allowlist_paused": config.allowed_senders.paused,
                                  "daemon_config_verified": False},
            "mailboxes": rows}
