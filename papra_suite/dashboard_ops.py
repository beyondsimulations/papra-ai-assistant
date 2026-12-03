"""Slim Dashboard Part 2 helpers: Jobs & Conflicts and MCP operations & rendering."""

from __future__ import annotations

import html
import sqlite3
import threading
from typing import Any
from urllib.parse import quote

from papra_suite import indexing, mcp_server, mcp_tokens
from papra_suite.kreuzakt_client import KreuzaktError
from papra_suite.logging_setup import SECRET_REGISTRY, SecretRegistry
from papra_suite.papra_client import PapraError
from papra_suite.store import (
    JobAlreadyQueuedError,
    JobIsRunningError,
    JobNotFailedError,
    Store,
    sanitize_event_text,
)

# Serializes MCP token mint/revoke in-process without re-entering Store._lock.
_TOKEN_MUTATION_LOCK = threading.Lock()

PART2_FLASH_MESSAGES: dict[str, tuple[str, str]] = {
    "job_retried": ("ok", "Failed job reset to pending for retry."),
    "job_not_found": ("err", "Job not found."),
    "job_not_failed": ("err", "Only failed jobs can be retried."),
    "job_retry_conflict": (
        "err",
        "Retry refused: a live job for the same document and kind is already queued.",
    ),
    "conflict_kept_papra": ("ok", "Conflict resolved: Papra content kept and protected."),
    "conflict_replaced": (
        "ok",
        "Conflict resolved: Papra content replaced with Kreuzakt text.",
    ),
    "conflict_invalid": ("err", "Invalid conflict resolution request."),
    "confirm_required": ("err", "Action requires explicit confirmation."),
    "clients_unavailable": (
        "err",
        "Cannot replace content: Papra or Kreuzakt client is not configured.",
    ),
    "conflict_not_found": ("err", "Conflict target was not found in the index ledger."),
    "delivery_disabled": ("err", "Cannot replace content while content delivery is disabled."),
    "conflict_replace_failed": ("err", "Replacing Papra content with Kreuzakt text failed."),
    "token_invalid": ("err", "Invalid device token parameters."),
    "token_duplicate_label": (
        "err",
        "An active device token with that label already exists. Revoke it first.",
    ),
    "token_scope_conflict": (
        "err",
        "Choose either all-buckets or specific organisations, not both.",
    ),
    "token_revoked": ("ok", "Device token revoked."),
    "token_not_found": ("err", "No active device token found with that label."),
}


def _esc(value: object) -> str:
    if value is None:
        return ""
    return html.escape(str(value), quote=True)


def _build_combined_secret_registry(store: Store, config: Any) -> SecretRegistry:
    """Build one registry over global, config, and mailbox secrets for longest-first redaction.

    Does NOT swallow `sqlite3.Error` on `list_mailboxes()` so callers can fail closed rather
    than rendering unredacted job errors.
    """
    registry = SecretRegistry()
    for secret in SECRET_REGISTRY.snapshot():
        registry.add(secret)
    for secret in (
        getattr(config, "papra_api_key", None),
        getattr(config, "llm_api_key", None),
        getattr(config, "admin_password", None),
    ):
        registry.add(secret)
    for mailbox in store.list_mailboxes():
        registry.add(mailbox.password)
    return registry


def _redact_error(error: str | None, *, registry: SecretRegistry | None) -> str:
    if not error:
        return "—"
    if registry is None:
        return "[redacted: secrets unavailable]"
    redacted = registry.redact(error)
    return sanitize_event_text(redacted, limit=400) or "—"


def _format_bind(host: str, port: int) -> str:
    if ":" in host and not (host.startswith("[") and host.endswith("]")):
        return f"[{host}]:{port}"
    return f"{host}:{port}"


def read_jobs_snapshot(store: Store, config: Any) -> dict[str, Any]:
    """Read queue status counts, redacted failed jobs, and unresolved content conflicts."""
    counts = store.count_jobs_by_status()
    failed_jobs = store.list_jobs(status="failed", limit=100)
    try:
        registry: SecretRegistry | None = _build_combined_secret_registry(store, config)
    except sqlite3.Error:
        registry = None
    safe_failed = [
        {
            "id": job.id,
            "kind": job.kind,
            "papra_org_id": job.papra_org_id,
            "document_id": job.document_id,
            "attempts": job.attempts,
            "updated_at": job.updated_at,
            "error": _redact_error(job.error, registry=registry),
        }
        for job in failed_jobs
    ]
    conflicts = store.ledger_list_content_conflicts(limit=100)
    return {
        "counts": counts,
        "failed_jobs": safe_failed,
        "conflicts": conflicts,
    }


def retry_failed_job(store: Store, job_id: str) -> str:
    """Reset one failed job back to pending atomically; refuse non-failed or conflicting jobs."""
    try:
        store.reset_job(job_id, failed_only=True)
    except (JobNotFailedError, JobIsRunningError):
        return "job_not_failed"
    except (JobAlreadyQueuedError, sqlite3.IntegrityError):
        return "job_retry_conflict"
    except KeyError:
        return "job_not_found"
    except ValueError as err:
        return "job_not_found" if "unknown job" in str(err) else "job_retry_conflict"
    return "job_retried"


async def resolve_conflict_action(
    store: Store,
    *,
    papra: Any,
    kreuzakt: Any,
    papra_org_id: str,
    papra_document_id: str,
    action: str,
    confirm_replace: str,
) -> str:
    """Explicitly resolve a content conflict via Keep Papra or Replace with Kreuzakt."""
    org = papra_org_id.strip()
    doc = papra_document_id.strip()
    act = action.strip()
    if not org or not doc or act not in ("keep_papra", "replace"):
        return "conflict_invalid"
    if act == "replace":
        if confirm_replace != "yes":
            return "confirm_required"
        if papra is None or kreuzakt is None:
            return "clients_unavailable"
    if store.ledger_get(org, doc) is None:
        return "conflict_not_found"
    try:
        outcome = await indexing.resolve_content_conflict(
            papra,
            kreuzakt,
            store,
            papra_org_id=org,
            papra_document_id=doc,
            action=act,
        )
    except indexing.DeliveryDisabled:
        return "delivery_disabled"
    except KeyError:
        return "conflict_not_found" if act == "keep_papra" else "conflict_replace_failed"
    except ValueError:
        return "conflict_invalid" if act == "keep_papra" else "conflict_replace_failed"
    except (
        indexing.IndexFailed,
        indexing.GenerationSuperseded,
        indexing.KreuzaktIdSuperseded,
        PapraError,
        KreuzaktError,
    ):
        return "conflict_replace_failed"
    if act == "keep_papra":
        return "conflict_kept_papra"
    if outcome in ("replaced", indexing.SKIPPED_CURRENT):
        return "conflict_replaced"
    return "conflict_replace_failed"


def read_mcp_snapshot(store: Store, config: Any) -> dict[str, Any]:
    """Read MCP listener status, known orgs, and token metadata (never secrets or digests)."""
    state_info = mcp_server.mcp_state(store, config)
    orgs = store.list_orgs()
    tokens = mcp_tokens.list_tokens(store)
    has_scoped_tokens = any(not info.scope_all for info in tokens)
    known = (
        set(store.ledger_org_ids()) | set(store.documents_org_ids())
        if has_scoped_tokens
        else frozenset()
    )
    token_rows = [
        {
            "info": info,
            "unknown_buckets": (
                []
                if info.scope_all
                else mcp_tokens.unknown_buckets(store, info.org_ids, known=known)
            ),
        }
        for info in tokens
    ]
    return {
        "listener_state": state_info["state"],
        "listener_refused": state_info.get("refused"),
        "listener_enabled": state_info["state"] == "enabled",
        "mcp_url": getattr(config, "mcp_url", "") or "",
        "mcp_bind": _format_bind(config.mcp_host, config.mcp_port),
        "orgs": orgs,
        "tokens": token_rows,
        "snapshot_unavailable": False,
    }


def fallback_mcp_snapshot(config: Any) -> dict[str, Any]:
    """Safe fallback snapshot when a post-mint read hits `sqlite3.Error`."""
    return {
        "listener_state": "unavailable",
        "listener_refused": None,
        "listener_enabled": False,
        "mcp_url": getattr(config, "mcp_url", "") or "",
        "mcp_bind": _format_bind(config.mcp_host, config.mcp_port),
        "orgs": [],
        "tokens": [],
        "snapshot_unavailable": True,
    }


def mint_mcp_token(
    store: Store, *, label: str, org_ids: list[str], scope_all: bool
) -> tuple[str | None, str | None]:
    """Mint an MCP device token; returns `(raw_token, None)` or `(None, error_code)`."""
    with _TOKEN_MUTATION_LOCK:
        try:
            raw = mcp_tokens.mint_token(
                store, label=label, org_ids=org_ids, scope_all=scope_all
            )
            return raw, None
        except mcp_tokens.TokenError as err:
            detail = str(err)
            if "already exists and is still active" in detail:
                return None, "token_duplicate_label"
            if "all-buckets" in detail:
                return None, "token_scope_conflict"
            return None, "token_invalid"


def revoke_mcp_token(store: Store, *, label: str, confirm_revoke: str) -> str:
    """Revoke an active MCP device token by label after explicit confirmation."""
    if confirm_revoke != "yes":
        return "confirm_required"
    with _TOKEN_MUTATION_LOCK:
        try:
            revoked = mcp_tokens.revoke_token(store, label=label)
        except mcp_tokens.TokenError:
            return "token_invalid"
        return "token_revoked" if revoked else "token_not_found"


def render_jobs_content(
    *, csrf_token: str, snapshot: dict[str, Any], flash_html: str
) -> str:
    """Render inner HTML for the Jobs & Conflicts page."""
    counts = snapshot["counts"]
    failed_jobs = snapshot["failed_jobs"]
    conflicts = snapshot["conflicts"]
    csrf_input = f'<input type="hidden" name="csrf_token" value="{_esc(csrf_token)}">'

    summary_cards = (
        '<div class="grid">'
        f'<div class="card"><strong>Pending</strong><br>{_esc(counts.get("pending", 0))}</div>'
        f'<div class="card"><strong>Running</strong><br>{_esc(counts.get("running", 0))}</div>'
        f'<div class="card"><strong>Done</strong><br>{_esc(counts.get("done", 0))}</div>'
        f'<div class="card"><strong>Failed</strong><br>{_esc(counts.get("failed", 0))}</div>'
        "</div>"
    )

    if not failed_jobs:
        failed_section = '<div class="card muted">No failed jobs.</div>'
    else:
        job_rows = []
        for job in failed_jobs:
            job_path_id = _esc(quote(job["id"], safe=""))
            retry_form = (
                f'<form method="post" action="/jobs/{job_path_id}/retry">'
                f'{csrf_input}<button type="submit">Retry</button></form>'
            )
            job_rows.append(
                "<tr>"
                f"<td><code>{_esc(job['id'])}</code></td>"
                f"<td>{_esc(job['kind'])}</td>"
                f"<td><code>{_esc(job['papra_org_id'])}</code></td>"
                f"<td><code>{_esc(job['document_id'])}</code></td>"
                f"<td>{_esc(job['attempts'])}</td>"
                f"<td>{_esc(job['updated_at'])}</td>"
                f"<td>{_esc(job['error'])}</td>"
                f'<td><div class="actions">{retry_form}</div></td>'
                "</tr>"
            )
        failed_section = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>ID</th><th>Kind</th><th>Organisation</th><th>Document</th>"
            "<th>Attempts</th><th>Updated</th><th>Error</th><th>Action</th>"
            f"</tr></thead><tbody>{''.join(job_rows)}</tbody></table></div>"
        )

    cas_note = (
        '<p class="muted">'
        "Note: Papra has no atomic compare-and-swap (CAS) API for document content, so "
        "concurrent edits between read and write cannot be prevented atomically. "
        "Resolve each conflict explicitly below by keeping Papra's content or replacing "
        "it with Kreuzakt's text."
        "</p>"
    )

    if not conflicts:
        conflicts_section = '<div class="card muted">No unresolved content conflicts.</div>'
    else:
        conflict_rows = []
        for ref in conflicts:
            held_prefix = (
                ref.content_conflict_held_sha[:12] if ref.content_conflict_held_sha else "—"
            )
            new_prefix = (
                ref.content_conflict_new_sha[:12] if ref.content_conflict_new_sha else "—"
            )
            org_input = (
                f'<input type="hidden" name="papra_org_id" value="{_esc(ref.papra_org_id)}">'
            )
            doc_input = (
                f'<input type="hidden" name="papra_document_id" '
                f'value="{_esc(ref.papra_document_id)}">'
            )
            keep_form = (
                '<form method="post" action="/conflicts/resolve">'
                f"{csrf_input}{org_input}{doc_input}"
                '<input type="hidden" name="action" value="keep_papra">'
                '<button type="submit">Keep Papra</button>'
                "</form>"
            )
            replace_form = (
                '<form method="post" action="/conflicts/resolve">'
                f"{csrf_input}{org_input}{doc_input}"
                '<input type="hidden" name="action" value="replace">'
                '<label class="inline">'
                '<input type="checkbox" name="confirm_replace" value="yes">'
                "Confirm replace</label>"
                '<button type="submit" class="danger">Replace with Kreuzakt</button>'
                "</form>"
            )
            conflict_rows.append(
                "<tr>"
                f"<td><code>{_esc(ref.papra_org_id)}</code></td>"
                f"<td><code>{_esc(ref.papra_document_id)}</code></td>"
                f"<td>{_esc(ref.papra_original_name or '—')}</td>"
                f"<td>{_esc(ref.content_conflict_at or '—')}</td>"
                f"<td>held: <code>{_esc(held_prefix)}</code><br>"
                f"new: <code>{_esc(new_prefix)}</code></td>"
                f'<td><div class="actions">{keep_form}{replace_form}</div></td>'
                "</tr>"
            )
        conflicts_section = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>Organisation</th><th>Document</th><th>Original Name</th>"
            "<th>Detected</th><th>SHA Prefixes</th><th>Resolve</th>"
            f"</tr></thead><tbody>{''.join(conflict_rows)}</tbody></table></div>"
        )

    return (
        "<h1>Jobs &amp; Conflicts</h1>"
        f"{flash_html}"
        "<h2>Queue Summary</h2>"
        f"{summary_cards}"
        "<h2>Failed Jobs</h2>"
        f"{failed_section}"
        "<h2>Content Conflicts</h2>"
        f"{cas_note}"
        f"{conflicts_section}"
    )


def render_mcp_content(
    *,
    csrf_token: str,
    snapshot: dict[str, Any],
    flash_html: str,
    minted_token: str | None = None,
    minted_label: str | None = None,
) -> str:
    """Render inner HTML for the MCP management page."""
    csrf_input = f'<input type="hidden" name="csrf_token" value="{_esc(csrf_token)}">'
    listener_state = snapshot.get(
        "listener_state",
        "enabled" if snapshot.get("listener_enabled") else "disabled",
    )
    if listener_state == "enabled":
        listener_badge = '<span class="badge badge-ok">enabled</span>'
    elif listener_state == "refused":
        listener_badge = '<span class="badge badge-err">refused</span>'
    elif listener_state == "unavailable":
        listener_badge = '<span class="badge badge-warn">unavailable</span>'
    else:
        listener_badge = '<span class="badge badge-warn">disabled</span>'
    refused_detail = ""
    if listener_state == "refused" and snapshot.get("listener_refused"):
        refused_detail = (
            f'<div class="muted">{_esc(snapshot["listener_refused"])}</div>'
        )
    orgs = snapshot["orgs"]
    tokens = snapshot["tokens"]
    snapshot_unavailable = bool(snapshot.get("snapshot_unavailable"))

    minted_banner = ""
    if minted_token is not None:
        minted_banner = (
            '<div class="flash flash-ok">'
            f"<strong>Device token minted for {_esc(minted_label or '')}:</strong> "
            "Copy this token now — it will never be shown again."
            f'<pre><code data-minted-token="true">{_esc(minted_token)}</code></pre>'
            "</div>"
        )

    status_cards = (
        '<div class="grid">'
        f'<div class="card"><strong>MCP Listener</strong><br>'
        f"{listener_badge}{refused_detail}</div>"
        '<div class="card"><strong>Public URL</strong><br>'
        f"<code>{_esc(snapshot['mcp_url'] or '— (not set)')}</code></div>"
        '<div class="card"><strong>Bind Address</strong><br>'
        f"<code>{_esc(snapshot['mcp_bind'])}</code></div>"
        '<div class="card"><strong>Known Organisations</strong><br>'
        f"{_esc('unavailable' if snapshot_unavailable else len(orgs))}</div>"
        "</div>"
    )

    if snapshot_unavailable:
        orgs_html = (
            '<div class="card muted">'
            "Organisation list temporarily unavailable; refresh the page after copying your token."
            "</div>"
        )
    elif orgs:
        orgs_html = (
            '<div class="card"><strong>Mapped Organisations</strong><ul>'
            + "".join(
                f"<li>{_esc(org.name)} (<code>{_esc(org.papra_org_id)}</code>)</li>"
                for org in orgs
            )
            + "</ul></div>"
        )
    else:
        orgs_html = '<div class="card muted">No local organisations mapped yet.</div>'

    if snapshot_unavailable:
        tokens_section = (
            '<div class="card muted">'
            "Token list temporarily unavailable; refresh the page after copying your token."
            "</div>"
        )
    elif not tokens:
        tokens_section = '<div class="card muted">No device tokens minted yet.</div>'
    else:
        token_rows = []
        for entry in tokens:
            info = entry["info"]
            unknown = entry["unknown_buckets"]
            if info.scope_all:
                scope_html = '<span class="badge">all-buckets</span>'
            elif info.org_ids:
                ids_html = ", ".join(f"<code>{_esc(oid)}</code>" for oid in info.org_ids)
                warn_html = ""
                if unknown:
                    warn_html = (
                        ' <span class="badge badge-warn">'
                        f"unknown bucket: {_esc(', '.join(unknown))}</span>"
                    )
                scope_html = f"{ids_html}{warn_html}"
            else:
                scope_html = '<span class="muted">none</span>'

            if info.revoked_at is None:
                status_html = '<span class="badge badge-ok">active</span>'
                action_html = (
                    '<details class="action-drawer"><summary>Revoke</summary>'
                    '<form method="post" action="/mcp/tokens/revoke">'
                    f"{csrf_input}"
                    f'<input type="hidden" name="label" value="{_esc(info.label)}">'
                    '<label class="inline">'
                    '<input type="checkbox" name="confirm_revoke" value="yes">'
                    "Confirm</label>"
                    '<button type="submit" class="danger">Revoke</button>'
                    "</form></details>"
                )
            else:
                status_html = (
                    '<span class="badge badge-err">revoked</span> '
                    f'<span class="muted">{_esc(info.revoked_at)}</span>'
                )
                action_html = "—"

            token_rows.append(
                "<tr>"
                f"<td><strong>{_esc(info.label)}</strong></td>"
                f"<td>{scope_html}</td>"
                f"<td>{_esc(info.created_at)}</td>"
                f"<td>{_esc(info.last_used or 'never')}</td>"
                f"<td>{status_html}</td>"
                f'<td><div class="actions">{action_html}</div></td>'
                "</tr>"
            )
        tokens_section = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>Label</th><th>Scope</th><th>Created</th>"
            "<th>Last Used</th><th>Status / Revoked</th><th>Action</th>"
            f"</tr></thead><tbody>{''.join(token_rows)}</tbody></table></div>"
        )

    if orgs:
        org_checkboxes = "".join(
            '<label class="inline">'
            f'<input type="checkbox" name="org_ids" value="{_esc(org.papra_org_id)}">'
            f"{_esc(org.name)} (<code>{_esc(org.papra_org_id)}</code>)"
            "</label>"
            for org in orgs
        )
    else:
        org_checkboxes = '<span class="muted">No mapped organisations available.</span>'

    create_form = (
        '<div class="card">'
        "<h2>Create Device Token</h2>"
        '<form method="post" action="/mcp/tokens/create">'
        f"{csrf_input}"
        '<div class="form-row">'
        '<label>Device Label'
        '<input type="text" name="label" required maxlength="64" '
        'placeholder="e.g. laptop-claude">'
        "</label>"
        "</div>"
        '<div class="form-row">'
        '<label class="inline">'
        '<input type="checkbox" name="scope_all" value="yes">'
        "All buckets (every organisation, including future ones)"
        "</label>"
        "</div>"
        '<div class="form-row">'
        f"<div><strong>Or select organisations:</strong><br>{org_checkboxes}</div>"
        "</div>"
        '<button type="submit" class="primary">Create Device Token</button>'
        "</form>"
        "</div>"
    )

    return (
        "<h1>MCP</h1>"
        f"{flash_html}"
        f"{minted_banner}"
        "<h2>Listener Status</h2>"
        f"{status_cards}"
        f"{orgs_html}"
        "<h2>Device Tokens</h2>"
        f"{tokens_section}"
        f"{create_form}"
    )
