"""Slim Dashboard: Starlette + stdlib operator UI, auth, CSRF, health probes, ops."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sqlite3
from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qs, quote

from starlette.applications import Starlette
from starlette.datastructures import MutableHeaders
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse
from starlette.routing import Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from papra_suite import dashboard_ops, indexing, mailbox_health, mailbox_ops, mcp_server
from papra_suite.dashboard_auth import (
    SECURITY_HEADERS,
    SESSION_COOKIE_NAME,
    SESSION_TTL_S,
    DashboardSession,
    create_session_token,
    csrf_token_for,
    verify_admin_password,
    verify_csrf_token,
    verify_session_token,
)
from papra_suite.dashboard_ops import _esc
from papra_suite.mail import MailboxSession
from papra_suite.store import (
    TRUTHY_SETTING_VALUES,
    VALID_SSL_MODES,
    Store,
    mailbox_activation_eligible,
    sanitize_event_text,
)

logger = logging.getLogger("papra_suite.dashboard")

_MAX_FORM_BYTES = 65536
_MAX_IMAP_UID = 0xFFFFFFFF
_PROBE_TIMEOUT_S = 3.0
_JOB_KINDS = ("index", "ocr", "title")
_JOB_STATUSES = ("pending", "running", "done", "failed")
_IMAP_ERROR_STATES = frozenset({
    "failing",
    "disabled_after_failures",
    "epoch_blocked",
    "epoch_verification_pending_or_interrupted",
})
_IMAP_PAUSED_STATES = frozenset({"paused"})

_FLASH_MESSAGES: dict[str, tuple[str, str]] = {
    "mailbox_created": (
        "ok",
        "Mailbox created in paused state. Test and activate it to start polling.",
    ),
    "connection_ok": ("ok", "IMAP connection and read-only INBOX check succeeded."),
    "connection_failed": ("err", "IMAP connection test failed."),
    "mailbox_activated": ("ok", "Mailbox activation boundary recorded and polling enabled."),
    "mailbox_not_activatable": ("err", "Mailbox is not eligible for initial activation."),
    "activation_failed": ("err", "Could not snapshot IMAP activation boundary."),
    "mailbox_paused": ("ok", "Mailbox paused."),
    "poll_in_flight": ("err", "Mailbox poll is in progress; retry pause in a moment."),
    "mailbox_unpaused": ("ok", "Mailbox unpaused."),
    "activation_required": ("err", "Cannot unpause before the mailbox has been activated."),
    "unpause_refused": ("err", "Mailbox could not be unpaused."),
    "epoch_recovery_required": (
        "err",
        "Mailbox is epoch-blocked; offline epoch recovery is required.",
    ),
    "mailbox_replayed": ("ok", "Mailbox cursor rewound for replay."),
    "pause_before_replay": ("err", "Pause the mailbox before replaying its cursor."),
    "replay_confirmation_required": ("err", "Replay requires explicit confirmation."),
    "replay_forward_refused": ("err", "Replay refused: cannot move cursor forward."),
    "invalid_from_uid": ("err", "Invalid from_uid: must be a non-negative integer."),
    "replay_failed": ("err", "Mailbox replay failed."),
    "mailbox_deleted": ("ok", "Mailbox deleted."),
    "delete_confirmation_required": ("err", "Deletion requires explicit confirmation."),
    "unknown_mailbox": ("err", "Mailbox not found."),
    "invalid_mailbox_fields": ("err", "Invalid mailbox fields."),
    "invalid_organisation_assignment": ("err", "Choose an existing org or provide a Papra org ID."),
    "unknown_local_organisation": ("err", "Selected local organisation was not found."),
    "invalid_organisation_id": ("err", "Invalid Papra organisation ID."),
    "organisation_name_required": ("err", "Organisation name is required for a new Papra org ID."),
    "organisation_name_conflict": (
        "err",
        "Organisation name conflicts with existing local mapping.",
    ),
    "organisation_access_failed": ("err", "Could not verify access to the Papra organisation."),
    "create_failed": ("err", "Could not create mailbox."),
    "routing_created": ("ok", "Routing tag created."),
    "routing_deleted": ("ok", "Routing tag removed."),
    "invalid_routing_tag": (
        "err",
        "Invalid routing tag: use 1–32 letters, digits, hyphens, or underscores, "
        "starting with a letter or digit.",
    ),
    "routing_tag_exists": ("err", "A routing rule for that tag already exists."),
    "unknown_routing_rule": ("err", "Routing rule not found."),
    "routing_failed": ("err", "Could not update routing rules."),
    **dashboard_ops.PART2_FLASH_MESSAGES,
}

_ONBOARDING_ERROR_CODES = frozenset({
    "invalid_mailbox_fields",
    "invalid_organisation_assignment",
    "unknown_local_organisation",
    "invalid_organisation_id",
    "organisation_name_required",
    "organisation_name_conflict",
    "organisation_access_failed",
})

_BASE_CSS = """
:root {
  color-scheme: light dark;
  --paper: #fffbfa;
  --plate: #ffffff;
  --surface: #f5f4f2;
  --surface-2: #eae8e5;
  --ink: #070707;
  --ink-2: #2e2e2e;
  --muted: #595959;
  --line: #e0dfdc;
  --line-strong: #757472;
  --font-serif: "Iowan Old Style", "Palatino Linotype", Palatino, Georgia, serif;
  --font-sans: -apple-system, BlinkMacSystemFont, "Helvetica Neue", "Segoe UI", sans-serif;
  --font-mono: ui-monospace, "SF Mono", Menlo, Consolas, monospace;
}
@media (prefers-color-scheme: dark) {
  :root {
    --paper: #0b0b0b;
    --plate: #111111;
    --surface: #161616;
    --surface-2: #202020;
    --ink: #fafafa;
    --ink-2: #d4d4d4;
    --muted: #9a9a9a;
    --line: #262626;
    --line-strong: #767676;
  }
}
*, *::before, *::after { box-sizing: border-box; }
body {
  font-family: var(--font-sans);
  margin: 0;
  color: var(--ink);
  background: var(--paper);
  font-size: 0.94rem;
  line-height: 1.55;
  -webkit-font-smoothing: antialiased;
}
:focus-visible { outline: 2px solid var(--ink); outline-offset: 2px; }
@media (prefers-reduced-motion: reduce) {
  *, *::before, *::after {
    animation-duration: 0.01ms !important;
    animation-iteration-count: 1 !important;
    transition-duration: 0.01ms !important;
    scroll-behavior: auto !important;
  }
}
header.masthead {
  background: var(--paper);
  border-bottom: 2px solid var(--ink);
}
.masthead-inner { max-width: 1180px; margin: 0 auto; padding: 1.15rem 1.5rem 0; }
.masthead-top {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 1rem;
  flex-wrap: wrap;
  padding-bottom: 0.8rem;
  border-bottom: 1px solid var(--line);
}
.masthead-brand { display: flex; align-items: baseline; gap: 0.85rem; flex-wrap: wrap; }
.brand-title {
  font-family: var(--font-serif);
  font-size: 1.45rem;
  font-weight: 600;
  letter-spacing: -0.015em;
  color: var(--ink);
}
.brand-tag {
  font-family: var(--font-mono);
  font-size: 0.7rem;
  text-transform: uppercase;
  letter-spacing: 0.1em;
  color: var(--muted);
}
nav {
  display: flex;
  row-gap: 0.45rem;
  column-gap: 1.25rem;
  align-items: center;
  flex-wrap: wrap;
  padding: 0.25rem 0 0.45rem;
}
nav a {
  display: inline-block;
  padding: 0.45rem 0 0.3rem;
  color: var(--muted);
  text-decoration: none;
  font-size: 0.88rem;
  font-weight: 500;
  border-bottom: 2px solid transparent;
}
nav a:hover { color: var(--ink); border-bottom-color: var(--line-strong); }
nav a.active { color: var(--ink); font-weight: 600; border-bottom-color: var(--ink); }
nav .spacer { flex: 1; }
nav form { margin: 0; padding: 0.15rem 0; }
nav button {
  background: transparent;
  color: var(--ink);
  border: 1px solid var(--line-strong);
  padding: 0.28rem 0.75rem;
  border-radius: 2px;
  font-family: var(--font-mono);
  font-size: 0.74rem;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  cursor: pointer;
}
nav button:hover { background: var(--ink); color: var(--paper); border-color: var(--ink); }
main { max-width: 1180px; margin: 2.2rem auto 3.5rem; padding: 0 1.5rem; }
h1 {
  font-family: var(--font-serif);
  font-size: 2rem;
  font-weight: 500;
  letter-spacing: -0.02em;
  line-height: 1.18;
  margin: 0 0 1.5rem;
  padding-bottom: 0.65rem;
  border-bottom: 1px solid var(--line);
  color: var(--ink);
}
h2 {
  font-family: var(--font-serif);
  font-size: 1.25rem;
  font-weight: 500;
  letter-spacing: -0.01em;
  margin: 2rem 0 0.85rem;
  color: var(--ink);
}
.card > h2:first-child { margin-top: 0; }
.kicker {
  font-family: var(--font-mono);
  font-size: 0.7rem;
  text-transform: uppercase;
  letter-spacing: 0.1em;
  color: var(--muted);
  margin: 0 0 0.45rem;
}
code {
  font-family: var(--font-mono);
  font-size: 0.82rem;
  background: var(--surface);
  color: var(--ink);
  padding: 0.08rem 0.32rem;
  border-radius: 2px;
  border: 1px solid var(--line);
}
pre {
  overflow-x: auto;
  background: var(--surface);
  color: var(--ink);
  border: 1px solid var(--line-strong);
  padding: 0.85rem 1rem;
  border-radius: 2px;
  margin: 0.65rem 0 0;
  font-family: var(--font-mono);
  font-size: 0.84rem;
}
pre code { background: transparent; border: none; padding: 0; font-size: inherit; }
.card {
  background: var(--plate);
  border: 1px solid var(--line);
  border-radius: 2px;
  padding: 1.15rem 1.25rem;
  margin-bottom: 1.1rem;
  box-shadow: none;
}
.grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(180px, 100%), 1fr));
  gap: 0.85rem;
  margin-bottom: 1.1rem;
}
.grid .card {
  margin-bottom: 0;
  padding: 1rem 1.1rem;
  font-family: var(--font-serif);
  font-size: 1.55rem;
  font-weight: 500;
  font-variant-numeric: tabular-nums;
  line-height: 1.25;
  color: var(--ink);
}
.grid .card > strong {
  display: inline-block;
  font-family: var(--font-mono);
  font-size: 0.68rem;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.09em;
  color: var(--muted);
  margin-bottom: 0.4rem;
  line-height: 1.3;
}
.grid .card > span:not(.badge) { font-size: 1.15rem; }
.grid .card code { font-size: 0.82rem; word-break: break-all; }
.grid .card .muted { font-family: var(--font-sans); font-size: 0.8rem; margin-top: 0.35rem; }
.schematic-plate {
  margin: 0 0 2rem;
  padding: 1.1rem 1.25rem 0.9rem;
  background: var(--plate);
  border: 1px solid var(--line-strong);
  border-radius: 2px;
  max-width: 100%;
  overflow: hidden;
}
.schematic-scroll { max-width: 100%; overflow-x: auto; -webkit-overflow-scrolling: touch; }
.schematic-plate svg { display: block; width: 100%; min-width: 560px; height: auto; }
.fig-caption {
  display: flex;
  justify-content: space-between;
  align-items: baseline;
  flex-wrap: wrap;
  gap: 0.5rem;
  margin-top: 0.75rem;
  padding-top: 0.6rem;
  border-top: 1px solid var(--line);
  font-family: var(--font-mono);
  font-size: 0.72rem;
  color: var(--muted);
  letter-spacing: 0.03em;
}
.fig-caption strong { color: var(--ink); font-weight: 600; }
.editorial-body {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 260px;
  gap: 2rem;
  align-items: start;
}
.editorial-main { min-width: 0; }
.marginalia {
  border-left: 1px solid var(--line);
  padding-left: 1.5rem;
  font-variant-numeric: tabular-nums;
}
.marginalia-title {
  font-family: var(--font-mono);
  font-size: 0.7rem;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.1em;
  color: var(--ink);
  margin: 0 0 0.85rem;
  padding-bottom: 0.45rem;
  border-bottom: 1px solid var(--ink);
}
.safeguards { margin: 0; padding: 0; }
.safeguard-row {
  padding: 0.55rem 0;
  border-bottom: 1px solid var(--line);
  display: flex;
  flex-direction: column;
  gap: 0.15rem;
}
.safeguard-row:last-child { border-bottom: none; }
.safeguard-row dt {
  font-family: var(--font-mono);
  font-size: 0.68rem;
  text-transform: uppercase;
  letter-spacing: 0.07em;
  color: var(--muted);
  margin: 0;
}
.safeguard-row dd {
  margin: 0;
  font-family: var(--font-mono);
  font-size: 0.84rem;
  color: var(--ink);
  font-weight: 500;
}
.marginalia-note {
  font-size: 0.78rem;
  color: var(--muted);
  line-height: 1.45;
  margin: 0.9rem 0 0;
  padding-top: 0.7rem;
  border-top: 1px solid var(--line);
}
@media (max-width: 860px) {
  .editorial-body { grid-template-columns: minmax(0, 1fr); gap: 1.5rem; }
  .marginalia {
    border-left: none;
    border-top: 1px solid var(--line);
    padding-left: 0;
    padding-top: 1.25rem;
  }
}
@media (max-width: 520px) {
  .masthead-inner { padding: 0.9rem 1rem 0; }
  main { padding: 0 1rem; margin-top: 1.5rem; }
  .grid { grid-template-columns: repeat(auto-fit, minmax(min(145px, 100%), 1fr)); }
}
.corpus-progress {
  background: var(--plate);
  border: 1px solid var(--line);
  border-radius: 2px;
  padding: 0.85rem 1.1rem;
  margin-bottom: 0.9rem;
  font-variant-numeric: tabular-nums;
}
.progress-meta {
  display: flex;
  justify-content: space-between;
  align-items: baseline;
  font-family: var(--font-mono);
  font-size: 0.74rem;
  color: var(--ink-2);
  margin-bottom: 0.5rem;
  letter-spacing: 0.03em;
}
.progress-meta strong {
  text-transform: uppercase;
  letter-spacing: 0.08em;
  font-size: 0.7rem;
  color: var(--muted);
}
.progress-track {
  height: 6px;
  width: 100%;
  background: var(--surface-2);
  border: 1px solid var(--line-strong);
  border-radius: 0;
  overflow: hidden;
}
.progress-fill { height: 100%; background: var(--ink); }
.table-wrap {
  width: 100%;
  overflow-x: auto;
  border: 1px solid var(--line);
  border-radius: 2px;
  background: var(--plate);
  margin-bottom: 1.1rem;
}
table {
  width: 100%;
  border-collapse: collapse;
  background: var(--plate);
  font-size: 0.86rem;
  font-variant-numeric: tabular-nums;
}
th, td {
  text-align: left;
  padding: 0.62rem 0.75rem;
  border-bottom: 1px solid var(--line);
  vertical-align: top;
}
tbody tr:last-child td { border-bottom: none; }
tbody tr:hover { background: var(--surface); }
th {
  background: var(--surface);
  font-family: var(--font-mono);
  font-size: 0.69rem;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.07em;
  color: var(--muted);
  border-bottom: 1px solid var(--line-strong);
  white-space: nowrap;
}
.badge {
  display: inline-flex;
  align-items: center;
  gap: 0.35rem;
  padding: 0.14rem 0.48rem;
  border-radius: 2px;
  font-family: var(--font-mono);
  font-size: 0.72rem;
  font-weight: 500;
  letter-spacing: 0.02em;
  background: var(--surface);
  color: var(--ink-2);
  border: 1px solid var(--line-strong);
  line-height: 1.3;
  vertical-align: middle;
}
.badge-ok { background: var(--plate); color: var(--ink); border: 1px solid var(--ink); }
.badge-ok::before { content: "●"; font-size: 0.65em; line-height: 1; }
.badge-warn { background: var(--surface); color: var(--ink-2); border: 1px dashed var(--ink-2); }
.badge-warn::before { content: "○"; font-size: 0.75em; line-height: 1; }
.badge-err {
  background: var(--ink);
  color: var(--paper);
  border: 1px solid var(--ink);
  font-weight: 600;
}
.flash {
  padding: 0.8rem 1rem;
  border-radius: 2px;
  margin-bottom: 1.25rem;
  font-size: 0.9rem;
}
.flash-ok {
  background: var(--surface);
  border: 1px solid var(--line);
  border-left: 3px solid var(--ink);
  color: var(--ink);
}
.flash-err {
  background: var(--plate);
  border: 2px solid var(--ink);
  color: var(--ink);
  font-weight: 600;
}
.actions { display: flex; flex-wrap: wrap; gap: 0.4rem; align-items: flex-start; }
.actions form {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 0.3rem;
  align-items: center;
  margin: 0;
}
input[type="text"], input[type="password"], input[type="number"], select {
  padding: 0.44rem 0.6rem;
  border: 1px solid var(--line-strong);
  border-radius: 2px;
  background: var(--plate);
  color: var(--ink);
  font-family: var(--font-sans);
  font-size: 0.88rem;
}
input[type="checkbox"] { accent-color: var(--ink); }
.uid-input { width: 5.5rem; font-family: var(--font-mono); }
button {
  padding: 0.38rem 0.72rem;
  border: 1px solid var(--line-strong);
  border-radius: 2px;
  background: var(--plate);
  color: var(--ink);
  cursor: pointer;
  font-family: var(--font-sans);
  font-size: 0.82rem;
  font-weight: 500;
}
button:hover { background: var(--surface-2); border-color: var(--ink); }
button.primary {
  background: var(--ink);
  color: var(--paper);
  border-color: var(--ink);
  font-weight: 600;
}
button.primary:hover { background: var(--ink-2); border-color: var(--ink-2); }
button.danger {
  background: var(--plate);
  color: var(--ink);
  border: 1px dashed var(--ink);
  font-weight: 600;
}
button.danger:hover { background: var(--ink); color: var(--paper); border-style: solid; }
.action-drawer { display: inline-block; }
.action-drawer summary {
  list-style: none;
  cursor: pointer;
  padding: 0.34rem 0.62rem;
  border: 1px dashed var(--line-strong);
  border-radius: 2px;
  background: var(--surface);
  color: var(--ink-2);
  font-family: var(--font-mono);
  font-size: 0.74rem;
  user-select: none;
}
.action-drawer summary::-webkit-details-marker { display: none; }
.action-drawer summary::after { content: " +"; color: var(--muted); }
.action-drawer[open] summary {
  border-color: var(--ink);
  color: var(--ink);
  margin-bottom: 0.4rem;
}
.action-drawer[open] summary::after { content: " −"; }
.action-drawer form {
  padding: 0.45rem 0.55rem;
  background: var(--surface);
  border: 1px solid var(--line-strong);
  border-radius: 2px;
}
.form-row {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
  gap: 0.85rem;
  margin-bottom: 0.9rem;
}
label {
  display: flex;
  flex-direction: column;
  gap: 0.3rem;
  font-size: 0.82rem;
  font-weight: 500;
  color: var(--ink-2);
}
label.inline {
  flex-direction: row;
  align-items: center;
  gap: 0.35rem;
  font-weight: 400;
  font-size: 0.82rem;
}
ul { margin: 0.5rem 0 0; padding-left: 1.25rem; }
li { margin-bottom: 0.35rem; }
.login-box {
  max-width: 400px;
  margin: 5rem auto 0;
  padding: 2rem 2rem 1.85rem;
  border: 1px solid var(--line-strong);
  border-top: 2px solid var(--ink);
  background: var(--plate);
}
.login-box h1 { font-size: 1.65rem; margin: 0 0 1.25rem; padding-bottom: 0.75rem; }
.login-box input[type="password"] { width: 100%; padding: 0.55rem 0.65rem; }
.login-box p { margin: 1.15rem 0 0; }
.login-box button.primary { width: 100%; padding: 0.6rem 1rem; font-size: 0.9rem; }
.muted { color: var(--muted); font-size: 0.86rem; }
"""


class DashboardListenerDied(RuntimeError):
    """The dashboard listener stopped serving unexpectedly."""


class _SecurityHeadersMiddleware:
    """Attach security headers to every HTTP response (HTML, JSON, redirects, errors)."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                for key, value in SECURITY_HEADERS.items():
                    headers[key] = value
            await send(message)

        await self.app(scope, receive, send_with_headers)


def _html_response(body: str, *, status_code: int = 200) -> HTMLResponse:
    return HTMLResponse(body, status_code=status_code, headers=SECURITY_HEADERS)


def _redirect(location: str, *, status_code: int = 303) -> RedirectResponse:
    return RedirectResponse(
        location,
        status_code=status_code,
        headers={
            "X-Frame-Options": "DENY",
            "X-Content-Type-Options": "nosniff",
            "Referrer-Policy": "same-origin",
            "Cache-Control": "no-store",
        },
    )


def _probe_json(payload: dict[str, str], *, status_code: int = 200) -> JSONResponse:
    return JSONResponse(
        payload,
        status_code=status_code,
        headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
    )


async def _parse_form_multi(request: Request) -> dict[str, list[str]]:
    chunks = bytearray()
    async for chunk in request.stream():
        chunks.extend(chunk)
        if len(chunks) > _MAX_FORM_BYTES:
            return {}
    raw = bytes(chunks).decode("utf-8", errors="replace")
    return parse_qs(raw, keep_blank_values=True)


async def _parse_form(request: Request) -> dict[str, str]:
    parsed = await _parse_form_multi(request)
    return {key: values[0] for key, values in parsed.items() if values}


def _form_single(form: dict[str, list[str]], key: str, default: str = "") -> str:
    values = form.get(key)
    return values[0] if values else default


def _render_layout(
    title: str,
    content: str,
    *,
    csrf_token: str | None = None,
    active: str = "",
) -> str:
    header_html = ""
    if csrf_token is not None:
        links = [
            ("/", "Status", "status"),
            ("/mailboxes", "Mailboxes", "mailboxes"),
            ("/jobs", "Jobs & Conflicts", "jobs"),
            ("/mcp", "MCP", "mcp"),
        ]
        nav_items = "".join(
            f'<a href="{href}" class="{"active" if key == active else ""}">{_esc(label)}</a>'
            for href, label, key in links
        )
        header_html = (
            '<header class="masthead"><div class="masthead-inner">'
            '<div class="masthead-top">'
            '<div class="masthead-brand">'
            '<span class="brand-title">Papra Suite</span>'
            '<span class="brand-tag">Archive &amp; Index Companion</span>'
            "</div>"
            "</div>"
            "<nav>"
            f"{nav_items}"
            '<span class="spacer"></span>'
            '<form method="post" action="/logout">'
            f'<input type="hidden" name="csrf_token" value="{_esc(csrf_token)}">'
            '<button type="submit">Log out</button>'
            "</form>"
            "</nav>"
            "</div></header>"
        )
    return (
        "<!doctype html>"
        '<html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{_esc(title)} — Papra Suite</title>"
        f"<style>{_BASE_CSS}</style>"
        f"</head><body>{header_html}<main>{content}</main></body></html>"
    )


def _render_flash(code: str | None) -> str:
    if not code or code not in _FLASH_MESSAGES:
        return ""
    level, text = _FLASH_MESSAGES[code]
    css_class = "flash-ok" if level == "ok" else "flash-err"
    return f'<div class="flash {css_class}">{_esc(text)}</div>'


def _service_badge(state: str) -> str:
    if state == "ok":
        css = "badge-ok"
    elif state == "unreachable":
        css = "badge-err"
    else:
        css = "badge-warn"
    return f'<span class="badge {css}">{_esc(state)}</span>'


def _poll_state_badge(state: str) -> str:
    if state == "healthy":
        css = "badge-ok"
    elif state in ("failing", "disabled_after_failures", "epoch_blocked",
                   "epoch_verification_pending_or_interrupted"):
        css = "badge-err"
    else:
        css = "badge-warn"
    return f'<span class="badge {css}">{_esc(state)}</span>'


async def _probe_papra(papra: Any, *, timeout_s: float = _PROBE_TIMEOUT_S) -> str:
    if papra is None:
        return "not_configured"
    try:
        await asyncio.wait_for(papra.whoami(), timeout=timeout_s)
        return "ok"
    except Exception:  # noqa: BLE001 - dashboard probe must never crash status page
        return "unreachable"


async def _probe_kreuzakt(kreuzakt: Any, *, timeout_s: float = _PROBE_TIMEOUT_S) -> str:
    if kreuzakt is None:
        return "not_configured"
    try:
        health = await asyncio.wait_for(kreuzakt.health(), timeout=timeout_s)
    except Exception:  # noqa: BLE001 - dashboard probe must never crash status page
        return "unreachable"
    if isinstance(health, dict) and health.get("status") == "ok":
        return "ok"
    return "unreachable"


def _read_setting_flag(store: Store, key: str) -> bool | None:
    try:
        raw = store.get_setting(key)
    except Exception:  # noqa: BLE001
        return None
    if raw is None:
        return False
    return raw.strip().lower() in TRUTHY_SETTING_VALUES


def _format_safeguards(
    config: Any,
    *,
    content_delivery: bool | None,
    metadata_delivery: bool | None,
    shrink_policy: str | None,
    shrink_ratio: float | None,
    mcp_state: str,
) -> dict[str, str]:
    def _flag_label(val: bool | None) -> str:
        if val is None:
            return "unavailable"
        return "on" if val else "off"

    raw_sweep = getattr(config, "sweep_interval_s", None)
    if isinstance(raw_sweep, int) and not isinstance(raw_sweep, bool) and raw_sweep >= 0:
        sweep_label = f"{raw_sweep} s" if raw_sweep > 0 else "off (0 s)"
    else:
        sweep_label = "unavailable"

    if (
        isinstance(shrink_policy, str)
        and shrink_policy
        and isinstance(shrink_ratio, int | float)
        and not isinstance(shrink_ratio, bool)
    ):
        shrink_label = f"{shrink_policy} ({shrink_ratio:g})"
    else:
        shrink_label = "unavailable"

    raw_max = getattr(config, "max_document_bytes", None)
    if isinstance(raw_max, int) and not isinstance(raw_max, bool) and raw_max > 0:
        mib = 1024 * 1024
        kib = 1024
        if raw_max >= mib:
            max_pdf_label = (
                f"{raw_max // mib} MiB" if raw_max % mib == 0 else f"{raw_max / mib:.1f} MiB"
            )
        elif raw_max >= kib:
            max_pdf_label = (
                f"{raw_max // kib} KiB" if raw_max % kib == 0 else f"{raw_max / kib:.1f} KiB"
            )
        else:
            max_pdf_label = f"{raw_max} B"
    else:
        max_pdf_label = "unavailable"

    return {
        "content_delivery": _flag_label(content_delivery),
        "metadata_delivery": _flag_label(metadata_delivery),
        "sweep_interval": sweep_label,
        "shrink_policy": shrink_label,
        "max_pdf_size": max_pdf_label,
        "mcp_state": mcp_state,
    }


def _read_status_snapshot(store: Store, config: Any) -> dict[str, Any]:
    mb_status = mailbox_health.mailbox_status(store, config)
    try:
        orgs_by_id = {org.id: org for org in store.list_orgs()}
    except Exception:  # noqa: BLE001
        orgs_by_id = {}
    job_counts: dict[str, dict[str, int]] = {}
    for kind in _JOB_KINDS:
        try:
            job_counts[kind] = store.count_jobs_by_status(kind=kind)
        except Exception:  # noqa: BLE001
            job_counts[kind] = {}
    try:
        ledger_summary = store.ledger_stats()
    except Exception:  # noqa: BLE001
        ledger_summary = None
    try:
        conflicts_count = store.ledger_count_content_conflicts()
    except Exception:  # noqa: BLE001
        conflicts_count = None
    content_delivery = _read_setting_flag(store, "index_content_delivery")
    metadata_delivery = _read_setting_flag(store, "index_metadata_delivery")
    try:
        shrink_policy_val: str | None = indexing.shrink_policy(store)
        shrink_ratio_val: float | None = indexing.shrink_ratio(store)
    except Exception:  # noqa: BLE001
        shrink_policy_val = None
        shrink_ratio_val = None
    try:
        mcp_state_val = str(mcp_server.mcp_state(store, config).get("state", "disabled"))
    except Exception:  # noqa: BLE001
        mcp_state_val = "unavailable"
    safeguards = _format_safeguards(
        config,
        content_delivery=content_delivery,
        metadata_delivery=metadata_delivery,
        shrink_policy=shrink_policy_val,
        shrink_ratio=shrink_ratio_val,
        mcp_state=mcp_state_val,
    )
    return {
        "mb_status": mb_status,
        "orgs_by_id": orgs_by_id,
        "job_counts": job_counts,
        "ledger_summary": ledger_summary,
        "conflicts_count": conflicts_count,
        "content_delivery": bool(content_delivery),
        "metadata_delivery": bool(metadata_delivery),
        "mcp_state": mcp_state_val,
        "safeguards": safeguards,
    }


def _read_mailboxes_snapshot(store: Store, config: Any) -> dict[str, Any]:
    health = mailbox_health.mailbox_status(store, config)
    safe_by_id = {row["id"]: row for row in (health.get("mailboxes") or [])}
    return {
        "mailboxes": store.list_mailboxes(),
        "orgs": store.list_orgs(),
        "safe_by_id": safe_by_id,
        "routing_rules": store.list_routing_rules(),
    }


def _activate_mailbox_live(store: Store, config: Any, mailbox_id: str) -> str:
    mailbox_ops.register_secrets(store, config)
    mailbox = store.get_mailbox(mailbox_id)
    if mailbox is None:
        return "unknown_mailbox"
    if not mailbox_activation_eligible(mailbox):
        return "mailbox_not_activatable"
    session = MailboxSession(
        host=mailbox.host,
        port=mailbox.port,
        username=mailbox.username,
        password=mailbox.password,
        ssl_mode=mailbox.ssl_mode,
    )
    try:
        session.connect()
        epoch, uid_next = session.read_activation_boundary()
    except Exception:  # noqa: BLE001
        return "activation_failed"
    finally:
        session.close()
    try:
        ok = store.activate_mailbox_boundary(mailbox, uidvalidity=epoch, uid_next=uid_next)
    except ValueError:
        return "activation_failed"
    return "mailbox_activated" if ok else "mailbox_not_activatable"


def _pause_mailbox_live(
    store: Store,
    mailbox_id: str,
    *,
    is_mailbox_polling: Callable[[str], bool] | None = None,
) -> str:
    if store.get_mailbox(mailbox_id) is None:
        return "unknown_mailbox"
    if is_mailbox_polling is not None and is_mailbox_polling(mailbox_id):
        return "poll_in_flight"
    ok = store.set_mailbox_operator_paused(mailbox_id, True)
    if not ok:
        if store.get_mailbox(mailbox_id) is None:
            return "unknown_mailbox"
        return "poll_in_flight"
    return "mailbox_paused"


def _mailbox_has_boundary_or_history(mailbox: Any) -> bool:
    return (
        (mailbox.activation_uidvalidity is not None and mailbox.activation_uid_next is not None)
        or mailbox.uidvalidity is not None
        or mailbox.last_seen_uid is not None
        or mailbox.last_poll_at is not None
    )


def _unpause_mailbox_live(store: Store, mailbox_id: str) -> str:
    mailbox = store.get_mailbox(mailbox_id)
    if mailbox is None:
        return "unknown_mailbox"
    if mailbox.epoch_block_reason is not None or mailbox.epoch_verification_token is not None:
        return "epoch_recovery_required"
    if not _mailbox_has_boundary_or_history(mailbox):
        return "activation_required"
    ok = store.set_mailbox_operator_paused(mailbox_id, False)
    return "mailbox_unpaused" if ok else "unpause_refused"


def _replay_mailbox_live(
    store: Store,
    mailbox_id: str,
    *,
    confirm: str,
    raw_from_uid: str,
    is_mailbox_polling: Callable[[str], bool] | None = None,
) -> tuple[str, bool]:
    if confirm != "yes":
        return "replay_confirmation_required", False
    mailbox = store.get_mailbox(mailbox_id)
    if mailbox is None:
        return "unknown_mailbox", False
    if mailbox.epoch_block_reason is not None or mailbox.epoch_verification_token is not None:
        return "epoch_recovery_required", False
    if not _mailbox_has_boundary_or_history(mailbox):
        return "activation_required", False
    if (mailbox.enabled and not mailbox.operator_paused) or (
        is_mailbox_polling is not None and is_mailbox_polling(mailbox_id)
    ):
        return "pause_before_replay", False
    from_uid: int | None = None
    stripped = raw_from_uid.strip()
    if stripped:
        try:
            parsed = int(stripped)
        except ValueError:
            return "invalid_from_uid", False
        if parsed < 0 or parsed > _MAX_IMAP_UID:
            return "invalid_from_uid", False
        from_uid = parsed
    try:
        store.reset_mailbox_cursor(mailbox_id, from_uid=from_uid, confirmed=True)
    except ValueError as err:
        detail = str(err)
        if "epoch_recovery_required" in detail:
            return "epoch_recovery_required", False
        if "move the cursor forward" in detail:
            return "replay_forward_refused", False
        if "negative" in detail:
            return "invalid_from_uid", False
        return "replay_failed", False
    updated = store.get_mailbox(mailbox_id)
    is_active = (
        updated is not None
        and updated.enabled
        and not updated.operator_paused
        and updated.epoch_block_reason is None
        and updated.epoch_verification_token is None
    )
    return "mailbox_replayed", is_active


def _delete_mailbox_live(store: Store, mailbox_id: str, *, confirm: str) -> str:
    if confirm != "yes":
        return "delete_confirmation_required"
    if store.get_mailbox(mailbox_id) is None:
        return "unknown_mailbox"
    store.delete_mailbox(mailbox_id)
    return "mailbox_deleted"


def _create_routing_rule_live(store: Store, *, tag: str, org_id: str) -> str:
    try:
        store.add_routing_rule(tag, org_id)
    except ValueError as exc:
        code = str(exc)
        if code in {
            "invalid_routing_tag",
            "routing_tag_exists",
            "unknown_local_organisation",
        }:
            return code
        return "routing_failed"
    except Exception:  # noqa: BLE001 - never leak store errors or secrets
        return "routing_failed"
    return "routing_created"


def _delete_routing_rule_live(store: Store, rule_id: str) -> str:
    try:
        deleted = store.delete_routing_rule(rule_id)
    except Exception:  # noqa: BLE001 - never leak store errors or secrets
        return "routing_failed"
    return "routing_deleted" if deleted else "unknown_routing_rule"


def _render_flow_schematic(
    *,
    papra_state: str,
    kreuzakt_state: str,
    mb_status: dict[str, Any],
    ledger: dict[str, Any] | None,
    allowed_senders_count: int,
    allowlist_paused: bool,
    content_delivery: bool,
    metadata_delivery: bool,
    mcp_state: str,
) -> str:
    if mb_status.get("configuration") == "unavailable":
        imap_line1 = "unavailable"
        imap_line2 = "store error"
        imap_active = False
        imap_node_status = "err"
    else:
        mb_rows = mb_status.get("mailboxes") or []
        error_mb = sum(1 for row in mb_rows if row.get("state") in _IMAP_ERROR_STATES)
        paused_mb = sum(1 for row in mb_rows if row.get("state") in _IMAP_PAUSED_STATES)
        active_mb = sum(
            1
            for row in mb_rows
            if row.get("state") not in _IMAP_ERROR_STATES
            and row.get("state") not in _IMAP_PAUSED_STATES
        )
        if error_mb > 0 and paused_mb > 0:
            imap_line1 = f"{active_mb} ok · {paused_mb} paused · {error_mb} err"
        elif error_mb > 0:
            imap_line1 = f"{active_mb} active · {error_mb} err"
        else:
            imap_line1 = f"{active_mb} active · {paused_mb} paused"
        imap_line2 = (
            f"{allowed_senders_count} senders (paused)"
            if allowlist_paused
            else f"{allowed_senders_count} senders"
        )
        imap_active = active_mb > 0 and not allowlist_paused
        if error_mb > 0:
            imap_node_status = "err"
        elif imap_active:
            imap_node_status = "ok"
        else:
            imap_node_status = "warn"

    papra_line2 = f"{ledger['references']} refs" if ledger is not None else "refs unavailable"
    kz_line2 = (
        f"{ledger['indexed_current']} indexed" if ledger is not None else "index unavailable"
    )
    if mcp_state == "enabled":
        mcp_line2 = "listener ready"
        mcp_node_status = "ok"
    elif mcp_state == "refused":
        mcp_line2 = "bind refused"
        mcp_node_status = "err"
    elif mcp_state == "unavailable":
        mcp_line2 = "store error"
        mcp_node_status = "err"
    else:
        mcp_line2 = "standby"
        mcp_node_status = "warn"

    def _node_box(
        x: int,
        index: str,
        title: str,
        line1: str,
        line2: str,
        *,
        status: str,
    ) -> str:
        if status == "ok":
            stroke = "var(--ink)"
            stroke_w = "1.25"
            dash = ""
            fill = "var(--plate)"
            marker = f'<circle cx="{x + 134}" cy="56" r="3" fill="var(--ink)"/>'
        elif status == "err":
            stroke = "var(--ink)"
            stroke_w = "2"
            dash = ""
            fill = "var(--plate)"
            marker = (
                f'<rect x="{x + 130}" y="52" width="8" height="8" '
                'fill="var(--ink)" rx="1"/>'
            )
        else:
            stroke = "var(--line-strong)"
            stroke_w = "1.25"
            dash = ' stroke-dasharray="4 3"'
            fill = "var(--surface)"
            marker = (
                f'<circle cx="{x + 134}" cy="56" r="3" '
                'fill="none" stroke="var(--muted)" stroke-width="1.25"/>'
            )
        return (
            f'<rect x="{x}" y="42" width="148" height="86" rx="2" '
            f'fill="{fill}" stroke="{stroke}" stroke-width="{stroke_w}"{dash}/>'
            f"{marker}"
            f'<text x="{x + 12}" y="58" font-family="var(--font-mono)" '
            f'font-size="9" fill="var(--muted)">{_esc(index)}</text>'
            f'<text x="{x + 12}" y="78" font-family="var(--font-serif)" '
            f'font-size="13.5" font-weight="600" fill="var(--ink)">{_esc(title)}</text>'
            f'<text x="{x + 12}" y="99" font-family="var(--font-mono)" '
            f'font-size="10" fill="var(--ink-2)">{_esc(line1)}</text>'
            f'<text x="{x + 12}" y="116" font-family="var(--font-mono)" '
            f'font-size="9.5" fill="var(--muted)">{_esc(line2)}</text>'
        )

    def _connector(
        x1: int,
        x2: int,
        y: int,
        label: str,
        *,
        active: bool,
        reverse: bool = False,
        label_y: int | None = None,
    ) -> str:
        stroke = "var(--ink)" if active else "var(--muted)"
        dash = "" if active else ' stroke-dasharray="4 3"'
        mid_x = (x1 + x2) // 2
        ly = y - 8 if label_y is None else label_y
        if reverse:
            arrow = (
                f'<polyline points="{x1 + 6},{y - 3.5} {x1},{y} {x1 + 6},{y + 3.5}" '
                f'fill="none" stroke="{stroke}" stroke-width="1.25"/>'
            )
        else:
            arrow = (
                f'<polyline points="{x2 - 6},{y - 3.5} {x2},{y} {x2 - 6},{y + 3.5}" '
                f'fill="none" stroke="{stroke}" stroke-width="1.25"/>'
            )
        return (
            f'<line x1="{x1}" y1="{y}" x2="{x2}" y2="{y}" '
            f'stroke="{stroke}" stroke-width="1.25"{dash}/>'
            f"{arrow}"
            f'<text x="{mid_x}" y="{ly}" text-anchor="middle" '
            f'font-family="var(--font-mono)" font-size="8.5" fill="var(--muted)">'
            f"{_esc(label)}</text>"
        )

    papra_node_status = (
        "ok" if papra_state == "ok" else ("err" if papra_state == "unreachable" else "warn")
    )
    kz_node_status = (
        "ok"
        if kreuzakt_state == "ok"
        else ("err" if kreuzakt_state == "unreachable" else "warn")
    )

    c1_active = imap_active and papra_state == "ok"
    c2_index_active = papra_state == "ok" and kreuzakt_state == "ok"
    c2_deliver_active = c2_index_active and (content_delivery or metadata_delivery)
    c3_active = kreuzakt_state == "ok" and mcp_state == "enabled"

    crosshairs = (
        '<g stroke="var(--line-strong)" stroke-width="1">'
        '<line x1="6" y1="12" x2="18" y2="12"/><line x1="12" y1="6" x2="12" y2="18"/>'
        '<line x1="742" y1="12" x2="754" y2="12"/><line x1="748" y1="6" x2="748" y2="18"/>'
        '<line x1="6" y1="158" x2="18" y2="158"/><line x1="12" y1="152" x2="12" y2="164"/>'
        '<line x1="742" y1="158" x2="754" y2="158"/><line x1="748" y1="152" x2="748" y2="164"/>'
        "</g>"
    )

    papra_node = _node_box(
        212, "02", "Papra Record", papra_state, papra_line2, status=papra_node_status
    )
    deliver_conn = _connector(
        360, 402, 98, "deliver", active=c2_deliver_active, reverse=True, label_y=114
    )
    svg = (
        '<svg viewBox="0 0 760 170" width="100%" role="img" '
        'aria-label="Figure 1: Document Flow Schematic" xmlns="http://www.w3.org/2000/svg">'
        f"{crosshairs}"
        f'{_node_box(22, "01", "IMAP Mail", imap_line1, imap_line2, status=imap_node_status)}'
        f'{_connector(170, 212, 85, "ingest", active=c1_active)}'
        f"{papra_node}"
        f'{_connector(360, 402, 74, "index", active=c2_index_active, label_y=65)}'
        f"{deliver_conn}"
        f'{_node_box(402, "03", "Kreuzakt OCR", kreuzakt_state, kz_line2, status=kz_node_status)}'
        f'{_connector(550, 592, 85, "query", active=c3_active)}'
        f'{_node_box(592, "04", "MCP Search", mcp_state, mcp_line2, status=mcp_node_status)}'
        "</svg>"
    )
    return (
        '<figure class="schematic-plate">'
        f'<div class="schematic-scroll">{svg}</div>'
        '<figcaption class="fig-caption">'
        "<span><strong>Fig. 1</strong> — Document Flow Schematic</span>"
        "<span>Solid: active path · Dashed: standby or delivery off</span>"
        "</figcaption>"
        "</figure>"
    )


def _render_corpus_progress(ledger: dict[str, Any] | None) -> str:
    if ledger is None:
        return ""
    refs = int(ledger.get("references") or 0)
    if refs <= 0:
        return ""
    indexed = int(ledger.get("indexed_current") or 0)
    pct = max(0, min(100, round((indexed / refs) * 100)))
    return (
        '<div class="corpus-progress">'
        '<div class="progress-meta">'
        "<strong>Corpus Indexed</strong>"
        f"<span>{_esc(indexed)} / {_esc(refs)} ({_esc(pct)}%)</span>"
        "</div>"
        '<div class="progress-track" role="progressbar" '
        f'aria-label="Corpus indexing progress" aria-valuenow="{_esc(pct)}" '
        'aria-valuemin="0" aria-valuemax="100">'
        f'<div class="progress-fill" style="width: {_esc(pct)}%"></div>'
        "</div>"
        "</div>"
    )


def _render_safeguards_marginalia(safeguards: dict[str, str]) -> str:
    rows = [
        ("Content Delivery", safeguards.get("content_delivery", "unavailable")),
        ("Metadata Delivery", safeguards.get("metadata_delivery", "unavailable")),
        ("Sweep Interval", safeguards.get("sweep_interval", "unavailable")),
        ("Shrink Policy", safeguards.get("shrink_policy", "unavailable")),
        ("Max PDF Size", safeguards.get("max_pdf_size", "unavailable")),
        ("MCP Listener", safeguards.get("mcp_state", "unavailable")),
    ]
    items_html = "".join(
        '<div class="safeguard-row">'
        f"<dt>{_esc(label)}</dt>"
        f"<dd>{_esc(value)}</dd>"
        "</div>"
        for label, value in rows
    )
    return (
        '<aside class="marginalia" aria-label="Runtime Safeguards">'
        '<h2 class="marginalia-title">Runtime Safeguards</h2>'
        f'<dl class="safeguards">{items_html}</dl>'
        '<p class="marginalia-note">'
        "Write-back and listener gates are fail-closed. Secrets and endpoint credentials "
        "are never exposed in status output."
        "</p>"
        "</aside>"
    )


def _render_status_page(
    *,
    csrf_token: str,
    papra_state: str,
    kreuzakt_state: str,
    snapshot: dict[str, Any],
    allowed_senders_count: int,
    allowlist_paused: bool,
) -> str:
    orgs_by_id = snapshot["orgs_by_id"]
    mb_status = snapshot["mb_status"]
    job_counts = snapshot["job_counts"]
    ledger = snapshot["ledger_summary"]
    conflicts_count = snapshot["conflicts_count"]
    content_delivery = bool(snapshot.get("content_delivery"))
    metadata_delivery = bool(snapshot.get("metadata_delivery"))
    mcp_state = str(snapshot.get("mcp_state", "disabled"))
    safeguards = snapshot.get("safeguards") or {}

    schematic_html = _render_flow_schematic(
        papra_state=papra_state,
        kreuzakt_state=kreuzakt_state,
        mb_status=mb_status,
        ledger=ledger,
        allowed_senders_count=allowed_senders_count,
        allowlist_paused=allowlist_paused,
        content_delivery=content_delivery,
        metadata_delivery=metadata_delivery,
        mcp_state=mcp_state,
    )

    service_cards = (
        '<div class="grid">'
        '<div class="card"><strong>Papra</strong><br>'
        f"{_service_badge(papra_state)}</div>"
        '<div class="card"><strong>Kreuzakt</strong><br>'
        f"{_service_badge(kreuzakt_state)}</div>"
        '<div class="card"><strong>Allowed Senders</strong><br>'
        f"<span>{_esc(allowed_senders_count)} configured"
        f"{' (ingestion paused)' if allowlist_paused else ''}</span></div>"
        '<div class="card"><strong>Content Conflicts</strong><br>'
        f"<span>{_esc(conflicts_count if conflicts_count is not None else 'unavailable')}</span>"
        "</div>"
        "</div>"
    )

    # Mailbox poll health table
    if mb_status["configuration"] == "unavailable":
        mb_section = (
            '<div class="card">'
            f"Unavailable: {_esc(mb_status.get('unavailable', 'unknown'))}"
            "</div>"
        )
    elif not mb_status.get("mailboxes"):
        mb_section = '<div class="card muted">No mailboxes configured.</div>'
    else:
        rows_html = []
        for row in mb_status["mailboxes"]:
            org = orgs_by_id.get(row["org_id"])
            org_label = (
                f"{org.name} ({org.papra_org_id})" if org is not None else row["org_id"]
            )
            rows_html.append(
                "<tr>"
                f"<td>{_esc(org_label)}</td>"
                f"<td>{_esc(row['host'])}</td>"
                f"<td>{_esc(row['username'])}</td>"
                f"<td>{_poll_state_badge(row['state'])}</td>"
                f"<td>{_esc(row['last_poll_at'] or '—')}</td>"
                f"<td>{_esc(row['last_success_at'] or '—')}</td>"
                f"<td>{_esc(row['consecutive_failures'])}</td>"
                f"<td>{_esc(row['last_error'] or '—')}</td>"
                "</tr>"
            )
        mb_section = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>Organisation</th><th>Host</th><th>Username</th><th>Poll State</th>"
            "<th>Last Poll</th><th>Last Success</th><th>Failures</th><th>Last Error</th>"
            f"</tr></thead><tbody>{''.join(rows_html)}</tbody></table></div>"
        )

    # Queue counts table
    job_rows = []
    for kind in _JOB_KINDS:
        counts = job_counts.get(kind, {})
        cells = "".join(f"<td>{_esc(counts.get(st, 0))}</td>" for st in _JOB_STATUSES)
        job_rows.append(f"<tr><td>{_esc(kind)}</td>{cells}</tr>")
    jobs_table = (
        '<div class="table-wrap"><table><thead><tr>'
        "<th>Kind</th><th>Pending</th><th>Running</th><th>Done</th><th>Failed</th>"
        f"</tr></thead><tbody>{''.join(job_rows)}</tbody></table></div>"
    )

    # Ledger summary
    progress_html = _render_corpus_progress(ledger)
    if ledger is None:
        ledger_html = '<div class="card muted">Ledger statistics unavailable.</div>'
    else:
        ledger_html = (
            f"{progress_html}"
            '<div class="grid">'
            f'<div class="card"><strong>References</strong><br>{_esc(ledger["references"])}</div>'
            f'<div class="card"><strong>Indexed (current)</strong><br>'
            f'{_esc(ledger["indexed_current"])}</div>'
            f'<div class="card"><strong>Delivered</strong><br>{_esc(ledger["delivered"])}</div>'
            f'<div class="card"><strong>Stale</strong><br>{_esc(ledger["stale"])}</div>'
            f'<div class="card"><strong>Unledgered</strong><br>{_esc(ledger["unledgered"])}</div>'
            f'<div class="card"><strong>Delivery Blocked</strong><br>'
            f'{_esc(ledger["delivery_blocked"])}</div>'
            "</div>"
        )

    marginalia_html = _render_safeguards_marginalia(safeguards)
    content = (
        "<h1>Status</h1>"
        f"{schematic_html}"
        '<div class="editorial-body">'
        '<div class="editorial-main">'
        f"{service_cards}"
        "<h2>Mailbox Poll Health</h2>"
        f"{mb_section}"
        "<h2>Job Queue</h2>"
        f"{jobs_table}"
        "<h2>Index Ledger</h2>"
        f"{ledger_html}"
        "</div>"
        f"{marginalia_html}"
        "</div>"
    )
    return _render_layout("Status", content, csrf_token=csrf_token, active="status")


def _render_mailboxes_page(
    *, csrf_token: str, snapshot: dict[str, Any], flash_code: str | None
) -> str:
    mailboxes = snapshot["mailboxes"]
    orgs = snapshot["orgs"]
    safe_by_id = snapshot["safe_by_id"]
    routing_rules = snapshot.get("routing_rules") or []
    orgs_by_id = {org.id: org for org in orgs}

    if not mailboxes:
        mb_table = '<div class="card muted">No mailboxes configured yet.</div>'
    else:
        rows = []
        for mb in mailboxes:
            safe = safe_by_id.get(mb.id, {})
            org = orgs_by_id.get(mb.org_id)
            org_label = f"{org.name} ({org.papra_org_id})" if org is not None else mb.org_id
            state = safe.get("state", "paused" if mb.operator_paused else "unknown")
            last_error = safe.get("last_error") or "—"

            badges = [_poll_state_badge(state)]
            if mb.operator_paused:
                badges.append('<span class="badge badge-warn">operator_paused</span>')
            if mb.epoch_block_reason or mb.epoch_verification_token:
                badges.append('<span class="badge badge-err">epoch_blocked</span>')
            if not _mailbox_has_boundary_or_history(mb):
                badges.append('<span class="badge">unactivated</span>')

            mb_path_id = _esc(quote(mb.id, safe=""))
            csrf_input = f'<input type="hidden" name="csrf_token" value="{_esc(csrf_token)}">'

            action_forms = [
                f'<form method="post" action="/mailboxes/{mb_path_id}/test">'
                f"{csrf_input}<button type=\"submit\">Test</button></form>"
            ]
            if mailbox_activation_eligible(mb):
                action_forms.append(
                    f'<form method="post" action="/mailboxes/{mb_path_id}/activate">'
                    f'{csrf_input}<button type="submit" class="primary">Activate</button></form>'
                )
            if mb.enabled and not mb.operator_paused:
                action_forms.append(
                    f'<form method="post" action="/mailboxes/{mb_path_id}/pause">'
                    f"{csrf_input}<button type=\"submit\">Pause</button></form>"
                )
            elif _mailbox_has_boundary_or_history(mb):
                action_forms.append(
                    f'<form method="post" action="/mailboxes/{mb_path_id}/unpause">'
                    f"{csrf_input}<button type=\"submit\">Unpause / Re-enable</button></form>"
                )
            if _mailbox_has_boundary_or_history(mb):
                action_forms.append(
                    '<details class="action-drawer"><summary>Replay</summary>'
                    f'<form method="post" action="/mailboxes/{mb_path_id}/replay">'
                    f"{csrf_input}"
                    '<input type="number" name="from_uid" min="0" placeholder="from UID" '
                    'class="uid-input">'
                    '<label class="inline">'
                    '<input type="checkbox" name="confirm_replay" value="yes">'
                    "Confirm</label>"
                    '<button type="submit">Replay</button></form></details>'
                )
            action_forms.append(
                '<details class="action-drawer"><summary>Delete</summary>'
                f'<form method="post" action="/mailboxes/{mb_path_id}/delete">'
                f"{csrf_input}"
                '<label class="inline"><input type="checkbox" name="confirm_delete" value="yes">'
                "Confirm</label>"
                '<button type="submit" class="danger">Delete</button></form></details>'
            )

            rows.append(
                "<tr>"
                f"<td><code>{_esc(mb.id)}</code></td>"
                f"<td>{_esc(org_label)}</td>"
                f"<td>{_esc(mb.host)}:{_esc(mb.port)}</td>"
                f"<td>{_esc(mb.username)}</td>"
                f"<td>{_esc(mb.ssl_mode)}</td>"
                f"<td>{_esc(mb.poll_interval_s)}s</td>"
                f"<td>{' '.join(badges)}</td>"
                f"<td>{_esc(mb.last_seen_uid if mb.last_seen_uid is not None else '—')}</td>"
                f"<td>{_esc(last_error)}</td>"
                f'<td><div class="actions">{"".join(action_forms)}</div></td>'
                "</tr>"
            )
        mb_table = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>ID</th><th>Organisation</th><th>Server</th><th>Username</th>"
            "<th>SSL</th><th>Interval</th><th>Status</th><th>Last UID</th>"
            "<th>Last Error</th><th>Actions</th>"
            f"</tr></thead><tbody>{''.join(rows)}</tbody></table></div>"
        )

    org_options = ['<option value="">-- New Papra org below --</option>']
    for org in orgs:
        org_options.append(
            f'<option value="{_esc(org.id)}">'
            f"{_esc(org.name)} ({_esc(org.papra_org_id)})</option>"
        )

    ssl_options = "".join(
        f'<option value="{_esc(mode)}">{_esc(mode)}</option>' for mode in VALID_SSL_MODES
    )

    if orgs:
        orgs_list = (
            "<ul>"
            + "".join(
                f"<li><strong>{_esc(o.name)}</strong> "
                f"(<code>{_esc(o.papra_org_id)}</code>, local id <code>{_esc(o.id)}</code>)</li>"
                for o in orgs
            )
            + "</ul>"
        )
    else:
        orgs_list = '<p class="muted">No local organisations mapped yet.</p>'

    create_form = (
        '<div class="card">'
        "<h2>Add Mailbox (Created Paused)</h2>"
        '<p class="muted"><strong>iCloud IMAP:</strong> host '
        "<code>imap.mail.me.com</code>, port <code>993</code>, SSL mode <code>ssl</code>; "
        "use your Apple ID/iCloud email as username and an Apple app-specific password, "
        "not your normal Apple ID password. Create paused, then Test, then Activate.</p>"
        '<p class="muted">Delivery of recipient <code>+alias</code> mail depends on provider '
        "support and actual recipient headers; Subject <code>[tag]</code> / <code>#tag</code> "
        "routing remains available independently.</p>"
        '<form method="post" action="/mailboxes/create">'
        f'<input type="hidden" name="csrf_token" value="{_esc(csrf_token)}">'
        '<div class="form-row">'
        f'<label>Existing Organisation<select name="org_id">{"".join(org_options)}</select></label>'
        '<label>Or Papra Org ID<input type="text" name="papra_org_id" placeholder="org_...">'
        "</label>"
        '<label>New Org Name<input type="text" name="org_name" placeholder="Accounting"></label>'
        "</div>"
        '<div class="form-row">'
        '<label>IMAP Host<input type="text" name="host" required placeholder="imap.example.com">'
        "</label>"
        '<label>Port<input type="number" name="port" value="993" min="1" max="65535" required>'
        "</label>"
        '<label>Username<input type="text" name="username" required></label>'
        '<label>Password<input type="password" name="password" required '
        'autocomplete="new-password"></label>'
        "</div>"
        '<div class="form-row">'
        f'<label>SSL Mode<select name="ssl_mode">{ssl_options}</select></label>'
        '<label>Poll Interval (s)<input type="number" name="poll_interval_s" value="300" min="1">'
        "</label>"
        "</div>"
        '<button type="submit" class="primary">Create Paused Mailbox</button>'
        "</form>"
        "</div>"
    )

    csrf_input_shared = f'<input type="hidden" name="csrf_token" value="{_esc(csrf_token)}">'
    if routing_rules:
        routing_rows = []
        for rule in routing_rules:
            target_org = orgs_by_id.get(rule.org_id)
            target_label = (
                f"{target_org.name} ({target_org.papra_org_id})"
                if target_org is not None
                else rule.org_id
            )
            rule_path_id = _esc(quote(rule.id, safe=""))
            esc_tag = _esc(rule.tag)
            routing_rows.append(
                "<tr>"
                f"<td><code>{esc_tag}</code></td>"
                f"<td><code>+{esc_tag}</code>, <code>[{esc_tag}]</code>, "
                f"<code>#{esc_tag}</code></td>"
                f"<td>{_esc(target_label)}</td>"
                f'<td><form method="post" action="/routing/{rule_path_id}/delete">'
                f'{csrf_input_shared}<button type="submit" class="danger">Remove</button>'
                "</form></td>"
                "</tr>"
            )
        routing_table = (
            '<div class="table-wrap"><table><thead><tr>'
            "<th>Tag</th><th>Matches</th><th>Target Organisation</th><th>Remove</th>"
            f"</tr></thead><tbody>{''.join(routing_rows)}</tbody></table></div>"
        )
    else:
        routing_table = '<p class="muted">No routing tags configured yet.</p>'

    if orgs:
        routing_org_options = "".join(
            f'<option value="{_esc(org.id)}">'
            f"{_esc(org.name)} ({_esc(org.papra_org_id)})</option>"
            for org in orgs
        )
    else:
        routing_org_options = '<option value="">-- Add an organisation first --</option>'

    routing_section = (
        '<div class="card">'
        "<h2>Routing Tags</h2>"
        '<p class="muted">Matches <code>To:</code> <code>+tag</code> '
        "(e.g. <code>user+tag@icloud.com</code>) or Subject <code>[tag]</code> / "
        "<code>#tag</code>; untagged mail and mail matching tags for multiple different "
        "organisations (ambiguous mail) go to the mailbox's default organisation.</p>"
        f"{routing_table}"
        '<form method="post" action="/routing/create">'
        f"{csrf_input_shared}"
        '<div class="form-row">'
        '<label>Tag<input type="text" name="tag" required placeholder="uni"></label>'
        f'<label>Target Organisation<select name="org_id" required>{routing_org_options}'
        "</select></label>"
        "</div>"
        '<button type="submit" class="primary">Add Routing Tag</button>'
        "</form>"
        "</div>"
    )

    content = (
        "<h1>Mailboxes</h1>"
        f"{_render_flash(flash_code)}"
        f"{mb_table}"
        f"{routing_section}"
        f"{create_form}"
        '<div class="card"><h2>Known Organisations</h2>'
        f"{orgs_list}</div>"
    )
    return _render_layout("Mailboxes", content, csrf_token=csrf_token, active="mailboxes")


def build_dashboard_app(
    config: Any,
    store: Store,
    *,
    papra: Any = None,
    kreuzakt: Any = None,
    fail_delay_s: float = 1.0,
    on_mailbox_active: Callable[[str], None] | None = None,
    is_mailbox_polling: Callable[[str], bool] | None = None,
) -> Starlette:
    """Build the Starlette ASGI app for Slim Dashboard Part 1."""

    def _current_session(request: Request) -> DashboardSession | None:
        return verify_session_token(
            request.cookies.get(SESSION_COOKIE_NAME), config.admin_password
        )

    def _require_get_session(
        request: Request,
    ) -> tuple[DashboardSession | None, RedirectResponse | None]:
        session = _current_session(request)
        if session is None:
            return None, _redirect("/login")
        return session, None

    async def _require_post_session_and_csrf_multi(
        request: Request,
    ) -> tuple[DashboardSession | None, dict[str, list[str]] | None, PlainTextResponse | None]:
        session = _current_session(request)
        if session is None:
            return None, None, PlainTextResponse(
                "Unauthorized", status_code=401, headers={"Cache-Control": "no-store"}
            )
        form = await _parse_form_multi(request)
        csrf_vals = form.get("csrf_token")
        submitted_csrf = csrf_vals[0] if csrf_vals and len(csrf_vals) == 1 else None
        if not verify_csrf_token(
            session.session_id, submitted_csrf, config.admin_password
        ):
            return None, None, PlainTextResponse(
                "Forbidden", status_code=403, headers={"Cache-Control": "no-store"}
            )
        return session, form, None

    async def _require_post_session_and_csrf(
        request: Request,
    ) -> tuple[DashboardSession | None, dict[str, str] | None, PlainTextResponse | None]:
        session, multi, err = await _require_post_session_and_csrf_multi(request)
        if err is not None:
            return None, None, err
        assert multi is not None
        flat = {key: values[0] for key, values in multi.items() if values}
        return session, flat, None

    # --- Probes (unauthenticated) --------------------------------------------

    async def healthz(_request: Request) -> JSONResponse:
        return _probe_json({"status": "ok"}, status_code=200)

    async def readyz(_request: Request) -> JSONResponse:
        try:
            await asyncio.to_thread(store.get_generation)
        except Exception:  # noqa: BLE001 - never leak store errors or secrets
            return _probe_json({"status": "not_ready"}, status_code=503)
        return _probe_json({"status": "ready"}, status_code=200)

    # --- Auth routes ---------------------------------------------------------

    def _login_html(*, error: bool = False) -> str:
        banner = '<div class="flash flash-err">Invalid password.</div>' if error else ""
        content = (
            '<div class="card login-box">'
            '<p class="kicker">Archive &amp; Index Companion</p>'
            "<h1>Papra Suite Sign In</h1>"
            f"{banner}"
            '<form method="post" action="/login">'
            '<label>Admin Password'
            '<input type="password" name="password" required autofocus '
            'autocomplete="current-password">'
            "</label>"
            '<p><button type="submit" class="primary">Sign in</button></p>'
            "</form>"
            "</div>"
        )
        return _render_layout("Sign In", content)

    async def login_get(request: Request) -> HTMLResponse | RedirectResponse:
        if _current_session(request) is not None:
            return _redirect("/")
        return _html_response(_login_html(error=False), status_code=200)

    async def login_post(request: Request) -> HTMLResponse | RedirectResponse:
        form = await _parse_form(request)
        submitted = form.get("password", "")
        if not verify_admin_password(submitted, config.admin_password):
            if fail_delay_s > 0:
                await asyncio.sleep(fail_delay_s)
            return _html_response(_login_html(error=True), status_code=401)
        token = create_session_token(config.admin_password)
        response = _redirect("/")
        response.set_cookie(
            key=SESSION_COOKIE_NAME,
            value=token,
            max_age=SESSION_TTL_S,
            path="/",
            httponly=True,
            samesite="lax",
            secure=(
                bool(getattr(config, "dashboard_cookie_secure", False))
                or request.url.scheme == "https"
            ),
        )
        return response

    async def logout_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, _form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        response = _redirect("/login")
        response.delete_cookie(
            key=SESSION_COOKIE_NAME,
            path="/",
            httponly=True,
            samesite="lax",
            secure=(
                bool(getattr(config, "dashboard_cookie_secure", False))
                or request.url.scheme == "https"
            ),
        )
        return response

    # --- Authenticated pages -------------------------------------------------

    async def status_get(request: Request) -> HTMLResponse | RedirectResponse:
        session, redirect = _require_get_session(request)
        if redirect is not None:
            return redirect
        assert session is not None
        papra_state, kreuzakt_state, snapshot = await asyncio.gather(
            _probe_papra(papra),
            _probe_kreuzakt(kreuzakt),
            asyncio.to_thread(_read_status_snapshot, store, config),
        )
        allowed = config.allowed_senders
        allowed_count = len(allowed.addresses) + len(allowed.domains)
        csrf = csrf_token_for(session.session_id, config.admin_password)
        body = _render_status_page(
            csrf_token=csrf,
            papra_state=papra_state,
            kreuzakt_state=kreuzakt_state,
            snapshot=snapshot,
            allowed_senders_count=allowed_count,
            allowlist_paused=allowed.paused,
        )
        return _html_response(body, status_code=200)

    async def mailboxes_get(request: Request) -> HTMLResponse | RedirectResponse:
        session, redirect = _require_get_session(request)
        if redirect is not None:
            return redirect
        assert session is not None
        snapshot = await asyncio.to_thread(_read_mailboxes_snapshot, store, config)
        csrf = csrf_token_for(session.session_id, config.admin_password)
        flash_code = request.query_params.get("msg")
        body = _render_mailboxes_page(
            csrf_token=csrf, snapshot=snapshot, flash_code=flash_code
        )
        return _html_response(body, status_code=200)

    async def mailboxes_create_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        assert form is not None
        org_id = form.get("org_id", "").strip() or None
        papra_org_id = form.get("papra_org_id", "").strip() or None
        org_name = form.get("org_name", "").strip() or None
        host = form.get("host", "").strip()
        username = form.get("username", "").strip()
        # Preserve password verbatim (spaces/Unicode are valid IMAP credentials).
        password = form.get("password", "")
        ssl_mode = form.get("ssl_mode", "ssl").strip() or "ssl"
        try:
            port = int(form.get("port", "993").strip() or "993")
            poll_interval_s = int(form.get("poll_interval_s", "300").strip() or "300")
        except ValueError:
            return _redirect("/mailboxes?msg=invalid_mailbox_fields")
        try:
            await mailbox_ops.onboard_mailbox(
                store,
                config,
                host=host,
                port=port,
                username=username,
                password=password,
                ssl_mode=ssl_mode,
                poll_interval_s=poll_interval_s,
                org_id=org_id,
                papra_org_id=papra_org_id,
                org_name=org_name,
            )
            return _redirect("/mailboxes?msg=mailbox_created")
        except mailbox_ops.OnboardingError as exc:
            code = str(exc) if str(exc) in _ONBOARDING_ERROR_CODES else "create_failed"
            return _redirect(f"/mailboxes?msg={code}")
        except Exception:  # noqa: BLE001 - never leak secrets or tracebacks
            return _redirect("/mailboxes?msg=create_failed")

    async def mailbox_test_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, _form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        mailbox_id = request.path_params["mailbox_id"]
        result = await asyncio.to_thread(
            mailbox_ops.test_mailbox_connection, store, config, mailbox_id
        )
        if result.get("ok"):
            code = "connection_ok"
        elif result.get("error") == "unknown_mailbox":
            code = "unknown_mailbox"
        else:
            code = "connection_failed"
        return _redirect(f"/mailboxes?msg={code}")

    async def mailbox_pause_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, _form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        mailbox_id = request.path_params["mailbox_id"]
        code = await asyncio.to_thread(
            _pause_mailbox_live,
            store,
            mailbox_id,
            is_mailbox_polling=is_mailbox_polling,
        )
        return _redirect(f"/mailboxes?msg={code}")

    async def mailbox_unpause_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, _form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        mailbox_id = request.path_params["mailbox_id"]
        code = await asyncio.to_thread(_unpause_mailbox_live, store, mailbox_id)
        if code == "mailbox_unpaused" and on_mailbox_active is not None:
            on_mailbox_active(mailbox_id)
        return _redirect(f"/mailboxes?msg={code}")

    async def mailbox_activate_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, _form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        mailbox_id = request.path_params["mailbox_id"]
        code = await asyncio.to_thread(_activate_mailbox_live, store, config, mailbox_id)
        if code == "mailbox_activated" and on_mailbox_active is not None:
            on_mailbox_active(mailbox_id)
        return _redirect(f"/mailboxes?msg={code}")

    async def mailbox_replay_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        assert form is not None
        mailbox_id = request.path_params["mailbox_id"]
        code, should_activate = await asyncio.to_thread(
            _replay_mailbox_live,
            store,
            mailbox_id,
            confirm=form.get("confirm_replay", ""),
            raw_from_uid=form.get("from_uid", ""),
            is_mailbox_polling=is_mailbox_polling,
        )
        if should_activate and on_mailbox_active is not None:
            on_mailbox_active(mailbox_id)
        return _redirect(f"/mailboxes?msg={code}")

    async def mailbox_delete_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        assert form is not None
        mailbox_id = request.path_params["mailbox_id"]
        code = await asyncio.to_thread(
            _delete_mailbox_live,
            store,
            mailbox_id,
            confirm=form.get("confirm_delete", ""),
        )
        return _redirect(f"/mailboxes?msg={code}")

    async def routing_create_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        assert form is not None
        tag = form.get("tag", "")
        org_id = form.get("org_id", "").strip()
        code = await asyncio.to_thread(
            _create_routing_rule_live, store, tag=tag, org_id=org_id
        )
        return _redirect(f"/mailboxes?msg={code}")

    async def routing_delete_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, _form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        rule_id = request.path_params["rule_id"]
        code = await asyncio.to_thread(_delete_routing_rule_live, store, rule_id)
        return _redirect(f"/mailboxes?msg={code}")

    async def jobs_get(request: Request) -> HTMLResponse | RedirectResponse:
        session, redirect = _require_get_session(request)
        if redirect is not None:
            return redirect
        assert session is not None
        snapshot = await asyncio.to_thread(
            dashboard_ops.read_jobs_snapshot, store, config
        )
        csrf = csrf_token_for(session.session_id, config.admin_password)
        flash_html = _render_flash(request.query_params.get("msg"))
        content = dashboard_ops.render_jobs_content(
            csrf_token=csrf, snapshot=snapshot, flash_html=flash_html
        )
        return _html_response(
            _render_layout("Jobs & Conflicts", content, csrf_token=csrf, active="jobs")
        )

    async def job_retry_post(request: Request) -> PlainTextResponse | RedirectResponse:
        _session, _form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        job_id = request.path_params["job_id"]
        code = await asyncio.to_thread(dashboard_ops.retry_failed_job, store, job_id)
        return _redirect(f"/jobs?msg={code}")

    async def conflicts_resolve_post(
        request: Request,
    ) -> PlainTextResponse | RedirectResponse:
        _session, form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        assert form is not None
        code = await dashboard_ops.resolve_conflict_action(
            store,
            papra=papra,
            kreuzakt=kreuzakt,
            papra_org_id=form.get("papra_org_id", ""),
            papra_document_id=form.get("papra_document_id", ""),
            action=form.get("action", ""),
            confirm_replace=form.get("confirm_replace", ""),
        )
        return _redirect(f"/jobs?msg={code}")

    async def mcp_get(request: Request) -> HTMLResponse | RedirectResponse:
        session, redirect = _require_get_session(request)
        if redirect is not None:
            return redirect
        assert session is not None
        snapshot = await asyncio.to_thread(
            dashboard_ops.read_mcp_snapshot, store, config
        )
        csrf = csrf_token_for(session.session_id, config.admin_password)
        flash_html = _render_flash(request.query_params.get("msg"))
        content = dashboard_ops.render_mcp_content(
            csrf_token=csrf, snapshot=snapshot, flash_html=flash_html
        )
        return _html_response(
            _render_layout("MCP", content, csrf_token=csrf, active="mcp")
        )

    async def mcp_token_create_post(
        request: Request,
    ) -> HTMLResponse | PlainTextResponse | RedirectResponse:
        session, form, err = await _require_post_session_and_csrf_multi(request)
        if err is not None:
            return err
        assert session is not None and form is not None
        label = _form_single(form, "label")
        scope_all = _form_single(form, "scope_all") == "yes"
        org_ids = list(form.get("org_ids", []))
        raw_token, err_code = await asyncio.to_thread(
            dashboard_ops.mint_mcp_token,
            store,
            label=label,
            org_ids=org_ids,
            scope_all=scope_all,
        )
        if err_code is not None or raw_token is None:
            return _redirect(f"/mcp?msg={err_code or 'token_invalid'}")
        # Security critical: render plaintext token once in a 200 no-store response;
        # never put it in a redirect Location header or query string, and never
        # orphan the minted credential if the post-mint read hits a transient error.
        try:
            snapshot = await asyncio.to_thread(
                dashboard_ops.read_mcp_snapshot, store, config
            )
        except sqlite3.Error:
            snapshot = dashboard_ops.fallback_mcp_snapshot(config)
        csrf = csrf_token_for(session.session_id, config.admin_password)
        content = dashboard_ops.render_mcp_content(
            csrf_token=csrf,
            snapshot=snapshot,
            flash_html="",
            minted_token=raw_token,
            minted_label=label.strip(),
        )
        return _html_response(
            _render_layout("MCP", content, csrf_token=csrf, active="mcp"),
            status_code=200,
        )

    async def mcp_token_revoke_post(
        request: Request,
    ) -> PlainTextResponse | RedirectResponse:
        _session, form, err = await _require_post_session_and_csrf(request)
        if err is not None:
            return err
        assert form is not None
        code = await asyncio.to_thread(
            dashboard_ops.revoke_mcp_token,
            store,
            label=form.get("label", ""),
            confirm_revoke=form.get("confirm_revoke", ""),
        )
        return _redirect(f"/mcp?msg={code}")

    routes = [
        Route("/healthz", healthz, methods=["GET"]),
        Route("/readyz", readyz, methods=["GET"]),
        Route("/login", login_get, methods=["GET"]),
        Route("/login", login_post, methods=["POST"]),
        Route("/logout", logout_post, methods=["POST"]),
        Route("/", status_get, methods=["GET"]),
        Route("/mailboxes", mailboxes_get, methods=["GET"]),
        Route("/mailboxes/create", mailboxes_create_post, methods=["POST"]),
        Route("/mailboxes/{mailbox_id}/test", mailbox_test_post, methods=["POST"]),
        Route("/mailboxes/{mailbox_id}/pause", mailbox_pause_post, methods=["POST"]),
        Route("/mailboxes/{mailbox_id}/unpause", mailbox_unpause_post, methods=["POST"]),
        Route("/mailboxes/{mailbox_id}/activate", mailbox_activate_post, methods=["POST"]),
        Route("/mailboxes/{mailbox_id}/replay", mailbox_replay_post, methods=["POST"]),
        Route("/mailboxes/{mailbox_id}/delete", mailbox_delete_post, methods=["POST"]),
        Route("/routing/create", routing_create_post, methods=["POST"]),
        Route("/routing/{rule_id}/delete", routing_delete_post, methods=["POST"]),
        Route("/jobs", jobs_get, methods=["GET"]),
        Route("/jobs/{job_id}/retry", job_retry_post, methods=["POST"]),
        Route("/conflicts/resolve", conflicts_resolve_post, methods=["POST"]),
        Route("/mcp", mcp_get, methods=["GET"]),
        Route("/mcp/tokens/create", mcp_token_create_post, methods=["POST"]),
        Route("/mcp/tokens/revoke", mcp_token_revoke_post, methods=["POST"]),
    ]
    return Starlette(
        debug=False,
        routes=routes,
        middleware=[Middleware(_SecurityHeadersMiddleware)],
    )


def dashboard_uvicorn_kwargs(config: Any) -> dict[str, Any]:
    """Uvicorn settings for the dashboard listener: no access log, no proxy headers."""
    return {
        "host": config.dashboard_host,
        "port": config.dashboard_port,
        "log_config": None,
        "access_log": False,
        "proxy_headers": False,
    }


async def _serve_guarded(server: Any, host: str, port: int) -> None:
    try:
        await server.serve()
    except SystemExit as exit_error:
        raise DashboardListenerDied(
            f"uvicorn refused to serve dashboard on {host}:{port} "
            f"(exit code {exit_error.code})"
        ) from exit_error


async def run_dashboard_listener(
    config: Any,
    store: Store,
    *,
    papra: Any = None,
    kreuzakt: Any = None,
    stop: asyncio.Event | None = None,
    on_mailbox_active: Callable[[str], None] | None = None,
    is_mailbox_polling: Callable[[str], bool] | None = None,
) -> None:
    """Serve the dashboard app until `stop` is set, shutting uvicorn down cleanly."""
    import uvicorn

    app = build_dashboard_app(
        config,
        store,
        papra=papra,
        kreuzakt=kreuzakt,
        on_mailbox_active=on_mailbox_active,
        is_mailbox_polling=is_mailbox_polling,
    )
    kwargs = dashboard_uvicorn_kwargs(config)
    server = uvicorn.Server(uvicorn.Config(app, **kwargs))
    # Let run_serve's SIGTERM/SIGINT handlers drive clean stop.set() shutdown
    # instead of uvicorn capturing signals inside Server.serve().
    server.capture_signals = contextlib.nullcontext
    serving = asyncio.create_task(
        _serve_guarded(server, kwargs["host"], kwargs["port"]),
        name="dashboard-uvicorn",
    )
    logger.info("dashboard: starting on %s:%s", kwargs["host"], kwargs["port"])
    stop_task = None
    try:
        watched: set[asyncio.Task[Any]] = {serving}
        if stop is not None:
            stop_task = asyncio.create_task(stop.wait(), name="dashboard-stop")
            watched.add(stop_task)
        done, _pending = await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
        if serving in done:
            error = serving.exception() if not serving.cancelled() else None
            if not (stop is not None and stop.is_set()):
                if error is not None:
                    if isinstance(error, DashboardListenerDied):
                        raise error
                    detail = sanitize_event_text(str(error), limit=200)
                    raise DashboardListenerDied(
                        f"dashboard listener on {kwargs['host']}:{kwargs['port']} died: "
                        f"{type(error).__name__}: {detail}"
                    ) from error
                raise DashboardListenerDied("dashboard listener stopped serving unexpectedly")
            if error is not None:
                logger.warning("dashboard: listener exited with error during shutdown: %s", error)
    finally:
        if stop_task is not None:
            stop_task.cancel()
            await asyncio.gather(stop_task, return_exceptions=True)
        server.should_exit = True
        if not serving.done():
            try:
                await asyncio.wait_for(asyncio.shield(serving), timeout=10.0)
            except (TimeoutError, asyncio.CancelledError):  # noqa: B039
                serving.cancel()
                await asyncio.gather(serving, return_exceptions=True)
            except Exception:  # noqa: BLE001
                logger.exception("dashboard: listener did not shut down cleanly")
        elif not serving.cancelled():
            serving.exception()
