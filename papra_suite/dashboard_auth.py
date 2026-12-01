"""Signed-cookie authentication, per-session CSRF tokens, and security headers."""

from __future__ import annotations

import hashlib
import hmac
import secrets
import time
from dataclasses import dataclass

SESSION_COOKIE_NAME = "papra_session"
SESSION_TTL_S = 43200  # 12 hours
_MAX_FUTURE_SKEW_S = 60

SECURITY_HEADERS: dict[str, str] = {
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
    "Cache-Control": "no-store",
    "Content-Security-Policy": (
        "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'"
    ),
}

_SESSION_DOMAIN = b"papra-dashboard-session-v1"
_CSRF_DOMAIN = b"papra-dashboard-csrf-v1"


@dataclass(frozen=True)
class DashboardSession:
    session_id: str
    issued_at: int


def _derive_key(admin_password: str, domain: bytes) -> bytes:
    return hmac.new(admin_password.encode("utf-8"), domain, hashlib.sha256).digest()


def verify_admin_password(submitted: str | None, expected: str) -> bool:
    """Constant-time password check; never raises on non-string input."""
    if not isinstance(submitted, str) or not expected:
        return False
    return hmac.compare_digest(submitted.encode("utf-8"), expected.encode("utf-8"))


def create_session_token(admin_password: str, *, now: float | None = None) -> str:
    """Mint a signed session token carrying a random session_id and issued_at."""
    session_id = secrets.token_hex(16)
    issued_at = int(time.time() if now is None else now)
    payload = f"{session_id}.{issued_at}"
    sig = hmac.new(
        _derive_key(admin_password, _SESSION_DOMAIN),
        payload.encode("ascii"),
        hashlib.sha256,
    ).hexdigest()
    return f"{payload}.{sig}"


def verify_session_token(
    token: str | None, admin_password: str, *, now: float | None = None
) -> DashboardSession | None:
    """Verify HMAC signature and server-side 12h expiry; return None on any mismatch."""
    if not isinstance(token, str) or not token or not admin_password:
        return None
    parts = token.split(".")
    if len(parts) != 3:
        return None
    session_id, issued_raw, sig = parts
    if (
        len(session_id) != 32
        or not all(ch in "0123456789abcdef" for ch in session_id)
        or not issued_raw.isascii()
        or not issued_raw.isdecimal()
        or len(sig) != 64
        or not all(ch in "0123456789abcdef" for ch in sig)
    ):
        return None
    payload = f"{session_id}.{issued_raw}"
    expected_sig = hmac.new(
        _derive_key(admin_password, _SESSION_DOMAIN),
        payload.encode("ascii"),
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(expected_sig, sig):
        return None
    issued_at = int(issued_raw)
    now_s = time.time() if now is None else now
    if now_s - issued_at > SESSION_TTL_S or issued_at > now_s + _MAX_FUTURE_SKEW_S:
        return None
    return DashboardSession(session_id=session_id, issued_at=issued_at)


def csrf_token_for(session_id: str, admin_password: str) -> str:
    """Derive a per-session CSRF token via domain-separated HMAC."""
    return hmac.new(
        _derive_key(admin_password, _CSRF_DOMAIN),
        session_id.encode("ascii"),
        hashlib.sha256,
    ).hexdigest()


def verify_csrf_token(session_id: str, submitted: str | None, admin_password: str) -> bool:
    """Constant-time verification of a submitted form CSRF token."""
    if not isinstance(submitted, str) or not submitted:
        return False
    expected = csrf_token_for(session_id, admin_password)
    return hmac.compare_digest(expected.encode("utf-8"), submitted.encode("utf-8"))
