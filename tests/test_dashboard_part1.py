"""Slim Dashboard Part 1: auth, CSRF, health probes, Status, Mailboxes, config & serve wiring."""

from __future__ import annotations

import asyncio
import html as html_mod
import inspect
import re
import time
from types import SimpleNamespace

import httpx
import pytest

from papra_suite.config import ConfigError, load_config
from papra_suite.store import Store
from tests.test_config import BASE_ENV

EXPECTED_SECURITY_HEADERS = {
    "x-frame-options": "DENY",
    "x-content-type-options": "nosniff",
    "referrer-policy": "same-origin",
    "cache-control": "no-store",
    "content-security-policy": (
        "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'"
    ),
}


def _make_config(tmp_path, **overrides):
    env = {
        **BASE_ENV,
        "DATA_DIR": str(tmp_path),
        "ADMIN_PASSWORD": "super-secret-admin-pass",
        "PAPRA_API_KEY": "ppapi_secret_api_key_canary_value",
        "LLM_API_KEY": "sk-secret-llm-canary-value",
        "SWEEP_INTERVAL_S": "0",
        **overrides,
    }
    return load_config(env)


def _make_store(tmp_path) -> Store:
    store = Store(tmp_path / "state.db")
    store.migrate()
    return store


def _client_for(app, *, base_url: str = "http://127.0.0.1:8080") -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url=base_url,
        follow_redirects=False,
    )


def _extract_csrf(body: str) -> str:
    match = re.search(r'name="csrf_token"\s+value="([^"]+)"', body)
    assert match is not None, f"csrf_token input not found in HTML:\n{body[:500]}"
    return html_mod.unescape(match.group(1))


async def _login(client: httpx.AsyncClient, password: str = "super-secret-admin-pass") -> str:
    resp = await client.post("/login", data={"password": password})
    assert resp.status_code == 303
    assert resp.headers["location"] == "/"
    page = await client.get("/")
    assert page.status_code == 200
    return _extract_csrf(page.text)


class FakePapra:
    def __init__(self, *, healthy: bool = True):
        self.healthy = healthy

    async def whoami(self) -> dict:
        if not self.healthy:
            raise RuntimeError("papra unreachable")
        return {"id": "key_1", "name": "suite"}


class FakeKreuzakt:
    def __init__(self, *, status: str | None = "ok", fail: bool = False):
        self.status = status
        self.fail = fail

    async def health(self) -> dict:
        if self.fail:
            raise RuntimeError("kreuzakt unreachable")
        return {"status": self.status}


# --- Config parsing ----------------------------------------------------------


def test_config_dashboard_enabled_defaults_false_and_parses_bool(tmp_path):
    default_cfg = _make_config(tmp_path)
    assert default_cfg.dashboard_enabled is False

    enabled_cfg = _make_config(tmp_path, PAPRA_DASHBOARD_ENABLED="true")
    assert enabled_cfg.dashboard_enabled is True

    disabled_cfg = _make_config(tmp_path, PAPRA_DASHBOARD_ENABLED="0")
    assert disabled_cfg.dashboard_enabled is False

    with pytest.raises(ConfigError, match="PAPRA_DASHBOARD_ENABLED"):
        _make_config(tmp_path, PAPRA_DASHBOARD_ENABLED="maybe")


# --- Unauthenticated health probes -------------------------------------------


async def test_healthz_and_readyz_without_auth(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            health = await client.get("/healthz")
            assert health.status_code == 200
            assert health.json() == {"status": "ok"}

            ready = await client.get("/readyz")
            assert ready.status_code == 200
            assert ready.json() == {"status": "ready"}
    finally:
        store.close()


async def test_readyz_returns_503_when_store_fails_without_leaking_secrets(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)

    class BrokenStore:
        def get_generation(self):
            raise RuntimeError(
                f"sqlite exploded with {config.admin_password} and {config.papra_api_key}"
            )

    app = build_dashboard_app(config, BrokenStore(), fail_delay_s=0.0)
    async with _client_for(app) as client:
        ready = await client.get("/readyz")
        assert ready.status_code == 503
        assert ready.json() == {"status": "not_ready"}
        assert config.admin_password not in ready.text
        assert config.papra_api_key not in ready.text
        assert "Traceback" not in ready.text
        assert "sqlite exploded" not in ready.text


# --- Auth gate, login, cookie hardening, logout ------------------------------


async def test_unauthenticated_requests_redirect_get_and_reject_post(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            for path in ("/", "/mailboxes", "/jobs", "/mcp"):
                resp = await client.get(path)
                assert resp.status_code == 303, path
                assert resp.headers["location"] == "/login"

            for path in (
                "/logout",
                "/mailboxes/create",
                "/mailboxes/mb1/test",
                "/mailboxes/mb1/pause",
                "/mailboxes/mb1/unpause",
                "/mailboxes/mb1/activate",
                "/mailboxes/mb1/replay",
                "/mailboxes/mb1/delete",
            ):
                resp = await client.post(path, data={})
                assert resp.status_code == 401, path
    finally:
        store.close()


async def test_login_default_fail_delay_and_wrong_password_behavior(tmp_path, monkeypatch):
    from papra_suite.dashboard import build_dashboard_app

    sig = inspect.signature(build_dashboard_app)
    assert sig.parameters["fail_delay_s"].default == 1.0

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr("papra_suite.dashboard.asyncio.sleep", fake_sleep)
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.75)
        async with _client_for(app) as client:
            login_page = await client.get("/login")
            assert login_page.status_code == 200
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert login_page.headers.get(header) == expected

            wrong_pw = "wrong-submitted-password-canary"
            resp = await client.post("/login", data={"password": wrong_pw})
            assert resp.status_code == 401
            assert sleeps == [0.75]
            assert wrong_pw not in resp.text
            assert config.admin_password not in resp.text
            assert "set-cookie" not in resp.headers
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert resp.headers.get(header) == expected
    finally:
        store.close()


async def test_login_sets_hardened_cookie_and_rejects_tampered_expired_or_wrong_pw(tmp_path):
    from papra_suite.dashboard import build_dashboard_app
    from papra_suite.dashboard_auth import SESSION_COOKIE_NAME, SESSION_TTL_S, create_session_token

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        # HTTP request: HttpOnly, SameSite=Lax, Path=/, Max-Age=43200, NOT Secure
        async with _client_for(app, base_url="http://127.0.0.1:8080") as client:
            resp = await client.post("/login", data={"password": config.admin_password})
            assert resp.status_code == 303
            set_cookie = resp.headers["set-cookie"]
            assert f"{SESSION_COOKIE_NAME}=" in set_cookie
            assert "httponly" in set_cookie.lower()
            assert "samesite=lax" in set_cookie.lower()
            assert "path=/" in set_cookie.lower()
            assert f"max-age={SESSION_TTL_S}" in set_cookie.lower()
            assert "secure" not in set_cookie.lower()

            ok_page = await client.get("/")
            assert ok_page.status_code == 200

            # Tampered cookie rejected
            valid_cookie = client.cookies[SESSION_COOKIE_NAME]
            tampered = valid_cookie[:-1] + ("0" if valid_cookie[-1] != "0" else "1")
            client.cookies.set(SESSION_COOKIE_NAME, tampered)
            assert (await client.get("/")).status_code == 303

            # Expired cookie (> 12h old) rejected server-side
            expired = create_session_token(
                config.admin_password, now=time.time() - SESSION_TTL_S - 10
            )
            client.cookies.set(SESSION_COOKIE_NAME, expired)
            assert (await client.get("/")).status_code == 303

            # Cookie signed with a different admin password rejected
            other_pw_cookie = create_session_token("different-admin-password")
            client.cookies.set(SESSION_COOKIE_NAME, other_pw_cookie)
            assert (await client.get("/")).status_code == 303

        # HTTPS request sets Secure flag
        async with _client_for(app, base_url="https://dashboard.example.ts.net") as https_client:
            resp = await https_client.post("/login", data={"password": config.admin_password})
            assert resp.status_code == 303
            assert "secure" in resp.headers["set-cookie"].lower()
    finally:
        store.close()


async def test_dashboard_cookie_secure_config_forces_secure_cookie_over_http(tmp_path):
    from papra_suite.dashboard import build_dashboard_app
    from papra_suite.dashboard_auth import SESSION_COOKIE_NAME

    default_cfg = _make_config(tmp_path)
    assert default_cfg.dashboard_cookie_secure is False

    secure_cfg = _make_config(tmp_path, DASHBOARD_COOKIE_SECURE="true")
    assert secure_cfg.dashboard_cookie_secure is True

    false_cfg = _make_config(tmp_path, DASHBOARD_COOKIE_SECURE="false")
    assert false_cfg.dashboard_cookie_secure is False

    store = _make_store(tmp_path)
    try:
        # When DASHBOARD_COOKIE_SECURE=true, plain HTTP (as proxied by tailscale serve with
        # proxy_headers=False) still sets Secure on login and logout cookies.
        app_secure = build_dashboard_app(secure_cfg, store, fail_delay_s=0.0)
        async with _client_for(app_secure, base_url="http://127.0.0.1:8080") as client:
            login_resp = await client.post("/login", data={"password": secure_cfg.admin_password})
            assert login_resp.status_code == 303
            login_cookie = login_resp.headers["set-cookie"]
            assert f"{SESSION_COOKIE_NAME}=" in login_cookie
            assert "secure" in login_cookie.lower()

            # Simulate browser presenting the cookie back over TLS-terminated proxy
            raw_token = login_cookie.split(f"{SESSION_COOKIE_NAME}=", 1)[1].split(";", 1)[0]
            client.cookies.set(SESSION_COOKIE_NAME, raw_token)
            page = await client.get("/")
            assert page.status_code == 200
            csrf = _extract_csrf(page.text)
            logout_resp = await client.post("/logout", data={"csrf_token": csrf})
            assert logout_resp.status_code == 303
            assert "secure" in logout_resp.headers["set-cookie"].lower()

        # When DASHBOARD_COOKIE_SECURE=false over plain HTTP, Secure is omitted.
        app_plain = build_dashboard_app(false_cfg, store, fail_delay_s=0.0)
        async with _client_for(app_plain, base_url="http://127.0.0.1:8080") as client:
            login_resp = await client.post("/login", data={"password": false_cfg.admin_password})
            assert login_resp.status_code == 303
            assert "secure" not in login_resp.headers["set-cookie"].lower()
            csrf = _extract_csrf((await client.get("/")).text)
            logout_resp = await client.post("/logout", data={"csrf_token": csrf})
            assert logout_resp.status_code == 303
            assert "secure" not in logout_resp.headers["set-cookie"].lower()
    finally:
        store.close()


async def test_logout_clears_cookie_and_requires_csrf(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client)

            # Missing CSRF -> 403 and session stays valid
            bad = await client.post("/logout", data={})
            assert bad.status_code == 403
            assert (await client.get("/")).status_code == 200

            # Forged CSRF -> 403 and session stays valid
            forged = await client.post("/logout", data={"csrf_token": "forged"})
            assert forged.status_code == 403
            assert (await client.get("/")).status_code == 200

            # Valid CSRF -> 303 to /login and cookie cleared
            good = await client.post("/logout", data={"csrf_token": csrf})
            assert good.status_code == 303
            assert good.headers["location"] == "/login"
            assert (await client.get("/")).status_code == 303
    finally:
        store.close()


# --- CSRF protection across every POST action --------------------------------


async def test_missing_or_forged_csrf_on_every_post_returns_403_with_zero_mutation(
    tmp_path, monkeypatch
):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_remote", name="Finance")
    mid = store.create_mailbox(
        org_id=org_id, host="imap.example", port=993,
        username="u", password="mb-secret-password", operator_paused=True,
    )
    # Activate a second mailbox so pause/replay/unpause are all valid targets
    mid_active = store.create_mailbox(
        org_id=org_id, host="imap2.example", port=993,
        username="u2", password="mb-secret-password-2", operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid_active), uidvalidity="100", uid_next=50
    )

    network_calls: list[str] = []
    monkeypatch.setattr(
        "papra_suite.mail.MailboxSession.connect",
        lambda self: network_calls.append("imap"),
    )
    monkeypatch.setattr(
        "papra_suite.papra_client.PapraClient.list_documents",
        lambda *a, **k: network_calls.append("papra"),
    )

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client)
            before_paused = store.get_mailbox(mid)
            before_active = store.get_mailbox(mid_active)

            post_cases = [
                ("/logout", {}),
                ("/mailboxes/create", {
                    "host": "imap3.example", "port": "993", "username": "u3",
                    "password": "pw", "org_id": org_id,
                }),
                (f"/mailboxes/{mid}/test", {}),
                (f"/mailboxes/{mid_active}/pause", {}),
                (f"/mailboxes/{mid}/unpause", {}),
                (f"/mailboxes/{mid}/activate", {}),
                (f"/mailboxes/{mid_active}/replay", {"confirm_replay": "yes", "from_uid": "10"}),
                (f"/mailboxes/{mid}/delete", {"confirm_delete": "yes"}),
            ]

            for path, payload in post_cases:
                resp_missing = await client.post(path, data=payload)
                assert resp_missing.status_code == 403, f"missing csrf on {path}"
                resp_forged = await client.post(
                    path, data={**payload, "csrf_token": "not-a-valid-token"}
                )
                assert resp_forged.status_code == 403, f"forged csrf on {path}"

            assert network_calls == []
            assert len(store.list_mailboxes()) == 2
            assert store.get_mailbox(mid) == before_paused
            assert store.get_mailbox(mid_active) == before_active
    finally:
        store.close()


# --- Status page: reachability, mailbox health, queue, ledger, escaping, no secrets ---


async def test_status_page_renders_health_counts_escapes_html_and_leaks_no_secrets(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(
        tmp_path, PAPRA_ALLOWED_SENDERS="alice@example.com,corp.example"
    )
    store = _make_store(tmp_path)
    xss_org = '<script>alert("org")</script>'
    xss_host = '<img src=x onerror="alert(1)">'
    mb_secret = "imap-ultra-secret-password-999"

    org_id = store.create_org(papra_org_id="org_xss", name=xss_org)
    mid = store.create_mailbox(
        org_id=org_id, host=xss_host, port=993,
        username="user@example", password=mb_secret,
    )
    store.record_poll_failure(
        mid, f'<b>bad</b> {mb_secret} {config.admin_password} {config.papra_api_key}'
    )
    store.enqueue_job(
        kind="index", papra_org_id="org_xss", document_id="doc_1",
        content_hash="h1", payload={},
    )
    store.enqueue_job(
        kind="ocr", papra_org_id="org_xss", document_id="doc_2",
        content_hash="h2", payload={},
    )
    store.ledger_upsert_reference(
        papra_org_id="org_xss", papra_document_id="doc_1", file_hash="fh1"
    )
    store.ledger_set_kreuzakt_id(
        papra_org_id="org_xss", papra_document_id="doc_1", kreuzakt_id=7, generation=1
    )
    store.ledger_record_delivery(
        papra_org_id="org_xss", papra_document_id="doc_1",
        delivered_at="2026-12-01T12:00:00+00:00",
        delivered_sha="sha_a", generation=1,
    )
    store.ledger_record_content_conflict(
        "org_xss", "doc_1", held_sha="sha_b", new_sha="sha_c"
    )

    try:
        # Healthy Papra & Kreuzakt
        app_ok = build_dashboard_app(
            config, store, papra=FakePapra(healthy=True),
            kreuzakt=FakeKreuzakt(status="ok"), fail_delay_s=0.0,
        )
        async with _client_for(app_ok) as client:
            await _login(client)
            resp = await client.get("/")
            assert resp.status_code == 200
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert resp.headers.get(header) == expected

            body = resp.text
            # Navigation links present
            assert 'href="/"' in body
            assert 'href="/mailboxes"' in body
            assert 'href="/jobs"' in body
            assert 'href="/mcp"' in body
            assert 'action="/logout"' in body

            # Service statuses asserted independently
            assert '<strong>Papra</strong><br><span class="badge badge-ok">ok</span>' in body
            assert '<strong>Kreuzakt</strong><br><span class="badge badge-ok">ok</span>' in body

            # Escaped dynamic strings (raw HTML tags never appear unescaped)
            assert xss_org not in body
            assert html_mod.escape(xss_org, quote=True) in body
            assert xss_host not in body
            assert html_mod.escape(xss_host, quote=True) in body
            assert "<b>bad</b>" not in body
            assert html_mod.escape("<b>bad</b>", quote=True) in body

            # ZERO secrets leaked anywhere
            for secret in (mb_secret, config.admin_password,
                           config.papra_api_key, config.llm_api_key):
                assert secret not in body

            # Exact structured metric assertions (never bare digit substring checks)
            assert "<strong>Allowed Senders</strong><br><span>2 configured</span>" in body
            assert "<strong>Content Conflicts</strong><br><span>1</span>" in body
            assert "<tr><td>index</td><td>1</td><td>0</td><td>0</td><td>0</td></tr>" in body
            assert "<tr><td>ocr</td><td>1</td><td>0</td><td>0</td><td>0</td></tr>" in body
            assert "<tr><td>title</td><td>0</td><td>0</td><td>0</td><td>0</td></tr>" in body
            assert "<strong>References</strong><br>1</div>" in body
            assert "<strong>Indexed (current)</strong><br>1</div>" in body
            assert "<strong>Delivered</strong><br>1</div>" in body

        # Mixed reachability: Papra ok while Kreuzakt unreachable (proves independent status)
        app_mixed = build_dashboard_app(
            config, store, papra=FakePapra(healthy=True),
            kreuzakt=FakeKreuzakt(fail=True), fail_delay_s=0.0,
        )
        async with _client_for(app_mixed) as client:
            await _login(client)
            resp = await client.get("/")
            assert resp.status_code == 200
            assert '<strong>Papra</strong><br><span class="badge badge-ok">ok</span>' in resp.text
            assert (
                '<strong>Kreuzakt</strong><br><span class="badge badge-err">unreachable</span>'
                in resp.text
            )

        # Unreachable Papra & Kreuzakt do not crash Status page
        app_down = build_dashboard_app(
            config, store, papra=FakePapra(healthy=False),
            kreuzakt=FakeKreuzakt(fail=True), fail_delay_s=0.0,
        )
        async with _client_for(app_down) as client:
            await _login(client)
            resp = await client.get("/")
            assert resp.status_code == 200
            assert (
                '<strong>Papra</strong><br><span class="badge badge-err">unreachable</span>'
                in resp.text
            )
            assert (
                '<strong>Kreuzakt</strong><br><span class="badge badge-err">unreachable</span>'
                in resp.text
            )

        # Not-configured clients render cleanly
        app_none = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app_none) as client:
            await _login(client)
            resp = await client.get("/")
            assert resp.status_code == 200
            assert (
                '<strong>Papra</strong><br><span class="badge badge-warn">not_configured</span>'
                in resp.text
            )
            assert (
                '<strong>Kreuzakt</strong><br><span class="badge badge-warn">not_configured</span>'
                in resp.text
            )
    finally:
        store.close()


# --- Mailboxes page CRUD, test, activate, pause/unpause, guarded replay, delete ---


async def test_mailboxes_crud_and_guarded_operations(tmp_path, monkeypatch):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)

    # Stub Papra remote org check used by onboard_mailbox
    papra_checks: list[str] = []

    async def fake_list_documents(self, org_id, **kwargs):
        papra_checks.append(org_id)
        return [], 0

    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", fake_list_documents)

    # Stub IMAP connection for test & activate
    imap_calls: list[str] = []

    class FakeIMAP:
        fail = False
        values = {"UIDVALIDITY": [b"777"], "UIDNEXT": [b"25"]}

        def __init__(self, *args, **kwargs):
            imap_calls.append("connect")

        def login(self, user, pw):
            imap_calls.append("login")
            if self.fail:
                raise RuntimeError("bad creds")

        def select(self, folder, *, readonly=False):
            assert folder == "INBOX" and readonly is True
            imap_calls.append("examine")
            return "OK", [b"24"]

        def response(self, name):
            imap_calls.append(name)
            return name, self.values[name]

        def logout(self):
            imap_calls.append("logout")

    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4_SSL", FakeIMAP)

    mb_password = "mailbox-create-secret-xyz"
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client)

            # 1. Create mailbox via onboard_mailbox (lands PAUSED)
            create_resp = await client.post(
                "/mailboxes/create",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "papra_org_1",
                    "org_name": "Accounting",
                    "host": "imap.accounting.example",
                    "port": "993",
                    "username": "bills@example.com",
                    "password": mb_password,
                    "ssl_mode": "ssl",
                    "poll_interval_s": "180",
                },
            )
            assert create_resp.status_code == 303
            assert create_resp.headers["location"] == "/mailboxes?msg=mailbox_created"
            assert papra_checks == ["papra_org_1"]
            mailboxes = store.list_mailboxes()
            assert len(mailboxes) == 1
            mb = mailboxes[0]
            assert mb.operator_paused is True
            assert mb.enabled is False
            assert mb.activation_uidvalidity is None

            # Render /mailboxes and ensure no secrets and no arbitrary query reflection
            page = await client.get("/mailboxes?msg=<script>alert(1)</script>")
            assert page.status_code == 200
            assert "<script>alert(1)</script>" not in page.text
            assert mb_password not in page.text
            assert config.admin_password not in page.text
            assert config.papra_api_key not in page.text
            assert "imap.accounting.example" in page.text
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert page.headers.get(header) == expected

            # 2. Test connection (nonmutating)
            before_test = store.get_mailbox(mb.id)
            test_resp = await client.post(
                f"/mailboxes/{mb.id}/test", data={"csrf_token": csrf}
            )
            assert test_resp.status_code == 303
            assert test_resp.headers["location"] == "/mailboxes?msg=connection_ok"
            assert imap_calls == ["connect", "login", "examine", "logout"]
            assert store.get_mailbox(mb.id) == before_test

            # 3. Unpause MUST be refused before activation
            unpause_early = await client.post(
                f"/mailboxes/{mb.id}/unpause", data={"csrf_token": csrf}
            )
            assert unpause_early.status_code == 303
            assert unpause_early.headers["location"] == "/mailboxes?msg=activation_required"
            assert store.get_mailbox(mb.id).operator_paused is True
            assert store.get_mailbox(mb.id).enabled is False

            # 4. Activate persists activation boundary without ingesting history
            imap_calls.clear()
            act_resp = await client.post(
                f"/mailboxes/{mb.id}/activate", data={"csrf_token": csrf}
            )
            assert act_resp.status_code == 303
            assert act_resp.headers["location"] == "/mailboxes?msg=mailbox_activated"
            activated = store.get_mailbox(mb.id)
            assert activated.enabled is True
            assert activated.operator_paused is False
            assert activated.activation_uidvalidity == "777"
            assert activated.activation_uid_next == 25
            assert activated.last_seen_uid == 24
            assert activated.last_poll_at is None

            # Re-activating an already activated mailbox is refused without network
            imap_calls.clear()
            act_again = await client.post(
                f"/mailboxes/{mb.id}/activate", data={"csrf_token": csrf}
            )
            assert act_again.status_code == 303
            assert act_again.headers["location"] == "/mailboxes?msg=mailbox_not_activatable"
            assert imap_calls == []

            # 5. Pause and unpause after activation
            pause_resp = await client.post(
                f"/mailboxes/{mb.id}/pause", data={"csrf_token": csrf}
            )
            assert pause_resp.status_code == 303
            assert pause_resp.headers["location"] == "/mailboxes?msg=mailbox_paused"
            assert store.get_mailbox(mb.id).operator_paused is True
            assert store.get_mailbox(mb.id).enabled is False

            unpause_resp = await client.post(
                f"/mailboxes/{mb.id}/unpause", data={"csrf_token": csrf}
            )
            assert unpause_resp.status_code == 303
            assert unpause_resp.headers["location"] == "/mailboxes?msg=mailbox_unpaused"
            assert store.get_mailbox(mb.id).operator_paused is False
            assert store.get_mailbox(mb.id).enabled is True

            # 6. Guarded replay: refused without confirm_replay=yes
            replay_no_confirm = await client.post(
                f"/mailboxes/{mb.id}/replay",
                data={"csrf_token": csrf, "from_uid": "10"},
            )
            assert replay_no_confirm.status_code == 303
            assert replay_no_confirm.headers["location"] == (
                "/mailboxes?msg=replay_confirmation_required"
            )
            assert store.get_mailbox(mb.id).last_seen_uid == 24

            # Guarded replay: refused while mailbox is active (must pause first)
            replay_active = await client.post(
                f"/mailboxes/{mb.id}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "10"},
            )
            assert replay_active.status_code == 303
            assert replay_active.headers["location"] == "/mailboxes?msg=pause_before_replay"
            assert store.get_mailbox(mb.id).last_seen_uid == 24

            # Pause mailbox before replaying its cursor
            pause_for_replay = await client.post(
                f"/mailboxes/{mb.id}/pause", data={"csrf_token": csrf}
            )
            assert pause_for_replay.headers["location"] == "/mailboxes?msg=mailbox_paused"

            # Guarded replay: refused when moving cursor forward
            replay_fwd = await client.post(
                f"/mailboxes/{mb.id}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "99"},
            )
            assert replay_fwd.status_code == 303
            assert replay_fwd.headers["location"] == "/mailboxes?msg=replay_forward_refused"
            assert store.get_mailbox(mb.id).last_seen_uid == 24

            # Guarded replay: succeeds when paused, confirmed, and rewinding
            replay_ok = await client.post(
                f"/mailboxes/{mb.id}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "10"},
            )
            assert replay_ok.status_code == 303
            assert replay_ok.headers["location"] == "/mailboxes?msg=mailbox_replayed"
            assert store.get_mailbox(mb.id).last_seen_uid == 10

            # Guarded replay: refused when epoch-blocked
            assert store.block_mailbox_epoch(
                store.get_mailbox(mb.id), observed="888", reason="uidvalidity_changed"
            )
            replay_blocked = await client.post(
                f"/mailboxes/{mb.id}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "5"},
            )
            assert replay_blocked.status_code == 303
            assert replay_blocked.headers["location"] == "/mailboxes?msg=epoch_recovery_required"
            assert store.get_mailbox(mb.id).last_seen_uid == 10

            # Unpause also refused when epoch-blocked
            unpause_blocked = await client.post(
                f"/mailboxes/{mb.id}/unpause", data={"csrf_token": csrf}
            )
            assert unpause_blocked.status_code == 303
            assert unpause_blocked.headers["location"] == "/mailboxes?msg=epoch_recovery_required"
            assert store.get_mailbox(mb.id).enabled is False

            # 7. Delete: refused without confirm_delete=yes, succeeds when confirmed
            del_no_confirm = await client.post(
                f"/mailboxes/{mb.id}/delete", data={"csrf_token": csrf}
            )
            assert del_no_confirm.status_code == 303
            assert del_no_confirm.headers["location"] == (
                "/mailboxes?msg=delete_confirmation_required"
            )
            assert store.get_mailbox(mb.id) is not None

            del_ok = await client.post(
                f"/mailboxes/{mb.id}/delete",
                data={"csrf_token": csrf, "confirm_delete": "yes"},
            )
            assert del_ok.status_code == 303
            assert del_ok.headers["location"] == "/mailboxes?msg=mailbox_deleted"
            assert store.get_mailbox(mb.id) is None
    finally:
        store.close()


# --- serve() wiring & uvicorn config -----------------------------------------


def test_dashboard_uvicorn_config_disables_access_log_and_proxy_headers(tmp_path):
    from papra_suite.dashboard import dashboard_uvicorn_kwargs

    config = _make_config(tmp_path, DASHBOARD_BIND="127.0.0.1:8123")
    kwargs = dashboard_uvicorn_kwargs(config)
    assert kwargs["host"] == "127.0.0.1"
    assert kwargs["port"] == 8123
    assert kwargs["access_log"] is False
    assert kwargs["log_config"] is None
    assert kwargs["proxy_headers"] is False


async def test_serve_starts_dashboard_listener_only_when_enabled(tmp_path, monkeypatch):
    import papra_suite.dashboard as dashboard_mod
    from papra_suite.pipeline import serve

    started: list[SimpleNamespace] = []

    async def fake_dashboard_listener(
        config, store, *, papra=None, kreuzakt=None, stop=None,
        on_mailbox_active=None, is_mailbox_polling=None,
    ):
        started.append(
            SimpleNamespace(
                config=config,
                store=store,
                papra=papra,
                kreuzakt=kreuzakt,
                stop=stop,
                on_mailbox_active=on_mailbox_active,
                is_mailbox_polling=is_mailbox_polling,
            )
        )
        if stop is not None:
            await stop.wait()

    monkeypatch.setattr(dashboard_mod, "run_dashboard_listener", fake_dashboard_listener)

    # Disabled by default -> dashboard listener is NOT started
    store_off = _make_store(tmp_path / "off")
    try:
        cfg_off = _make_config(tmp_path / "off")
        assert cfg_off.dashboard_enabled is False
        stop = asyncio.Event()

        async def stop_soon():
            await asyncio.sleep(0.05)
            stop.set()

        asyncio.get_running_loop().create_task(stop_soon())
        await serve(cfg_off, stop=stop, store=store_off)
        assert started == []
    finally:
        store_off.close()

    # Enabled -> dashboard listener IS started with shared store/clients/stop
    store_on = _make_store(tmp_path / "on")
    try:
        cfg_on = _make_config(tmp_path / "on", PAPRA_DASHBOARD_ENABLED="true")
        assert cfg_on.dashboard_enabled is True
        stop = asyncio.Event()

        async def stop_once_started():
            for _ in range(100):
                if started:
                    break
                await asyncio.sleep(0.01)
            stop.set()

        asyncio.get_running_loop().create_task(stop_once_started())
        await serve(cfg_on, stop=stop, store=store_on)
        assert len(started) == 1
        assert started[0].config is cfg_on
        assert started[0].store is store_on
        assert started[0].papra is not None
        assert started[0].kreuzakt is not None
        assert started[0].stop is stop
    finally:
        store_on.close()


async def test_mailboxes_existing_org_failed_test_and_invalid_replay_inputs(tmp_path, monkeypatch):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="existing_remote", name="Existing Org")

    async def fake_list_documents(self, papra_org_id, **kwargs):
        if papra_org_id == "denied_remote":
            raise RuntimeError("403 forbidden")
        return [], 0

    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", fake_list_documents)

    class FailingIMAP:
        def __init__(self, *args, **kwargs):
            pass

        def login(self, user, pw):
            raise RuntimeError("login failed")

        def logout(self):
            pass

    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4_SSL", FailingIMAP)

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client)

            # Create assigned to existing local org_id
            resp = await client.post(
                "/mailboxes/create",
                data={
                    "csrf_token": csrf,
                    "org_id": org_id,
                    "host": "imap.existing.example",
                    "port": "993",
                    "username": "inbox@existing.example",
                    "password": "secret-pw",
                    "ssl_mode": "ssl",
                    "poll_interval_s": "300",
                },
            )
            assert resp.status_code == 303
            assert resp.headers["location"] == "/mailboxes?msg=mailbox_created"
            mb = store.list_mailboxes()[0]
            assert mb.org_id == org_id

            # Denied Papra org creates nothing
            denied = await client.post(
                "/mailboxes/create",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "denied_remote",
                    "org_name": "Denied",
                    "host": "imap.denied.example",
                    "port": "993",
                    "username": "u",
                    "password": "pw",
                },
            )
            assert denied.status_code == 303
            assert denied.headers["location"] == "/mailboxes?msg=organisation_access_failed"
            assert len(store.list_mailboxes()) == 1

            # Failing connection test redirects with fixed code and does not mutate store
            before = store.get_mailbox(mb.id)
            t_resp = await client.post(f"/mailboxes/{mb.id}/test", data={"csrf_token": csrf})
            assert t_resp.status_code == 303
            assert t_resp.headers["location"] == "/mailboxes?msg=connection_failed"
            assert store.get_mailbox(mb.id) == before

            # Direct Store guard: set_mailbox_operator_paused(False) refuses before activation
            assert store.set_mailbox_operator_paused(mb.id, False) is False
            assert store.get_mailbox(mb.id).operator_paused is True
            assert store.get_mailbox(mb.id).enabled is False

            # Activate directly via store, pause, then test negative and blank from_uid replay
            assert store.activate_mailbox_boundary(
                store.get_mailbox(mb.id), uidvalidity="55", uid_next=20
            )
            assert store.set_mailbox_operator_paused(mb.id, True) is True
            bad_uid = await client.post(
                f"/mailboxes/{mb.id}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "-1"},
            )
            assert bad_uid.headers["location"] == "/mailboxes?msg=invalid_from_uid"
            assert store.get_mailbox(mb.id).last_seen_uid == 19

            full_rewind = await client.post(
                f"/mailboxes/{mb.id}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": ""},
            )
            assert full_rewind.headers["location"] == "/mailboxes?msg=mailbox_replayed"
            assert store.get_mailbox(mb.id).last_seen_uid is None

            # Authenticated Part 2 stub pages render cleanly with security headers
            for stub_path in ("/jobs", "/mcp"):
                stub_resp = await client.get(stub_path)
                assert stub_resp.status_code == 200
                for header, expected in EXPECTED_SECURITY_HEADERS.items():
                    assert stub_resp.headers.get(header) == expected
    finally:
        store.close()


async def test_run_dashboard_listener_shuts_down_cleanly_on_stop(tmp_path, monkeypatch):
    import uvicorn

    from papra_suite.dashboard import run_dashboard_listener

    config = _make_config(tmp_path, DASHBOARD_BIND="127.0.0.1:8124")
    store = _make_store(tmp_path)
    recorded: dict = {}

    class FakeServer:
        def __init__(self, uv_config):
            recorded["uv_config"] = uv_config
            self.should_exit = False
            self.started = asyncio.Event()

        async def serve(self):
            self.started.set()
            while not self.should_exit:
                await asyncio.sleep(0.01)
            recorded["exited_cleanly"] = True

    monkeypatch.setattr(uvicorn, "Server", FakeServer)

    stop = asyncio.Event()

    async def trigger_stop():
        await asyncio.sleep(0.05)
        stop.set()

    try:
        asyncio.get_running_loop().create_task(trigger_stop())
        await run_dashboard_listener(config, store, stop=stop)
        assert recorded["exited_cleanly"] is True
        assert recorded["uv_config"].host == "127.0.0.1"
        assert recorded["uv_config"].port == 8124
        assert recorded["uv_config"].access_log is False
        assert recorded["uv_config"].log_config is None
        assert recorded["uv_config"].proxy_headers is False
    finally:
        store.close()


# --- Fix Round 1 tests -------------------------------------------------------


async def test_non_ascii_and_cross_session_csrf_tokens_return_403_not_500(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_csrf", name="CSRF Org")
    mid = store.create_mailbox(
        org_id=org_id, host="imap.example", port=993,
        username="u", password="pw", operator_paused=True,
    )
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client_a, _client_for(app) as client_b:
            await _login(client_a)
            csrf_b = await _login(client_b)

            # Non-ASCII CSRF token must return 403, never 500 TypeError
            resp_non_ascii = await client_a.post(
                f"/mailboxes/{mid}/delete",
                data={"csrf_token": "é", "confirm_delete": "yes"},
            )
            assert resp_non_ascii.status_code == 403
            assert store.get_mailbox(mid) is not None

            # Cross-session CSRF token must return 403 and perform zero mutation
            resp_cross = await client_a.post(
                f"/mailboxes/{mid}/delete",
                data={"csrf_token": csrf_b, "confirm_delete": "yes"},
            )
            assert resp_cross.status_code == 403
            assert store.get_mailbox(mid) is not None
    finally:
        store.close()


async def test_security_headers_present_on_all_responses(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            # 200 JSON probe
            r_health = await client.get("/healthz")
            assert r_health.status_code == 200
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert r_health.headers.get(header) == expected, f"/healthz missing {header}"

            # 303 redirect (unauthenticated GET)
            r_redir = await client.get("/")
            assert r_redir.status_code == 303
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert r_redir.headers.get(header) == expected, f"303 missing {header}"

            # 401 (unauthenticated POST)
            r_401 = await client.post("/logout", data={})
            assert r_401.status_code == 401
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert r_401.headers.get(header) == expected, f"401 missing {header}"

            # 404 (unknown route)
            r_404 = await client.get("/does-not-exist")
            assert r_404.status_code == 404
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert r_404.headers.get(header) == expected, f"404 missing {header}"

            # 403 (bad CSRF after login)
            await _login(client)
            r_403 = await client.post("/logout", data={"csrf_token": "bad"})
            assert r_403.status_code == 403
            for header, expected in EXPECTED_SECURITY_HEADERS.items():
                assert r_403.headers.get(header) == expected, f"403 missing {header}"
    finally:
        store.close()


async def test_preexisting_mailbox_pause_unpause_resets_failures_and_unactivated_replay_refused(
    tmp_path,
):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_legacy", name="Legacy")

    # (a) Pre-existing mailbox with poll history (no activation_* columns) and failures
    legacy_mid = store.create_mailbox(
        org_id=org_id, host="imap.legacy.example", port=993,
        username="legacy", password="secret", operator_paused=False,
    )
    store.record_poll_success(legacy_mid, last_seen_uid=42, uidvalidity="1001")
    store.record_poll_failure(legacy_mid, "transient error")
    store.record_poll_failure(legacy_mid, "transient error 2")
    assert store.get_mailbox(legacy_mid).consecutive_failures == 2

    # (b) Newly onboarded unactivated mailbox (neither activation boundary nor poll history)
    fresh_mid = store.create_mailbox(
        org_id=org_id, host="imap.fresh.example", port=993,
        username="fresh", password="secret", operator_paused=True,
    )

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client)

            # Mailboxes page omits Replay form for unactivated mailbox, renders it for legacy one
            page = await client.get("/mailboxes")
            assert page.status_code == 200
            assert f'action="/mailboxes/{legacy_mid}/replay"' in page.text
            assert f'action="/mailboxes/{fresh_mid}/replay"' not in page.text

            # Pause then unpause pre-existing mailbox -> succeeds and resets consecutive_failures=0
            p_resp = await client.post(
                f"/mailboxes/{legacy_mid}/pause", data={"csrf_token": csrf}
            )
            assert p_resp.status_code == 303
            assert p_resp.headers["location"] == "/mailboxes?msg=mailbox_paused"
            assert store.get_mailbox(legacy_mid).operator_paused is True
            assert store.get_mailbox(legacy_mid).enabled is False

            u_resp = await client.post(
                f"/mailboxes/{legacy_mid}/unpause", data={"csrf_token": csrf}
            )
            assert u_resp.status_code == 303
            assert u_resp.headers["location"] == "/mailboxes?msg=mailbox_unpaused"
            unpaused = store.get_mailbox(legacy_mid)
            assert unpaused.operator_paused is False
            assert unpaused.enabled is True
            assert unpaused.consecutive_failures == 0

            # Direct POST replay against unactivated mailbox is refused with activation_required
            r_fresh = await client.post(
                f"/mailboxes/{fresh_mid}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "0"},
            )
            assert r_fresh.status_code == 303
            assert r_fresh.headers["location"] == "/mailboxes?msg=activation_required"
            assert store.get_mailbox(fresh_mid).last_seen_uid is None
            assert store.get_mailbox(fresh_mid).operator_paused is True
    finally:
        store.close()


async def test_replay_rejects_huge_from_uid_without_500(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_uid", name="UID Org")
    mid = store.create_mailbox(
        org_id=org_id, host="imap.example", port=993,
        username="u", password="pw", operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid), uidvalidity="10", uid_next=50
    )
    assert store.set_mailbox_operator_paused(mid, True) is True

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client)
            resp = await client.post(
                f"/mailboxes/{mid}/replay",
                data={
                    "csrf_token": csrf,
                    "confirm_replay": "yes",
                    "from_uid": "1000000000000000000000000000000",
                },
            )
            assert resp.status_code == 303
            assert resp.headers["location"] == "/mailboxes?msg=invalid_from_uid"
            assert store.get_mailbox(mid).last_seen_uid == 49
    finally:
        store.close()


async def test_mailboxes_page_escapes_html_in_org_host_username_and_error(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    xss_org = '<script>alert("mb_org")</script>'
    xss_host = '<img src=x onerror="host_xss()">'
    xss_user = '<b>user@example.com</b>'
    xss_err = '<svg onload="err_xss()">'
    mb_secret = "mb-xss-secret-pw"

    org_id = store.create_org(papra_org_id="org_mb_xss", name=xss_org)
    mid = store.create_mailbox(
        org_id=org_id, host=xss_host, port=993,
        username=xss_user, password=mb_secret,
    )
    store.record_poll_failure(mid, f"{xss_err} {mb_secret}")

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client)
            resp = await client.get("/mailboxes")
            assert resp.status_code == 200
            body = resp.text
            for raw in (xss_org, xss_host, xss_user, xss_err):
                assert raw not in body
                assert html_mod.escape(raw, quote=True) in body
            assert mb_secret not in body
            assert config.admin_password not in body
    finally:
        store.close()


async def test_dashboard_invokes_on_mailbox_active_and_serve_spawns_poller(tmp_path, monkeypatch):
    import papra_suite.dashboard as dashboard_mod
    import papra_suite.pipeline as pipeline_mod
    from papra_suite.dashboard import build_dashboard_app
    from papra_suite.pipeline import serve

    config = _make_config(tmp_path, PAPRA_DASHBOARD_ENABLED="true")
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_dyn", name="Dynamic Org")
    mid = store.create_mailbox(
        org_id=org_id, host="imap.dyn.example", port=993,
        username="u", password="pw", operator_paused=True,
    )

    class FakeIMAP:
        def __init__(self, *args, **kwargs):
            pass

        def login(self, user, pw):
            pass

        def select(self, folder, *, readonly=False):
            return "OK", [b"10"]

        def response(self, name):
            return name, [b"555" if name == "UIDVALIDITY" else b"11"]

        def logout(self):
            pass

    monkeypatch.setattr("papra_suite.mail.imaplib.IMAP4_SSL", FakeIMAP)

    # Part A: direct dashboard callback invocations for activate, unpause, replay
    activated_ids: list[str] = []
    try:
        app = build_dashboard_app(
            config, store, fail_delay_s=0.0,
            on_mailbox_active=activated_ids.append,
        )
        async with _client_for(app) as client:
            csrf = await _login(client)
            r_act = await client.post(f"/mailboxes/{mid}/activate", data={"csrf_token": csrf})
            assert r_act.headers["location"] == "/mailboxes?msg=mailbox_activated"
            assert activated_ids == [mid]

            await client.post(f"/mailboxes/{mid}/pause", data={"csrf_token": csrf})
            assert activated_ids == [mid]  # pause does NOT invoke callback

            r_unp = await client.post(f"/mailboxes/{mid}/unpause", data={"csrf_token": csrf})
            assert r_unp.headers["location"] == "/mailboxes?msg=mailbox_unpaused"
            assert activated_ids == [mid, mid]

            # Replay on disabled_after_failures rewinds, re-enables, and invokes on_mailbox_active
            for i in range(3):
                store.record_poll_failure(mid, f"fail {i}")
            assert store.get_mailbox(mid).enabled is False
            r_rep = await client.post(
                f"/mailboxes/{mid}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "5"},
            )
            assert r_rep.headers["location"] == "/mailboxes?msg=mailbox_replayed"
            assert activated_ids == [mid, mid, mid]

            # Replay while paused must NOT invoke on_mailbox_active
            await client.post(f"/mailboxes/{mid}/pause", data={"csrf_token": csrf})
            r_rep_paused = await client.post(
                f"/mailboxes/{mid}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "2"},
            )
            assert r_rep_paused.headers["location"] == "/mailboxes?msg=mailbox_replayed"
            assert activated_ids == [mid, mid, mid]
    finally:
        store.close()

    # Part B: end-to-end inside serve() — activating a paused mailbox spawns _poll_loop
    store2 = _make_store(tmp_path / "serve_dyn")
    org2 = store2.create_org(papra_org_id="org_dyn2", name="Dynamic Org 2")
    mid2 = store2.create_mailbox(
        org_id=org2, host="imap.dyn2.example", port=993,
        username="u", password="pw", operator_paused=True,
    )
    cfg2 = _make_config(tmp_path / "serve_dyn", PAPRA_DASHBOARD_ENABLED="true")
    polled_ids: list[str] = []
    poller_started = asyncio.Event()

    async def fake_poll_loop(store_arg, papra_arg, mailbox, *, allowlist, polling_active=None):
        polled_ids.append(mailbox.id)
        poller_started.set()
        await asyncio.sleep(60)

    monkeypatch.setattr(pipeline_mod, "_poll_loop", fake_poll_loop)

    async def fake_dashboard_listener(
        cfg_arg, store_arg, *, papra=None, kreuzakt=None, stop=None,
        on_mailbox_active=None, is_mailbox_polling=None,
    ):
        assert on_mailbox_active is not None
        app2 = build_dashboard_app(
            cfg_arg, store_arg, papra=papra, kreuzakt=kreuzakt,
            fail_delay_s=0.0, on_mailbox_active=on_mailbox_active,
        )
        async with _client_for(app2) as client:
            csrf = await _login(client)
            # Initially no pollers are running because mid2 was paused at startup
            assert polled_ids == []
            resp = await client.post(f"/mailboxes/{mid2}/activate", data={"csrf_token": csrf})
            assert resp.headers["location"] == "/mailboxes?msg=mailbox_activated"
        await asyncio.wait_for(poller_started.wait(), timeout=2.0)
        if stop is not None:
            stop.set()

    monkeypatch.setattr(dashboard_mod, "run_dashboard_listener", fake_dashboard_listener)

    stop = asyncio.Event()
    try:
        await serve(cfg2, stop=stop, store=store2)
        assert polled_ids == [mid2]
    finally:
        store2.close()


async def test_serve_propagates_dashboard_listener_death_and_sets_stop(tmp_path, monkeypatch):
    import papra_suite.dashboard as dashboard_mod
    from papra_suite.dashboard import DashboardListenerDied
    from papra_suite.pipeline import serve

    config = _make_config(tmp_path, PAPRA_DASHBOARD_ENABLED="true")
    store = _make_store(tmp_path)

    async def dying_dashboard(
        cfg_arg, store_arg, *, papra=None, kreuzakt=None, stop=None,
        on_mailbox_active=None, is_mailbox_polling=None,
    ):
        await asyncio.sleep(0.02)
        raise DashboardListenerDied("port 8080 already in use")

    monkeypatch.setattr(dashboard_mod, "run_dashboard_listener", dying_dashboard)

    stop = asyncio.Event()
    try:
        with pytest.raises(DashboardListenerDied, match="port 8080 already in use"):
            await asyncio.wait_for(serve(config, stop=stop, store=store), timeout=2.0)
        assert stop.is_set()
    finally:
        store.close()


# --- Fix Round 2 tests -------------------------------------------------------


def test_store_pause_refused_while_epoch_verification_armed(tmp_path):
    store = _make_store(tmp_path)
    try:
        org_id = store.create_org(papra_org_id="org_arm", name="Arm Org")
        mid = store.create_mailbox(
            org_id=org_id, host="imap.arm.example", port=993,
            username="u", password="pw", operator_paused=True,
        )
        assert store.activate_mailbox_boundary(
            store.get_mailbox(mid), uidvalidity="100", uid_next=10
        )
        assert store.arm_mailbox_verification(store.get_mailbox(mid), "tok-armed") is True

        # Pausing while epoch_verification_token is armed must fail and leave row untouched
        assert store.set_mailbox_operator_paused(mid, True) is False
        armed = store.get_mailbox(mid)
        assert armed.operator_paused is False
        assert armed.enabled is True
        assert armed.epoch_verification_token == "tok-armed"

        # finish_mailbox_verification CAS must still succeed afterward
        assert store.finish_mailbox_verification(armed, observed="100") is True
        finished = store.get_mailbox(mid)
        assert finished.epoch_verification_token is None

        # Once disarmed, pause succeeds normally
        assert store.set_mailbox_operator_paused(mid, True) is True
        paused = store.get_mailbox(mid)
        assert paused.operator_paused is True
        assert paused.enabled is False
    finally:
        store.close()


async def test_dashboard_pause_returns_poll_in_flight_when_polling_or_armed(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_pif", name="PIF Org")
    mid = store.create_mailbox(
        org_id=org_id, host="imap.pif.example", port=993,
        username="u", password="pw", operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid), uidvalidity="200", uid_next=20
    )

    polling_flag = {"active": True}
    try:
        app = build_dashboard_app(
            config, store, fail_delay_s=0.0,
            is_mailbox_polling=lambda mailbox_id: polling_flag["active"] and mailbox_id == mid,
        )
        async with _client_for(app) as client:
            csrf = await _login(client)

            # Case A: in-flight poll callback returns True -> refused with poll_in_flight
            r_in_flight = await client.post(
                f"/mailboxes/{mid}/pause", data={"csrf_token": csrf}
            )
            assert r_in_flight.status_code == 303
            assert r_in_flight.headers["location"] == "/mailboxes?msg=poll_in_flight"
            assert store.get_mailbox(mid).operator_paused is False
            assert store.get_mailbox(mid).enabled is True

            flash_page = await client.get("/mailboxes?msg=poll_in_flight")
            assert flash_page.status_code == 200
            assert "Mailbox poll is in progress; retry pause in a moment." in flash_page.text

            # Case B: polling callback False, but epoch_verification_token is armed
            polling_flag["active"] = False
            assert store.arm_mailbox_verification(store.get_mailbox(mid), "tok-live") is True
            r_armed = await client.post(
                f"/mailboxes/{mid}/pause", data={"csrf_token": csrf}
            )
            assert r_armed.status_code == 303
            assert r_armed.headers["location"] == "/mailboxes?msg=poll_in_flight"
            armed = store.get_mailbox(mid)
            assert armed.operator_paused is False
            assert armed.enabled is True
            assert store.finish_mailbox_verification(armed, observed="200") is True

            # Case C: idle and disarmed -> pause succeeds
            r_ok = await client.post(f"/mailboxes/{mid}/pause", data={"csrf_token": csrf})
            assert r_ok.status_code == 303
            assert r_ok.headers["location"] == "/mailboxes?msg=mailbox_paused"
            assert store.get_mailbox(mid).operator_paused is True
            assert store.get_mailbox(mid).enabled is False
    finally:
        store.close()


async def test_dashboard_replay_requires_paused_or_disabled_and_idle(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_rep", name="Replay Org")

    # Mailbox 1: activated and active
    mid1 = store.create_mailbox(
        org_id=org_id, host="imap1.rep.example", port=993,
        username="u1", password="pw", operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid1), uidvalidity="300", uid_next=50
    )

    # Mailbox 2: disabled_after_failures (enabled=False, operator_paused=False)
    mid2 = store.create_mailbox(
        org_id=org_id, host="imap2.rep.example", port=993,
        username="u2", password="pw", operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid2), uidvalidity="301", uid_next=30
    )
    for i in range(3):
        store.record_poll_failure(mid2, f"err {i}")
    mb2_disabled = store.get_mailbox(mid2)
    assert mb2_disabled.enabled is False
    assert mb2_disabled.operator_paused is False
    assert mb2_disabled.consecutive_failures == 3

    polling_ids: set[str] = set()
    activated_ids: list[str] = []
    try:
        app = build_dashboard_app(
            config, store, fail_delay_s=0.0,
            on_mailbox_active=activated_ids.append,
            is_mailbox_polling=lambda m: m in polling_ids,
        )
        async with _client_for(app) as client:
            csrf = await _login(client)

            # Active mailbox replay refused with pause_before_replay; cursor untouched
            r_active = await client.post(
                f"/mailboxes/{mid1}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "10"},
            )
            assert r_active.status_code == 303
            assert r_active.headers["location"] == "/mailboxes?msg=pause_before_replay"
            assert store.get_mailbox(mid1).last_seen_uid == 49
            assert activated_ids == []

            flash_page = await client.get("/mailboxes?msg=pause_before_replay")
            assert "Pause the mailbox before replaying its cursor." in flash_page.text

            # Pause mid1, but mark poll in-flight -> still refused with pause_before_replay
            assert store.set_mailbox_operator_paused(mid1, True) is True
            polling_ids.add(mid1)
            r_polling = await client.post(
                f"/mailboxes/{mid1}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "10"},
            )
            assert r_polling.status_code == 303
            assert r_polling.headers["location"] == "/mailboxes?msg=pause_before_replay"
            assert store.get_mailbox(mid1).last_seen_uid == 49
            assert activated_ids == []

            # Once paused AND idle -> replay succeeds and keeps mailbox paused
            polling_ids.discard(mid1)
            r_paused_ok = await client.post(
                f"/mailboxes/{mid1}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "10"},
            )
            assert r_paused_ok.status_code == 303
            assert r_paused_ok.headers["location"] == "/mailboxes?msg=mailbox_replayed"
            mb1_after = store.get_mailbox(mid1)
            assert mb1_after.last_seen_uid == 10
            assert mb1_after.operator_paused is True
            assert mb1_after.enabled is False
            assert activated_ids == []

            # disabled_after_failures mailbox while idle -> rewinds, re-enables, invokes callback
            r_disabled_ok = await client.post(
                f"/mailboxes/{mid2}/replay",
                data={"csrf_token": csrf, "confirm_replay": "yes", "from_uid": "5"},
            )
            assert r_disabled_ok.status_code == 303
            assert r_disabled_ok.headers["location"] == "/mailboxes?msg=mailbox_replayed"
            mb2_after = store.get_mailbox(mid2)
            assert mb2_after.last_seen_uid == 5
            assert mb2_after.enabled is True
            assert mb2_after.operator_paused is False
            assert mb2_after.consecutive_failures == 0
            assert activated_ids == [mid2]
    finally:
        store.close()


async def test_serve_tracks_polling_active_and_wires_is_mailbox_polling(tmp_path, monkeypatch):
    import papra_suite.dashboard as dashboard_mod
    import papra_suite.mail as mail_mod
    from papra_suite.pipeline import serve

    config = _make_config(tmp_path, PAPRA_DASHBOARD_ENABLED="true")
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_track", name="Track Org")
    mid = store.create_mailbox(
        org_id=org_id, host="imap.track.example", port=993,
        username="u", password="pw", poll_interval_s=3600, operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid), uidvalidity="400", uid_next=10
    )

    poll_entered = asyncio.Event()
    allow_poll_finish = asyncio.Event()
    poll_finished = asyncio.Event()
    observed: dict = {}

    async def slow_poll(store_arg, papra_arg, mailbox, org, *, allowlist):
        poll_entered.set()
        await allow_poll_finish.wait()
        poll_finished.set()

    monkeypatch.setattr(mail_mod, "poll_mailbox_once", slow_poll)

    async def inspecting_dashboard(
        cfg_arg, store_arg, *, papra=None, kreuzakt=None, stop=None,
        on_mailbox_active=None, is_mailbox_polling=None,
    ):
        assert is_mailbox_polling is not None
        await asyncio.wait_for(poll_entered.wait(), timeout=2.0)
        observed["during_poll"] = is_mailbox_polling(mid)
        allow_poll_finish.set()
        await asyncio.wait_for(poll_finished.wait(), timeout=2.0)
        # Yield once so _poll_loop's finally block runs
        await asyncio.sleep(0.02)
        observed["after_poll"] = is_mailbox_polling(mid)
        if stop is not None:
            stop.set()

    monkeypatch.setattr(dashboard_mod, "run_dashboard_listener", inspecting_dashboard)

    stop = asyncio.Event()
    try:
        await asyncio.wait_for(serve(config, stop=stop, store=store), timeout=5.0)
        assert observed == {"during_poll": True, "after_poll": False}
    finally:
        store.close()


async def test_disabled_after_failures_mailbox_renders_unpause_reenable_and_recovers(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_daf", name="DAF Org")

    # Disabled-after-failures mailbox: enabled=False, operator_paused=False, consecutive_failures=3
    mid_daf = store.create_mailbox(
        org_id=org_id, host="imap.daf.example", port=993,
        username="daf", password="pw", operator_paused=False,
    )
    store.record_poll_success(mid_daf, last_seen_uid=15, uidvalidity="500")
    for i in range(3):
        store.record_poll_failure(mid_daf, f"failure {i}")
    daf_mb = store.get_mailbox(mid_daf)
    assert daf_mb.enabled is False
    assert daf_mb.operator_paused is False
    assert daf_mb.consecutive_failures == 3

    # Active mailbox for contrast
    mid_act = store.create_mailbox(
        org_id=org_id, host="imap.act.example", port=993,
        username="act", password="pw", operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid_act), uidvalidity="501", uid_next=10
    )

    activated_ids: list[str] = []
    try:
        app = build_dashboard_app(
            config, store, fail_delay_s=0.0,
            on_mailbox_active=activated_ids.append,
        )
        async with _client_for(app) as client:
            csrf = await _login(client)
            page = await client.get("/mailboxes")
            assert page.status_code == 200
            body = page.text

            # disabled_after_failures renders Unpause / Re-enable form, NOT Pause
            assert f'action="/mailboxes/{mid_daf}/unpause"' in body
            assert "Unpause / Re-enable" in body
            assert f'action="/mailboxes/{mid_daf}/pause"' not in body

            # Active mailbox renders Pause form, NOT Unpause
            assert f'action="/mailboxes/{mid_act}/pause"' in body
            assert f'action="/mailboxes/{mid_act}/unpause"' not in body

            # Submitting Unpause / Re-enable re-enables mailbox and resets consecutive_failures
            resp = await client.post(f"/mailboxes/{mid_daf}/unpause", data={"csrf_token": csrf})
            assert resp.status_code == 303
            assert resp.headers["location"] == "/mailboxes?msg=mailbox_unpaused"
            recovered = store.get_mailbox(mid_daf)
            assert recovered.enabled is True
            assert recovered.operator_paused is False
            assert recovered.consecutive_failures == 0
            assert activated_ids == [mid_daf]
    finally:
        store.close()


def test_main_serve_catches_dashboard_listener_died_cleanly(tmp_path, monkeypatch, capsys):
    import sys

    from papra_suite.__main__ import main
    from papra_suite.dashboard import DashboardListenerDied

    async def dead_serve(config, **kwargs):
        raise DashboardListenerDied("task dashboard died: port 8080 already in use")

    monkeypatch.setattr("papra_suite.__main__.run_serve", dead_serve)
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "serve"])

    assert main() == 1
    captured = capsys.readouterr()
    assert captured.err.strip() == "fatal: task dashboard died: port 8080 already in use"
    assert "Traceback" not in captured.err


async def test_ledger_count_content_conflicts_exact_and_used_by_status_page(tmp_path, monkeypatch):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        assert store.ledger_count_content_conflicts() == 0

        for idx in range(3):
            doc_id = f"doc_{idx}"
            store.ledger_upsert_reference(
                papra_org_id="org_cnt", papra_document_id=doc_id, file_hash=f"fh_{idx}"
            )
            store.ledger_set_kreuzakt_id(
                papra_org_id="org_cnt", papra_document_id=doc_id, kreuzakt_id=idx + 1, generation=1
            )
            store.ledger_record_delivery(
                papra_org_id="org_cnt", papra_document_id=doc_id,
                delivered_at="2026-12-01T12:00:00+00:00",
                delivered_sha="sha_a", generation=1,
            )
            store.ledger_record_content_conflict(
                "org_cnt", doc_id, held_sha="sha_b", new_sha="sha_c"
            )
        assert store.ledger_count_content_conflicts() == 3

        # Soft-deleted doc excluded
        store.ledger_mark_deleted(papra_org_id="org_cnt", papra_document_id="doc_0")
        assert store.ledger_count_content_conflicts() == 2

        # Protected doc excluded
        store.ledger_resolve_content_keep_papra("org_cnt", "doc_1")
        assert store.ledger_count_content_conflicts() == 1

        # Status page must use exact SQL count, NOT capped ledger_list_content_conflicts
        def forbid_list(*args, **kwargs):
            raise AssertionError("Status page should call ledger_count_content_conflicts()")

        monkeypatch.setattr(store, "ledger_list_content_conflicts", forbid_list)
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client)
            resp = await client.get("/")
            assert resp.status_code == 200
            assert "<strong>Content Conflicts</strong><br><span>1</span>" in resp.text

        # Resolving remaining conflict drops count to 0
        store.ledger_record_delivery(
            papra_org_id="org_cnt", papra_document_id="doc_2",
            delivered_at="2026-12-01T12:05:00+00:00",
            delivered_sha="sha_c", generation=1, clear_protection=True,
        )
        assert store.ledger_count_content_conflicts() == 0
    finally:
        store.close()


async def test_serve_guarded_converts_system_exit_to_dashboard_listener_died():
    from papra_suite.dashboard import DashboardListenerDied, _serve_guarded

    class ExitingServer:
        async def serve(self):
            raise SystemExit(1)

    with pytest.raises(DashboardListenerDied, match=r"127\.0\.0\.1:8080.*exit code 1"):
        await _serve_guarded(ExitingServer(), "127.0.0.1", 8080)


async def test_run_dashboard_listener_raises_dashboard_listener_died_on_unexpected_exit(
    tmp_path, monkeypatch
):
    import uvicorn

    from papra_suite.dashboard import DashboardListenerDied, run_dashboard_listener

    config = _make_config(tmp_path, DASHBOARD_BIND="127.0.0.1:8125")
    store = _make_store(tmp_path)
    try:
        # Case A: server.serve() returns cleanly before stop is set
        class CleanEarlyExitServer:
            def __init__(self, uv_config):
                self.should_exit = False

            async def serve(self):
                return None

        monkeypatch.setattr(uvicorn, "Server", CleanEarlyExitServer)
        stop_a = asyncio.Event()
        with pytest.raises(DashboardListenerDied, match="unexpectedly"):
            await run_dashboard_listener(config, store, stop=stop_a)

        # Case B: server.serve() raises SystemExit(1) before stop is set
        class SystemExitServer:
            def __init__(self, uv_config):
                self.should_exit = False

            async def serve(self):
                raise SystemExit(1)

        monkeypatch.setattr(uvicorn, "Server", SystemExitServer)
        stop_b = asyncio.Event()
        with pytest.raises(DashboardListenerDied, match="exit code 1"):
            await run_dashboard_listener(config, store, stop=stop_b)

        # Case C: server.serve() raises an exception before stop is set
        class CrashingServer:
            def __init__(self, uv_config):
                self.should_exit = False

            async def serve(self):
                raise OSError("address already in use")

        monkeypatch.setattr(uvicorn, "Server", CrashingServer)
        stop_c = asyncio.Event()
        with pytest.raises(DashboardListenerDied, match="address already in use"):
            await run_dashboard_listener(config, store, stop=stop_c)
    finally:
        store.close()
