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


# --- Monochrome Editorial Monograph redesign tests ---------------------------


def _parse_hex_rgb(token: str) -> tuple[int, int, int]:
    raw = token.lstrip("#")
    if len(raw) in (3, 4):
        raw = "".join(ch * 2 for ch in raw[:3])
    elif len(raw) in (6, 8):
        raw = raw[:6]
    else:
        raise AssertionError(f"unexpected hex color length: {token}")
    return int(raw[0:2], 16), int(raw[2:4], 16), int(raw[4:6], 16)


def test_base_css_is_strictly_monochrome_editorial_with_dark_mode_and_a11y():
    from papra_suite.dashboard import _BASE_CSS

    assert "color-scheme: light dark;" in _BASE_CSS

    # Light mode tokens (with >=3:1 --line-strong contrast)
    for token in (
        "--paper: #fffbfa",
        "--plate: #ffffff",
        "--surface: #f5f4f2",
        "--surface-2: #eae8e5",
        "--ink: #070707",
        "--ink-2: #2e2e2e",
        "--muted: #595959",
        "--line: #e0dfdc",
        "--line-strong: #757472",
    ):
        assert token in _BASE_CSS, f"missing light token: {token}"

    # Dark mode media query & tokens (with >=3:1 --line-strong contrast)
    assert "@media (prefers-color-scheme: dark)" in _BASE_CSS
    for token in (
        "--paper: #0b0b0b",
        "--plate: #111111",
        "--surface: #161616",
        "--surface-2: #202020",
        "--ink: #fafafa",
        "--ink-2: #d4d4d4",
        "--muted: #9a9a9a",
        "--line: #262626",
        "--line-strong: #767676",
    ):
        assert token in _BASE_CSS, f"missing dark token: {token}"

    # Zero functional chromatic color specs and zero chromatic hex (3/4/6/8-digit)
    assert (
        re.search(r"\b(?:rgba?|hsla?|oklch|oklab|lch|lab|color)\s*\(", _BASE_CSS, re.IGNORECASE)
        is None
    )
    hex_colors = re.findall(r"#[0-9a-fA-F]{3,8}\b", _BASE_CSS)
    assert hex_colors, "expected monochrome palette hex values in _BASE_CSS"
    for hx in hex_colors:
        r, g, b = _parse_hex_rgb(hx)
        assert max(r, g, b) - min(r, g, b) <= 6, f"chromatic color forbidden: {hx}"

    # Semantic monochrome encodings, typography, accessibility, responsive polish
    assert "●" in _BASE_CSS
    assert "○" in _BASE_CSS
    assert "tabular-nums" in _BASE_CSS
    assert ":focus-visible" in _BASE_CSS
    assert "@media (prefers-reduced-motion: reduce)" in _BASE_CSS
    assert "860px" in _BASE_CSS
    assert ".schematic-scroll" in _BASE_CSS
    assert "min-width: 560px" in _BASE_CSS


async def test_status_page_renders_monograph_masthead_svg_schematic_progress_and_safeguards(
    tmp_path,
):
    from papra_suite.dashboard import build_dashboard_app
    from papra_suite.mcp_server import MCP_ENABLED_SETTING

    # Config uses refuse/0.5, while live SQLite store overrides to allow/0.75
    config = _make_config(
        tmp_path,
        PAPRA_ALLOWED_SENDERS="alice@example.com",
        SWEEP_INTERVAL_S="120",
        PAPRA_CONTENT_SHRINK_POLICY="refuse",
        PAPRA_CONTENT_SHRINK_RATIO="0.5",
        PAPRA_MAX_DOCUMENT_BYTES=str(50 * 1024 * 1024),
        PAPRA_MCP_URL="https://mcp.example.ts.net",
    )
    store = _make_store(tmp_path)
    store.set_setting("content_shrink_policy", "allow")
    store.set_setting("content_shrink_ratio", "0.75")
    org_id = store.create_org(papra_org_id="org_ed", name="Editorial Org")
    mb_secret = "imap-editorial-secret-pw"
    # 1 active mailbox, 1 paused mailbox
    mid_active = store.create_mailbox(
        org_id=org_id, host="imap1.ed.example", port=993,
        username="active@ed.example", password=mb_secret, operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid_active), uidvalidity="100", uid_next=10
    )
    store.create_mailbox(
        org_id=org_id, host="imap2.ed.example", port=993,
        username="paused@ed.example", password=mb_secret, operator_paused=True,
    )

    try:
        app = build_dashboard_app(
            config,
            store,
            papra=FakePapra(healthy=True),
            kreuzakt=FakeKreuzakt(status="ok"),
            fail_delay_s=0.0,
        )
        async with _client_for(app) as client:
            await _login(client)

            # A. Zero references -> no corpus progress bar; delivery off; MCP disabled
            resp_empty = await client.get("/")
            assert resp_empty.status_code == 200
            body_empty = resp_empty.text

            # Editorial masthead and zero JS
            assert '<header class="masthead">' in body_empty
            assert "Papra Suite" in body_empty
            assert "Archive &amp; Index Companion" in body_empty
            assert "<script" not in body_empty.lower()

            # Inline Figure 1 SVG schematic inside .schematic-scroll with strictly CSS variables
            assert '<div class="schematic-scroll"><svg' in body_empty
            svg_match = re.search(r"<svg\b[^>]*>.*?</svg>", body_empty, re.DOTALL)
            assert svg_match is not None, "Figure 1 inline <svg> schematic missing on /"
            svg_html = svg_match.group(0)
            for node_label in ("IMAP Mail", "Papra Record", "Kreuzakt OCR", "MCP Search"):
                assert node_label in svg_html
            assert "var(--ink)" in svg_html
            assert re.search(r"#[0-9a-fA-F]{3,8}\b", svg_html) is None

            # No corpus progress bar when references == 0
            assert 'class="corpus-progress"' not in body_empty

            # Asymmetric 2-column layout + Runtime Safeguards marginalia (live store shrink)
            assert 'class="editorial-body"' in body_empty
            assert "Runtime Safeguards" in body_empty
            assert "<dt>Content Delivery</dt><dd>off</dd>" in body_empty
            assert "<dt>Metadata Delivery</dt><dd>off</dd>" in body_empty
            assert "<dt>Sweep Interval</dt><dd>120 s</dd>" in body_empty
            assert "<dt>Shrink Policy</dt><dd>allow (0.75)</dd>" in body_empty
            assert "<dt>Max PDF Size</dt><dd>50 MiB</dd>" in body_empty
            assert "<dt>MCP Listener</dt><dd>disabled</dd>" in body_empty
            # Delivery off -> deliver connector is dashed
            assert 'stroke-dasharray="4 3"' in svg_html

            # Zero secret or raw URL leakage on Status
            for forbidden in (
                mb_secret,
                config.admin_password,
                config.papra_api_key,
                config.llm_api_key,
                config.papra_base_url,
                config.llm_base_url,
                config.kreuzakt_base_url,
                config.mcp_url,
            ):
                assert forbidden not in body_empty

            # B. Seed 2 references, 1 indexed (50%), enable delivery & MCP
            store.ledger_upsert_reference(
                papra_org_id="org_ed", papra_document_id="doc_1", file_hash="fh1"
            )
            store.ledger_set_kreuzakt_id(
                papra_org_id="org_ed", papra_document_id="doc_1", kreuzakt_id=1, generation=1
            )
            store.ledger_upsert_reference(
                papra_org_id="org_ed", papra_document_id="doc_2", file_hash="fh2"
            )
            store.set_setting("index_content_delivery", "1")
            store.set_setting("index_metadata_delivery", "true")
            store.set_setting(MCP_ENABLED_SETTING, "1")

            resp_populated = await client.get("/")
            assert resp_populated.status_code == 200
            body_pop = resp_populated.text
            assert 'class="corpus-progress"' in body_pop
            assert 'role="progressbar"' in body_pop
            assert 'aria-label="Corpus indexing progress"' in body_pop
            assert 'aria-valuenow="50"' in body_pop
            assert "1 / 2" in body_pop
            assert "50%" in body_pop
            assert "<dt>Content Delivery</dt><dd>on</dd>" in body_pop
            assert "<dt>Metadata Delivery</dt><dd>on</dd>" in body_pop
            assert "<dt>MCP Listener</dt><dd>enabled</dd>" in body_pop
            # All 4 pipeline stages active + delivery on -> no dashed connectors in SVG
            svg_pop = re.search(r"<svg\b[^>]*>.*?</svg>", body_pop, re.DOTALL)
            assert svg_pop is not None
            assert 'stroke-dasharray="4 3"' not in svg_pop.group(0)

            # Every <table> on Status is wrapped in <div class="table-wrap">
            tables_on_status = len(re.findall(r"<table\b", body_pop))
            wrapped_on_status = len(re.findall(r'<div class="table-wrap"><table\b', body_pop))
            assert tables_on_status >= 2
            assert wrapped_on_status == tables_on_status

        # C. SWEEP_INTERVAL_S=0 shows "off (0 s)" and /login omits masthead
        cfg_zero_sweep = _make_config(tmp_path, SWEEP_INTERVAL_S="0")
        app_zero = build_dashboard_app(cfg_zero_sweep, store, fail_delay_s=0.0)
        async with _client_for(app_zero) as client:
            login_html = (await client.get("/login")).text
            assert '<div class="card login-box">' in login_html
            assert '<header class="masthead">' not in login_html
            await _login(client)
            zero_body = (await client.get("/")).text
            assert "<dt>Sweep Interval</dt><dd>off (0 s)</dd>" in zero_body
    finally:
        store.close()


def test_format_safeguards_hardens_invalid_config_and_uses_binary_units():
    from papra_suite.dashboard import _format_safeguards

    # Missing/None/bool/string/negative values never raise and render "unavailable"
    for bad_cfg in (
        SimpleNamespace(),
        SimpleNamespace(sweep_interval_s=None, max_document_bytes=None),
        SimpleNamespace(sweep_interval_s="not-a-number", max_document_bytes="100MB"),
        SimpleNamespace(sweep_interval_s=True, max_document_bytes=True),
        SimpleNamespace(sweep_interval_s=-5, max_document_bytes=-1),
        SimpleNamespace(sweep_interval_s=0, max_document_bytes=0),
    ):
        res = _format_safeguards(
            bad_cfg,
            content_delivery=None,
            metadata_delivery=None,
            shrink_policy=None,
            shrink_ratio=None,
            mcp_state="unavailable",
        )
        if getattr(bad_cfg, "sweep_interval_s", None) == 0 and not isinstance(
            getattr(bad_cfg, "sweep_interval_s", None), bool
        ):
            assert res["sweep_interval"] == "off (0 s)"
        else:
            assert res["sweep_interval"] == "unavailable"
        assert res["max_pdf_size"] == "unavailable"
        assert res["content_delivery"] == "unavailable"
        assert res["metadata_delivery"] == "unavailable"
        assert res["shrink_policy"] == "unavailable"
        assert res["mcp_state"] == "unavailable"

    # Binary size units: B, KiB, MiB
    assert _format_safeguards(
        SimpleNamespace(sweep_interval_s=60, max_document_bytes=512),
        content_delivery=True,
        metadata_delivery=False,
        shrink_policy="refuse",
        shrink_ratio=0.5,
        mcp_state="enabled",
    )["max_pdf_size"] == "512 B"
    assert _format_safeguards(
        SimpleNamespace(sweep_interval_s=60, max_document_bytes=2048),
        content_delivery=True,
        metadata_delivery=False,
        shrink_policy="refuse",
        shrink_ratio=0.5,
        mcp_state="enabled",
    )["max_pdf_size"] == "2 KiB"
    assert _format_safeguards(
        SimpleNamespace(sweep_interval_s=60, max_document_bytes=1536),
        content_delivery=True,
        metadata_delivery=False,
        shrink_policy="refuse",
        shrink_ratio=0.5,
        mcp_state="enabled",
    )["max_pdf_size"] == "1.5 KiB"
    assert _format_safeguards(
        SimpleNamespace(sweep_interval_s=60, max_document_bytes=1536 * 1024),
        content_delivery=True,
        metadata_delivery=False,
        shrink_policy="refuse",
        shrink_ratio=0.5,
        mcp_state="enabled",
    )["max_pdf_size"] == "1.5 MiB"


async def test_status_snapshot_and_page_degrade_cleanly_on_sqlite_errors(tmp_path, monkeypatch):
    import sqlite3

    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)

    def boom(*_args, **_kwargs):
        raise sqlite3.OperationalError(
            f"database is locked {config.admin_password} {config.papra_api_key}"
        )

    monkeypatch.setattr(store, "get_setting", boom)
    monkeypatch.setattr(store, "list_mailboxes", boom)
    monkeypatch.setattr(store, "ledger_stats", boom)
    monkeypatch.setattr(store, "ledger_count_content_conflicts", boom)
    monkeypatch.setattr(store, "count_jobs_by_status", boom)

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client)
            resp = await client.get("/")
            assert resp.status_code == 200
            body = resp.text
            assert "<dt>Content Delivery</dt><dd>unavailable</dd>" in body
            assert "<dt>Metadata Delivery</dt><dd>unavailable</dd>" in body
            assert "<dt>Shrink Policy</dt><dd>unavailable</dd>" in body
            assert "<dt>MCP Listener</dt><dd>unavailable</dd>" in body
            assert "store error" in body
            assert config.admin_password not in body
            assert config.papra_api_key not in body
            assert "database is locked" not in body
    finally:
        store.close()


def test_corpus_progress_clamps_bounds_and_includes_aria_label():
    from papra_suite.dashboard import _render_corpus_progress

    assert _render_corpus_progress(None) == ""
    assert _render_corpus_progress({"references": 0, "indexed_current": 0}) == ""

    clamped_high = _render_corpus_progress({"references": 2, "indexed_current": 5})
    assert 'aria-label="Corpus indexing progress"' in clamped_high
    assert 'aria-valuenow="100"' in clamped_high
    assert "width: 100%" in clamped_high

    clamped_low = _render_corpus_progress({"references": 2, "indexed_current": -3})
    assert 'aria-valuenow="0"' in clamped_low
    assert "width: 0%" in clamped_low


def test_flow_schematic_states_error_degraded_metadata_only_and_xss_escaping():
    from papra_suite.dashboard import _render_flow_schematic, _render_safeguards_marginalia

    # 1. Mailbox with epoch_verification_pending_or_interrupted + epoch_blocked:
    #    must NOT count as active or fold into paused; IMAP node enters err state (stroke-width=2)
    svg_err = _render_flow_schematic(
        papra_state="unreachable",
        kreuzakt_state="unreachable",
        mb_status={
            "configuration": "configured",
            "mailboxes": [
                {"enabled": True, "state": "epoch_verification_pending_or_interrupted"},
                {"enabled": False, "state": "epoch_blocked"},
            ],
        },
        ledger=None,
        allowed_senders_count=1,
        allowlist_paused=True,
        content_delivery=False,
        metadata_delivery=False,
        mcp_state="refused",
    )
    assert "0 active · 2 err" in svg_err
    assert "paused" not in svg_err.split("1 senders")[0]  # err rows not folded into paused count
    assert "1 senders (paused)" in svg_err
    assert "bind refused" in svg_err
    assert 'stroke-width="2"' in svg_err

    # 2. Unavailable store -> IMAP & MCP show "store error" and err stroke
    svg_unavail = _render_flow_schematic(
        papra_state="ok",
        kreuzakt_state="ok",
        mb_status={"configuration": "unavailable", "mailboxes": None},
        ledger={"references": 3, "indexed_current": 3},
        allowed_senders_count=2,
        allowlist_paused=False,
        content_delivery=False,
        metadata_delivery=True,
        mcp_state="unavailable",
    )
    svg_unavail_inner = re.search(r"<svg\b[^>]*>.*?</svg>", svg_unavail, re.DOTALL)
    assert svg_unavail_inner is not None
    assert svg_unavail_inner.group(0).count("store error") == 2
    assert "standby" not in svg_unavail_inner.group(0)
    # metadata_delivery=True alone makes the deliver connector solid (no dash on y=98 line)
    assert re.search(
        r'<line x1="360" y1="98" x2="402" y2="98" stroke="var\(--ink\)" stroke-width="1\.25"/>',
        svg_unavail,
    )

    # 3. XSS strings in schematic & marginalia are strictly HTML-escaped
    xss = '<script>alert("svg")</script>'
    svg_xss = _render_flow_schematic(
        papra_state=xss,
        kreuzakt_state="ok",
        mb_status={"configuration": "not_configured", "mailboxes": []},
        ledger=None,
        allowed_senders_count=0,
        allowlist_paused=False,
        content_delivery=False,
        metadata_delivery=False,
        mcp_state=xss,
    )
    assert xss not in svg_xss
    assert html_mod.escape(xss, quote=True) in svg_xss

    marg_xss = _render_safeguards_marginalia({"shrink_policy": xss, "mcp_state": xss})
    assert xss not in marg_xss
    assert html_mod.escape(xss, quote=True) in marg_xss


async def test_responsive_table_wraps_and_action_drawers_across_pages(tmp_path):
    from papra_suite import mcp_tokens
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path, PAPRA_MCP_URL="https://mcp.example.ts.net")
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_ui", name="UI Org")
    mid = store.create_mailbox(
        org_id=org_id, host="imap.ui.example", port=993,
        username="u@ui.example", password="pw", operator_paused=True,
    )
    assert store.activate_mailbox_boundary(
        store.get_mailbox(mid), uidvalidity="10", uid_next=20
    )
    # Seed 1 failed job and 1 content conflict for /jobs tables
    jid = store.enqueue_job(
        kind="index", papra_org_id="org_ui", document_id="doc_f",
        content_hash="hf", payload={},
    )
    assert jid is not None
    store.mark_job_failed(jid, "failed error", max_attempts=1)
    store.ledger_upsert_reference(
        papra_org_id="org_ui", papra_document_id="doc_c", file_hash="fhc"
    )
    store.ledger_set_kreuzakt_id(
        papra_org_id="org_ui", papra_document_id="doc_c", kreuzakt_id=9, generation=1
    )
    store.ledger_record_delivery(
        papra_org_id="org_ui", papra_document_id="doc_c",
        delivered_at="2026-12-01T12:00:00+00:00",
        delivered_sha="sha_a", generation=1,
    )
    store.ledger_record_content_conflict("org_ui", "doc_c", held_sha="sha_b", new_sha="sha_c")
    # Seed 1 active MCP token for /mcp table
    mcp_tokens.mint_token(store, label="ui-device", org_ids=["org_ui"])

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client)

            # /mailboxes: table-wrap + Replay and Delete inside <details class="action-drawer">
            mb_page = (await client.get("/mailboxes")).text
            assert len(re.findall(r"<table\b", mb_page)) == 1
            assert len(re.findall(r'<div class="table-wrap"><table\b', mb_page)) == 1
            assert re.search(
                r'<details class="action-drawer"><summary>Replay</summary>.*?'
                rf'action="/mailboxes/{re.escape(mid)}/replay".*?</details>',
                mb_page,
                re.DOTALL,
            )
            assert re.search(
                r'<details class="action-drawer"><summary>Delete</summary>.*?'
                rf'action="/mailboxes/{re.escape(mid)}/delete".*?</details>',
                mb_page,
                re.DOTALL,
            )

            # /jobs: both failed jobs and conflicts tables wrapped in .table-wrap
            jobs_page = (await client.get("/jobs")).text
            jobs_tables = len(re.findall(r"<table\b", jobs_page))
            assert jobs_tables == 2
            assert len(re.findall(r'<div class="table-wrap"><table\b', jobs_page)) == jobs_tables

            # /mcp: tokens table wrapped in .table-wrap + Revoke inside action-drawer
            mcp_page = (await client.get("/mcp")).text
            assert len(re.findall(r"<table\b", mcp_page)) == 1
            assert len(re.findall(r'<div class="table-wrap"><table\b', mcp_page)) == 1
            assert re.search(
                r'<details class="action-drawer"><summary>Revoke</summary>.*?'
                r'action="/mcp/tokens/revoke".*?</details>',
                mcp_page,
                re.DOTALL,
            )
    finally:
        store.close()


# --- Routing Tags UI & CRUD routes on /mailboxes -----------------------------


async def test_mailboxes_routing_tags_crud_csrf_auth_and_xss_escaping(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    xss_org_name = '<script>alert("route-xss")</script>'
    org_uni_id = store.create_org(papra_org_id="org_uni", name=xss_org_name)
    org_tax_id = store.create_org(papra_org_id="org_tax", name="Taxes")

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            # Unauthenticated POSTs rejected with 401
            assert (await client.post("/routing/create", data={})).status_code == 401
            assert (await client.post("/routing/rule1/delete", data={})).status_code == 401

            csrf = await _login(client)

            # /mailboxes renders Routing Tags section and Add Routing Tag form
            page = await client.get("/mailboxes")
            assert page.status_code == 200
            assert "Routing Tags" in page.text
            assert 'action="/routing/create"' in page.text
            assert 'name="tag"' in page.text
            assert 'name="org_id"' in page.text
            assert "Add Routing Tag" in page.text

            # CSRF required on create
            no_csrf = await client.post(
                "/routing/create", data={"tag": "uni", "org_id": org_uni_id}
            )
            assert no_csrf.status_code == 403
            forged_csrf = await client.post(
                "/routing/create",
                data={"csrf_token": "forged", "tag": "uni", "org_id": org_uni_id},
            )
            assert forged_csrf.status_code == 403
            assert store.list_routing_rules() == []

            # Create success (normalizes [Uni] -> uni)
            created = await client.post(
                "/routing/create",
                data={"csrf_token": csrf, "tag": "[Uni]", "org_id": org_uni_id},
            )
            assert created.status_code == 303
            assert created.headers["location"] == "/mailboxes?msg=routing_created"
            rules = store.list_routing_rules()
            assert len(rules) == 1
            rule = rules[0]
            assert rule.tag == "uni" and rule.org_id == org_uni_id

            # Duplicate rejected
            dup = await client.post(
                "/routing/create",
                data={"csrf_token": csrf, "tag": "#UNI", "org_id": org_tax_id},
            )
            assert dup.status_code == 303
            assert dup.headers["location"] == "/mailboxes?msg=routing_tag_exists"

            # Invalid tag rejected
            invalid = await client.post(
                "/routing/create",
                data={"csrf_token": csrf, "tag": "bad tag!", "org_id": org_tax_id},
            )
            assert invalid.status_code == 303
            assert invalid.headers["location"] == "/mailboxes?msg=invalid_routing_tag"

            # Unknown org rejected
            unknown_org = await client.post(
                "/routing/create",
                data={"csrf_token": csrf, "tag": "taxes", "org_id": "missing_org"},
            )
            assert unknown_org.status_code == 303
            assert unknown_org.headers["location"] == "/mailboxes?msg=unknown_local_organisation"

            # Render /mailboxes with routing rule: table wrapped in .table-wrap,
            # shows +tag, [tag], #tag, Remove button, and strictly escapes XSS org name
            populated = await client.get("/mailboxes?msg=routing_created")
            assert populated.status_code == 200
            body = populated.text
            assert "Routing tag created." in body
            assert '<div class="table-wrap"><table' in body
            assert "+uni" in body and "[uni]" in body and "#uni" in body
            assert f'action="/routing/{rule.id}/delete"' in body
            assert xss_org_name not in body
            assert html_mod.escape(xss_org_name, quote=True) in body

            # CSRF required on delete
            del_no_csrf = await client.post(f"/routing/{rule.id}/delete", data={})
            assert del_no_csrf.status_code == 403
            del_forged = await client.post(
                f"/routing/{rule.id}/delete", data={"csrf_token": "forged"}
            )
            assert del_forged.status_code == 403
            assert len(store.list_routing_rules()) == 1

            # Delete unknown rule -> unknown_routing_rule
            del_unknown = await client.post(
                "/routing/nonexistent/delete", data={"csrf_token": csrf}
            )
            assert del_unknown.status_code == 303
            assert del_unknown.headers["location"] == "/mailboxes?msg=unknown_routing_rule"

            # Delete existing rule -> routing_deleted
            del_ok = await client.post(
                f"/routing/{rule.id}/delete", data={"csrf_token": csrf}
            )
            assert del_ok.status_code == 303
            assert del_ok.headers["location"] == "/mailboxes?msg=routing_deleted"
            assert store.list_routing_rules() == []

            # Clarified invalid_routing_tag flash copy
            invalid_flash = await client.get("/mailboxes?msg=invalid_routing_tag")
            assert (
                "Invalid routing tag: use 1–32 letters, digits, hyphens, or underscores, "
                "starting with a letter or digit."
            ) in invalid_flash.text
    finally:
        store.close()


async def test_mailboxes_routing_empty_orgs_and_xss_in_papra_org_id(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client)

            # Empty org list: renders placeholder option and rejects empty org_id cleanly
            empty_page = await client.get("/mailboxes")
            assert empty_page.status_code == 200
            assert '<option value="">-- Add an organisation first --</option>' in empty_page.text

            empty_submit = await client.post(
                "/routing/create",
                data={"csrf_token": csrf, "tag": "uni", "org_id": ""},
            )
            assert empty_submit.status_code == 303
            assert empty_submit.headers["location"] == "/mailboxes?msg=unknown_local_organisation"

            # XSS payload inside papra_org_id is strictly escaped in Routing Tags table & select
            xss_papra_id = 'org_<img src=x onerror="alert(2)">'
            org_id = store.create_org(papra_org_id=xss_papra_id, name="Safe Name")
            store.add_routing_rule("safe", org_id)

            page = await client.get("/mailboxes")
            assert page.status_code == 200
            assert xss_papra_id not in page.text
            assert html_mod.escape(xss_papra_id, quote=True) in page.text
    finally:
        store.close()


async def test_mailboxes_static_icloud_and_routing_guidance(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client)
            page = await client.get("/mailboxes")
            assert page.status_code == 200
            body = page.text

            assert (
                '<p class="muted"><strong>iCloud IMAP:</strong> host '
                "<code>imap.mail.me.com</code>, port <code>993</code>, "
                "SSL mode <code>ssl</code>;"
            ) in body
            assert "use your Apple ID/iCloud email as username" in body
            assert "an Apple app-specific password, not your normal Apple ID password" in body
            assert "Create paused, then Test, then Activate." in body
            assert (
                "Delivery of recipient <code>+alias</code> mail depends on provider "
                "support and actual recipient headers;"
            ) in body
            assert (
                "Subject <code>[tag]</code> / <code>#tag</code> routing remains "
                "available independently."
            ) in body
            assert (
                "untagged mail and mail matching tags for multiple different organisations "
                "(ambiguous mail) go to the mailbox's default organisation."
            ) in body
    finally:
        store.close()
