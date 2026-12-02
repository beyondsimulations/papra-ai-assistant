"""Slim Dashboard Part 2: Jobs & Conflicts and MCP management pages & actions."""

from __future__ import annotations

import hashlib
import html as html_mod
import re
import sqlite3
import threading
import time

import pytest

from papra_suite import mcp_tokens
from papra_suite.config import load_config
from papra_suite.kreuzakt_client import KreuzaktError, KzDocument
from papra_suite.logging_setup import SECRET_REGISTRY
from papra_suite.mcp_server import MCP_ENABLED_SETTING
from papra_suite.papra_client import PapraError
from papra_suite.store import Store
from tests.test_config import BASE_ENV
from tests.test_dashboard_part1 import (
    EXPECTED_SECURITY_HEADERS,
    _client_for,
    _login,
)


def _make_config(tmp_path, **overrides):
    env = {
        **BASE_ENV,
        "DATA_DIR": str(tmp_path),
        "ADMIN_PASSWORD": "super-secret-admin-pass-p2",
        "PAPRA_API_KEY": "ppapi_secret_key_p2_canary",
        "LLM_API_KEY": "sk-secret-llm-p2-canary",
        "SWEEP_INTERVAL_S": "0",
        "PAPRA_MCP_URL": "https://mcp.example.ts.net",
        "PAPRA_MCP_HOST": "127.0.0.1",
        "PAPRA_MCP_PORT": "8765",
        **overrides,
    }
    return load_config(env)


def _make_store(tmp_path) -> Store:
    store = Store(tmp_path / "state.db")
    store.migrate()
    return store


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _make_failed_job(
    store: Store,
    *,
    kind: str = "index",
    org_id: str = "org_1",
    doc_id: str = "doc_1",
    content_hash: str = "hash_1",
    error: str = "boom",
) -> str:
    job_id = store.enqueue_job(
        kind=kind,
        papra_org_id=org_id,
        document_id=doc_id,
        content_hash=content_hash,
        payload={},
    )
    assert job_id is not None
    store.mark_job_failed(job_id, error, max_attempts=1)
    job = store.get_job(job_id)
    assert job is not None and job.status == "failed"
    return job_id


def _seed_conflict(
    store: Store,
    *,
    org_id: str = "org_1",
    doc_id: str = "doc_conflict",
    original_name: str = "invoice.pdf",
    kreuzakt_id: int = 7,
    delivered_text: str = "original kreuzakt delivered text",
    held_text: str = "human edited text inside papra",
    new_text: str = "fresh kreuzakt ocr text after re-index",
) -> tuple[str, str]:
    store.ledger_upsert_reference(
        papra_org_id=org_id,
        papra_document_id=doc_id,
        file_hash="fh_conflict",
        papra_original_name=original_name,
    )
    store.ledger_set_kreuzakt_id(
        papra_org_id=org_id,
        papra_document_id=doc_id,
        kreuzakt_id=kreuzakt_id,
        generation=1,
    )
    store.ledger_record_delivery(
        papra_org_id=org_id,
        papra_document_id=doc_id,
        delivered_at="2026-12-01T10:00:00+00:00",
        delivered_sha=_sha(delivered_text),
        generation=1,
    )
    held_sha = _sha(held_text)
    new_sha = _sha(new_text)
    store.ledger_record_content_conflict(
        org_id, doc_id, held_sha=held_sha, new_sha=new_sha
    )
    return held_sha, new_sha


class FakeConflictPapra:
    def __init__(
        self,
        *,
        documents: dict[tuple[str, str], dict] | None = None,
        fail_update: Exception | None = None,
    ):
        self.documents = dict(documents or {})
        self.fail_update = fail_update
        self.updates: list[tuple[str, str, str]] = []

    async def whoami(self) -> dict:
        return {"id": "key_1", "name": "suite"}

    async def get_document(self, org_id: str, doc_id: str) -> dict:
        return dict(self.documents[(org_id, doc_id)])

    async def update_content(self, org_id: str, doc_id: str, content: str) -> None:
        if self.fail_update is not None:
            raise self.fail_update
        self.updates.append((org_id, doc_id, content))
        self.documents[(org_id, doc_id)]["content"] = content


class FakeConflictKreuzakt:
    def __init__(
        self,
        *,
        docs: dict[int, KzDocument] | None = None,
        fail_get: Exception | None = None,
    ):
        self.docs = dict(docs or {})
        self.fail_get = fail_get
        self.fetches: list[int] = []

    async def health(self) -> dict:
        return {"status": "ok"}

    async def get_document(self, doc_id: int) -> KzDocument:
        self.fetches.append(doc_id)
        if self.fail_get is not None:
            raise self.fail_get
        return self.docs[doc_id]


def _extract_minted_token(html_body: str) -> str:
    match = re.search(
        r'data-minted-token="true"[^>]*>([^<]+)<', html_body
    )
    assert match is not None, f"minted token element not found in HTML:\n{html_body}"
    return html_mod.unescape(match.group(1)).strip()


# --- Auth & CSRF on ALL Part 2 routes ----------------------------------------


async def test_part2_unauthenticated_and_csrf_enforcement(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    store.create_org(papra_org_id="org_a", name="Org A")
    failed_id = _make_failed_job(store, org_id="org_a", doc_id="doc_f")
    _seed_conflict(store, org_id="org_a", doc_id="doc_c")
    existing_raw = mcp_tokens.mint_token(store, label="existing-dev", org_ids=["org_a"])

    papra = FakeConflictPapra(
        documents={("org_a", "doc_c"): {"id": "doc_c", "content": "human text"}}
    )
    kz = FakeConflictKreuzakt(
        docs={
            7: KzDocument(
                id=7, title="t", description="", content="kz text",
                document_date=None, original_filename="invoice.pdf",
                updated_at="2026-12-01T11:00:00+00:00",
            )
        }
    )

    try:
        app = build_dashboard_app(
            config, store, papra=papra, kreuzakt=kz, fail_delay_s=0.0
        )

        # 1. Unauthenticated GET -> 303 /login; POST -> 401
        async with _client_for(app) as anon:
            for path in ("/jobs", "/mcp"):
                resp = await anon.get(path)
                assert resp.status_code == 303, path
                assert resp.headers["location"] == "/login"
                for h, v in EXPECTED_SECURITY_HEADERS.items():
                    assert resp.headers.get(h) == v

            for path, payload in (
                (f"/jobs/{failed_id}/retry", {}),
                (
                    "/conflicts/resolve",
                    {
                        "papra_org_id": "org_a",
                        "papra_document_id": "doc_c",
                        "action": "keep_papra",
                    },
                ),
                ("/mcp/tokens/create", {"label": "unauth-tok", "scope_all": "yes"}),
                (
                    "/mcp/tokens/revoke",
                    {"label": "existing-dev", "confirm_revoke": "yes"},
                ),
            ):
                resp = await anon.post(path, data=payload)
                assert resp.status_code == 401, path
                for h, v in EXPECTED_SECURITY_HEADERS.items():
                    assert resp.headers.get(h) == v

        # 2. Authenticated missing, forged, non-ASCII, and cross-session CSRF -> 403, zero mutation
        async with _client_for(app) as client_a, _client_for(app) as client_b:
            await _login(client_a, config.admin_password)
            csrf_b = await _login(client_b, config.admin_password)

            post_cases = [
                (f"/jobs/{failed_id}/retry", {}),
                (
                    "/conflicts/resolve",
                    {
                        "papra_org_id": "org_a",
                        "papra_document_id": "doc_c",
                        "action": "keep_papra",
                    },
                ),
                (
                    "/conflicts/resolve",
                    {
                        "papra_org_id": "org_a",
                        "papra_document_id": "doc_c",
                        "action": "replace",
                        "confirm_replace": "yes",
                    },
                ),
                ("/mcp/tokens/create", {"label": "csrf-tok", "scope_all": "yes"}),
                (
                    "/mcp/tokens/revoke",
                    {"label": "existing-dev", "confirm_revoke": "yes"},
                ),
            ]

            for path, payload in post_cases:
                for label, bad_csrf in (
                    ("missing", None),
                    ("wrong", "forged-token"),
                    ("non-ascii", "é-bad-csrf"),
                    ("cross-session", csrf_b),
                ):
                    data = dict(payload)
                    if bad_csrf is not None:
                        data["csrf_token"] = bad_csrf
                    resp = await client_a.post(path, data=data)
                    assert resp.status_code == 403, f"{label} csrf on {path}"
                    for h, v in EXPECTED_SECURITY_HEADERS.items():
                        assert resp.headers.get(h) == v

            # Verify ZERO mutation occurred
            assert store.get_job(failed_id).status == "failed"
            ref = store.ledger_get("org_a", "doc_c")
            assert ref.content_conflict_at is not None
            assert ref.content_protected is False
            assert papra.updates == []
            assert kz.fetches == []
            assert [t.label for t in mcp_tokens.list_tokens(store)] == ["existing-dev"]
            assert mcp_tokens.resolve_token(store, existing_raw) is not None
    finally:
        store.close()


# --- Jobs & Conflicts page rendering & redaction -----------------------------


async def test_jobs_page_renders_counts_escaped_redacted_errors_and_conflicts(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_jobs", name="Jobs Org")
    mb_secret = "imap-mailbox-canary-pw-p2"
    store.create_mailbox(
        org_id=org_id,
        host="imap.jobs.example",
        port=993,
        username="u",
        password=mb_secret,
    )
    dyn_secret = "dynamic-registry-secret-p2"
    SECRET_REGISTRY.add(dyn_secret)

    # Queue mix: 1 pending, 1 running, 1 done, 1 failed
    store.enqueue_job(
        kind="index", papra_org_id="org_jobs", document_id="doc_pend",
        content_hash="hp", payload={},
    )
    run_id = store.enqueue_job(
        kind="ocr", papra_org_id="org_jobs", document_id="doc_run",
        content_hash="hr", payload={},
    )
    claimed = store.claim_next_job("ocr")
    assert claimed is not None and claimed.id == run_id

    done_id = store.enqueue_job(
        kind="title", papra_org_id="org_jobs", document_id="doc_done",
        content_hash="hd", payload={},
    )
    store.mark_job_done(done_id)

    xss_err = '<script>alert("job_xss")</script>'
    failed_id = _make_failed_job(
        store,
        kind="index",
        org_id="org_jobs",
        doc_id="doc_fail",
        content_hash="hf",
        error=(
            f"{xss_err} api={config.papra_api_key} admin={config.admin_password} "
            f"llm={config.llm_api_key} mb={mb_secret} dyn={dyn_secret}"
        ),
    )

    xss_doc_name = '<img src=x onerror="conflict_xss()">.pdf'
    held_sha, new_sha = _seed_conflict(
        store,
        org_id="org_jobs",
        doc_id="doc_conf",
        original_name=xss_doc_name,
    )

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client, config.admin_password)

            # Arbitrary msg query param must never be reflected
            resp = await client.get("/jobs?msg=<script>alert(9)</script>")
            assert resp.status_code == 200
            for h, v in EXPECTED_SECURITY_HEADERS.items():
                assert resp.headers.get(h) == v

            body = resp.text
            assert "<script>alert(9)</script>" not in body

            # Queue status summary counts
            assert "<strong>Pending</strong><br>1</div>" in body
            assert "<strong>Running</strong><br>1</div>" in body
            assert "<strong>Done</strong><br>1</div>" in body
            assert "<strong>Failed</strong><br>1</div>" in body

            # Failed job row present with retry form; non-failed docs not listed as failed
            assert failed_id in body
            assert "doc_fail" in body
            assert f'action="/jobs/{failed_id}/retry"' in body
            assert "doc_pend" not in body
            assert "doc_done" not in body

            # Error text is HTML-escaped and secrets redacted
            assert xss_err not in body
            assert html_mod.escape(xss_err, quote=True) in body
            for secret in (
                config.papra_api_key,
                config.admin_password,
                config.llm_api_key,
                mb_secret,
                dyn_secret,
            ):
                assert secret not in body
            assert "[REDACTED]" in body

            # Content conflict row, truncated sha prefixes, escaped name, non-atomic CAS note
            assert "doc_conf" in body
            assert xss_doc_name not in body
            assert html_mod.escape(xss_doc_name, quote=True) in body
            assert held_sha[:12] in body
            assert new_sha[:12] in body
            assert held_sha not in body
            assert new_sha not in body
            assert "compare-and-swap" in body.lower() or "cas" in body.lower()
            assert "atomic" in body.lower()
            assert 'action="/conflicts/resolve"' in body
            assert 'value="keep_papra"' in body
            assert 'value="replace"' in body
            assert 'name="confirm_replace"' in body
    finally:
        store.close()


# --- Targeted failed-job retry -----------------------------------------------


async def test_job_retry_allows_failed_only_and_handles_sibling_conflict(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)

    failed_id = _make_failed_job(store, doc_id="doc_retry_ok", content_hash="h1", error="err")
    pending_id = store.enqueue_job(
        kind="index", papra_org_id="org_1", document_id="doc_pend",
        content_hash="h2", payload={},
    )
    run_id = store.enqueue_job(
        kind="ocr", papra_org_id="org_1", document_id="doc_run",
        content_hash="h3", payload={},
    )
    assert store.claim_next_job("ocr").id == run_id

    done_id = store.enqueue_job(
        kind="title", papra_org_id="org_1", document_id="doc_done",
        content_hash="h4", payload={},
    )
    store.mark_job_done(done_id)

    # Failed job with a live sibling for the exact same (kind, org, doc, content_hash)
    sibling_failed_id = _make_failed_job(
        store, kind="index", org_id="org_1", doc_id="doc_sib", content_hash="hsib", error="old err"
    )
    sibling_live_id = store.enqueue_job(
        kind="index", papra_org_id="org_1", document_id="doc_sib",
        content_hash="hsib", payload={},
    )
    assert sibling_live_id is not None

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client, config.admin_password)

            # 1. Retrying a failed job resets it to pending
            r_ok = await client.post(
                f"/jobs/{failed_id}/retry", data={"csrf_token": csrf}
            )
            assert r_ok.status_code == 303
            assert r_ok.headers["location"] == "/jobs?msg=job_retried"
            retried = store.get_job(failed_id)
            assert retried.status == "pending"
            assert retried.attempts == 0
            assert retried.error is None

            # 2. Refused for pending, running, and done jobs with zero mutation
            for jid, expected_status in (
                (pending_id, "pending"),
                (run_id, "running"),
                (done_id, "done"),
            ):
                resp = await client.post(
                    f"/jobs/{jid}/retry", data={"csrf_token": csrf}
                )
                assert resp.status_code == 303
                assert resp.headers["location"] == "/jobs?msg=job_not_failed"
                assert store.get_job(jid).status == expected_status

            # 3. Nonexistent job -> job_not_found
            r_missing = await client.post(
                "/jobs/does-not-exist/retry", data={"csrf_token": csrf}
            )
            assert r_missing.status_code == 303
            assert r_missing.headers["location"] == "/jobs?msg=job_not_found"

            # 4. Live sibling conflict -> job_retry_conflict, both rows untouched
            r_conflict = await client.post(
                f"/jobs/{sibling_failed_id}/retry", data={"csrf_token": csrf}
            )
            assert r_conflict.status_code == 303
            assert r_conflict.headers["location"] == "/jobs?msg=job_retry_conflict"
            assert store.get_job(sibling_failed_id).status == "failed"
            assert store.get_job(sibling_live_id).status == "pending"
    finally:
        store.close()


# --- Content conflict resolution ---------------------------------------------


async def test_conflict_resolution_keep_papra_and_replace_guards(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)

    _seed_conflict(store, org_id="org_1", doc_id="doc_keep", kreuzakt_id=10)
    kz_new_text = "Fresh authoritative text from Kreuzakt OCR"
    _seed_conflict(
        store,
        org_id="org_1",
        doc_id="doc_replace",
        kreuzakt_id=11,
        new_text=kz_new_text,
    )
    _seed_conflict(store, org_id="org_1", doc_id="doc_fail_replace", kreuzakt_id=12)

    papra = FakeConflictPapra(
        documents={
            ("org_1", "doc_replace"): {"id": "doc_replace", "content": "human edit"},
            ("org_1", "doc_fail_replace"): {"id": "doc_fail_replace", "content": "human edit 2"},
        }
    )
    kz = FakeConflictKreuzakt(
        docs={
            11: KzDocument(
                id=11, title="Title", description="", content=kz_new_text,
                document_date=None, original_filename="invoice.pdf",
                updated_at="2026-12-01T12:00:00+00:00",
            ),
            12: KzDocument(
                id=12, title="Title", description="", content="text for failing doc",
                document_date=None, original_filename="invoice.pdf",
                updated_at="2026-12-01T12:00:00+00:00",
            ),
        }
    )

    try:
        # Part A: Keep Papra works even without Papra/Kreuzakt clients; replace refuses
        app_no_clients = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app_no_clients) as client:
            csrf = await _login(client, config.admin_password)

            # Invalid action
            r_bad = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_keep",
                    "action": "delete_everything",
                },
            )
            assert r_bad.status_code == 303
            assert r_bad.headers["location"] == "/jobs?msg=conflict_invalid"

            # Unknown doc
            r_nf = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "no_such_doc",
                    "action": "keep_papra",
                },
            )
            assert r_nf.status_code == 303
            assert r_nf.headers["location"] == "/jobs?msg=conflict_not_found"

            # Replace without clients -> clients_unavailable
            r_nc = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_replace",
                    "action": "replace",
                    "confirm_replace": "yes",
                },
            )
            assert r_nc.status_code == 303
            assert r_nc.headers["location"] == "/jobs?msg=clients_unavailable"
            assert store.ledger_get("org_1", "doc_replace").content_conflict_at is not None

            # Keep Papra succeeds -> content_protected=True, conflict cleared
            r_keep = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_keep",
                    "action": "keep_papra",
                },
            )
            assert r_keep.status_code == 303
            assert r_keep.headers["location"] == "/jobs?msg=conflict_kept_papra"
            kept = store.ledger_get("org_1", "doc_keep")
            assert kept.content_protected is True
            assert kept.content_conflict_at is None
            assert kept.content_conflict_held_sha is None
            assert kept.content_conflict_new_sha is None

        # Part B: Replace with clients configured
        app = build_dashboard_app(
            config, store, papra=papra, kreuzakt=kz, fail_delay_s=0.0
        )
        async with _client_for(app) as client:
            csrf = await _login(client, config.admin_password)

            # Refused without confirm_replace=yes
            r_noconf = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_replace",
                    "action": "replace",
                },
            )
            assert r_noconf.status_code == 303
            assert r_noconf.headers["location"] == "/jobs?msg=confirm_required"
            assert papra.updates == []
            assert kz.fetches == []

            # Refused when content delivery is disabled
            r_disabled = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_replace",
                    "action": "replace",
                    "confirm_replace": "yes",
                },
            )
            assert r_disabled.status_code == 303
            assert r_disabled.headers["location"] == "/jobs?msg=delivery_disabled"
            assert papra.updates == []
            assert store.ledger_get("org_1", "doc_replace").content_conflict_at is not None

            # Enable content delivery -> replace succeeds, updates Papra, clears conflict
            store.set_setting("index_content_delivery", "1")
            r_rep = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_replace",
                    "action": "replace",
                    "confirm_replace": "yes",
                },
            )
            assert r_rep.status_code == 303
            assert r_rep.headers["location"] == "/jobs?msg=conflict_replaced"
            assert papra.updates == [("org_1", "doc_replace", kz_new_text)]
            replaced = store.ledger_get("org_1", "doc_replace")
            assert replaced.content_conflict_at is None
            assert replaced.content_protected is False
            assert replaced.delivered_sha == _sha(kz_new_text)

            # Upstream PapraError -> conflict_replace_failed, conflict preserved
            papra.fail_update = PapraError("papra 500")
            r_pf = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_fail_replace",
                    "action": "replace",
                    "confirm_replace": "yes",
                },
            )
            assert r_pf.status_code == 303
            assert r_pf.headers["location"] == "/jobs?msg=conflict_replace_failed"
            assert store.ledger_get("org_1", "doc_fail_replace").content_conflict_at is not None

            # Upstream KreuzaktError -> conflict_replace_failed
            papra.fail_update = None
            kz.fail_get = KreuzaktError("kreuzakt unreachable")
            r_kf = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_fail_replace",
                    "action": "replace",
                    "confirm_replace": "yes",
                },
            )
            assert r_kf.status_code == 303
            assert r_kf.headers["location"] == "/jobs?msg=conflict_replace_failed"

            # Stale generation (IndexFailed) -> conflict_replace_failed
            kz.fail_get = None
            store.bump_generation()
            r_stale = await client.post(
                "/conflicts/resolve",
                data={
                    "csrf_token": csrf,
                    "papra_org_id": "org_1",
                    "papra_document_id": "doc_fail_replace",
                    "action": "replace",
                    "confirm_replace": "yes",
                },
            )
            assert r_stale.status_code == 303
            assert r_stale.headers["location"] == "/jobs?msg=conflict_replace_failed"

            # Verify flash banner renders human-readable text for allowlisted msg codes
            flash_page = await client.get("/jobs?msg=conflict_replaced")
            assert flash_page.status_code == 200
            assert (
                "Conflict resolved: Papra content replaced with Kreuzakt text."
                in flash_page.text
            )
    finally:
        store.close()


# --- MCP page status, token creation (once-only), listing & revocation -------


async def test_mcp_page_status_minting_once_only_and_revocation(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)

    xss_org_name = '<script>alert("mcp_org")</script>'
    store.create_org(papra_org_id="org_alpha", name="Alpha Org")
    store.create_org(papra_org_id="org_beta", name=xss_org_name)
    # Seed ledger only for org_alpha so org_beta counts as an unknown bucket in mcp_tokens
    store.ledger_upsert_reference(
        papra_org_id="org_alpha", papra_document_id="doc_a1", file_hash="fha1"
    )

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client, config.admin_password)

            # 1. Listener disabled initially
            page_off = await client.get("/mcp?msg=<script>alert(2)</script>")
            assert page_off.status_code == 200
            for h, v in EXPECTED_SECURITY_HEADERS.items():
                assert page_off.headers.get(h) == v
            assert "<script>alert(2)</script>" not in page_off.text
            assert "disabled" in page_off.text.lower()
            assert "https://mcp.example.ts.net" in page_off.text
            assert "127.0.0.1:8765" in page_off.text
            assert "Alpha Org" in page_off.text
            assert "org_alpha" in page_off.text
            assert xss_org_name not in page_off.text
            assert html_mod.escape(xss_org_name, quote=True) in page_off.text
            assert 'name="org_ids"' in page_off.text
            assert 'name="scope_all"' in page_off.text

            # Enable MCP listener -> status flips to enabled
            store.set_setting(MCP_ENABLED_SETTING, "1")
            page_on = await client.get("/mcp")
            assert page_on.status_code == 200
            assert '<span class="badge badge-ok">enabled</span>' in page_on.text

            # 2. Mint a multi-org scoped token via multi-value org_ids checkboxes
            #    Returns 200 OK (never redirect!) with plaintext shown ONCE and no-store
            resp_scoped = await client.post(
                "/mcp/tokens/create",
                data={
                    "csrf_token": csrf,
                    "label": "laptop-claude",
                    "org_ids": ["org_alpha", "org_beta"],
                },
            )
            assert resp_scoped.status_code == 200
            for h, v in EXPECTED_SECURITY_HEADERS.items():
                assert resp_scoped.headers.get(h) == v
            assert resp_scoped.headers.get("cache-control") == "no-store"
            assert "never be shown again" in resp_scoped.text.lower()

            raw_scoped = _extract_minted_token(resp_scoped.text)
            assert len(raw_scoped) >= 32
            scoped_ctx = mcp_tokens.resolve_token(store, raw_scoped)
            assert scoped_ctx is not None
            assert scoped_ctx.label == "laptop-claude"
            assert scoped_ctx.scope_all is False
            assert scoped_ctx.org_ids == frozenset({"org_alpha", "org_beta"})

            # Subsequent GET /mcp NEVER contains plaintext token or its sha256 digest
            scoped_digest = hashlib.sha256(raw_scoped.encode()).hexdigest()
            after_scoped = await client.get("/mcp")
            assert after_scoped.status_code == 200
            assert raw_scoped not in after_scoped.text
            assert scoped_digest not in after_scoped.text
            assert f"mcp_token:{scoped_digest}" not in after_scoped.text
            assert "laptop-claude" in after_scoped.text
            assert "<td>never</td>" in after_scoped.text
            # org_beta is unknown to ledger/documents -> warning badge rendered
            assert "unknown" in after_scoped.text.lower()
            assert "org_beta" in after_scoped.text

            # Stamp token use and confirm last_used renders on /mcp (still no secret/digest)
            assert mcp_tokens.stamp_token_use(tmp_path / "state.db", raw_scoped, scoped_ctx)
            after_used = await client.get("/mcp")
            assert after_used.status_code == 200
            assert "<td>never</td>" not in after_used.text
            assert raw_scoped not in after_used.text
            assert scoped_digest not in after_used.text

            # 3. Mint an all-buckets token (scope_all=yes)
            resp_all = await client.post(
                "/mcp/tokens/create",
                data={
                    "csrf_token": csrf,
                    "label": "<b>admin-box</b>",
                    "scope_all": "yes",
                },
            )
            assert resp_all.status_code == 200
            for h, v in EXPECTED_SECURITY_HEADERS.items():
                assert resp_all.headers.get(h) == v
            assert resp_all.headers.get("cache-control") == "no-store"
            assert "<b>admin-box</b>" not in resp_all.text
            assert html_mod.escape("<b>admin-box</b>", quote=True) in resp_all.text

            raw_all = _extract_minted_token(resp_all.text)
            all_ctx = mcp_tokens.resolve_token(store, raw_all)
            assert all_ctx is not None
            assert all_ctx.label == "<b>admin-box</b>"
            assert all_ctx.scope_all is True
            assert all_ctx.org_ids == frozenset()

            # Subsequent GET /mcp NEVER contains either token or digest
            all_digest = hashlib.sha256(raw_all.encode()).hexdigest()
            after_all = await client.get("/mcp")
            assert after_all.status_code == 200
            for secret in (raw_scoped, scoped_digest, raw_all, all_digest):
                assert secret not in after_all.text
            assert "all-buckets" in after_all.text

            # 4. Refusal cases: duplicate active label, conflicting scope_all + org_ids, empty label
            r_dup = await client.post(
                "/mcp/tokens/create",
                data={"csrf_token": csrf, "label": "laptop-claude", "scope_all": "yes"},
            )
            assert r_dup.status_code == 303
            assert r_dup.headers["location"] == "/mcp?msg=token_duplicate_label"

            r_both = await client.post(
                "/mcp/tokens/create",
                data={
                    "csrf_token": csrf,
                    "label": "both-bad",
                    "scope_all": "yes",
                    "org_ids": ["org_alpha"],
                },
            )
            assert r_both.status_code == 303
            assert r_both.headers["location"] == "/mcp?msg=token_scope_conflict"
            assert all(t.label != "both-bad" for t in mcp_tokens.list_tokens(store))

            r_empty = await client.post(
                "/mcp/tokens/create",
                data={"csrf_token": csrf, "label": "   ", "scope_all": "yes"},
            )
            assert r_empty.status_code == 303
            assert r_empty.headers["location"] == "/mcp?msg=token_invalid"

            # 5. Revoke requires confirm_revoke=yes
            r_no_confirm = await client.post(
                "/mcp/tokens/revoke",
                data={"csrf_token": csrf, "label": "laptop-claude"},
            )
            assert r_no_confirm.status_code == 303
            assert r_no_confirm.headers["location"] == "/mcp?msg=confirm_required"
            assert mcp_tokens.resolve_token(store, raw_scoped) is not None

            # Revoke with confirmation succeeds
            r_rev = await client.post(
                "/mcp/tokens/revoke",
                data={
                    "csrf_token": csrf,
                    "label": "laptop-claude",
                    "confirm_revoke": "yes",
                },
            )
            assert r_rev.status_code == 303
            assert r_rev.headers["location"] == "/mcp?msg=token_revoked"
            assert mcp_tokens.resolve_token(store, raw_scoped) is None

            # Revoking again -> token_not_found
            r_rev_again = await client.post(
                "/mcp/tokens/revoke",
                data={
                    "csrf_token": csrf,
                    "label": "laptop-claude",
                    "confirm_revoke": "yes",
                },
            )
            assert r_rev_again.status_code == 303
            assert r_rev_again.headers["location"] == "/mcp?msg=token_not_found"

            # Revoking with empty label -> token_invalid
            r_rev_empty = await client.post(
                "/mcp/tokens/revoke",
                data={
                    "csrf_token": csrf,
                    "label": "  ",
                    "confirm_revoke": "yes",
                },
            )
            assert r_rev_empty.status_code == 303
            assert r_rev_empty.headers["location"] == "/mcp?msg=token_invalid"

            # After revocation, /mcp shows revoked state and never leaks secrets
            final_page = await client.get("/mcp")
            assert final_page.status_code == 200
            assert "revoked" in final_page.text.lower()
            for secret in (
                raw_scoped,
                scoped_digest,
                raw_all,
                all_digest,
                config.admin_password,
                config.papra_api_key,
            ):
                assert secret not in final_page.text
    finally:
        store.close()


# --- Fix Round 1 tests -------------------------------------------------------


def test_concurrent_mint_mcp_token_same_label_mints_only_one(tmp_path, monkeypatch):
    from papra_suite import dashboard_ops

    store = _make_store(tmp_path)
    original_active = mcp_tokens._active_by_label

    def slow_active_by_label(s, label):
        result = original_active(s, label)
        time.sleep(0.05)
        return result

    monkeypatch.setattr(mcp_tokens, "_active_by_label", slow_active_by_label)

    barrier = threading.Barrier(2)
    results: list[tuple[str | None, str | None]] = []
    results_lock = threading.Lock()

    def worker():
        barrier.wait()
        res = dashboard_ops.mint_mcp_token(
            store, label="race-device", org_ids=[], scope_all=True
        )
        with results_lock:
            results.append(res)

    try:
        t1 = threading.Thread(target=worker)
        t2 = threading.Thread(target=worker)
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)

        assert len(results) == 2
        minted = [tok for tok, err in results if tok is not None and err is None]
        refused = [err for tok, err in results if tok is None]
        assert len(minted) == 1
        assert refused == ["token_duplicate_label"]
        assert len(mcp_tokens.list_tokens(store)) == 1
    finally:
        store.close()


async def test_jobs_redaction_single_pass_overlap_and_fail_closed_on_mailbox_error(
    tmp_path, monkeypatch
):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    org_id = store.create_org(papra_org_id="org_red", name="Redaction Org")
    short_pw = "overlap_prefix_p2"
    long_secret = f"{short_pw}_suffix_must_not_leak"
    store.create_mailbox(
        org_id=org_id,
        host="imap.red.example",
        port=993,
        username="u",
        password=short_pw,
    )
    SECRET_REGISTRY.add(long_secret)
    _make_failed_job(
        store,
        org_id="org_red",
        doc_id="doc_overlap",
        content_hash="hov",
        error=f"upstream failed with token={long_secret} and mb={short_pw}",
    )

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client, config.admin_password)

            # (a) Single-pass longest-first redaction leaves no suffix from longer secret
            resp = await client.get("/jobs")
            assert resp.status_code == 200
            assert long_secret not in resp.text
            assert short_pw not in resp.text
            assert "_suffix_must_not_leak" not in resp.text
            assert "[REDACTED]" in resp.text

            # (b) sqlite3.Error while reading mailbox passwords fails closed
            def broken_list_mailboxes():
                raise sqlite3.OperationalError("database is locked")

            monkeypatch.setattr(store, "list_mailboxes", broken_list_mailboxes)
            resp_closed = await client.get("/jobs")
            assert resp_closed.status_code == 200
            assert short_pw not in resp_closed.text
            assert long_secret not in resp_closed.text
            assert "_suffix_must_not_leak" not in resp_closed.text
            assert "[redacted: secrets unavailable]" in resp_closed.text
    finally:
        store.close()


def test_store_reset_job_failed_only_refuses_non_failed_atomically(tmp_path):
    from papra_suite.store import JobNotFailedError

    store = _make_store(tmp_path)
    try:
        done_id = store.enqueue_job(
            kind="title", papra_org_id="org_a", document_id="doc_done",
            content_hash="hd", payload={},
        )
        store.mark_job_done(done_id)

        pending_id = store.enqueue_job(
            kind="index", papra_org_id="org_a", document_id="doc_pend",
            content_hash="hp", payload={},
        )
        # Give pending job attempts=1 via a retryable failure so we verify attempts untouched
        store.mark_job_failed(pending_id, "transient", max_attempts=3)
        assert store.get_job(pending_id).status == "pending"
        assert store.get_job(pending_id).attempts == 1

        running_id = store.enqueue_job(
            kind="ocr", papra_org_id="org_a", document_id="doc_run",
            content_hash="hr", payload={},
        )
        assert store.claim_next_job("ocr").id == running_id

        failed_id = _make_failed_job(
            store, kind="index", org_id="org_a", doc_id="doc_fail", content_hash="hf"
        )

        with pytest.raises(JobNotFailedError):
            store.reset_job(done_id, failed_only=True)
        assert store.get_job(done_id).status == "done"

        with pytest.raises(JobNotFailedError):
            store.reset_job(pending_id, failed_only=True)
        assert store.get_job(pending_id).status == "pending"
        assert store.get_job(pending_id).attempts == 1

        with pytest.raises(JobNotFailedError):
            store.reset_job(running_id, failed_only=True)
        assert store.get_job(running_id).status == "running"

        store.reset_job(failed_id, failed_only=True)
        assert store.get_job(failed_id).status == "pending"
        assert store.get_job(failed_id).attempts == 0
    finally:
        store.close()


async def test_mcp_page_reports_refused_state_and_formats_ipv6_bind(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    # Listener enabled in store, but PAPRA_MCP_URL is empty -> mcp_state == "refused"
    config = _make_config(
        tmp_path,
        PAPRA_MCP_URL="",
        PAPRA_MCP_HOST="::1",
        PAPRA_MCP_PORT="8765",
    )
    store = _make_store(tmp_path)
    store.set_setting(MCP_ENABLED_SETTING, "1")

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            await _login(client, config.admin_password)
            resp = await client.get("/mcp")
            assert resp.status_code == 200
            assert '<span class="badge badge-err">refused</span>' in resp.text
            assert '<span class="badge badge-ok">enabled</span>' not in resp.text
            assert "[::1]:8765" in resp.text
    finally:
        store.close()


async def test_conflict_replace_maps_papra_keyerror_and_valueerror_to_replace_failed(tmp_path):
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    store.set_setting("index_content_delivery", "1")
    _seed_conflict(store, org_id="org_1", doc_id="doc_malformed", kreuzakt_id=21)

    class BrokenGetPapra:
        def __init__(self, exc: Exception):
            self.exc = exc

        async def get_document(self, org_id: str, doc_id: str) -> dict:
            raise self.exc

    kz = FakeConflictKreuzakt(
        docs={
            21: KzDocument(
                id=21, title="T", description="", content="valid kz text",
                document_date=None, original_filename="invoice.pdf",
                updated_at="2026-12-01T12:00:00+00:00",
            )
        }
    )

    try:
        for exc in (KeyError("document"), ValueError("bad json")):
            app = build_dashboard_app(
                config, store, papra=BrokenGetPapra(exc), kreuzakt=kz, fail_delay_s=0.0
            )
            async with _client_for(app) as client:
                csrf = await _login(client, config.admin_password)
                resp = await client.post(
                    "/conflicts/resolve",
                    data={
                        "csrf_token": csrf,
                        "papra_org_id": "org_1",
                        "papra_document_id": "doc_malformed",
                        "action": "replace",
                        "confirm_replace": "yes",
                    },
                )
                assert resp.status_code == 303
                assert resp.headers["location"] == "/jobs?msg=conflict_replace_failed"
                assert store.ledger_get("org_1", "doc_malformed").content_conflict_at is not None
    finally:
        store.close()


async def test_mint_token_post_still_returns_plaintext_if_post_mint_snapshot_fails(
    tmp_path, monkeypatch
):
    from papra_suite import dashboard_ops
    from papra_suite.dashboard import build_dashboard_app

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)

    try:
        app = build_dashboard_app(config, store, fail_delay_s=0.0)
        async with _client_for(app) as client:
            csrf = await _login(client, config.admin_password)

            def fail_snapshot(_store, _config):
                raise sqlite3.OperationalError("database is locked")

            monkeypatch.setattr(dashboard_ops, "read_mcp_snapshot", fail_snapshot)

            resp = await client.post(
                "/mcp/tokens/create",
                data={
                    "csrf_token": csrf,
                    "label": "no-orphan-dev",
                    "scope_all": "yes",
                },
            )
            assert resp.status_code == 200
            for h, v in EXPECTED_SECURITY_HEADERS.items():
                assert resp.headers.get(h) == v
            assert resp.headers.get("cache-control") == "no-store"
            raw = _extract_minted_token(resp.text)
            ctx = mcp_tokens.resolve_token(store, raw)
            assert ctx is not None
            assert ctx.label == "no-orphan-dev"
            assert ctx.scope_all is True
    finally:
        store.close()


def test_read_mcp_snapshot_queries_known_buckets_once_across_many_tokens(tmp_path, monkeypatch):
    from papra_suite import dashboard_ops

    config = _make_config(tmp_path)
    store = _make_store(tmp_path)
    try:
        store.ledger_upsert_reference(
            papra_org_id="org_known_ledger",
            papra_document_id="doc_1",
            file_hash="aa" * 32,
            papra_original_name="a.pdf",
        )
        store.record_document_seen(
            papra_org_id="org_known_docs",
            papra_document_id="doc_2",
            name="b.pdf",
            mime="application/pdf",
            ingested_via="test",
        )
        for idx in range(5):
            mcp_tokens.mint_token(
                store,
                label=f"scoped-device-{idx}",
                org_ids=["org_known_ledger", "org_known_docs", f"org_unknown_{idx}"],
                scope_all=False,
            )

        ledger_calls = 0
        docs_calls = 0
        orig_ledger = store.ledger_org_ids
        orig_docs = store.documents_org_ids

        def counted_ledger():
            nonlocal ledger_calls
            ledger_calls += 1
            return orig_ledger()

        def counted_docs():
            nonlocal docs_calls
            docs_calls += 1
            return orig_docs()

        monkeypatch.setattr(store, "ledger_org_ids", counted_ledger)
        monkeypatch.setattr(store, "documents_org_ids", counted_docs)

        snapshot = dashboard_ops.read_mcp_snapshot(store, config)
        assert ledger_calls == 1
        assert docs_calls == 1
        assert len(snapshot["tokens"]) == 5
        by_label = {row["info"].label: row["unknown_buckets"] for row in snapshot["tokens"]}
        for idx in range(5):
            assert by_label[f"scoped-device-{idx}"] == [f"org_unknown_{idx}"]
    finally:
        store.close()

