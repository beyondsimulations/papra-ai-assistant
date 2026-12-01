# Deployment-Readiness Roadmap (Streamlined)

Branch: `deployment-readiness` (worktree `.worktrees/deployment-readiness`).
Every code slice follows `.pi/skills/papra-loop/SKILL.md`: test-first `worker`, parallel clean-context `reviewer` + `reviewer-spec`, reconciled verdicts, green `ruff check .` and `python -m pytest`.

## Completed Foundation
- [x] **01–03**: Baseline reproduced; content-sensitive attachment dedup fixed.
- [x] **04a–04d**: Bounded Papra original-file downloads across client, live callers, backfill, and ledger reconciliation.
- [x] **05–09**: Persisted poll health, explicit paused mailbox onboarding, persisted UID activation boundary, UIDVALIDITY/rewind epoch guards, single-`serve`-per-`DATA_DIR` lock.
- [x] **11 (11a–11b)**: Explicit opt-in `orgs add` registration and hardened direct-upload sweep/listing/trash handling.
- [x] **Git checkpoint**: Committed reviewed foundation on `deployment-readiness` (`5367ce7`) and replaced verbose evidence essays with this checklist.

## Active Work
- [x] **10 (Streamlined — Q3c)**: Remove host-side Docker-socket `preflight.py` (and `docs/extraction-ownership.md` / `tests/test_preflight.py` / CLI wiring); verify `DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false` via Compose and deployment runbook.
- [x] **12 (Streamlined — Q2b, Q9a)**: Remove per-upload `/api/health` refusal gate from `KreuzaktClient` while preserving 30 s outage-queue deferral for transport/5xx errors; make `PAPRA_APPROVED_MODEL_ORIGIN` env-configurable (Bifrost-ready, no hardcoded hostname) for startup `LLM_BASE_URL` validation and `model-preflight`.
- [x] **13–14**: Protect human-edited content via last-delivered fingerprint + explicit conflict tracking (`Keep Papra` / `Replace with Kreuzakt`); preserve existing titles (initial titles only for new docs; date/note/description automation disabled at launch).
- [x] **15–16 (Q5c)**: Hide trashed Papra documents immediately in MCP search/reads; delete Kreuzakt index entries immediately on confirmed permanent Papra deletion (never on failed/incomplete listings).
- [x] **17–19 (Q8a, Q10a)**: Make legacy `LLM_*` / `OCR_MODEL` / `TITLE_MODEL` env vars optional when `PAPRA_LEGACY_WORKERS=false`; drop write-only SQLite `RingBufferHandler` (use `docker logs`).
- [ ] **20–21 (Slim Dashboard Part 1 — Q7a, Q8a)**: Server-rendered HTML + minimal CSS, loopback bind behind `tailscale serve`, `ADMIN_PASSWORD` + signed cookie + CSRF; **Status** and **Mailboxes** pages.
- [ ] **22–25 (Slim Dashboard Part 2)**: **Jobs & Conflicts** (targeted retry, explicit Keep/Replace) and **MCP** (device token CRUD/revoke, allowed orgs) pages.
- [ ] **26–33 (Packaging, Runtime, Ops & CI — Q6a, Q11a)**: Installable CLI (`pyproject.toml`), non-root `Dockerfile` + `.dockerignore` pinned to `requirements-prod.lock.txt`, readiness endpoint + graceful shutdown releasing `DATA_DIR` lock, `compose.production.yml` + `.env.production.example` (Bifrost-ready), concise Atlas deployment/backup (`VACUUM INTO`) / Uptime Kuma runbook, and `.github/workflows/ci.yml`.

## Operator Pre-Launch Checks (Manual on Atlas)
- [ ] Configure off-host backup + isolated restore drill on Atlas.
- [ ] Review representative German PDF samples and explicitly approve any bulk content replacement.
- [ ] Preindex existing archive, reconcile every PDF, then activate mail all-at-once at launch.
