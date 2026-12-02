# Atlas Deployment, Backup & Monitoring Runbook

Concise operational runbook for running `papra-suite` and `kreuzakt` on Atlas
with `compose.production.yml` and Bifrost model routing.

## 1. First-Time Deploy & Volume Ownership

1. Copy `.env.production.example` to `.env`, set `chmod 600 .env`, and fill all
   required values (`PAPRA_NETWORK`, `PAPRA_BASE_URL`, `PAPRA_API_KEY`,
   `ADMIN_PASSWORD`, `PAPRA_APPROVED_MODEL_ORIGIN`, `BIFROST_BASE_URL`,
   `BIFROST_API_KEY`, `PAPRA_MCP_URL`, and model names; optionally set
   `PAPRA_PUBLIC_URL` for clickable MCP `open_document` links).
2. Ensure `/app/data` inside `suite-data` is owned by the non-root runtime user
   (`1000:1000`) before first start (especially if migrating an existing volume):

   ```bash
   docker compose -f compose.production.yml run --rm --user 0:0 \
     --entrypoint sh papra-suite -c 'chown -R 1000:1000 /app/data'
   ```

3. Build, validate configuration/migrations, and start the stack:

   ```bash
   docker compose -f compose.production.yml build
   docker compose -f compose.production.yml run --rm papra-suite papra-suite check
   docker compose -f compose.production.yml up -d
   ```

## 2. Disable Papra Built-In Content Extraction

On the **Papra** container itself, set:

```env
DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false
```

Use that exact variable name (not `CONTENT_EXTRACTION_ENABLED`). Leaving Papra's
built-in extractor enabled causes Papra to overwrite or race with Kreuzakt
content delivery.

## 3. Tailscale Exposure & Network Isolation

- **Dashboard (`127.0.0.1:8080`)**: expose privately to the tailnet with
  `tailscale serve` (never public internet / never Tailscale Funnel).
  `compose.production.yml` sets `DASHBOARD_COOKIE_SECURE=true` so `papra_session`
  cookies always carry `Secure` over the TLS-terminated proxy:

  ```bash
  tailscale serve --bg --https=8443 http://127.0.0.1:8080
  ```

- **MCP listener (`127.0.0.1:8765` on Atlas)**: inside Docker bridge networking
  the container binds `PAPRA_MCP_HOST=0.0.0.0` so host port forwarding can reach
  it, while `compose.production.yml` publishes `127.0.0.1:8765:8765` so Atlas
  remains loopback-only (unreachable from LAN). Enable MCP explicitly with
  `--allow-nonloopback --yes-i-mean-it`, recreate `papra-suite` with
  `up -d --force-recreate papra-suite` (which reloads `.env` such as
  `PAPRA_MCP_URL` and always restarts `serve` to pick up `mcp --enable`, even
  when `.env` did not change since Step 1; `docker compose restart` does not
  reload `.env`), mint per-client bearer tokens with
  `papra-suite mcp-token --create`, and publish privately via `tailscale serve`
  matching `PAPRA_MCP_URL` (never Funnel):

  ```bash
  docker compose -f compose.production.yml exec papra-suite \
    papra-suite mcp --enable --allow-nonloopback --yes-i-mean-it
  docker compose -f compose.production.yml up -d --force-recreate papra-suite
  tailscale serve --bg --https=8765 http://127.0.0.1:8765
  ```

- **Kreuzakt**: has no authentication. Keep it unpublished (no `ports:` entry in
  `compose.production.yml`) and attached only to `indexnet`.

## 4. Bifrost Model Routing & Preflight

Configure `PAPRA_APPROVED_MODEL_ORIGIN` (canonical `https://...` origin) and
`BIFROST_BASE_URL` (OpenAI-compatible `/v1` URL on that same origin), plus
`BIFROST_OCR_MODEL` and `BIFROST_TEXT_MODEL`.

Before running backfill or enabling delivery, verify Kreuzakt's reported model
endpoints against the approved origin:

```bash
docker compose -f compose.production.yml exec papra-suite papra-suite model-preflight
```

Proceed only when `status: approved` is reported.

## 5. Host-Level Encrypted Off-Host Backups & Restore Verification

Run scheduled encrypted off-host backups from the Atlas host (e.g., `restic` or
`borg` to off-host storage) covering all four state sources:

1. **Consistent `papra-suite` SQLite snapshot** (never copy a live WAL database
   file directly; remove any stale target first and snapshot online with
   `VACUUM INTO` under a busy timeout):

   ```bash
   docker compose -f compose.production.yml exec -T papra-suite sh -c \
     "rm -f /app/data/state-backup.db && sqlite3 -cmd '.timeout 5000' /app/data/state.db \"VACUUM INTO '/app/data/state-backup.db'\""
   ```

   Back up the snapshot file and remove the temporary copy after transfer.
2. **Papra database & original PDF files** (Papra remains the document store of
   record; snapshot its SQLite DB consistently and back up original uploads).
3. **Kreuzakt `/data` volume** (`kreuzakt-data`, regenerable via backfill but
   expensive to re-OCR).
4. **Deployment `.env` and compose files** (encrypted in backup target).

### Isolated Restore Verification

Periodically verify backups on a throwaway directory (never against live
`/app/data`). Ensure the scratch directory is owned by `1000:1000` so the
non-root container can open SQLite WAL files read-write:

```bash
mkdir -p /tmp/papra-restore-check
cp /path/to/restored/state-backup.db /tmp/papra-restore-check/state.db
chown -R 1000:1000 /tmp/papra-restore-check
docker compose -f compose.production.yml run --rm --no-deps \
  -v /tmp/papra-restore-check:/tmp/restore-data \
  -e DATA_DIR=/tmp/restore-data \
  papra-suite sh -c 'papra-suite check && papra-suite ledger --status'
rm -rf /tmp/papra-restore-check
```

## 6. External Monitoring & Alerting

Host monitoring **outside Atlas** so a host outage still alerts:

- **Uptime Kuma** (external instance on the tailnet, matching the `tailscale serve --https=8443` listener):
  - Liveness probe: `GET https://<atlas-tailnet-host>:8443/healthz` (expect HTTP `200`, `{"status":"ok"}`).
  - Readiness probe: `GET https://<atlas-tailnet-host>:8443/readyz` (expect HTTP `200`, `{"status":"ready"}`; `503` indicates store unavailability).
- **Mattermost alerts**: wire Uptime Kuma notifications to a Mattermost channel
  hosted outside Atlas so downtime, failed readiness probes, and missed backup
  heartbeats alert immediately.

## 7. Pre-Launch Archive Checklist

1. **Full backup**: take and verify a fresh off-host backup of Papra (DB +
   originals) and `papra-suite` state before changing delivery flags.
2. **Model preflight**: run `papra-suite model-preflight` and confirm Bifrost
   routing is `approved`.
3. **Register organisations**: keep `SWEEP_INTERVAL_S=0` in `.env` during
   organisation registration, sample review, and full backfill so the background
   sweep cannot bypass `backfill --limit 10` or enroll existing archive
   documents without `name_protected=1`. Opt each target Papra organisation into
   the suite explicitly before backfilling:

   ```bash
   docker compose -f compose.production.yml exec papra-suite \
     papra-suite orgs add --papra-org-id <org_id> --name "<Name>"
   ```

4. **German PDF sample review**: with `SWEEP_INTERVAL_S=0` and delivery flags
   still `false`, run a small bounded `backfill` batch
   (`papra-suite backfill --limit 10`), then inspect extracted German OCR text,
   Umlauts, dates, and titles on real archive samples.
5. **Full archive backfill**: with `SWEEP_INTERVAL_S=0` still set, run
   `papra-suite backfill` across the corpus and monitor progress with
   `papra-suite check` and `papra-suite ledger --status`.
6. **Reconcile & enable delivery**: confirm `extraction-empty` and failed jobs
   are acceptable, set `PAPRA_INDEX_CONTENT_DELIVERY=true` and
   `SWEEP_INTERVAL_S=300` (plus `PAPRA_INDEX_METADATA_DELIVERY=true` when ready)
   in `.env` once backfill has enrolled the existing archive, recreate the
   container with `docker compose -f compose.production.yml up -d`
   (`docker compose restart` does not reload `.env`), and verify convergence via
   `papra-suite check`.
7. **Activate mail all-at-once**: configure mailboxes (`papra-suite mailboxes add`
   and `papra-suite mailboxes test`), verify `PAPRA_ALLOWED_SENDERS` (updating
   `PAPRA_ALLOWED_SENDERS` in `.env` requires recreating the container with
   `docker compose -f compose.production.yml up -d`), and once archive backfill
   and reconciliation are clean, activate mailboxes via the Dashboard
   (`/mailboxes` → **Activate**) while `serve` is running. Note that CLI
   `papra-suite mailboxes activate` is offline-only and returns `serve_running`
   while `serve` holds `instance_lock`.
