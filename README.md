# papra-suite

> **Current deployment-readiness contract (not a production-readiness claim):**
> [tasks/plan.md](tasks/plan.md) and its [dependency-ordered roadmap](tasks/todo.md).
> Historical documentation below is preserved; production deployment gates remain pending.

A small service that watches one IMAP mailbox, uploads the PDF attachments it
finds to a [Papra](https://github.com/papra-ai/papra) organisation, and asks a
local OpenAI-compatible model to OCR them and name them. It is a companion
service, not a fork: Papra stays the document store.

## How it is meant to be used

One mailbox that exists only for documents — a second Posteo account, or
anything similar. You forward an invoice to it; the invoice lands in Papra.
**The human is the filter**, so there is no rule language to learn and no
pattern to get wrong.

Everything else follows from that choice:

- **Only the sender decides.** `PAPRA_ALLOWED_SENDERS` lists the addresses
  allowed to put things into Papra. A message from anyone else is refused on its
  headers, before its body is downloaded.
- **Only PDFs.** Other attachments are ignored, quietly, as intended.
- **Nothing is deleted unless you ask.** Refused, skipped and failed messages all
  stay on the server, which is what makes recovery possible.

## Setup

```bash
python -m venv .venv
uv pip install -r requirements-prod.lock.txt --python .venv/bin/python   # pinned + hashed
papra-suite check        # validates config, creates/migrates the SQLite store
papra-suite serve
```

Install from `requirements-prod.lock.txt`, not from `requirements.txt`, on anything that will run the
MCP listener. `requirements.txt` pins `mcp==2.3.0` and nothing else, and that one pin drags in the
distributions holding the authentication and transport code the listener runs on (`bearer_auth.py`,
`transport_security.py`, `streamable_http_manager.py`) plus `starlette`, `uvicorn`, `pydantic` and
`cryptography`. Reinstalling from the unpinned file after a lost disk — or after a bad month — gets
you different auth code than the tests proved. Regenerate the lock after any change to
`requirements.txt`:

```bash
uv pip compile requirements.txt --generate-hashes -o requirements-prod.lock.txt
```

Development needs `requirements-dev.txt` on top (`pytest`, `ruff`, and `httpx2`, which the live
listener test imports directly because the SDK's client speaks it, not `httpx`).

| Variable | Notes |
|---|---|
| `PAPRA_BASE_URL`, `PAPRA_API_KEY` | the Papra instance, e.g. `http://papra:1221` |
| `LLM_BASE_URL`, `LLM_API_KEY` | OCR + titles: approved HTTPS root `https://omlx.snowy-byzantine.ts.net` only; no `/v1` path here |
| `TITLE_MODEL`, `OCR_MODEL` | model names on that endpoint |
| `ADMIN_PASSWORD` | dashboard login |
| `PAPRA_ALLOWED_SENDERS` | `me@example.com, family.example.com` — see below |
| `DATA_DIR` | defaults to `/app/data`; the SQLite file lives here |
| `DASHBOARD_BIND` | defaults to `127.0.0.1:8080`; never publish it to the LAN |
| `OCR_MAX_PAGES`, `OCR_PAGE_PIXEL_BUDGET`, `OCR_DPI`, `OCR_CONCURRENCY` | optional tuning. All four must be **at least 1**: a startup refusal naming the variable, never a silent fall back. `OCR_MAX_PAGES=-3` used to parse, and `min(pages, -3)` transcribed nothing and then PATCHed empty text onto the document — the archive keeps no previous version of `content` |
| `SWEEP_INTERVAL_S` | optional, default `300`. **`0` is a real value: it disables the sweep task.** Negative is refused — a negative interval is not "off", it is the sweep running as fast as it can while reading as disabled |
| `PAPRA_MAX_DOCUMENT_BYTES` | default `104857600` (100 MiB). Over it a document is **not enrolled, and so never indexed** — the remedy is to compress it and re-upload to Papra, or raise this and re-run `backfill`. One number for both consumers (the OCR worker's memory guard and the enrollment gate). A typo (`10MB`, `1e8`, `-5`, `0`) is a startup refusal naming the bad value, never a silent fall back to the default — see "Documents that are too big" |
| `PAPRA_KREUZAKT_URL` | the Kreuzakt index, e.g. `http://kreuzakt:3000`. **Unsetting it disables nothing:** the parser falls back to that same address, and there is no no-index mode in the code. With the index unreachable, MCP search answers `index_unavailable` — it never falls back to a Papra search — while the sweep and the enroll path fail and book `index_failed`. To stop the index, stop the Kreuzakt service; and note that `check` will not report the difference, because it reads the ledger rather than the index (runbook A.1b) |
| `PAPRA_INDEX_CONTENT_DELIVERY` | default `false` — see "Handing the `content` column over" |
| `PAPRA_CONTENT_SHRINK_POLICY`, `PAPRA_CONTENT_SHRINK_RATIO` | default `refuse` and `0.5`. How much text a delivery may take away from Papra while the content flag is on: `refuse` (default), `fill_only`, or `allow`. A policy name outside those three, or a ratio outside `0 < r <= 1`, is a startup refusal naming the variable — see "How much text a delivery may take away" |
| `PAPRA_INDEX_METADATA_DELIVERY` | default `false` — see "Handing the title, date and note over" |
| `PAPRA_LEGACY_WORKERS` | default `true` — this suite's OCR and title workers keep writing; flipping it off is the handover |
| `PAPRA_INDEX_MAX_ATTEMPTS`, `PAPRA_INDEX_POLL_INTERVAL_S`, `PAPRA_INDEX_WAIT_TIMEOUT_S`, `PAPRA_INDEX_QUERY_MAX_CHARS`, `PAPRA_INDEX_SEARCH_SCAN_ROWS` | optional tuning of the index pipeline |
| `PAPRA_MCP_URL` | the public URL of the MCP listener, e.g. `https://papra-mcp.ts.net`; it is what the Host and Origin allow-lists are built from, so a listener that is enabled without it refuses to start |
| `PAPRA_MCP_HOST`, `PAPRA_MCP_PORT` | the bind, defaulting to `127.0.0.1:8765`. Anything but loopback needs the `mcp_bind_nonloopback` setting as well — see "Publishing the index to an agent" |

### Model endpoint policy and submission deferral (ROADMAP12a / small 12b)

**Approval provenance:** the user explicitly approved the exact origin verbatim
`https://omlx.snowy-byzantine.ts.net` for both `LLM_BASE_URL` and `OMLX_BASE_URL`.
This is not a generic “local”, private-network, loopback or Tailscale allowlist.
There is no cloud fallback and no environment escape hatch for additional origins.

```bash
LLM_BASE_URL=https://omlx.snowy-byzantine.ts.net
# Kreuzakt uses the SAME origin but needs the measured /v1 API prefix:
OMLX_BASE_URL=https://omlx.snowy-byzantine.ts.net/v1
PAPRA_KREUZAKT_URL=http://kreuzakt:3000
python -m papra_suite model-preflight --json
```

`load_config` and direct `LLMClient` construction both enforce the approved HTTPS
origin (effective port 443; scheme/host case canonicalized). The suite requires a
root base because it posts `/v1/chat/completions` itself. Userinfo, encoded hosts,
query/fragment markers, non-root paths, backslashes and controls are rejected
before network construction. Its HTTP client explicitly ignores ambient proxy /
certificate environment settings, does not follow redirects even on the same
host, and keeps TLS verification enabled. Retries use the same origin, never an
alternative provider. Papra/API origins are not model origins and are not
restricted to this host.

`model-preflight [--json]` validates config and performs only `GET /api/health`
on configured Kreuzakt, without ambient proxies, redirects or authentication.
It opens no state database, performs no migrations and sends no model/document
payloads. Both reported `openai_base_url` and `ocr_base_url` must be nonempty
strings on the approved origin; `/v1` is allowed here. Missing, unknown,
unapproved or unavailable reporting exits **2** with fixed, credential-safe
reasons. Only allowlisted facts are printed, never the health body or raw errors.
Existing `check` / `check --json` remain their separate, offline contracts.

The success scope is **`point_in_time_reported_configuration`**, not actual
backend egress proof, model readiness or authentication proof. Kreuzakt is an
external process: this suite's HTTP client cannot enforce its network behavior,
provider fallback or embeddings egress (there is no in-repo embeddings path).
The captured health fixture / Q0 contract reports the upstream baked-in cloud
default `https://openrouter.ai/api/v1`; the measured `/v1` requirement is documented
in [the cutover runbook](docs/superpowers/runbooks/2026-11-20-atlas-cutover.md).
Repository Compose now requires nonempty explicit `OMLX_BASE_URL` instead of
silently selecting an empty/default URL; run this preflight before submission.
This source change does **not** reconfigure an existing shared scratch service.
Keyless degraded extraction and endpoint privacy are distinct: no new API key
requirement is introduced by this check, and an endpoint-policy PASS is not proof
that configured model credentials work.

**12a code capability reviewed done; small 12b implemented, review pending / gates
BLOCKED; overall 12 NOT DONE.** Existing backend configuration is an operational
prerequisite: the suite does not reconfigure or create another stack to pass this gate.

Every `KreuzaktClient.upload` and `retry_queue` first performs a fresh health GET
through that same client, validating **both** reported model origins. There is no
positive cache. Unknown, unavailable or unapproved reports raise a fixed typed
refusal before the POST/document body. Read/list/search/delete calls are not gated;
this does **not** claim search is model-free. A health snapshot can race a backend
configuration change before POST; it cannot enforce external egress or fallback.

The existing worker queue defers policy refusals and known transient client failures
(LLM/Papra/Kreuzakt: no response, 429, 5xx; index timeout) for a **flat 30 seconds**
without spending attempts. It keeps the same job, payload and content hash. Only the
current running claim can transition back to pending; deadlines persist in SQLite
across restart. `jobs --json` exposes the existing `error`, `next_attempt_at` and
`attempts` fields; deferred pending rows still block `jobs --drain`. Explicit
permanent errors, non-429 4xx and unknown/coding failures retain bounded failure
handling. New deferrals store/log only fixed safe reason codes, not upstream text.

A refused upload cannot cause a binding, delivery, empty-extraction success marker
or Papra PATCH. First-sight ledger enrollment may already have occurred. Rebuild
work can still be scheduled while submission is blocked; scheduling is not data
deletion or successful extraction. Queued generic provider errors, empty-extraction
policy and title fallback remain gaps: no parsing of upstream provider strings or
new blanket `IndexFailed` classification is claimed. See
[submission deferral evidence](tasks/submission-deferral-evidence.md) for gates.
There is no secure-launch claim. 10's actual runtime extraction ownership proof
remains **BLOCKED / unknown**; prior 11 review evidence and other blockers are unchanged.

Mailboxes (IMAP host, credentials, poll interval, delete-after-download) are
stored in the database, not in the environment.

### The allow-list, and what it does when it is empty

`PAPRA_ALLOWED_SENDERS=tobi@example.com, family.example.com`

An entry with `@` is one address; without it, a whole domain. Case and display
names are ignored, `+suffixes` are **not** stripped, and an entry that is neither
of those shapes is a startup error rather than a silent no-op.

**No usable entry means paused, not open.** Nothing is fetched, nothing is marked
read, nothing is retired, and `check` says so:

```
senders: allow-list is EMPTY: this deployment denies every sender (...)
```

That is deliberate: the safe failure for a missing variable is a quiet inbox you
notice immediately, not an open door nobody notices.

**What it does not do:** `From:` is a header the sender types. This filters mail
*claiming* an admitted identity. Real spoofing needs the provider's own
authentication verdict, and that check is deliberately not shipped until its
trust boundary is verified for a specific provider.

## Commands

| Command | |
|---|---|
| `papra-suite check [--json]` | config + migrations, the parsed allow-list, the handover state, and what was refused in the last 24 h; `--json` prints the same readout as one document for a script; exits 2 when the configuration cannot run as written; changes nothing |
| `papra-suite mailboxes activate MAILBOX_ID [--json]` | explicit offline UID boundary snapshot and activation; serve must be stopped; polling starts on the next serve start |
| `papra-suite orgs add --papra-org-id ID --name NAME [--json]` | explicitly validate and register one existing Papra organisation for discovery, without a mailbox; metadata-only access check |
| `papra-suite mailboxes add --host HOST --username USER (--papra-org-id ID --org-name NAME \| --org-id LOCAL_ID) [--password-env NAME] [--json]` | validate Papra assignment and save a paused mailbox; prompts for password by default; no IMAP connection or ingestion |
| `papra-suite mailboxes test ID [--json]` | read-only login + EXAMINE INBOX + logout; no message access or poll-state writes |
| `papra-suite mailboxes status [--json]` | credential-free persisted IMAP poll evidence; read-only, no migration; exits 2 if the state store is missing, corrupt or has an outdated mailbox schema |
| `papra-suite serve` | pollers, OCR and title workers, sweep loop |
| `papra-suite replay --mailbox-id ID [--from-uid N] (--confirm-replay or --dry-run)` | rewind the poll cursor |
| `papra-suite events [--limit N] [--mailbox-id ID] [--kind K] [--since YYYY-MM-DD] [--json]` | why messages and attachments were **not** ingested |
| `papra-suite metadata [--restore-auto \| --force] [--org-id ID] [--document-id ID] [--field name\|date\|notes] [--dry-run]` | deliver Kreuzakt's title, date and note into Papra, or hand a protected field back to automatic delivery |
| `papra-suite ledger (--status \| --reindex-all \| --requeue \| --cleanup \| --clear-marks) [--dry-run] [--yes-i-mean-it]` | read the index ledger's counts; rebuild the index from Papra's bytes after Kreuzakt was wiped (`--invalidate` is the same command) or resume the queueing half of one (`--requeue`); settle upstream deletes the retries gave up on; release the deletion marks brake |
| `papra-suite jobs [--kind K] [--status S] [--document-id ID] [--limit N] [--json]` | read the queue: every row about a document, with attempts and the stored error. Never migrates, and speaks to neither service |
| `papra-suite jobs --reset JOB_ID` | put **one** settled row back to `pending` (attempts and the stored error cleared). Refuses a row a worker is running right now |
| `papra-suite jobs [--kind K] --drain` | the handover gate: exits `1` while anything is `pending` or `running`, naming both counts |
| `papra-suite backfill [--org-id ID] [--limit N] [--all-stale] [--dry-run]` | queue what the index does not currently hold — including the documents the sweep will never visit — through the intake path, in bounded slices |
| `papra-suite mcp-token (--create --label X [--org-id ID \| --all-buckets] \| --list \| --revoke --label X)` | mint, list and revoke the bearer tokens the MCP listener accepts. The plaintext is printed exactly once and only its sha256 is stored |
| `papra-suite mcp [--status] [--enable \| --disable] [--allow-nonloopback \| --deny-nonloopback] [--dry-run] [--yes-i-mean-it]` | read or set the two settings rows that gate the MCP listener. Names the transition it wrote (`mcp_server_enabled: unset → 1`), refuses an enable whose bind or public URL `serve` would not start under, needs `--yes-i-mean-it` to let the listener leave loopback, and never prints a token or a token digest |

### Standalone organisation registration (11a)

Direct-upload-only organisations do not need a dummy mailbox. Explicitly opt in
one existing Papra organisation to this DATA_DIR's existing discovery sweep:

```sh
papra-suite orgs add --papra-org-id YOUR_EXISTING_PAPRA_ORG_ID --name 'Invoices' --json
```

`--name` is required, including on repeat. The same Papra ID and exact same name
reuse the local mapping; a different name is refused, never silently renamed
(including concurrent registrations). IDs must be nonempty, control-free path
segments: `.`, `..`, path/query delimiters and percent escapes are refused before
HTTP. Names must be nonempty and control-free.

Registration shares mailbox onboarding's existing `list_documents(page_size=1)`
metadata access check. An accepted empty listing is valid; it proves only what
that API accepts for this credential now. Registration initializes/migrates local
SQLite if necessary, then saves only an organisation mapping. Validation/access
failures create no mapping or mailbox. It never lists/enrols all organisations,
creates remote organisations, uploads/downloads PDF bodies, connects IMAP, calls
models/Kreuzakt, enables mailboxes or starts a daemon. JSON success exposes only
`org_id`, `papra_org_id`, `name`; failure exposes a fixed `error` code (exit 2).
Displayed values are credential-redacted before bounding; the stored name is
unchanged. Text mode is the same allowlist, safely quoted for terminals.

A subsequent existing sweep can discover direct Papra PDFs for that mapping even
with **zero mailboxes**, persisting the ledger/index job through the existing
intake path. Registration itself queues no work. This command is explicit local
opt-in, not automatic production enrolment or deployment approval. ROADMAP 11 is
**REVIEWED DONE** (11a and 11b); see
[direct-upload evidence](tasks/direct-upload-evidence.md).
Extraction ownership and preflight limitations are unchanged: **V-ops runtime
ownership proof remains BLOCKED / unknown**; see
[ownership verification and limits](docs/extraction-ownership.md). No runtime
ownership verification or production-readiness claim follows from registration.

### Direct-upload discovery limits and retries (11b)

The existing sweep lists registered organisations in descending creation order,
50 rows per page, at most 100 pages per organisation per pass. The persisted
`sweep_offset:<Papra org ID>` is a discovery coverage/retry cursor, **not deletion
proof**. Full pages advance it even if a declared count says there are no more
rows; hitting the cap resumes next pass and is reported as capped coverage, not
malformed data. Concurrent uploads/deletions can shift offset pages: this is
bounded, repeated rediscovery, not a point-in-time inventory guarantee.

Malformed pages (including invalid IDs) and listing failures retain the failed
page for retry, report an incomplete organisation/error, and do not block other
organisations or the independent deletion/cleanup/liveness stages. An invalid
page enrolls no rows. A short page contradicting the largest total declared in
that pass also retains its current page, rather than silently claiming completion.
A consistent short page cycles back to page zero for new uploads. Missing or
invalid totals are explicitly reported as **unknown/incomplete**; a valid short
page still cycles to zero so new prefix arrivals are not starved. No total means
no completeness proof and never authorizes destructive deletion. The separate,
trusted deletion walker and its fail-closed checks remain unchanged.

Trash is skipped before seen flags, permanent non-PDF/oversize decisions,
downloads or enrollment. Discovery neither deletes nor creates tombstones from
trash: an unseen ID restored later remains eligible. Already-seen documents
continue through the existing deletion/restore machinery. Valid live PDFs use
the existing ledger → job → seen path and metadata hash where available;
missing hashes use the configured bounded original download. Failed downloads
and malformed metadata remain unseen/retryable. Non-PDF and live oversized
permanent-seen policy is unchanged. Loop summaries expose errors, incomplete
organisations, capped coverage and skipped trash, without logging raw upstream
error bodies. These are discovery signals, not a new dashboard or readiness proof.

### Paused mailbox onboarding (06)

No manual SQLite INSERT is needed to register a local organisation mapping:

```sh
papra-suite mailboxes add --host imap.example.net --username invoices@example.net \
  --papra-org-id YOUR_EXISTING_PAPRA_ORG_ID --org-name 'Invoices'
# Prompts without echo; fails closed if getpass cannot disable echo.
# There is deliberately no literal --password argument.
# For automation, supply a secret environment variable via --password-env IMAP_PASSWORD.
papra-suite mailboxes test MAILBOX_ID --json
papra-suite mailboxes status --json
```

Use `--org-id LOCAL_ORG_ID` instead of `--papra-org-id`/`--org-name` to reuse a
local mapping. Both routes check access using the existing Papra document-list
metadata API with `page_size=1`; they do not upload/download documents, read
bodies or create remote organisations. A successful empty listing proves that
this API accepts the configured credential for this organisation now, not that
future uploads will succeed. New local mappings require a nonempty name;
an existing mapping is never silently renamed. Invalid input or refused access
creates no mailbox. Local mapping and mailbox insertion are one transaction.

`add` explicitly initializes/migrates the store and saves `enabled=0` plus a durable
operator pause atomically. It does **not** connect IMAP, ingest history, establish
an activation UID boundary, fabricate a poll success/cursor, or activate anything.
Replay and failure handlers cannot enable explicitly paused rows. Existing legacy
rows keep their enabled state and are not retroactively assigned operator intent.
Activation is a separate explicit offline operation (07), described below;
UIDVALIDITY blocks and guarded replay/recovery (08) are implemented, review pending.

### Explicit offline activation (07 — reviewed done)

This command is **not approval to activate production/live mailboxes**. Live
activation remains blocked until the roadmap's operator approvals and launch
checks. For an approved scratch/local activation only:

```sh
# Operator prerequisite: stop serve using your normal deployment procedure.
# The CLI never stops or restarts services itself.
papra-suite mailboxes activate MAILBOX_ID --json
# Success reports state=activated, polling=next_serve_start.
# Operator action: start serve again using your normal deployment procedure.
```

Activation acquires the existing `DATA_DIR/serve.lock` before opening the writable
store or running migrations, and holds it through snapshot and commit. If serve
owns that lock it refuses with `serve_running`; do not delete, replace or truncate
the lock file. Only untouched, explicitly paused/disabled onboarded rows qualify;
active, legacy-enabled, previously polled, cursor-bearing or previously activated
rows are refused. A stale concurrent row change is not overwritten.

It logs in and EXAMINEs INBOX read-only, strictly requires both UIDVALIDITY and
UIDNEXT as canonical ASCII decimals (no leading zeros) in 1..4294967295, and always attempts logout. Missing or
invalid metadata leaves the row paused. Activation never SEARCHes/FETCHes mail,
reads bodies, uploads documents, changes message flags or EXPUNGEs. One atomic
update records `activated_at`, `activation_uidvalidity`, `activation_uid_next`,
sets the operational epoch and cursor to `UIDNEXT - 1`, and enables/unpauses the
mailbox. UIDNEXT=1 gives cursor zero even for an empty inbox. Activation does not
write poll-attempt/success timestamps and is not a successful poll.

The snapshot point is the server's EXAMINE UIDNEXT boundary, **not message Date**
and not the later local commit time. UIDs below that snapshot are excluded from
normal subsequent polling; a later UID is eligible even if it is a forwarded PDF
with an old Date. Original activation evidence persists across restart, polls,
failures and explicitly confirmed replay. Startup enumerates enabled mailboxes once: activation
does not dynamically schedule a worker; the **next serve start** picks it up.

### Epoch blocks, recovery and replay (08 — implemented, review pending)

Every mailbox, including legacy rows, blocks ingestion on changed, missing or
invalid UIDVALIDITY **before any UID SEARCH/FETCH**. Observed metadata must be a
canonical nonzero ASCII decimal in 1..4294967295; bare and exact named responses
are supported, not arbitrary trailing tokens or a fallback epoch zero. An unknown
first epoch may be established only from valid metadata. A block disables polling,
records a failed completed attempt and fixed alertable reason (`uidvalidity_changed`
or `uidvalidity_invalid`), and preserves the previous cursor, operational epoch,
last successful poll, original activation evidence and separate operator pause.
It persists across restart; a later matching epoch never auto-unblocks it. Alert
**delivery** is future work; these are persisted/logged failure signals, not health.

Before connecting, each poll durably arms a unique SQLite verification interlock
against the **fresh persisted** mailbox configuration, epoch and cursor. Only its
owner can clear that unchanged snapshot after valid matching metadata (or the
first valid unknown epoch), and it must commit that clearance before any fetch.
If the process is interrupted, validation cannot commit, or a detected epoch hazard
cannot persist its actual block, the pending interlock survives restart and prevents
all ingestion—even if the server later returns the old epoch. Pending verification
is **not** a completed poll or evidence of liveness; timestamps/counters are not
invented. The status state `epoch_verification_pending_or_interrupted` cannot
identify an active owner versus an interrupted process. **Interrupted verification
requires explicit manual recovery**, not automatic replay or rebaselining.
A connection/probe outage with no observed epoch hazard may clear only its own
unchanged interlock and follow normal failure/retry accounting; failed cleanup
leaves it fail-closed. No second marker file or separate state authority is used.

Ordinary replay cannot recover an epoch block or pending verification. With serve stopped, explicitly
confirm the **fresh EXAMINE** epoch and choose exactly one recovery scope:

```sh
# Skip messages already present in the freshly examined epoch:
papra-suite mailboxes recover MAILBOX_ID --confirm-uidvalidity 12345 --skip-existing --json
# Or explicitly re-read that epoch's history strictly AFTER UID N (0 means all):
papra-suite mailboxes recover MAILBOX_ID --confirm-uidvalidity 12345 --from-uid 0 --json
```

There is no default recovery scope. `--skip-existing` sets the cursor to fresh
`UIDNEXT - 1`; `--from-uid N` requires `0 <= N <= UIDNEXT - 1`. The confirmation
must match the server now, not merely a previously stored block observation.
Recovery only accepts actual epoch blocks or orphaned pending verifications,
never acts as a general resume/unpause, and never fetches messages. It atomically
clears both the actual block and pending token and installs the chosen
epoch/cursor with full-row compare-and-swap. A stale row/token or invalid metadata
leaves the row unchanged. Original activation evidence, operator pause and poll
success/failure evidence are retained: recovery is **not a successful poll**.
Explicitly paused mailboxes remain paused; other recovered rows are enabled.

Same-epoch history replay also requires explicit confirmation, including rewinds
below the original activation boundary:

```sh
papra-suite replay --mailbox-id MAILBOX_ID --from-uid 18412 --dry-run
papra-suite replay --mailbox-id MAILBOX_ID --from-uid 18412 --confirm-replay
# Omitting --from-uid explicitly replays the whole mailbox:
papra-suite replay --mailbox-id MAILBOX_ID --confirm-replay
```

Dry-run is read-only, needs no confirmation, does not migrate or change journal
mode, and previews only cursor/scope (not credentials). An old schema is refused
without mutation. Unconfirmed mutation refuses before opening the writable store.
Both confirmed replay and recovery acquire the existing `serve.lock` **before**
writable Store/migration and retain it through commit (and recovery's fresh probe).
`serve_running` means stop serve by your normal operator procedure first; do not
remove the lock. Neither operation stops/restarts services or schedules workers.
**The next serve start** picks up enabled rows, not an already-running poll loop
or a promised next interval. Explicit operator pause is never cleared by replay.
Content-sensitive deduplication still protects already ingested documents.

These changes do not authorize live activation, production deployment or history
replay. Dashboard, backup/restore, alert delivery and remaining launch gates are
still pending. Checkpoint B awaits independent reviews of 08.

### Read-only mailbox connection testing

`test` opens the existing database read-only without migration, logs in, uses
EXAMINE INBOX (not read-write SELECT), and always attempts logout, including after
login/EXAMINE failure. It never UID SEARCH/FETCH/STORE/EXPUNGEs, changes message
flags, advances cursors, or writes poll health/enabled state. Failures expose only
fixed bounded failure codes, not server diagnostics. Success is connection evidence
only, **not** ingestion readiness. `--ssl-mode ssl` (default, port 993) and
`--ssl-mode starttls` use verified TLS; set `--port` explicitly as appropriate.
`--ssl-mode plain` is an explicit unencrypted scratch-only option, never the default.
`--poll-interval-s` must be positive; ports must be 1–65535.
Passwords must be nonempty and contain no CR, LF or NUL command delimiters.
They are not stripped or normalized: Unicode, spaces and tabs remain unchanged.
Preservation is not proof of Unicode authentication support: stdlib `imaplib`'s
LOGIN uses ASCII encoding by default and may reject non-ASCII credentials before
transmission. The mocked login test proves unchanged credential delivery to the
login boundary, not real Unicode authentication. Authentication negotiation is
separate follow-up work; valid Unicode passwords are not rejected at onboarding.
The same delimiter guard applies to username/password credentials from legacy or
manually inserted rows before any IMAP connection. Host/user fields for new
onboarding must also satisfy the existing nonempty, control-free validation.
Interactive input fails with `password_unavailable` rather than falling back to
echoed stdin; `--password-env NAME` remains available for noninteractive use.

### Mailbox poll evidence

`papra-suite mailboxes status` (or `--json` for one JSON document) reads the existing
state store without creating or migrating it. Missing, corrupt or outdated stores
produce a safe `unavailable` reason and exit 2; run `papra-suite check` separately
for migrations. An empty mailbox list is `not_configured`, not a health success.
Passwords and deployment secrets are excluded/redacted, including in legacy errors;
new failure diagnostics are redacted before the storage bound. Legacy diagnostics at
the 500-character storage cap (or longer) are withheld because they may already
contain partial credentials; other error text is redacted, sanitized and bounded.
Treat host/user/org metadata as operational data.

The per-mailbox states describe persisted evidence only:

| State | Meaning |
|---|---|
| `epoch_blocked` | Persisted epoch failure; highest priority even with operator pause or an inconsistent enabled bit. Explicit recovery required. |
| `epoch_verification_pending_or_interrupted` | Durable verification interlock; owner activity is unknown. Interrupted verification requires manual confirmed recovery, never automatic replay. |
| `never_polled` | No recorded completed poll or success. |
| `unknownhistorical` | A poll timestamp exists but its latest outcome is unknown; migration does not invent historical outcomes. |
| `healthy` | Enabled and the latest explicitly recorded completed poll succeeded. |
| `failing` | Enabled and the latest explicitly recorded completed poll failed, even after replay clears retry counters/errors. |
| `disabled_after_failures` | Disabled with at least three consecutive failures. |
| `paused` | Disabled without that failure threshold. |

`last_poll_at` is the **last completed poll attempt**, successful or failed, not an
in-flight/start timestamp. `last_success_at` is the last known successful completed
poll (including a successful idle poll); failure and replay retain it. The nullable
`last_poll_succeeded` storage field records the latest completed outcome independently
of timestamps: success sets true, failure sets false, and replay leaves it untouched.
Only an actual subsequent successful poll restores `healthy` after failure. Migration
006 leaves both new fields null for older rows, even with `last_poll_at`. Timestamps
are observed persisted values: an enabled mailbox with an old success can still
say `healthy`. Here healthy means the last completed poll outcome, **not current
daemon liveness or freshness**. No staleness threshold or daemon-liveness inference
is applied. A successful IMAP poll is not proof of end-to-end ingestion health.
The allow-list pause indicator describes this CLI invocation's configuration, not
verified configuration of a running daemon. No alert delivery is implemented here.

`check` ends with one line — `events (last 24h): sender_denied=3, upload_failed=1`
— because `check` is the command an operator already runs when something is wrong,
and "the mailbox polls fine but nothing arrives" should not need a second one. An
empty or fresh store prints `none`; it never fails the check.

**`check --json` is the same readout, for a script.** While the run gets as far as reading the store,
one JSON document lands on stdout and nothing else, so it can be polled on a timer — which matters
because a corpus backfill on this hardware is a multi-day extraction, not a coffee break, and "how far
along" should be a question a watch loop asks. A refusal prints nothing there; see the exit-code
contract below.

```bash
papra-suite check --json | jq '{current: .index.indexed_current, empty: .index.extraction_empty, mcp: .mcp.state}'
```

```json
{"data_dir": "/data", "max_document_bytes": 104857600,
 "senders": {"describe": "a@x.com"},
 "index": {"references": 0, "indexed_current": 0, "stale": 0, "unledgered": 0, "delivered": 0,
           "extraction_empty": 0, "delivery_blocked": 0, "protected_name": 0,
           "protected_date": 0, "protected_notes": 0, "repairs_24h": 0, "cleanup_pending": 0,
           "cleanup_failed": 0, "cleanup_skipped": 0},
 "index_unavailable": null,
 "events": {"window_hours": 24, "by_kind": {}},
 "content_shrink": {"policy": "refuse", "ratio": 0.5, "refusals": 0, "last": null},
 "index_target": {"base_url": "http://kreuzakt:3000", "from_env": false, "contacted": false},
 "deletions": {"stamp": null, "set_aside": null, "set_aside_stale": false, "marks_counted": null,
               "marks_allowance": null, "gated_until": null, "probe_rereads": 0},
 "oversized": {"count": 0, "since": null, "largest": 0, "evicted": 0, "limit": null,
               "limit_in_force": 104857600},
 "content_writer": {"state": "suite ocr worker (legacy)", "delivery": false, "legacy_workers": true},
 "metadata_writer": {"state": "suite title worker (legacy)", "delivery": false,
                     "legacy_workers": true},
 "mcp": {"state": "disabled", "tokens_active": 0, "tokens_revoked": 0}}
```

Every number in it is the number the text lines print, because both are rendered from **one read** of
the store and a test rebuilds each line out of the payload — a machine surface that could disagree
with the terminal would be worse than no machine surface, since the script is the one nobody argues
with. Two sentinels mean the store held something unreadable rather than nothing:
`content_shrink.refusals` is `-1` when the settings row is not a number, and
`content_shrink.last` is `{"unparseable": "<the raw row>"}` when it is not JSON. Both read as a
problem on purpose; neither is ever a `0`. Three properties are worth knowing before you write
against it:

- **`index: null` is not "zero documents".** A corrupt `index_generation` makes every
  generation-scoped count a guess, so the store refuses to produce one and the payload carries the
  reason in `index_unavailable`, exactly as the line prints `index: unavailable (…)`. Zeros here would
  tell a watching script the corpus had been emptied.
- **The writer groups carry their causes, not just their prose.** `content_writer.delivery` and
  `.legacy_workers` are the two flags that decide the sentence, because during a handover the state
  word (`none (handover window)`, `two writers (title queue draining)`) is the thing you want to alert
  on and cannot be inverted back into a configuration.
- **Nothing secret is in here.** `check` loads the Papra key, the LLM key and the admin password in
  order to validate the configuration, and prints none of them: `--json` output is the kind that gets
  redirected into a file, collected by a monitoring loop, or pasted to an agent. `mcp` carries token
  *counts*, never a label, digest, or plaintext — `mcp-token --list` is the command for names, on the
  operator's own terminal.

`replay` is the answer to "I set the allow-list wrong for a week." Refused mail
was retired but never deleted, so rewinding re-reads it, and Papra's content-hash
dedup means already-ingested documents are not uploaded twice. It also
re-enables a legacy mailbox that repeated failures had disabled (never an explicit
operator pause), and refuses to move the
cursor forward.

Mail attachment deduplication skips only on versioned, content-sensitive keys.
Legacy metadata-only records remain inert for helper/API/assertion compatibility
(one extra row per mailbox/message/name/size tuple); they never authorize a skip.
Replaying legacy-only history may attempt an upload once; Papra's `409
already_exists` is accepted as success and records the content key. Downgrading
reintroduces the old same-name/same-size content-loss bug; retained legacy records
do **not** make rollback safe.

### Where did my attachment go?

`papra-suite events` is the durable answer. The per-poll log lines and the summary
counters say *how many*; this says *which one, from whom, and why*, and it survives
log rotation. Output is one event per line, tab-separated, newest first, printing
whatever columns the store actually has. `--json` gives the record fields instead,
with `null` for absent rather than the display's `-`.

| `kind` | what happened | what the row can tell you |
|---|---|---|
| `sender_denied` | the allow-list refused the sender | the `From:` text that was refused |
| `sender_malformed` | `From:` did not resolve to exactly one sender | the header text that could not be read |
| `attachment_unsupported` | an attachment that is not a supported document | its filename, and who sent it |
| `message_oversized` | the message is over the per-message size cap | the uid only: the body was never read |
| `upload_failed` | Papra refused the upload | filename and `PapraError(status=…)`, never the response body |

Every row carries `uid` and `uidvalidity`. That pair is what makes it actionable:
the message is still on the server, and the two values together name it — a bare uid
does not, because a rebuilt mailbox restarts its numbering and can point at a
different message. `uid` is also the value `replay --from-uid` wants.

Two things this table is not:

- **It is not an archive.** Rows are kept for 90 days and pruned at `serve`
  startup and after every sweep pass, so an empty result can mean "outside the
  window". It names its own window when it prints nothing, and it restates the
  filter you asked with.
- **It is not a delivery log.** Success is never recorded, but a message can still
  appear here for the part it skipped: a mail whose invoice PDF uploaded and whose
  `.zip` did not leaves a row, and that row does not mean the mail failed. A
  persistent upload failure also writes one row per poll for the same uid, so count
  rows per uid before concluding there were five bad messages.
- **Absence here is not absence in Papra.** No rows is equally consistent with
  everything having ingested, with the 90 days having passed, and with the event
  write itself failing (which is logged, never stored).

A refused sender is a normal outcome, not a fault: the mail is marked `\Seen`,
never deleted, and the cursor moves past it. So the recovery for "the allow-list
was wrong" is to fix `PAPRA_ALLOWED_SENDERS` and run `replay` — the mail is still
there.

## When something goes wrong

- **Nothing arrives, no errors** → run `check`. An empty allow-list pauses.
- **A mailbox turned red** → three consecutive poll failures disabled it. The
  stored error says why; confirmed offline replay clears ordinary retry state and
  re-enables it unless explicitly paused. An epoch block instead requires the
  fresh-epoch confirmation and explicit recovery scope described above.
- **A specific message is missing** → `papra-suite events`. It says which uid was
  refused, skipped or failed and why; `replay` re-reads it once the cause is fixed.
- **An attachment vanished** → `papra-suite events --kind attachment_unsupported`.
  This is the only durable place a skipped attachment appears: the message it came
  in on is marked `\Seen` and, with delete-after-download, deleted, so there is
  nothing left to go and look at.
- **An index job stopped and nothing asks again** → `papra-suite jobs --kind index --status failed`
  names the row and the stored error; `papra-suite jobs --reset JOB_ID` puts that one row back. The
  worker's own ERROR line prints the id and the command to run.
- **A document is in Papra but not in the index** → `ledger --status` decides which problem this is.
  `unledgered` is the population `papra-suite backfill` enrols; a reference the current generation
  calls already indexed is not backfill's to re-queue, and the row-level `jobs --reset` is the lever.
- **A document is in Papra, the ledger has never heard of it, and `backfill` will not take it** → it is
  over `PAPRA_MAX_DOCUMENT_BYTES`. `papra-suite check` prints the count, the largest size seen and the
  limit in force (`oversized: N seen since …`), and `backfill --dry-run` names the documents with
  their sizes. Refused for size means **no ledger row**, which is why no ledger count can show it; the
  remedy is to compress it and re-upload, or raise the ceiling and run `backfill` again.

## Recovery

There is no backup tooling, and nothing below pretends otherwise. "Back up
`state.db` periodically" is only a strategy if the copy is restorable and you know
what it returns, so this says exactly what a restore recovers and what no restore
can.

### `state.db` is lost or corrupt

The SQLite file under `DATA_DIR` is the only state this software keeps. Papra holds
the documents; everything about *how* they got there lives in that one file.

| Lost with `state.db` | Consequence |
|---|---|
| Organisations and mailboxes (host, user, **password**) | re-add every mailbox, with a password you have to still have |
| Poll cursors and `UIDVALIDITY` | every mailbox is read from the beginning again |
| Content dedup hashes and the seen-document table | everything still in an inbox is attempted again |
| Job queue (OCR and title work) | pending and in-flight work is gone |
| Settings | the sweep's resume offsets (`sweep_offset:<org>`), the index generation, the delivery flags that `serve` re-seeds from the environment, and the deletion brakes (`index_marks_rolling`, `index_deletion_quarantine`, the listing-walk and liveness-probe stamps) and the record of documents refused for size
(`oversized_seen`, capped at 50 with the count kept beside the listing). So the sweep re-scans from
page one, every bound index id stops being current — the corpus reads as backlog until a rebuild
re-derives it — the brakes come back **permissive**, because an absent row means "nothing is being
held", and the count of oversized documents restarts from the next refusal: it was always "seen since
the record began", never a census of the corpus |
| `log_lines` ring buffer | the in-app log history |
| `ingest_events` | the 90-day "why was this skipped" window |

**The documents themselves are safe in Papra**, and re-ingest converges instead of
duplicating: Papra dedups by content hash per organisation, so a re-uploaded document
answers `409 already_exists`, which this pipeline treats as already-ingested success
rather than as an error or a second copy.

Two different recoveries, worth not confusing:

- **You have a known-good copy of `state.db`.** Restore it and everything in the
  table above comes back — credentials, cursors, dedup state, pending jobs. Do it
  with `serve` stopped.
- **You have no copy.** Re-add the orgs and mailboxes and let the pollers and the
  sweep run. This is the cheaper path than it sounds, because the documents never
  left Papra; what you rebuild is routing, not content.

Three consequences worth knowing before it happens:

- **Mailbox passwords live only in that file.** Losing it means having them again to
  put the mailboxes back — which is also the reason to treat the file, and any copy of
  it, as a secret.
- **Re-ingesting mail does not restore the processing.** A document already in Papra
  is answered with a 409, and a 409 deliberately does not enqueue OCR or titling.
  Documents that are already in Papra are the **sweep's** job, so missing content
  comes back through sweep passes, one bounded page at a time: a full re-OCR of the
  archive at LLM cost, spread over however many passes it takes.
- **A copy of the file is what a restore consists of**, plus the credentials you kept
  somewhere else. The database runs in WAL mode, so a bare `cp` of a live one can
  miss transactions still sitting in `-wal` and can catch a torn state: copy with
  `serve` stopped, or use SQLite's own online backup (`VACUUM INTO` or the backup
  API) which takes a consistent snapshot.

### A sender was wrongly refused

`papra-suite events --kind sender_denied` shows what was refused, when, and the
`From:` text that was refused. Fix `PAPRA_ALLOWED_SENDERS`, then replay. The mail is
still on the server, because a refusal marks it `\Seen` and never deletes it.

`replay --confirm-replay --mailbox-id ID --from-uid N` re-reads mail **strictly after N**, so to get the message back
whose row says `uid=18413`, pass `--from-uid 18412`. Passing `18413` is a valid
rewind that does not re-read it — the one mistake this interface makes it easy to
make. Omitting `--from-uid` re-reads the whole mailbox, but still requires explicit confirmation. Use `--dry-run` first to inspect scope.

The `uid` in a row is only meaningful together with the `uidvalidity` printed beside
it. Quote both when you go looking for the message: after a mailbox rebuild the
numbering restarts and the same uid can name a different message.

### OCR or title jobs are stuck

`serve` rewinds jobs left `running` when it starts, so a container killed
mid-document retries that document. The `jobs` table holds the rest — `status`,
`attempts` and `error` say what has been tried.

`papra-suite events` answers the question before that only partly: a row can tell
you a sender was refused, an attachment skipped, or an upload rejected, but the
absence of a row does **not** mean the document arrived — it is equally consistent
with success, with the 90-day window having passed, or with the event write having
failed. For "is this document in Papra", ask Papra.

### Extraction ownership preflight (host-side, read-only)

Papra owns originals/orgs/tags/human editing; Kreuzakt is the intended sole
extractor/search index. **Three potential content writers** exist: Papra's own
extraction, the suite legacy OCR worker, and the Kreuzakt bridge. No suite flag
turns off Papra extraction. The actual Papra variable on the measured pin is
`DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false`, not `CONTENT_EXTRACTION_ENABLED`.

```sh
PAPRA_LEGACY_WORKERS=false papra-suite preflight \
  --papra-container papra-ai-assistant-papra-1 \
  --papra-url http://127.0.0.1:12210 --json
```

Run on the Docker host with normal suite configuration. The identifier must be
explicit; the URL must match that running container's direct published literal
loopback HTTP binding. Local Unix-socket Docker CLI metadata plus pinned image
identity, public `/api/config` build identity, actual container environment and a
second stable inspection are required. Daemon reads pin the verified Unix endpoint
(`--host`), not a mutable context name. Proof requires matching image-default
entrypoint/command, working directory and user, no unmeasured mounts, and runtime
startup/preload environment matching the trusted image. This pin declares no
volumes: mounted topologies (even data-only mounts) currently fail closed rather
than use a guessed safe allowlist. HTTP has a hard overall connect/headers/body
deadline and bounded raw reads. This is actual configuration proof under those
checked preconditions, **not unconditional application-memory proof**. Docker
operator/host trust is assumed; no exec/process-environment reads are used. The public API has no extraction field;
proxy/DNS/remote/unknown evidence cannot produce green. No auth is sent to HTTP,
no Docker socket is exposed to the companion, and no config or service is changed.
Only full disabled proof **and this invocation's legacy workers off** yields exit
0; all enabled/unknown/unavailable evidence yields exit 2. Invocation config does
not prove a running daemon's config. `check`/`check --json` stay network-free and
unchanged; this new command is a point-in-time configuration check, not readiness,
a startup gate, or queue-progress proof. See [ownership verification and limits](docs/extraction-ownership.md).

### One caveat over all three

The following describes the existing content race when competing Papra extraction
remains enabled. Slice10 verifies configuration only; it does not disable that
writer or authorize the historical convergence/replacement behavior for production.

**A content write to Papra is not known to be durable.** Papra runs its own content
extraction on every upload and writes the same `content` column this pipeline writes
after OCR. The two race, and measurements on the pinned image show the later writer
winning: an OCR patch that lands while Papra's extraction is still in flight is
simply gone, and content search then finds nothing for that document. So nothing here
promises "your documents come back with their OCR text" — the documents come back,
the text may not. The mechanism and the numbers are in the characterisation spec's
addendum,
`docs/superpowers/specs/2026-11-16-ocr-content-search-intermittent-characterisation-design.md`.

**What changed once the handover is done** (see "Handing the `content` column over") is
not the race but what happens after losing it. With the bridge as the only writer this suite
controls, a `content` column that says something other than what the index holds is found by
the convergence pass — every six hours, a constant rather than a knob, and once at every
start because a stopped container is how text goes missing — and re-written, and a
document that flip-flops twice in a day is left alone at ERROR instead of fought. So the
promise becomes bounded rather than absent: text we delivered is text we re-apply within the
interval, unless we deliberately stopped repairing that one document.

Papra's own extraction remains a third hand on the column that nothing here stops, and the
pass treats what it writes as a divergence and overwrites it. That is the design rather than
a bug: once the handover is done the index is the authority for the column, and a Papra
extraction that disagrees with it is the thing being corrected. Until the handover, the
caveat above is the whole story.

## Development

```bash
make install-uv       # deps into .venv (uv); `make install` is the pip variant
make lint             # ruff over the tree (measurement probes are excluded)
make test-unit        # the offline suite: no Docker, ~30 s
make stack-up         # scratch Papra + GreenMail + Kreuzakt, images pinned by digest
make ci               # lint + unit + integration against the running stack
make test-ci          # CI shape: up -> run everything -> down -v   (DESTRUCTIVE)
make stack-reset-kreuzakt  # erase Kreuzakt's index volume, then prove it is empty
make stack-digests    # pinned digests vs what upstream serves now
```

Four things about these targets that are worth knowing before you trust one:

- **`make ci` assumes the stack is already up**, and `make test-integration` never
  brings it up or takes it down. `make test`/`make test-ci` end in `down -v` because
  that is right in CI, and on a machine where this is also the scratch stack someone
  is measuring against, it is a way to lose work mid-investigation. Papra's data does
  not survive `stack-down` either — no volume is declared for it, so its database is
  the container filesystem — so every one of these stacks is disposable. Kreuzakt is
  the one exception: `kreuzakt-data` is a named volume, so it survives `stack-down`
  and `down -v` is what erases it.
- **`PAPRA_REQUIRE_STACK=1` is what makes a green suite mean something.** Without it
  the integration tests *skip* when the stack is absent and the run still exits 0.
  With it, an unreachable stack fails. Verified against the shipped helpers: a dead
  port is not reported ready, the flag turns that into a failure, and without the
  flag it skips.
- **Tools come from `.venv/bin/` by default**, so `make lint` cannot silently check
  against some other project's ruff — and `make install`'s pip does not exist on a
  `uv`-bootstrapped venv, which is why `install-uv` is there. Use a system
  environment with `make lint VENV=`.
- **Kreuzakt's index only grows, and that has already cost test credibility.** Nothing
  deletes from `kreuzakt-data`, and one suite run leaves 18 documents behind: measured on
  the machine this project is developed on, 1,325 rows after two days, all 1,325 of them
  suite synthetic, with `?q=rechnung` answering `total=1325` — every row matches, because
  the synthetic PDFs share their body text. Two integration assertions had already been
  decided by an earlier run's document before `RUN_TOKEN` made each run's marker unique,
  which `tests/test_live_suite_hygiene.py` keeps true. Disk is not the problem (17 MB);
  an assertion that asks a non-unique question is. `make stack-reset-kreuzakt` erases the
  volume and then fails unless the index answers 0 rows — that verification is
  load-bearing, because `docker compose -p X -f <path> down -v` exits 0 and removes
  nothing when the `-f` path is not the one recorded in the container's own labels
  (measured here: this stack has been started from two checkouts, and from the other one
  the reset reported success and changed nothing). A **production** index wipe is a
  different operation and needs the generation bump; see
  `docs/superpowers/runbooks/2026-11-20-next-actions.md`.

Integration tests run a real IMAP server and a real Papra (the LLM is an injected
stub, so no model container is needed); they are deselected from the default run by
the `integration` marker and required by `PAPRA_REQUIRE_STACK=1`.

### The test stack, and where the tests actually run

The stack is three containers now: Papra, GreenMail, and Kreuzakt — the extractor and
the only search authority
(`docs/superpowers/specs/2026-11-17-papra-record-kreuzakt-index-design.md`). Kreuzakt
ships no authentication, so it lives on a network of its own (`indexnet`) and, in
production, publishes no port at all. The reachability list is therefore short, and it
is written down rather than implied: **Kreuzakt is reachable from the suite container,
and nothing else** — that is the intended production reachability, and it is a statement
about configuration: no published port, and a network with exactly one other member.
What it does not mean is "isolated at the IP layer". Measured on this compose file
(the output is pasted in the comment on the `kreuzakt` service): Papra's service name
does not resolve from the Kreuzakt container, but Kreuzakt could still reach Papra's
*container IP* on the other bridge and got `HTTP/1.1 200 OK`. So nothing here should be
treated as a boundary that stops a container which already holds an address; the real
protection is that no outside process is ever handed one.

Integration tests run on atlas as a process on that host — `ssh atlas`, then
`PAPRA_REQUIRE_STACK=1 make test-integration` from the checkout there — because
`DOCKER_HOST=ssh://atlas` does not move the test process's network namespace. With it
set, `docker compose ps` reports the atlas stack while the pytest process still dials
`127.0.0.1` on the laptop it is running on, and every connection test then fails (or,
worse, passes against some other local container). A test process reaches containers by
being on the host that runs them, so that is how the suite is run:

```bash
# The whole command has to execute on atlas. `ssh atlas && make test-integration`
# is not it: that opens and closes an ssh session, then runs make on the laptop.
ssh atlas 'cd ~/papra-ai-assistant && PAPRA_REQUIRE_STACK=1 make test-integration'
```

### Deploying Kreuzakt alongside the suite

Kreuzakt joins the operator's Dokploy stack for `papra-suite`, not Papra's stack, so
restarting the archive does not restart the index. This repo ships only
`docker-compose.test.yml`, so the production shape is this snippet — the same service
block the test compose uses, with the `ports:` key removed and nothing else changed:

```yaml
  # The suite container joins the same network, so it reaches the index by service
  # name, and nothing outside this network has a name or a port to aim at.
  papra-suite:
    # ...
    networks: [indexnet]

  kreuzakt:
    image: ghcr.io/anaisbetts/kreuzakt@sha256:4a0109d03d663338fd967662aa0151ec7684d2ba31cdfd12f1bf4f3901b1cd8d
    platform: linux/amd64          # upstream publishes amd64 only; atlas is x86_64
    environment:
      DATA_DIR: /data
      OCR_VLM_BASE_URL: "${OMLX_BASE_URL:?Set approved HTTPS model URL with /v1; run model-preflight}"
      OCR_VLM_API_KEY: "${OMLX_API_KEY:-}"
      OCR_VLM_MODEL: "${OMLX_OCR_MODEL:-}"
      OPENAI_BASE_URL: "${OMLX_BASE_URL:?Set approved HTTPS model URL with /v1; run model-preflight}"
      OPENAI_API_KEY: "${OMLX_API_KEY:-}"
      METADATA_LLM_MODEL: "${OMLX_TEXT_MODEL:-}"
    volumes:
      - kreuzakt-data:/data
    # No `ports:` here, on purpose — and not for tidiness. Kreuzakt has no authentication anywhere:
    # `GET /api/documents` answers 200 with the whole corpus and no credential, and `GET /` serves a
    # web UI ("Kreuzakt Document Search") over the same API. A published port, or a `tailscale serve`
    # front, is therefore an open archive with upload, edit and delete rights — and it routes around
    # the bearer tokens, the bucket scoping and the Papra liveness checks in one move, because all
    # three live in this suite's MCP listener and none of them live in Kreuzakt. The suite reaches it
    # by service name over `indexnet`; the MCP listener is the only thing in this stack that ever
    # faces a client, and Step 0b of the runbook is what has to be measured before even that opens.
    networks: [indexnet]
    healthcheck:
      test: ["CMD-SHELL", "bash -c 'exec 3<>/dev/tcp/127.0.0.1/3000'"]
      interval: 3s
      timeout: 2s
      retries: 40

volumes:
  kreuzakt-data:

networks:
  indexnet:
```

And in that same stack, the suite is told where its index lives:

```bash
PAPRA_KREUZAKT_URL=http://kreuzakt:3000
```

Three things this shape depends on, all of them cheap to get wrong:

- **`indexnet` is what makes `http://kreuzakt:3000` resolve**, and it resolves for the
  suite only. The test compose adds one thing the snippet above does not have —
  `127.0.0.1:12400` — solely because the test client is a host process; production has
  no listener, so its behaviour is the tested behaviour except for that socket.
- **`OMLX_BASE_URL` must explicitly be `https://omlx.snowy-byzantine.ts.net/v1`**
  (the exact user-approved origin). Both model URL substitutions refuse unset or
  empty values. Verify container DNS/routing for this hostname; do not substitute
  an unapproved IP or another tailnet host. Run `model-preflight` against the
  configured Kreuzakt to check both reported origins. Model names/keys still need
  service-specific operational verification: keyless degraded text-layer/filename
  extraction is not model readiness, and the baked-in cloud origin is not private.
  This check introduces no new API key requirement.
- **`kreuzakt-data` is disposable, by decision.** It holds Kreuzakt's copy of every
  original and its own queue; the documents and the index ledger live in Papra and in
  `state.db`. Losing the volume costs VLM minutes to rebuild, nothing else.

### One `serve` per `DATA_DIR`

`papra-suite serve` (and public `run_serve`, even with an injected store) takes an
exclusive, nonblocking advisory `flock` on `DATA_DIR/serve.lock` **before** opening or
migrating the state store or seeding settings from its environment. This prevents a
second supported serving instance from overwriting the active instance's shared
policy rows. Different data directories can serve independently.

A second instance refuses immediately with exit code **2** and a short stderr
message: stop the existing instance or choose a different `DATA_DIR`. Filesystem or
permission failures also exit 2, with a distinct message: check directory permissions
and filesystem `flock` support. No retry loop or PID-based stale-lock decision is used.
The lock remains held through graceful pipeline teardown and signal-handler restoration;
exceptions, cancellation, process exit and SIGKILL release ownership via descriptor closure.

**Never delete `serve.lock` to recover a lock.** It is intentionally persistent and
may be empty; its presence does not mean a process is running. Unlinking/replacing it
while a process holds the old inode can allow two owners. After a crash, simply restart:
the kernel releases the lock without deleting the file. Keep the directory and lock
file writable by the serving user.

This is supported on Linux/macOS local filesystems and Docker volumes backed by a
local filesystem with working shared `flock` semantics. It is **not a distributed lock**;
NFS/network filesystems and multi-host deployments are not supported by this guarantee.
It is advisory: direct `pipeline.serve` library calls and unrelated tools do not acquire
it. `Store` itself is not locked, and diagnostic/read-only commands remain usable while
serving (`check` also remains available, including its normal migration behavior).

### Publishing the index to an agent

`papra-suite serve` can also answer the Model Context Protocol over Streamable HTTP, so an
MCP-capable agent can ask what the index holds. It is **off until you say so**, because it is the
one part of this build that answers the network:

```bash
papra-suite mcp-token --create --label hermes --org-id org-1   # prints the token once
papra-suite mcp-token --list
papra-suite mcp-token --revoke --label hermes
```

| | |
|---|---|
| `mcp_server_enabled` (settings) | start the listener with `serve`. Unset means no listener, and `check` says `mcp: disabled`. `papra-suite mcp --enable` sets it |
| `mcp_bind_nonloopback` (settings) | required in addition to `PAPRA_MCP_HOST` before the listener will bind anything but loopback. `papra-suite mcp --allow-nonloopback --yes-i-mean-it` sets it |
| `PAPRA_MCP_URL` | the public URL, e.g. `https://papra-mcp.ts.net`. Host and Origin are checked against it: a `Host` it does not name is a **421**, an `Origin` it does not name a **403** |
| `PAPRA_MCP_HOST` | the interface to bind: `127.0.0.1` by default; `::1` and `[::1]` both work, and anything routable needs the setting above |
| `PAPRA_MCP_PORT` | `8765` by default |

`PAPRA_MCP_HOST` alone will not open the listener, and setting it to a routable address without
`mcp_bind_nonloopback` is a refusal rather than a bind. Both rows are `papra-suite mcp`'s:

```bash
papra-suite mcp                                               # reads both rows back, plus the bind and the token counts
papra-suite mcp --enable                                      # mcp_server_enabled: unset → 1
papra-suite mcp --enable --dry-run                            # the same line, no row written
papra-suite mcp --allow-nonloopback --yes-i-mean-it           # the listener may leave loopback — only if you mean it
papra-suite mcp --disable                                     # no listener on the next `serve`
```

`--enable` refuses with exit `2` and writes nothing when the state it would produce is one `serve`
will not start under — a routable `PAPRA_MCP_HOST` with the non-loopback row unset, or no usable
`PAPRA_MCP_URL`. That is the point of having a command rather than a statement: writing a row that
produces a process which cannot start is Task 12's availability defect with a signature on it, and
`check` would only report it after the fact. `--allow-nonloopback` is the one flag that needs a second
flag, because it is the one that moves a bearer token: it prints what that means and asks for
`--yes-i-mean-it`, the discipline `ledger --reindex-all` uses. Both rows are read when `serve` starts,
so **restart `serve`** after changing either — a listener that is running right now keeps its port
and its settings until that process is stopped, which matters most when the change was made to
stop it being reachable. `papra-suite check` prints the `mcp:` line, and
`papra-suite mcp` reads the rows back with the store's own reading beside each one — `unset`, `off`
and `maybe` all mean 0, and only you can say whether one of them was a mistake.

Publishing it is `tailscale serve` in front of `127.0.0.1:8765`, which is why the default bind is
loopback and why a non-loopback bind needs a settings row and not only an environment variable: a
bearer token on a reachable interface is a different security story, and the refusal names the
address it refused.

Two things the listener does behind that proxy, both asserted in
`tests/test_mcp_listener_lifecycle.py` because nothing in-process could see them:

- **Proxy headers are trusted, from loopback only.** `proxy_headers=True` with
  `forwarded_allow_ips = "127.0.0.1,::1"`. Without it, a slash redirect (`/mcp/` → `/mcp`) behind
  `tailscale serve` is issued as `http://` and the client refuses the downgrade: a server that passes
  every localhost test and rejects every proxied request. The trust list is written out rather than
  left to uvicorn's default, because uvicorn reads `FORWARDED_ALLOW_IPS` from the environment when the
  code passes no value, and one `*` in a container environment would make any peer's
  `X-Forwarded-For` authoritative. It cannot weaken the 421 gate: uvicorn rewrites `scope["scheme"]`
  and `scope["client"]`, never the `Host` header the guard reads. **The one thing no test can
  settle** — and Task 16 must measure it before turning the listener on — is which
  `Host`/`Origin`/`X-Forwarded-*` values `tailscale serve` actually forwards to `127.0.0.1:8765`.
- **The loopback `Host` forms are allow-listed only for a loopback bind.** They exist because the
  proxy connects over 127.0.0.1 and because a host-local health check is the first thing an operator
  tries. Once you set `mcp_bind_nonloopback`, a peer that can route to the port could otherwise send
  `Host: localhost` and clear the transport check.

**How the index matches your words** (measured on the operator's own corpus, 2026-11-20). It is a
stemmed full-text index rather than a substring search, and in German the difference is visible:

- **Stems match.** `Rechnungen` and `Rechnungs` find `Rechnung`, `Versicherungsscheine` finds
  `Versicherungsschein`, and `Grüßen` — even `grusse` — finds `Grüße`. This is the reason the index
  exists: Papra's own search could not do it, which is what "the invoice is in there somewhere, I
  know it" usually means.
- **Compounds are not split.** `Haftpflicht` does not find `Kfz-Haftpflichtversicherung`, and `Straße`
  does not find `Straßenbahnschienen`. Ask for a word the document itself would contain, or a short
  phrase from it.
- **`ß` is not folded to `ss`.** `strasse` misses `Straße`, even though umlauts do fold. When the
  spelling is uncertain, try both and read the counts.

An empty result therefore means "no indexed document holds this token in this spelling", which is not
the same claim as "this document is not in the archive". `search_documents` publishes the same rules in
its tool description, because that is the text an agent has in front of it at the moment it reads a
zero; the README is the text it read once, earlier.

**What a token can see.** A token carries a list of buckets, or `--all-buckets`. The scoping is a
security boundary rather than a filter: no tool takes an `org_id`, a bucket list or a scope argument —
the schema the server publishes has none — so an agent can
narrow within its grant and has no surface for widening it. The principal comes from the bearer gate
and nowhere else, and a request that reaches a tool without one is refused with `unauthenticated`
before the index is read: there is no default scope in either direction, because an empty grant is
only safe while some later filter happens to mean it that way, and a wide one is the breach. A scoped token gets per-bucket counts
for its own buckets — references, indexed, stale, `unledgered`, delivery-blocked, empty extractions,
owed deletes, set-aside state — plus the scheduling gate, and gets `null` for the corpus-wide
numbers: queue depth, the deletion-marks counter, and the size of the liveness-probe list. `null`
rather than `0`, because `pending: 0` reads as "your documents are indexed".

**A granted bucket id is not checked against Papra.** `mcp-token --create --org-id X` screens the
shape of `X` (length, no control characters, at most 8 of them) and then **warns** — on stderr at the
mint, and again as a footer under `--list` — when `X` names no bucket this archive has ever indexed.
The failure that warning exists for: `--org-id org-1` when the real bucket is `org-01` authenticates,
reports `scope: buckets`, and returns zeros, which a token holder cannot tell apart from a bucket that
is genuinely empty. It warns rather than refuses, twice over: a bucket that exists in Papra and has
not been ingested here yet is a legitimate grant, and minting and revoking have to work while Papra is
down, which is the case that matters during an incident. So an id that is mistyped *and* happens to
name a bucket this suite has already seen is still accepted — check the id against Papra's own
organisation list when you mint.

**`--list` carries a `last used` column, and `never` is a reading.** It is the newest stamp the
listener left for that credential, and it answers the question worth asking before a `--revoke`: is
this thing alive? The stamp is written at most once per token per minute, so the column can lag a live
session by up to a minute — which is a different claim from `never`, and the column says which. It is
matched by the digest the row is stored under, not by the label: labels are reusable after a revoke by
design, so joining on them would let a freshly rotated token inherit the old device's last use, wrong
in the direction that stops you revoking something that matters. The listing prints no plaintext and
no digest; the label is the only identifier it offers.

**Any tool call answers within 15 s or not at all** — the spec's per-call deadline. An index that is
thinking too slowly is refused with `index_unavailable` rather than answered late, and a store that
cannot be read (a corrupt `index_generation`, a locked database, a bug of ours) returns a short stable
code and never a SQL fragment or a traceback. The traceback belongs to this process's log. The reads
happen off `serve`'s event loop, because they are correlated scans over the same single-writer SQLite
file the pollers and OCR workers are using, and a status call that stalled them would be a worse
outage than a slow one.

**`index_status` reports what the size ceiling refused.** Its `oversized` field carries the count of
documents refused for being too big, the largest of them, the ceiling that refused them, and when the
record began — the same three numbers `check` prints, read through the same function, so the two
surfaces cannot disagree. It is a privileged field (corpus-wide, and counted out of a capped record, so
a bucket grant cannot be given a partial version of it) and it names no documents: the ids are for the
operator, in `check` and `papra-suite backfill --dry-run`. **There is no dashboard yet**, so these two
are the surfaces that show the reason; see "Documents that are too big".

**A dead listener takes `serve` down with it.** If uvicorn dies — `address already in use` is the
everyday case — the `mcp` task exits, the supervisor logs it as the crash it is, and the process stops
instead of running on with no listener. `check`'s `mcp: enabled on …` line reports *configuration*: it
reads settings and opens no socket, so it cannot tell you whether a running `serve` is still listening.
That is what the exit is for — a crash-looping container is visible in `docker ps` where a
silently-restarting listener would not be. One catch, and it belongs to the whole process rather
than to this listener: a supervised task that dies sets `serve`'s stop event, `serve` returns
normally, and `main` exits **0**. So the restart policy has to be one that restarts a clean exit too
(`unless-stopped` or `always`); `on-failure` would watch the listener die quietly and leave it dead.
Making a crashed task exit nonzero is process-topology work that Task 16 owns, not a line to slip in
here.

**Runbook items for Task 16, in the order they matter:**

1. Measure what `tailscale serve` forwards to `127.0.0.1:8765` (`Host`, `Origin`, `X-Forwarded-*`)
   **before** setting `mcp_server_enabled`. Nothing in this repo can settle it, and the failure mode is
   every localhost test green and every proxied client refused.
2. **Do not restart the listener after an unpinned re-install.** Install from
   `requirements-prod.lock.txt`. If anything was installed from `requirements.txt` or by hand, run
   `pytest tests/test_mcp_server_auth.py tests/test_mcp_listener_lifecycle.py -m "not integration"`
   against the new environment first: the authentication and transport code the listener runs on lives
   in that dependency closure, not in this repository.
3. **`papra-suite mcp` sets both rows now** — `--enable` / `--disable`,
   `--allow-nonloopback --yes-i-mean-it` / `--deny-nonloopback`, and a bare `papra-suite mcp` that reads
   them back with the bind and the token counts. What this item still owes is item 1 **before** the
   command is used: `--enable` refuses a bind or a public URL it can see is wrong, and it cannot see
   what `tailscale serve` forwards.
4. Turn the listener on, then confirm the `check` counts, one scoped token and one `--all-buckets`
   token, and that a token can be revoked without a restart.
5. Set a restart policy on the suite container and say which one in this README. No policy is
   documented today, and per the note above `on-failure` is the one that would not do it: a dead
   listener leaves the container **exited with status 0**.

Two behaviours worth knowing before you debug one:

- **Wrong and missing tokens are the same 401**, byte for byte, and a token in a query string is a
  missing token. Nothing about the store is revealed by a wrong guess, and no credential ever appears
  in a URL, an access log, or a log line — and that last one is now asserted twice, once
  with a token minted in another process, because uvicorn's access log writes full query
  strings to stdout and `TestClient` never runs uvicorn.
- **Kreuzakt down is an error, not an answer.** `index_status` and both search tools report
  `index_unavailable` rather than answering out of Papra or returning an empty list. This suite is a
  bridge; a Papra-backed result behind an "index" tool would be a second, worse index that does not
  say it fell back, and "no documents match" under a dead index is a claim about your archive that
  the call is not entitled to make. Upstream prose stops at the boundary too: the client sees
  `index_unavailable` and the HTTP status — not Kreuzakt's body, not the free-text `status` its
  health endpoint returned (a measured one carried `/var/lib/kreuzakt/index` out to the caller), and
  not our exception class names, which tell an agent about our source code and nothing about its
  question.

`check` ends with the state of all this in one line — `mcp: disabled (…), tokens: 1 active,
1 revoked` — with counts only: labels name a device and an agent, and `check` output is what gets
pasted into an issue. `mcp-token --list` is the command for the names.

**`search_documents` and `list_recent_documents` are the authorization boundary.** Kreuzakt answers a
query from a corpus-wide index with no notion of a token in it, so the index's answer is not the
agent's answer. One `ledger_resolve` per page of hits — never one per row, which would put five
hundred reads in front of the single-writer database the delivery workers share — turns "these 400
rows matched" into "these 3 of yours matched", and what it cannot account for is invisible: no ledger
row, a row bound under a generation that no longer means what it said, a row in a bucket this token
was not given. Then Papra is asked about the survivors only — a document in the trash is not a result
you can open — and a document Papra will not confirm is dropped and counted, because "could not check"
is not "safe to show". A **first** page of 5 costs 5 liveness reads even when the index scanned 500
rows to find them — the check is owed to the documents that could be returned, not to the rows that
were looked at. A deep page costs what it asks for: `want` is `page * page_size`, so every candidate
the scan has to step over is checked before the slice is taken (measured: `page=40, page_size=50` over
a 500-row corpus cost 500 liveness reads and 5 index pages to return an empty page, correctly reported
`partial=False` because the corpus really was exhausted). That is the price of the alternative being
wrong: truncating *before* the liveness check lets a document your token may see, but which sits in
the Papra trash, eat a slot of your page — and the only way to find out is to ask.

**`partial` is the field that decides whether an empty answer means anything.** It is true when the
scan budget (`PAPRA_INDEX_SEARCH_SCAN_ROWS`) was spent, when the index answered a short page while its
own `total` claimed more rows, when a Papra read failed, or when a bucket in scope was never consulted
(see the fan-out bound below) — and `partial_reason` names which in one line. It is false for a short
page that exhausted the corpus, and false when rows were dropped for being another bucket's,
unresolvable, or deleted: those were checked, and the archive's answer was no. `scanned` is index rows
examined — exact for an `--all-buckets` token, `null` for a scoped one, for the reason in the second
paragraph below — and `stats` counts each reason separately, because "your token does not cover that"
and "we never held that in the ledger" are different questions for whoever reads an empty list.

**What those counters say about somebody else's bucket is written down here, because it is a
disclosure and not only a diagnostic.** `stats` is exact for an `--all-buckets` token and banded for a
scoped one: `dropped_unauthorized` and `dropped_unmatched` are strings — `"0"`, `"1"`, `"2-9"`,
`"10+"` — while `kept`, `expanded`, `dropped_deleted`, `dropped_lookup_error` and `dropped_unreached`
stay integers for everybody, because those describe the caller's own answer. The two that are banded
are the two that can describe buckets the caller was not given. The exact figure stated, per query,
"N of the top `scan_rows` rows matching *your* question belong to a bucket you were not granted" — a
census of another bucket that its recipient can do nothing with, and always zero for the only tokens
that could ever be told a non-zero value, since an all-buckets token is denied nothing. The exact
counts are in the listener's log instead: `mcp: search_documents banded its withheld counts for a
scoped token; exact: dropped_unauthorized=12 dropped_unmatched=0 rows_scanned=13`.

**`scanned` is withheld from a scoped token for the same reason, and it travels as `null`.** It did
not at first, and the first version of that mitigation did not mitigate: with `dropped_unauthorized`
banded to `"10+"`, the same payload carried `"scanned":13`, `"kept":1` and every other counter `0`, so
`13 − 1 − 0 − 0 − 0 = 12` fell out of the answer — exactly rather than as a bound, because `partial`
was false and the scan had therefore seen the whole corpus. Measured the same way, a one-bucket device
asking for `list_recent_documents(limit=1)` over a 60-row index was told `"scanned":60`, which is the
corpus size. A band whose minuend ships is decoration. The row count is the operator's own number: it
separates "no matches" from "we stopped looking", which only means something to whoever can raise
`PAPRA_INDEX_SEARCH_SCAN_ROWS` or rebuild, and it is in the log line quoted above. A scoped caller keeps
`partial` and `partial_reason`, which say the same thing without the arithmetic.

**And what no field takes away, which is the accepted part of that risk.** A scoped token can still
learn *that* other buckets have matches: a query that only foreign documents match answers with an
empty list rather than an error, and the banded `"1"` says it outright. Coarsening the numbers removes
the census, not the existence signal, and no field-level change will. So this deployment is one trust domain: `--org-id`
scoping reduces the blast radius of a leaked device token and is a boundary the code enforces, but it is
not confidentiality between buckets. If that ever became a requirement, the fix is a different scope
model — a per-token filtered index that cannot see the other buckets at all — and not another field on
this page.

**The fan-out bound is enforced on the read, not at mint time.** One tool call consults at most
**8 buckets** with at most **4 lookups in flight**, because `--all-buckets` is exempt from
`mcp-token --create`'s 8-bucket ceiling by design and is how an operator's own credential is minted:
a limit that only bites at mint time bounds the tokens that could never exceed it. A call that reaches
past the bound answers `partial=True` and names what it never consulted in `buckets_skipped` instead
of returning a silently-short list.

**Bounds are refusals, never clamps.** `1 <= page_size <= 50`, `page >= 1`, a query of at most
`PAPRA_INDEX_QUERY_MAX_CHARS` (512), `1 <= limit <= 50` on the recent listing; a violation is
`invalid-request`, and a clamp would turn "give me 51" into an answer that looks like 51. The bounds
are measured on the value that is forwarded — leading and trailing whitespace is stripped once and the
stripped value is what goes upstream — so a padded query cannot pass a bound it then overshoots, and a
watermark padded with spaces is the date the caller meant rather than an outage reported back to them
for their own typo. Paging is by
`page` — `/api/search` and `/api/documents` honour it and ignore `offset` — with one page size per
scan, because rows are addressed as `(page - 1) * limit` and shrinking the last request to fit a
ragged budget would re-read some rows while never reading others. The page size is chosen per scan to
divide the allowance where a divisor exists (a 120-row budget scans 60+60 and reaches row 105), and
an allowance with no usable divisor — 997 buys nine 100-row pages — stops before exceeding the ceiling
and `partial_reason` names the rows left unread, rather than reporting an exhausted budget that was
not spent.

`list_recent_documents` keeps the index's own `added_at` order and re-sorts nothing, and its `since`
must be `YYYY-MM-DD` or `YYYY-MM-DD HH:MM:SS`: an ISO `…Z` value is refused rather than rewritten,
because measured against the pinned container it answers 200 with **no** rows, and the column it would
be compared against has no documented timezone — rewriting it would pick a meaning for the instant and
hide that choice from whoever asked for yesterday.

**Nothing upstream leaves here.** An item is a Papra `document_id`, its bucket, and four display
strings: no Kreuzakt path (`/api/documents/…`, `/thumbnail`, `/original`), no Kreuzakt integer id, no
`content`, no `snippet`, no `score`. Those are absent from the models rather than emptied, and a test
asserts every one of those needles against Task 3's byte-exact captured search response, which carries
all of them.

## The three document tools

A client that connects today sees **six** tools: `index_status`, `search_documents`,
`list_recent_documents`, `get_document`, `get_document_content`, `open_document`. The last three take
a **Papra** document id — the id a search result carries — and nothing else: not a bucket, not a scope,
not a base URL. An id that is nothing but digits is `not-found` before anything is read, because the
index's own row numbers are not document ids here, and treating them as lookups would make an
integer-space enumeration of a corpus-wide index a supported use of the surface.

Every read goes through the same three read-only views as the search tools, and the order is the
design: the **ledger** decides whose the document is (one query, no network), **Papra** says whether it
is still there (one GET), and only then is **Kreuzakt** asked for what only it knows. A document
outside the token's buckets is refused with zero requests to either service, which is what makes "a
disallowed document is never fetched" true of these tools rather than merely intended. Fail-closed
means the same thing here as in a search: no live ledger row at the current generation is
`not-found`, a document Papra reports deleted is `not-found` in all three tools even though the index
still serves it, and a Papra read that **errors** is `index_unavailable` and is logged — "could not
find out" is not evidence of absence, and here the single document *is* the whole answer, so there is
no `partial` flag to hide it under.

`get_document_content` returns at most **20 000 characters** (`max_chars` is 1–20 000 and is refused
outside that range, never clamped), reports `truncated` and `chars_total`, and says with `sanitized`
whether control and format characters were removed. The character rule is the one `papra-suite events`
applies to text somebody else sent (`papra_suite/untrusted_text.py`: C0/C1 controls, format characters,
surrogates, unassigned and private-use code points, U+2028/U+2029) — one rule, shared with the terminal
renderer rather than a second one that can drift. Newlines and tabs survive, because a document body is
not a log line. The text is wrapped in a delimiter carrying a per-call nonce, so a document that prints
`</document-content>` keeps that sentence as data and cannot close the block; and, per the spec, that
label is **guidance, not a boundary** — it cannot make an agent obey anything. The text itself comes
from the index only: Papra's delivered copy is not a fallback, because a copy that may be older or
blank, returned during an outage with nothing saying so, is a worse answer than a refusal.

`open_document` builds both URLs out of `PAPRA_BASE_URL` and the reference's own bucket and id,
percent-encoded, and **makes no Kreuzakt request** — no index host, path or id in the answer or in the
refusal. It does read Papra once, the same liveness read its two siblings make, because a URL is a
claim: *this document is in the archive, at this place*. So a document the archive reports deleted is
`not-found` rather than a link, and a Papra that will not answer is `index_unavailable` rather than a
URL that may lead nowhere. Counted honestly: **one Papra read on the path that answers, zero on every
refusal path, zero index reads anywhere**. A dead index still leaves the viewer working, which is when
an operator wants the link most; a link into a service that is not answering is not a fallback, it is a
dead end that looks like one.

**There is no `not-in-scope` code, and the reason is a fact about who could hear it.** This
milestone's plan asked for a refusal that says *that document exists, in a bucket you were not
granted*; the 2026-11-16 spec's error model has no such code, and collapses the two on the ground that
*"distinguishing them leaks existence across the allow-list boundary"*. The spec won, and the decisive
detail is the audience: `ctx.scope_all` short-circuits the scope filter, so an all-buckets token — the
operator's own credential — can never receive the disclosure, and the only tokens that can are scoped
ones. To a leaked single-bucket token holding one real document id, "exists elsewhere" and "does not
exist" are two answers where one is safe, and two answers are a bit that can be walked across a corpus
with no bucket boundary in it. So all five causes — never indexed, deleted, stale generation, a
Kreuzakt rowid presented as a document id, out of scope — answer `not-found`, and the test asserts the
two refusals are **equal strings** rather than two messages that each match a pattern, because a
difference of one word would re-open the whole oracle. What the wire does not carry, the log does:
refusing an out-of-scope reference logs the holding bucket and the token's label at `info`, which is
where somebody debugging "the assistant cannot see a document I can see in papra" looks, while the
client gets one line naming nothing — the same rule that puts the exact withheld counts in the log and
the bands in the JSON. A surface that really needed the distinction would need a mint-time credential
attribute behind it, not a code with no caller that could ever hear it.

### Handing the `content` column over

Until this section applies, it is this suite's own OCR worker that writes a document's
text and the bridge only feeds the index. Two switches move that column to the bridge, and
both are environment variables on the suite container: `serve` writes them into the
`settings` table on every start, so the environment is what you change and the next restart
is what applies it.

| Variable | Default | Off means |
|---|---|---|
| `PAPRA_INDEX_CONTENT_DELIVERY` | `false` | the bridge indexes documents and never writes `content` |
| `PAPRA_LEGACY_WORKERS` | `true` | this suite's OCR worker and title writer stay in charge, and new documents still enter the `ocr` queue. It does not touch Papra's own extraction, which no flag here stops |
| `PAPRA_INDEX_METADATA_DELIVERY` | `false` | the bridge indexes documents and never writes `name`, `documentDate` or `notes`. On means it writes all three — but only where it can prove the field is still ours, see "Handing the title, date and note over". Papra's own enrichment keeps running regardless: no flag here stops it |
| `PAPRA_CONTENT_SHRINK_POLICY` | `refuse` | how much text a delivery is allowed to take away from the column it is about to overwrite. Only matters once the row above is on |

**Drain the legacy queue before you flip, and not for tidiness.** Three things write
Papra's `content`: this suite's OCR worker, this bridge, and Papra's own extraction, which
runs on every upload and on `organizations:update` and which nothing here can stop. The two
switches move the column between the first two; the third is why the convergence pass exists
at all. With the suite worker and the bridge both enabled, a delivery can land while a
document's own OCR is in flight and be erased a moment later, with no error anywhere —
measured on the pinned image, the later write simply wins. That is why the combination is
refused at startup rather than treated as a configuration choice, and why the handover is an
ordered operation:

1. Deploy the build with both flags off. Nothing about Papra's records changes; documents
   are indexed and the index fills.
2. Let the corpus index. For what the sweep can see, the sweep is the backfill: every
   document the ledger has never held is queued as an `index` job, and `check`'s
   `refs`/`current` counts are how far it has got. Read the limit before trusting the
   number. The sweep skips documents this suite has already marked *seen*, and
   seen-with-no-ledger-row is a real population: every PDF emailed into the intake address
   while the legacy writers were in charge was marked seen by the legacy OCR enqueue and
   never ledgered, and oversized skips are marked the same way. Those documents appear in
   **neither** `refs` **nor** `current`, so it is possible to follow these steps, read
   `112 current`, and still have months of emailed invoices outside the index. That
   population has a name and a number now — `unledgered` — and a way in:

   ```bash
   papra-suite ledger --status
   # one field per line, in this order: generation, references, indexed current, stale,
   # unledgered, delivered, extraction empty, delivery blocked, repairs (24h), cleanup
   # pending, cleanup failed, protected name/date/notes, and the marks counter.
   papra-suite ledger --reindex-all --yes-i-mean-it    # enrolls them and queues the work
   ```

   `--reindex-all` asks Papra what each unledgered document is (the seen table never stored a
   content hash, and a hash invented here fails the moment the job verifies the bytes it
   downloaded), writes the reference, and queues the index job through the same intake path the
   sweep uses. Read [Rebuilding the index](#rebuilding-the-index) before you run it on a live
   corpus, and see it for what stays `unledgered` afterwards.

   The limit that remains is structural and worth writing into the handover notes: the count is
   an anti-join between this store's `documents` and `index_ledger`, so the widest claim it can
   make is "everything this suite has ever listed". A Papra document that was never listed — a
   bucket added while the sweep was off, a period before the suite knew the organization existed
   — is outside both tables and outside the number, and no count of these two tables can find it.
   `check` prints the same number on its index line (`N unledgered`), so the two commands cannot
   disagree, and the MCP status tool reports it per bucket for whatever a token may read.

   ```bash
   papra-suite jobs --kind ocr --drain
   ```

   Wait for `ocr` rows in `pending` or `running` to reach zero **while the legacy loops are
   still running**, so the worker drains its own backlog. `--drain` counts exactly those two
   statuses, prints both counts, and exits `1` while either is non-zero; `papra-suite jobs --kind
   ocr --status running` names the rows if you want to see which document is in flight. The
   convergence pass ignores
   pending work, and a delivery landing while an OCR job is in flight is the race above.
3. Set `PAPRA_LEGACY_WORKERS=false` and restart, then prove the same command reads zero twice a
   minute apart. You are now in the handover window: `check` prints
   `content writer: none (handover window)` and `serve` logs the same at ERROR. Neither of our
   two writers touches `content` in this state, and a document uploaded now keeps only what
   Papra's own extraction makes of it — which is why this is a step you pass through and not a
   configuration you settle into.

   Anything still in `ocr` at this moment is never claimed again: the loops that claimed it
   are gone, and a restart only rewinds `running` rows back to `pending`. Those documents
   still get their text, from the bridge, once step 4 runs — so leftover rows are cruft to
   delete rather than work to wait for. Step 2 exists for the documents a worker is writing
   *right now*, not for the ones it has not reached.
4. Set `PAPRA_INDEX_CONTENT_DELIVERY=true`, restart, and read `check` before `serve`, since
   it prints exactly what `serve` would do:

   ```bash
   papra-suite check     # content writer: index bridge
   papra-suite serve
   ```

   Setting both variables in one recreate is not a shortcut you are being talked out of:
   while `legacy_workers` is still true, the two-writer refusal stops the process from
   starting at all, so this order is not tidiness but the only sequence that boots. What
   step 3's proof is for is the interval the refusal cannot see — a queue that is half
   drained while the loops have already stopped claiming, which nothing refuses for you.

**The row is not a kill switch mid-process for the title loop, and the content loop checks it twice.**
`serve` decides whether to start the legacy OCR and title loops from `PAPRA_LEGACY_WORKERS` at
startup, while `deliver_content` reads `legacy_workers` from the `settings` row on every write.
`_sync_settings_from_config` rewrites the row from the environment at every start, and the
two-writer refusal checks the pair the process is actually running with, so restarting into
`PAPRA_LEGACY_WORKERS=false` is the switch. Editing the row by hand beside a running `serve` is not a
restart, so the loops keep existing for the life of that process — what changed is what they may do:
the content worker re-reads `index_content_delivery` after its last model call and immediately before
the PATCH, so a handover that lands mid-document discards the transcription instead of writing it,
and the title worker refuses its claim while `index_metadata_delivery` is on. Two things the row still
does **not** do: it never stops a loop that is already running, and it cannot see another process — so
step 3 remains a restart followed by a read of the same command, not an update of a value.

**How much text a delivery may take away.** Papra keeps no previous version of `content`: an
overwrite is not a change you can review afterwards, it is the old text gone. That makes one
question different in kind from the two switches above, and the bridge answers it before it writes.

The comparison is against **what Papra holds at the moment of the write**, never against the text
this bridge last sent (our own last send is a fact about us; the column is the thing at risk), and it
is a coarse one on purpose — a blast-radius gate, not a diff. Three policies, set by
`PAPRA_CONTENT_SHRINK_POLICY` and read from the `settings` table like the delivery flags:

| Policy | Writes | Use |
|---|---|---|
| `refuse` (default) | unless the new text is at least `PAPRA_CONTENT_SHRINK_RATIO` (default `0.5`) of what Papra holds, **on unchanged bytes** | the default, because it is the only one that cannot lose anything. A refusal is visible: counted, and logged with both lengths |
| `fill_only` | only into a blank column, never over text that is already there | the most conservative option during a test bucket |
| `allow` | always, exactly as before this gate existed | when you have measured that the archive is mostly scans and truncation is not the risk you are carrying |

Two details keep the gate from becoming a freeze. **Different bytes are a different document**: if
Papra reports an `originalSha256Hash` other than the one this reference was indexed against, the
person replaced the file, and a shorter text on it is legitimate. A Papra that publishes no hash is
read as *unchanged* bytes, because the absence of a discriminator must not open the gate. And the
ratio only ever refuses *shorter* text, so a better extraction that grows the column always lands.

A refusal is counted corpus-wide (`refused=` on the `content shrink:` line, `content_shrink` in
`check --json`) rather than charged to the document. That is deliberate: a refused PATCH is the
document's own problem and retires after five, while a shorter extraction is neither the document's
fault nor something a retry will fix — charging it the same way would retire references for our
extractor being worse, which is the misattribution this file already had to correct once. The last
refusal is stamped with the document and both lengths, so `refused=412` has somewhere to start.

**`check` reports the handover in the same breath as the config**, because the two
questions an operator asks — "how far did this get" and "should I have restarted" — are
one question. The lines are appended to what `check` already prints:

```
index: 118 refs, 112 current, 6 stale, 0 unledgered, 96 delivered, 3 extraction-empty, 0 delivery-blocked, protected_name=4 protected_date=61 protected_notes=2, 0 repairs(24h), 0 cleanup-pending (failed 0, skipped 0)
content writer: suite ocr worker (legacy)
metadata writer: suite title worker (legacy)
content shrink: policy=refuse ratio=0.5 refused=0
index target: http://kreuzakt:3000 (default) — not contacted by this command
mcp: disabled (…), tokens: 3 active, 1 revoked
```

**Exit code: 0 when it passes, 2 for a refusal it can name, and nothing else is a contract.**
Two-writer content or metadata handovers, an unparseable URL, a listener that is `enabled but refused`
(a non-loopback bind without the permission row, or the enabled flag with no `PAPRA_MCP_URL`), a
configuration error, and a state store that cannot be opened or read all exit 2. Everything the
readout merely *reports* — a disabled listener, backlog, stale bindings, refusals counted in a pass —
exits 0, because `papra-suite check && …` is how this suite is driven over ssh and a chain that fails
on information stops being usable as a gate.

**A refusal prints to stderr and may leave stdout empty, `--json` included.** When the store will not
open there is no payload to print: every number in it belongs to that store, and inventing them to keep
`jq` happy would put fabricated counts in the surface an operator polls on a timer. So `check --json |
jq` on a refusal gets nothing and must be read for its exit code, not its document; the sentence about
a complete payload describes a run that got as far as reading. If you want the document only when it
exists, gate first:

```bash
papra-suite check --json > check.json || echo "check refused; see stderr" >&2
```

Anything that is neither — exit 1, or a traceback — is a defect in this suite, not a finding about your
configuration. A store that is sick is answered with the words `check refused` and the path it could
not open, because that is the moment this readout is worth something.

- `refs` counts every row the ledger has ever held, deletions and stale bindings included;
  `current` those bound to the live index generation; `delivered` those we last recorded
  sending text for. `delivered` is a receipt for what this bridge says it sent, *including
  the blank extractions it deliberately sent nothing for* — it is not a statement about what
  Papra's column holds now, because Papra's own extraction can overwrite us afterwards. The
  convergence pass, not this number, is what says Papra holds the text. `current` below
  `refs` is stale bindings plus documents queued for cleanup, which is what the last two
  fields split apart; `delivered` below `current` means documents waiting for the flip or
  for a delivery that has not run.
- `extraction-empty` counts documents the index holds *no* text for — a scanned page with
  nothing on it, or an extraction that failed. These are deliberately never written, so
  this is not a queue to drain. It is the count to look at when a document "should have
  been OCR'd and wasn't".
- `repairs(24h)` counts writes that landed and diverged again — a count of repairs spent,
  not of divergences noticed. Non-zero right after the handover is expected once and then
  should go quiet; sustained non-zero means the text we send is not the text that stays.
  A write Papra *refused* is not in this number, and never was: it landed nothing, so
  counting it reported a second writer that did not exist. It has its own history now, on
  the reference itself. Five refused writes in a row and the convergence pass stops
  attempting that text — the ceiling exists because the alternative was a document nobody
  could converge and nothing that said so, retried every six hours forever. Refused writes
  are a separate number from repairs because they are a separate fault: a non-zero
  `repairs(24h)` says someone else is editing the column, and a retired reference says Papra
  would not take what we sent. The retirement is announced once, in an ERROR naming the
  document and the refusal; a re-index of that document retires the count, and a convergence
  that arrives by any other route clears it without a write of ours.
- `cleanup-pending (failed N)` is upstream deletes the ledger still owes, with the part the
  retries stopped on called out separately. A `failed` row can leave a deleted document in
  the index, so search still returns it. It does not drain on its own — a permanently failed
  intent is not *due*, so no automatic pass will look at it again — but it is not a number to
  report and leave either: `papra-suite ledger --cleanup` re-queues every `failed` row under
  the Kreuzakt id and generation it was originally queued under, refills its attempt
  allowance, and drives one cleanup pass there and then. It is documented under
  [Rebuilding the index](#rebuilding-the-index), next to the commands around it.
- `skipped` inside that same parenthetical is the third cleanup outcome, and the only one that is
  terminal by design: the cleanup pass decided the queued delete was not ours to perform. Usually
  correct — a rebuilt index has nothing left to delete, and a restored document must not be deleted —
  but it is also the one state where a delete ends up never performed, and no retry will ever revisit
  the row. `pending` and `failed` both reading zero beside a document that is gone from Papra and
  still in search is the signal to go looking.
  **The reason is in the log, not in the row:** `index_ledger` stores the state and nothing about why
  it was reached, so the sentence to grep is `cleanup skipped papra=<org>/<doc>:` at INFO — every
  voided intent writes exactly one, and its tail names which of the cases it was.
  `papra-suite ledger --status` prints the count. Making the reason queryable would be a new column,
  which is a schema change and a decision, not a doc fix.
- `content shrink:` is the gate above, printed whether or not it has refused anything, so a readout
  that only spoke up after a refusal is not the only place to look. Read it as **the mode in force in
  the `settings` table**, which is what a running writer obeys — not as the mode this process would
  start with. The two differ on purpose and on a fresh data dir: `serve` rewrites those rows from the
  environment at every start, so before it has ever run,
  `PAPRA_CONTENT_SHRINK_POLICY=allow papra-suite check` prints `policy=refuse` (measured: the config
  object reports `allow`, the line reports `refuse`, and the store is the one the writer reads).
  The same rewrite ends a hand-edit: with those rows edited to `allow` and `0.10`, one startup put
  them back to `refuse` and `0.5` (measured, through the startup writer itself). To move the policy
  durably, change `PAPRA_CONTENT_SHRINK_POLICY` / `PAPRA_CONTENT_SHRINK_RATIO` in the environment and
  restart; an edited row is a one-process experiment, which is the right shape for trying `allow`.
  `refused` is cumulative across the whole corpus, and `last=` names
  the document, the characters held and the characters offered. A non-zero count is either the gate
  saving text or the wrong policy for this corpus — `check` cannot tell you which, and that is the
  point of showing it next to the writer lines rather than in a log nobody reads.
- `index target:` names the Kreuzakt index this build would talk to, and says whether the operator
  named it or the fallback did (`(default)` means `PAPRA_KREUZAKT_URL` is unset, which is **not** "no
  index" — there is no no-index mode). It closes half of what the runbook's A.1b says `check` cannot
  answer and keeps the other half: no client is opened, so an unreachable index and a reachable one
  look identical here, on purpose. The authority on whether the index is working is
  `papra-suite jobs --kind index --drain`, not this line.
- `protected_name/date/notes` count the fields this bridge has stopped writing because Papra
  holds a value it cannot attribute to itself — usually a rename or a note the user typed.
  Protection is permanent and carries no record of *why* it was set, so one legitimate rename
  and a corpus-wide lock read identically from anywhere else; these three numbers are the
  only place the difference is visible without reading `metadata --dry-run` line by line. A
  `protected_date` in the tens is normal (Papra fills `documentDate` on upload). A
  `protected_name` count that jumps after a flag flip is not: see the metadata handover.

`content writer:` then names the arrangement you are actually running, in one of three
strings:

| Printed | Means |
|---|---|
| `suite ocr worker (legacy)` | this suite's OCR worker writes content; the bridge does not (the default) |
| `index bridge` | the bridge writes content and the legacy loops are not running |
| `none (handover window)` | delivery off and legacy off: neither of our two writers writes content, so a document uploaded now keeps only whatever Papra's own extraction produces and never gets the index's text |

The fourth arrangement, `two writers`, is never printed by a working program: `check`
exits `2` with a `configuration error` naming the two variables to set, and `serve`
refuses before it opens a connection to either service or starts a task — the refusal runs
before the clients are constructed, so nothing is sent to Papra or the index on the way
out. A `none (handover window)` is logged as an error by `serve` and is still allowed to
run, because search and the ledger keep working and a restart with the flags corrected is
all it takes; that window is a state you pass through, not one you configure on purpose.

`metadata writer:` is the second line, and it names who writes Papra's `name`,
`documentDate` and `notes`. Those three change hands on their own flag, in their own order,
and one of the four arrangements is deliberately **not** refused:

| Printed | Means |
|---|---|
| `suite title worker (legacy)` | this suite's title worker writes the title; the bridge does not (the default) |
| `index bridge` | the bridge writes all three fields and the legacy loops are not running |
| `none (handover window)` | neither of our two writers writes them, so a document keeps whatever Papra's own enrichment makes of it |
| `two writers (title queue draining)` | delivery is on while the legacy worker is still running: a state to pass through, not one to settle into |

The fourth is reported rather than refused, unlike two writers of `content`, for three
reasons. Two writers of a title cost a guess at a title, and the ledger converts the race
into a decision on the next pass — the worker's write differs from what we recorded, so the
field is protected and we stop touching it, which is recoverable with
`papra-suite metadata --restore-auto`; two writers of `content` can put a blank page over a
year of text. Refusing the combination would also forbid the only workable order, because
`legacy_workers` has to stay on while the queues drain and the flag that drains them is the
one being set. And the second writer is on a path this flag switches off **twice**: while
metadata delivery is on, `on_job_done` stops enqueuing the `title` job that an OCR completion
used to produce, for documents from every intake path, sweep and mailbox alike, and
`run_title_job` refuses the ones already sitting in the queue — it skips them and marks them
done, exactly as it skips a job whose content has moved on.

Both halves are needed, and the consumer half is what this section got wrong when it was first
written. Stopping only the producer leaves the `title` rows already `pending` or `running` at
the moment of the flip still claimed, and a title that worker writes is recorded nowhere in the
ledger: the next metadata pass finds a `name` that is neither the one we wrote nor the one
Papra had at first sight, calls it a human edit, and protects the field **permanently** —
byte-identical to a genuine rename, because protection is one bit with no provenance, and the
only bulk recovery is `metadata --force --yes-i-mean-it`, which overwrites every real rename in
scope. With both halves in place the state is harmless, and the line is printed anyway because
the two flags really do name two writers until `PAPRA_LEGACY_WORKERS` goes off. What can still
cross the flip are jobs that got past their gate check before the flag moved and are still
mid-flight — hashing Papra's content, or waiting on the model, with the PATCH not yet sent; the
not-ours verdict above is the containment for those writes.

### Handing the title, date and note over

The index holds a title, a date and a note for every indexed document, produced by the model
sitting behind the index. `PAPRA_INDEX_METADATA_DELIVERY=true` puts them into Papra's
human-visible `name`, `documentDate` and `notes`. It is a separate flag from content delivery
on purpose: the text is a machine's transcription nobody reads in the UI, while the title is
the thing the user renamed last Tuesday, and the two are handed over on different days.

**What "on" means per field is: write it only where we can prove the field is still ours.**
Papra offers no conditional write, so everything rests on what the ledger remembers, and the
rules are worth knowing before you flip because they decide what you will see in the logs:

- The baseline for `name` is **Papra's own name for the document at the moment we first saw
  it**, stored in the ledger as `papra_original_name`. It is *not* Kreuzakt's
  `original_filename`, which holds our own upload name for every document in the corpus — we
  named the file when we uploaded it, so measuring a human's rename against it measures
  nothing. For `date` and `notes` there is no baseline to have, so the first write requires
  the Papra value to be **empty**: Papra runs its own date detection, and a date we cannot
  attribute might be the user's or Papra's.
- A field we wrote and Papra no longer holds, or a value that was there before we ever wrote
  one, is **protected**: we stop writing it, permanently. Nothing in the delivery path ever
  lifts a protection, and the protection is logged once per field, when it is set.
- Dates are compared as days, because a `documentDate` we send as `2025-10-01` is stored and
  read back as `2025-10-01T00:00:00.000Z`. A model date that is not a bare ISO day is
  skipped rather than sent — Papra answers 400 for free text, and that 400 would take the
  title and the note down with it. What this suite checks is the **shape**, not the source: it
  does not know whether a given day was read off the scan or stamped when the index finished the
  document, and it has no opinion about which one deserves to be the user's date field. So
  before the flip, read `papra-suite metadata --dry-run` and count the `date=written` lines —
  that is how many documents are about to receive a date they never had.
- `notes` is truncated to this suite's own limit before it is compared, sent and recorded.
  What the ledger remembers is the string Papra received, not the model's longer original;
  recording the original would make our own truncation look like a human edit on the next
  pass.
- One PATCH per reference, carrying only the fields that changed, and never `content`: that
  column has its own gate and its own flag. A write Papra refuses records nothing, so every
  field in a refused request stays retriable.
**Our own upload name is never delivered as a title, on either side of the comparison.** A
Kreuzakt with no vision model configured derives the title from the filename, and the
filename is always ours: every document this bridge uploads arrives as
`papra-<documentId>-<hash8>.pdf`. On such a deployment the model's "title" *is* that string —
and measured on the pinned container, Papra's prettified version of it, so
`papra-doc-1-a1b2c3d4.pdf` comes back as `Papra Doc 1 A1b2c3d4`, with ` (1)` appended when the
name collided. Delivering it would rename the entire corpus to our own upload garbage and
then record that garbage in `written_name` as authoritative, so every later pass would defend
it. The pass refuses before it asks who owns the field: the verdict is `skipped` — not a human
edit, so it protects nothing, and not a write, so it records nothing — and a synthetic name
found in *Papra* is likewise never treated as ours to overwrite. The pinned container on the
test stack is exactly this keyless configuration, which is why the guard is covered against
the live service rather than only against a double.

**The two sides of that guard are not the same size, because only one of them is reversible.**
The recogniser matches a shape, not a registry, so it also refuses genuine names that end in an
eight-character hex-ish run: `Papra-Rechnung-20250101` looks like our upload suffix and will not
be delivered as a title.

On the candidate side that costs one skipped title and nothing else: the verdict is `skipped`,
no flag is set, and a narrower recogniser in a later build writes it.

On the Papra side the same shape answers `protected`, which is permanent: the bridge decides
somebody else owns that field and stops writing `name` on that document for good, until
`papra-suite metadata --restore-auto --field name` says otherwise.

The order, which is its own because the flags are separate and each reversible until the code
comes out:

1. Deploy with both delivery flags off and let the corpus index, as for content. Nothing about
   Papra's records changes.
2. Decide whether you want the bridge's titles at all, and look at what it would do first.
   Delivery is refused while the flag is off, so read the verdicts from the legacy side by
   checking the index directly, or turn the flag on in a test deployment and run
   `papra-suite metadata --dry-run`. The dry run prints one line per reference with
   `name=`/`date=`/`notes=` verdicts and writes nothing — not even a protection flag.
3. Set `PAPRA_INDEX_METADATA_DELIVERY=true` and restart, leaving `PAPRA_LEGACY_WORKERS` as it
   is. `check` prints `metadata writer: two writers (title queue draining)`, and that is the
   arrangement you want for a minute: the flag has to be on before the queue can stop being
   fed, because while it is off every OCR completion enqueues another title job.

   Flipping with rows still in the queue costs far less than it used to: a `title` job that
   *observes* the enabled flag skips, marks itself done and writes nothing, so those documents
   keep whatever title they had. The whole residual is that word "observes". A job that read the
   flag while it was still off and is mid-flight — hashing Papra's content, or waiting on the
   model, PATCH not yet sent — can land its write after the flip, and more than one job can be in
   that state. The window closes when the process actually stops, because a restart rewinds
   `running` rows to `pending` and the new process reads the flag first, so what gets through is
   what was already near its PATCH at the moment of the flip. The not-ours verdict is the
   containment for those writes, and `check`'s `protected_name` is how you see whether any landed.

   Draining **before** the flip lowers the chance of that race — in steady state the queue
   empties between OCR completions — but it is not a guarantee, because observing zero is not
   atomic with the next OCR completion enqueueing a title job and a worker claiming it before the
   restart. So the pre-flip drain is worth doing and proves nothing by itself. What no pre-flip
   count can do is *prove* zero: while the flag is off the queue refills behind you, so a count
   taken a minute early reads clean and means nothing. The proof is step 4, taken after the flip.

   **If content is already handed over** — you followed that section first, so
   `PAPRA_LEGACY_WORKERS` is `false` — one flag cannot satisfy both sections, and step 3's
   `two writers (title queue draining)` is not what you will see: `check` prints
   `metadata writer: index bridge`, because the loops that claimed `title` rows are gone. A
   restart does not bring them back and does not run the leftovers either; it only rewinds
   `running` rows to `pending`. Anything still queued is therefore inert, and step 4's count
   will never reach zero while it sits there. Delete it, the same way content's step 3 treats
   its own leftovers:

   ```bash
   sqlite3 "$DATA_DIR/state.db" \
     "DELETE FROM jobs WHERE kind='title' AND status IN ('pending','running');"
   ```

   Deleting is tidiness, not safety: with the flag on, a claimed title job would skip and mark
   itself done anyway. Leaving the rows costs nothing but a number that never drains.

4. Prove the second writer is out of work, counting only the rows that are still work:

   ```bash
   papra-suite jobs --kind title --drain
   ```

   Two zeroes a minute apart — `--drain` exits `1` while a `title` row is `pending` or `running`
   and prints both counts. Counting every status proves nothing, because `completed` rows
   accumulate forever and that total never reaches zero. With the flag on,
   `on_job_done` refuses the ocr-done-to-title transition and `run_title_job` drops anything it
   still claims, so nothing this pipeline owns refills the queue. Two other readings are both
   ordinary: a count that keeps *growing* means something outside this pipeline is enqueueing
   `title` jobs, and a small count that never moves and never empties is the
   already-handed-over case above — rows no loop will ever claim again.

   `check` still prints `two writers` after this, and that is not a contradiction: the line is
   computed from the two flags, not from the queue, and while the legacy loops run they could
   still claim title work. It reads `index bridge` when `PAPRA_LEGACY_WORKERS` goes off, which
   is content's step and not this one.

5. Run the pass over what the index already holds, which the index worker only does for
   documents it indexes from then on:

   ```bash
   papra-suite metadata --dry-run    # read it
   papra-suite metadata              # write it
   ```

   Expect a lot of `protected` on `date`, and some on `name`. That is the rule working rather
   than a misconfiguration: Papra's own date detection fills `documentDate` on upload, and a
   date we cannot attribute is not ours to overwrite; a title Papra's enrichment rewrote after
   we first saw the document is likewise indistinguishable from the user's. `notes` is usually
   the one field that writes freely, because nothing but the user puts anything there.

### A human renamed it, and now the bridge will not

That is the intended behaviour, and it is permanent by design: the alternative is a nightly
job that quietly puts `papra-doc-1-a1b2c3d4` back over the user's filename. The way back is a
command rather than a SQLite incantation:

```bash
papra-suite metadata --restore-auto --dry-run     # what would change, per field
papra-suite metadata --restore-auto --field name  # do it, for one field
papra-suite metadata --restore-auto --document-id doc_1 --org-id org_1
```

`--restore-auto` calls the ledger's only un-protect and prints how many references it changed.
It reads no Papra and no Kreuzakt, so it works while either is down and while the delivery
flag is off — it is the command for the middle of the incident, and an escape hatch with a
network dependency in it is not an escape hatch.

Neither command alone returns a genuinely edited field to automatic delivery, and the order
matters:

```bash
papra-suite metadata --force --yes-i-mean-it --field name --document-id doc_1
papra-suite metadata --restore-auto --field name --document-id doc_1
papra-suite metadata --dry-run --field name --document-id doc_1    # name=unchanged
```

`--force` puts the index's value back over the human's and leaves the protection flag set;
`--restore-auto` then drops the flag; and the third command is what "automatic" means here —
`unchanged`, because Papra now holds what we sent, with the flag off. The opposite order
achieves nothing, and that is deliberate rather than a bug: clearing protection re-admits the
field to the ownership question, whose answer is still "Papra holds something we never wrote",
so the next pass protects it again. The flag was the symptom; the diverged value is the reason.
The CLI prints this order after a `--restore-auto` for exactly that reason.

`--force` is a different thing and the two are mutually exclusive on purpose. It delivers once
regardless of protection and **leaves the flags set**, which makes it safe to reach for when
the question is "is the index's value right after all?" rather than "stop protecting this
field forever". Because it overwrites text only the user can restore, it prints its plan and
exits `1` unless you add `--yes-i-mean-it`. `--org-id`, `--document-id` and `--field` narrow
either command; `--field` takes `name`, `date` or `notes` and nothing else — `content` is not
a metadata field and has its own flag, its own gate and its own handover section.

Three limits worth stating plainly, because all three look like bugs on the day they happen:

- **Papra's own enrichment keeps running.** No flag here stops it, and it can rewrite a title
  after our delivery. The next pass then reads a value that is not ours and protects the field:
  the enrichment has not lost to us, it has simply taken the field out of play. There is no
  convergence pass for titles — the verification pass converges `content` only — so the fix
  for "I want the index's title there" is `--force`, not a wait.
- **A document Papra says it has deleted is refused outright**, with a permanent failure rather
  than a retry. Changing a column resurrects a trashed document, so "helpfully" delivering
  metadata into one would un-delete something the user threw away. The delete propagation pass
  owns those references, not this one.
- **A permanent refusal fails the `index` job, and nothing re-asks on its own.** There is
  no separate metadata job kind: this pass runs inside the `index` job, so a permanent
  verdict here leaves an `index` row in `failed`. Since migration 004 that spent row no
  longer blocks the queue — the idempotency index covers `pending` and `running` rows, so
  a later request for the same bytes takes a row of its own and can be claimed — but the
  ledger still has to consider the document work. A reference left bound under the current
  generation is not work by that rule, so a restore, an unbind or a backfill that only
  enqueues what the ledger calls stale will walk past it. `check` cannot see any of this,
  because its counters are all ledger-derived and a job moving from `done` to `failed`
  changes none of them; the worker's ERROR line is what names it, and naming the document
  again is an operator's act: `papra-suite jobs --status failed --kind index` finds the row and
  `papra-suite jobs --reset JOB_ID` puts it back.

### Rebuilding the index

Run this when Kreuzakt's data was wiped or restored from a different backup, or when the ids the
ledger holds are known to be wrong. `papra-suite ledger --reindex-all` is the command
(`--invalidate` is the same command under its older name), and the model behind it is worth
stating before the flags, because it explains every refusal the command makes: the ids being
rebuilt away are integers in an index that has been thrown away, and a rebuilt Kreuzakt numbers
its documents from 1. So the old ids are not facts to be reconciled, they are facts about a
different corpus. Nothing in this command consults one, copies one forward, or writes to Papra.

```bash
papra-suite ledger --status                    # read what is there: refs, current, stale, unledgered
papra-suite ledger --reindex-all --yes-i-mean-it
papra-suite ledger --status                    # and again while the queue drains
```

Without `--yes-i-mean-it` the command prints the scope it would touch — references plus unledgered
documents — and exits `1`.

With `--dry-run` it prints that scope and exits `0`, and it does not probe Kreuzakt either: the
health gate belongs to the act, not to the rehearsal. What `--dry-run` promises is that **no
ledger, queue, or settings state changes** — it is not a read-only process. Like every other
subcommand in this build it opens the store and runs `store.migrate()` before it does anything,
so on a store left behind by an older version a rehearsal applies the pending migrations; that is
the one thing a dry run changes here, and the same is true of `--status`.

Five properties make it safe to run against a live corpus:

1. **It refuses unless Kreuzakt says it is well.** `GET /api/health` has to answer
   `status: ok`; anything else, including a body that reports `degraded`, exits `2` with the
   generation untouched. Bumping the generation is a one-row update that makes the whole corpus
   stale at once, and while the index is not answering that is indistinguishable from an outage
   of search: the work gets queued, drains into a dead index, and `check` reports everything as
   backlog while someone hunts for the thing that broke.
2. **One bump, then queueing — and the queueing is resumable.** Bumping first is what guarantees
   no half of the corpus is judged against the old epoch while the other half is judged against
   the new. The price is that everything is stale and already-marked-seen until the queueing
   finishes, which is why the queueing is a separate pass that pages by keyset and can be
   resumed. `ctrl-C` is caught and answered: the command prints
   `ledger stopped: interrupted.` with the resume instruction, exits `1`, and prints no
   traceback — the same shape as any other "it did not finish" from this CLI. A crash leaves
   whatever the queue had already taken, and a generation moving underneath the walk ends it the
   same way. Finishing it is
   `papra-suite ledger --requeue` — the queueing half on its own, which bumps nothing, because
   re-running the invalidation to complete a partial rebuild would throw away the bindings the
   first pass had already re-derived. Re-queuing a document that is already queued is absorbed by
   the live row, so resuming costs nothing and duplicates nothing.
3. **It schedules rather than indexes.** Every document goes into the same intake queue the sweep
   uses — reference, then index job, then seen record, in that order — so a rebuild cannot skip
   the rename baseline or the protection flags, and cannot queue work no later pass can see. That
   also means the command finishing is not the rebuild finishing. The end state is `stale: 0` in
   `papra-suite ledger --status` **and** no `index` rows left in `pending` or `running`:
   ```bash
   papra-suite jobs --kind index --drain
   ```
   Do not use `current == refs` as the finish line: `references` counts rows the index will never
   hold — deleted ones, and any that a rebuild reported as left out on purpose — so that condition
   can stay unreachable forever on a healthy corpus. `stale` is the eligible-live population, which
   is why it is the number that has to reach zero.
4. **It reads Papra only for documents the ledger never held.** The stale references already carry
   a content hash, and `run_index_job` verifies the bytes it downloads against that hash, so a
   fresh read would be a guess the job then checks — a few hundred requests per corpus, on a path
   operators often run while a service is unhappy. Unledgered documents are the exception: the
   seen table never stored a hash, so Papra is asked for `originalSha256Hash`, and where a server
   does not supply one the body is downloaded and hashed. Nothing is ever written to Papra; if
   this command changes a byte of a Papra record, that is a bug.
5. **No id crosses the generation boundary.** The job a rebuild queued binds under the generation
   the queueing pass saw. If a newer rebuild lands while that job is in flight, the id it is
   holding names an index that no longer exists, so the bind is a compare-and-swap on the
   generation: it fails, the log says `generation changed mid-flight`, and the document becomes
   work for the newer index. Without that fence a live reference would point at an integer that
   now names different content — a wrong document behind a row that resolves, which is the one
   failure a rebuild must not produce.

**It does not refill the legacy `ocr` queue.** With `PAPRA_INDEX_CONTENT_DELIVERY` off, ordinary
intake also enqueues a legacy OCR job so Papra's `content` keeps a writer; the rebuild asks for
the index job alone, because re-enrolling a corpus would otherwise order one paid VLM extraction
per document in order to rewrite a column Papra already holds. If the point really is to run the
suite's own extraction over the corpus, that is `papra-suite backfill`, which says so in
its own `--dry-run`: it prints the cost per document before it queues anything, and `--limit` is
how you take the corpus in slices.

**What stays `unledgered` afterwards, and why.** `--reindex-all` prints these buckets rather than
leaving them inside a bare count, because each one needs a different sentence. The line appears
only when at least one of them holds a document, so a rebuild that left nothing out ends quietly
instead of printing three zeroes that read like a warning:

- **in Papra's trash** — the deletion pass owns those references; enrolling one would be
  resurrecting a document the user threw away.
- **not a PDF** — the index is PDF-only, by the same rule that makes the sweep skip them. An
  emailed JPEG stays outside the index for good, and `unledgered` will keep counting it.
- **over the size limit** — refused on the size Papra declared, without downloading the body, so a
  400 MB scan does not become the reason a rebuild ran out of memory. These are also permanent: a
  re-index does not make a document smaller.
- **Papra would not describe it right now** — a 5xx or a timeout, counted separately and the only
  bucket that is an instruction to run the command again.

The fourth bucket is the only one that can be fixed by re-running. The first three are the honest
floor of the number, and the structural limit above (documents this suite never listed) is not in
the count at all.

Two other ledger commands, both ledger-only or debt-shaped enough to belong here:

- `papra-suite ledger --cleanup` settles deletes in `cleanup_state: failed`, which no automatic
  pass will look at again because a permanently failed intent is not due. Each row is re-queued
  with **the Kreuzakt id and generation it was originally queued under** — never the current
  generation, which after a rebuild would turn an id from a destroyed index into permission to
  delete whatever holds that number now — and its attempt allowance refilled, which is the part
  only an operator can decide. Then one cleanup pass runs and revalidates as it always does, so a
  stale-generation intent is reported and settled as a recorded skip rather than re-armed.
  **It destroys data and asks for no `--yes-i-mean-it`,** unlike `--clear-marks` two lines below,
  and that asymmetry is deliberate: the delete itself was authorised twice before this command
  existed — the user threw the document away in Papra, and the reference count said nothing else
  still resolves to that Kreuzakt id — and the pass re-reads *both* facts, Papra's own detail
  endpoint and the live reference count, immediately before each `DELETE`. What the operator is
  adding by running this is not permission but a retry allowance, which is why the command is
  idempotent and why running it twice costs nothing.
  One pass judges at most `CLEANUP_DUE_LIMIT` (50) queued deletes, while this command re-queues
  **every** failed row it finds, so on a backlog larger than that one invocation settles the
  first page and stops. The output says how many were judged and how many are still owed, and
  exits `1` until the debt is drained; `--cleanup --dry-run` counts the rows, re-queues none of
  them, and runs no pass at all.
- `papra-suite ledger --clear-marks` clears `index_marks_rolling`, the rolling counter that can
  hold deletion marking for a day after a listing nobody has confirmed. It prints the value it is
  clearing and requires `--yes-i-mean-it`, and the clear is a compare-and-swap: if a pass rewrote
  the counter while this command was running, it refuses and says the value moved. Like
  `metadata --restore-auto` it reads neither service, so it works in the middle of the incident it
  is for.

**Measure the rebuild, do not decorate it.** No duration is recorded here because none has been
measured on a real corpus, and a runbook with an invented time in it is worse than none. On the
first rebuild of a real deployment, write down: wall-clock from `--reindex-all` returning to
`stale: 0` in `ledger --status` with the `index` queue empty; the peak `extraction empty` count in
that output
(that is Kreuzakt answering "no text" for documents it accepted, and it is the number that says
whether the corpus is worth indexing at all); and the count in each `left out of the index on
purpose` bucket, so the next rebuild has something to compare against.


### Reading the queue, and repairing one row

`papra-suite jobs` is the queue read on its own: it never migrates, refuses a missing database
before it opens one (constructing the store would create the file and turn "wrong `DATA_DIR`" into
"empty queue"), and reads neither Papra nor Kreuzakt.

```bash
papra-suite jobs --kind index --status failed        # what stopped, with the stored error
papra-suite jobs --document-id 01J...                # everything about one document
papra-suite jobs --json | jq -r '.[].error'          # the records: full hashes, no display dashes
```

**A row is not a document.** Migration 004 made the jobs idempotency index partial — it constrains
`pending` and `running` rows only — so a `failed` row and the fresh `pending` row a later pass
queued for the same bytes coexist by design: the first is history, the second is work. The listing
prints both, marks which one is live, and says when a document holds more than one. Nothing here
assumes one row per document, because that assumption is how a retry gets mistaken for a duplicate.

`--reset JOB_ID` revives **one row by id**: attempts back to zero, the stored error cleared, the row
claimable on the worker's next poll. It does not sweep the tuple — reviving superseded rows would
run the same bytes twice and rewrite a history nobody asked to revisit — and it refuses two cases:

- a row that is **`running`**: a worker is between its gate check and its own
  `mark_job_done`/`mark_job_failed`, and a second claimer would corrupt that transition. Let it
  settle, then read the document with `--document-id`.
- a row whose work is **already queued under another id**: exit `1`, and the live row's id is
  printed. The work will run; the row you named stays history.

A `pending` row waiting out a backoff is fair game — it is in nobody's hands, and this is how
"retry now, do not wait eight minutes" is said.

`--drain` is the handover gate, not a summary. It counts `pending` and `running` in scope from one
SQL statement — so no listing cap can make a busy queue look quiet, and the two numbers cannot come
from two different instants — refuses with exit `1` and both counts while either is non-zero, names
the kinds that hold those rows (also read from the table, never from the capped listing, so a queue
of a thousand `ocr` rows cannot hide the one `index` row), and refuses to be narrowed: `--drain
--status pending` would answer "no pending rows" above a `running` job, and `--drain --document-id`
is a question about one document rather than a gate over the queue. When it is quiet, the sentence
names the flag that reading covers: `--kind ocr` is the reading `PAPRA_INDEX_CONTENT_DELIVERY` waits
on, `--kind title` is the one `PAPRA_LEGACY_WORKERS` waits on, and neither speaks for the other. Read
it twice a minute apart and flip the delivery flag only when both readings are 0; one empty reading
is what a loop that claims the next row a second later looks like.


### Backfilling a corpus, and enrolling the documents the sweep will never visit

`papra-suite backfill` queues work the automatic passes will not ask for. Say plainly what that
population is, because it is the part of a corpus that stays invisible until something is written
down: **every document `documents` says this suite ingested but `index_ledger` has never held** —
the PDFs mailed in before the handover, and anything a store restore left with a sighting and no
reference. The sweep skips documents it has already seen, and every eligibility rule, count and
cadence reads the ledger, so that corpus cannot be reached from anywhere else in the system. This
command is how it gets in.

Say what it does **not** admit, because the population is named in the same breath: a document over
`PAPRA_MAX_DOCUMENT_BYTES` is **counted and refused**, not enrolled. It gets its own bucket on the
summary line and it stays outside the index, and running the command again does not change that. The
size gate is the OCR intake's own rule and `backfill` enqueues through the intake path rather than
around it; lifting it for the index alone is a decision about what the index should hold, not a flag
this command can quietly make for you. What it *does* do is name them, sizes included, so you can
decide per document (see "Documents that are too big").

```bash
papra-suite backfill --dry-run                 # what would be queued, and what it costs
papra-suite backfill --limit 20                # one slice, then read `check`
papra-suite backfill --all-stale               # plus the stale references the listing never showed
```

**Eligibility is the ledger's, never `document_seen`.** A document is queued when the current
generation has no usable reference for it — the same predicate `ledger_needs_index` implements, and
the one the sweep and `ledger --reindex-all` already use. The seen flag records *ingestion*: after a
generation bump every document in the corpus would look already-done, and a rule built on it would
report a finished backfill over an index holding nothing. `--all-stale` adds the ledger's own
worklist, walked by keyset from the reference table, for stale references Papra's listing does not
hand this command.

**Enrolling goes through the intake path, so the ordering rule holds.** Reference first, then the
index job, then the seen record last. A queued job with no ledger row behind it is work no later
pass can see — the document would be enqueued once and be invisible forever after — so this command
does not implement its own enqueue. Nothing is written to Papra and Kreuzakt is
never contacted, so a backfill runs through an index outage — but Papra itself has to answer the
listing, because Papra's listing is the only catalogue of the corpus. A bucket Papra will not list
is reported as unreadable and the run exits `1`; it is never reported as empty.

**The remainder is printed, never implied.** `--limit` caps the *new rows* one run takes — a document
a live row already carries is absorbed and does not spend the cap — and the walk keeps listing after
the cap so the rest can be counted rather than guessed:

```
backfill: queued 5 new row(s) across 1 bucket(s); asked for 5 of 12 candidate(s); 7 remaining
```

A run that stopped at the cap could not tell "the rest is eligible" from "the rest is already
indexed", and that difference decides whether you run it again. Two counts are printed because they
answer two questions: the leading one is what the run *changed* (new queue rows), the `asked for` one
is the population it vouched for — `asked_for = new rows + already queued`, so a run over a corpus
whose workers are stalled reads `queued 0 new row(s) … asked for 4 of 4 candidate(s) (4 already
queued, unchanged)`. Two words for two populations, because one word for both is how a run that
changed nothing reads as one that queued four. Documents whose work a live row already carries are
counted apart and do not
spend the cap, so a stalled queue cannot make every later run re-report the same head of the corpus.
Documents deliberately left out get their own buckets (not a PDF, in Papra's trash or queued for
deletion, over the size limit) and are not remaining work.

**It costs a VLM extraction per document, and says so first.** While `PAPRA_INDEX_CONTENT_DELIVERY`
is off, intake also fills the legacy `ocr` queue, so a backfill re-extracts Papra's text — one paid
extraction each, which is the point only when that text came out with the wrong `OCR_LANGUAGES`.
`--dry-run` prints the cost before anything is queued, and `papra-suite ledger --requeue` is the
command that queues the same index work *without* the extraction: `--requeue` finishes a rebuild,
`backfill` brings a corpus in.

Backfill walks the buckets this store knows — `orgs` plus whatever the ledger holds — so a bucket it
has never heard of has to be named with `--org-id`.

### Documents that are too big

Original-file downloads also have a client-side streaming cap: `PapraClient.download_file(...,
max_bytes=...)` accepts a keyword-only positive integer, defaulting to 100 MiB, and still returns
`bytes`. Declared oversize is refused before reading; missing or understated lengths cannot bypass
the actual-byte cap. Oversized successful responses raise `DocumentTooLarge`, a `PapraError`
subclass with `limit` and `size`, with `exceeds max_bytes=...`, and are not retried. Error responses
retain generic `PapraError` handling: their body size is not evidence about the original file.
Downloads request identity encoding and refuse nonidentity `Content-Encoding` before reading,
trading compressed-transfer support for protection against decompression allocations. Error-body
previews are bounded to 200 bytes (at most 200 displayed characters), not drained for retries.
Indexing, OCR, sweep, and CLI hash-fallback callers pass the configured
`PAPRA_MAX_DOCUMENT_BYTES` limit. Reconciliation and backfill record typed oversize refusals and
continue to later documents; other download failures retain their existing error paths.
Recorded sizes can be advisory declared lengths, completed-file sizes, or streamed byte-count
**lower bounds**: a refused stream stops early, so its observed count is not the full file size.

`PAPRA_MAX_DOCUMENT_BYTES` is the ceiling, default `104857600` (100 MiB). It is one number serving
two consumers: the bytes the OCR worker will pull into memory to render, and whether a document is
enrolled at all. They are one number on purpose — a document over the limit is **never enrolled**, so
it is never indexed either, and an index ceiling above the OCR ceiling would promise a population this
suite has no way to read. Over it, a document stays outside the index, and nothing about the index is
wrong.

Parse is strict, like the delivery flags and the ports: `10MB`, `1e8`, `-5` and `0` are refusals that
name the bad value, and `papra-suite check` exits `2` on them. The silent version is the one nobody
would notice — you raise the ceiling to admit a big scan, the typo is swallowed, and the documents
keep being refused at 100 MiB with nothing in the log saying the knob was ever read.

**The reason has to be visible, and a refused document has no ledger row to carry it.** It is skipped
*before* enrollment, so there is no reference for a count to read and the sweep marks it seen so it
will not look again: without a record the population is invisible by construction. Each skip is
therefore written to the `oversized_seen` settings row when it happens, from the three places a
document can be refused (the sweep, `backfill`, `ledger --reindex-all`/`--requeue`). The row is
capped at 50 documents with oldest-first eviction and its count is kept beside the listing, not
derived from it; a hostile document id is bounded before it is stored; a row this build cannot parse
reads as no record with a warning rather than crashing the command you ran to find out what is wrong.

Three places say it, and **there is no dashboard yet** — so `check` and `index_status` *are* the
surfaces, and when a dashboard exists it reads this same field. Do not go looking for a page.

| Where | What you see |
|---|---|
| `papra-suite check` | `oversized: 2 seen since 2026-11-19T10:00:00+00:00, largest 209715200 bytes, limit in force 104857600 — not enrolled, not indexed: compress and re-upload to papra, or raise PAPRA_MAX_DOCUMENT_BYTES and run papra-suite backfill again`. Printed even when nothing was refused, because the line doubles as "what is the ceiling set to". |
| MCP `index_status` | an `oversized` field with the same count, the largest size, the ceiling that refused them and when the record began — and no document ids, which are for the operator. Privileged like the queue depth: a corpus-wide number read through a cap is not something a one-bucket token can be given a partial version of. |
| `papra-suite backfill --dry-run` | the refused documents **named, with their sizes**, bounded to the first 10 with the cap and the total stated on the line (`— first 10 of 37 named here`). A dry run still writes nothing, this record included. |

The number is **"N oversized seen since <pass>"**, never "your corpus has N": the record holds what
the passes walked, and this suite has no catalogue of the corpus except the walks it performed. It is a
tally of **refusal observations**, which is weaker than a document count in both directions, and the
weakness is worth knowing before you quote the number: a document already evicted from the capped
listing is counted again when a later pass walks it, and enrolling it cannot take it back off. It does
go down on its own where it can — when a document comes back under the limit it is enrolled, and
`enqueue_index_job` drops it out of the record. That is the whole point of writing the entry at skip
time: a reason that outlives its problem has you compressing a document that is already fine.

Raise the ceiling and the record does not silently change meaning. `check` prints
`refused at <the older limit>` beside it and says those documents fit now; the next skip recorded under
the new ceiling starts a fresh record, because entries refused by the old rule and refusals made by
the new one are different claims about the corpus.

```bash
export PAPRA_MAX_DOCUMENT_BYTES=524288000   # 500 MiB, exported so the next commands see it
papra-suite check                            # confirms the ceiling actually loaded
papra-suite backfill --dry-run               # what would come in now, and what still will not
papra-suite backfill
```

A bare `PAPRA_MAX_DOCUMENT_BYTES=524288000` on its own line sets a shell variable and exports nothing:
the next command still runs at 100 MiB, which is the typo this section exists to make impossible.
