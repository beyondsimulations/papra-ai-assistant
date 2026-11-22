# Next actions, step by step

Operational companion to `2026-11-20-post-batch-review.md` (the findings) and
`2026-11-20-atlas-cutover.md` (the cutover itself). This file is the ordered list of *moves*, with the
command, the expected output, and the condition to stop on. Written at `03dfb8a`.

Every `papra-suite` command below is **inside the container's environment** (`docker exec`, or the
Dokploy console). `PAPRA_MCP_HOST` and `PAPRA_MCP_URL` are environment variables and the listener flag
is a shared `settings` row, so the same command run from a host shell can describe a different
deployment than the one that will start.

## Phase A — operator, on atlas, no code required

A1 and A2 gate later steps; neither blocks Phase B. Do them first because they are the only steps that
need a human and a machine you are not sitting at.

### A1. Back up, and prove one restore

**Why.** Steps 1-4 write into Papra's `content`. Step 5 deletes the code that could write the old way.
Deleting a fallback is only safe when you hold a copy of what the fallback produced.

1. Papra's database. Whatever engine Papra uses, take a consistent copy and record its size:

   ```bash
   docker exec papra-ai-assistant-papra-1 sh -c 'pg_dump -U "$POSTGRES_USER" "$POSTGRES_DB"' \
     | gzip > /backup/papra-$(date +%F).sql.gz
   ls -l /backup/papra-$(date +%F).sql.gz
   ```

   (ATLAS: confirm the container name and that it is Postgres before trusting this line — check
   `docker inspect papra-ai-assistant-papra-1 --format '{{json .Config.Env}}' | tr ',' '\n' | grep -i
   -E 'postgres|db'`.)

2. The suite's own ledger, with `VACUUM INTO` through the `sqlite3` CLI. **Check the binary exists
   before planning around it:** I measured the Papra container on this host (Node on Debian 13) and it
   has no `sqlite3`, and the suite's Dokploy image is not in this repo so I could not measure it from
   here. The command is only a command once `command -v sqlite3` answers.

   ```bash
   docker exec <suite-container> command -v sqlite3        # decide which route from this line
   docker exec <suite-container> sqlite3 /data/state.db \
     "VACUUM INTO '/tmp/state-$(date +%F).db'"
   docker cp <suite-container>:/tmp/state-<date>.db /backup/
   ```

   If it is not there, stop `serve` and copy the file plus its `-wal`/`-shm` partners. A `VACUUM INTO`
   destination is self-contained and needs no `-wal` beside it; a copied live database is not, and a
   `-db` without its `-wal` silently loses the transactions still in the log — which is the whole
   reason the online route is worth the extra check.

3. The Kreuzakt config you set in Step 0.3 (`OMLX_*`). Copy it somewhere that is not the Dokploy
   screen.

**Expect** three artifacts in `/backup`, non-zero bytes, with a date in the name.

**Prove the restore — this is the step people skip.** And prove it through the programs that will read
the data, not with a query you typed at a prompt: a file that `SELECT`s fine and will not migrate, or a
database that migrates and whose API still 404s, is not a restore. (This is also a house rule, enforced
by `tests/test_shipped_citations.py`: a shipped document may not hand an operator raw SQL.)

Papra side — load the dump into a **scratch** database, start a scratch Papra against it, and read one
document back through the API you actually use:

```bash
# replace the <placeholders>; the shape is what matters
gunzip -c /backup/papra-<date>.sql.gz | docker exec -i <scratch-pg> psql -U <user> -d <scratch-db>
docker run --rm -e DATABASE_URL=<scratch-database-url> -p 127.0.0.1:12211:1221 <papra-image@digest> &
curl -s -H "Authorization: Bearer <api-key>" \
  "http://127.0.0.1:12211/api/organizations/<org>/documents?limit=3" | head -c 400
```

The suite side — `check` opens the store **and migrates it**, so point it at a copy of the copy in a
throwaway directory, never at the directory a running `serve` is using:

```bash
mkdir -p /tmp/restore-check && cp /backup/state-<date>.db /tmp/restore-check/state.db
DATA_DIR=/tmp/restore-check papra-suite check
DATA_DIR=/tmp/restore-check papra-suite ledger --status
```

**Expect** `check` to exit 0 with its usual readout and `ledger --status` to print the same `refs`,
`current` and `delivered` numbers as the live store. The Papra call returns real document objects.

**Stop here if** the restore does not answer through those two programs. Do not continue to any step
that writes.

### A2. Measure what `tailscale serve` forwards (runbook Step 0b)

**Why.** The listener judges `Host` and `Origin` **before** it looks at your token. Wrong host is `421`
and it never reaches authentication — which is the anti-DNS-rebinding defence *and* the way to lock
yourself out, because what the listener sees is a property of your proxy, not of what you typed.

1. On atlas, as the user and on the tailnet the listener will use:

   ```bash
   python3 docs/superpowers/probes/2026-11-20-tailscale-headers/echo_headers.py
   ```

   It listens on `127.0.0.1:8765` and prints Host, Origin, every `X-Forwarded-*`, the rest, and the
   peer address. It is stdlib-only. (The MCP listener's default port is also 8765 — never run both.)

2. Point `tailscale serve` at `127.0.0.1:8765` and send it, at minimum:
   - an unauthenticated `GET` from the tailnet;
   - an MCP-shaped authenticated `POST` (`Content-Type: application/json`, an `Accept` of
     `application/json, text/event-stream`) — `mcp_call.py` in the same directory does this;
   - one request with a browser-like `Origin`.

3. Fill the table the script prints. Record, per request: `Host`, `Origin`, and whether
   `X-Forwarded-Proto` arrives at all.

**Expect** one of two answers, both fine to proceed with: the public name in `Host` (nothing further
needed), or `127.0.0.1:8765` (then the listener must be told to accept that, and `--allow-nonloopback`
becomes a decision you make deliberately).

**Stop here if** `Host` arrives as something neither of those. Enabling the listener then produces one
that answers nothing and looks dead.

### A3. Census the corpus for the one thing the census measures

```bash
.venv/bin/python scripts/text_layer_census.py --per-bucket 30 --top-band-pt 45
```

It classifies the **top band of pages that already have a text layer**, so you learn how many
"has text" PDFs really have usable text. It is read-only against Papra.

**Note what it cannot do:** it never compares Papra's current text length against what Kreuzakt would
write, so **it cannot tell you whether the shrink gate should stay `refuse`**. Do not run it expecting
that answer; see C1 below.

---

## Phase B — code, in a fresh session with one writer

Work off a new worktree so no reviewer or second agent ever reads a file you are mutating:

```bash
cd ~/development/beyondsimulations/papra-ai-assistant
git worktree add .worktrees/review-fixes -b review-fixes 03dfb8a
cd .worktrees/review-fixes
cp -R ../kreuzakt-index-bridge/.venv .venv        # or: make install-uv
make lint && make test-unit                        # must be clean before you start
```

**Three rules for this phase.** (1) Mutation experiments happen on a copy in `/tmp`, never in a tree
another process reads — restore with `cp`, verify with `cmp -s`, never with `git checkout --`.
(2) Every fix gets its own commit. (3) No bulk rewrapper: prose is written whole and wrapped at
assignment time, or edited by hand one site at a time.

### B1 — stop losing text (F1, F2, T1)

**F1 — the legacy OCR worker writes `content` ungated** (`pipeline.py:250`).

1. Give `run_ocr_job` the store: `async def run_ocr_job(papra, ocr_llm, job, *, config, store)`.
2. Refuse the claim when the bridge owns the column, mirroring `run_title_job` at `:311`:

   ```python
   if store.settings_flag("index_content_delivery"):
       logger.info("ocr job skipped: papra=%s job=%s - Papra's text belongs to the index "
                   "bridge while index_content_delivery is on", job.document_id, job.id)
       return None
   ```

   **Return `None`, not `""`.** `worker_loop:815-817` does `if isinstance(result, str):
   on_job_done(store, job, ocr_result=result)` — an empty string is a string, so it would enqueue a
   title job for text that was never read. Row still ends `done`, so the drain in Step 1.1 reaches
   zero.
3. Re-check the same flag **immediately before** the PATCH: a job that started before the handover and
   finishes after it must not write.
4. Guard emptiness before the PATCH with `indexing.extraction_is_empty(markdown)`. `assemble_markdown`
   is `"\n\n".join(...)`, so an endpoint answering `200 content:""` yields `"\n\n"` — truthy, and it
   overwrites a year of OCR.

**F2 — the gate reads "Papra did not tell me" as "Papra holds nothing"** (`indexing.py:575`).

First measure, then decide. The cheap, honest probe is the live Papra API itself — for an extracted
document and a not-yet-extracted one, check whether the key is **absent**, **null**, or **empty**:

```bash
# replace the <placeholders> first
for id in <extracted-doc> <never-extracted-doc>; do
  curl -s -H "Authorization: Bearer $PAPRA_API_KEY" \
    "$PAPRA_BASE_URL/api/organizations/$ORG/documents/$id" -o /tmp/doc.json
  .venv/bin/python - <<'PROBE'
import json
d = json.load(open("/tmp/doc.json"))
print("ABSENT" if "content" not in d else "present",
      type(d.get("content")).__name__, len(d.get("content") or ""))
PROBE
done
```

The three states read as `present str N`, `ABSENT NoneType 0`, `present NoneType 0` — verified against
hand-made payloads, which is the distinction the fix turns on.

(ATLAS: real document ids. Record the three values for both cases.) Then split the two cases
deliberately: absent or non-`str` is *unreadable* → `IndexFailed`, no PATCH, no receipt; present and
empty is *fillable* → the current behaviour. A blanket refusal on missing would disable the very first
fill, which is the feature.

**T1 — `fill_only` has no behavioural coverage.** Deleting the branch leaves 1,618 tests green because
the test literal is 980 chars against a 5,600-char baseline whose refuse threshold is 2,800.

New test in `tests/test_content_delivery.py`: `held=DEGRADED_TEXT` (560), `new=FULL_TEXT` (5,600),
`policy="fill_only"` → assert `SKIPPED_SHRINK`, `fake_papra.patched == []`, column unchanged.
`refuse` would *deliver* that pair, so the assertion discriminates.

**Acceptance test for B1 (run all three, keep the output):**

```bash
make lint && make test-unit && make test-integration
```

```
All checks passed!
1,618 passed   (plus your new tests)
52 passed
```

Then prove the new tests are real by mutating a `/tmp` copy:

| mutation | must produce |
|---|---|
| delete the `SHRINK_POLICY_FILL_ONLY` branch | your new `fill_only` test **fails** |
| `if store.settings_flag("index_content_delivery"):` → `if False:` in `run_ocr_job` | the new claim-time test fails |
| `papra_content = current.get("content") or ""` → the old form | the new missing-key test fails |

If a mutation leaves the suite green, the test is decoration; rewrite it before committing.

### B2 — `_apply_mark` must decide from what it was handed (F3)

`indexing.py:2158` branches on `ref.kreuzakt_id`, a snapshot taken at `:2593` before up to 20 Papra
awaits, instead of the `(id, remaining, generation)` the mark transaction returned at `:2156`. Branch
on the triple (`id > 0 and remaining == 0` → queue; `id > 0` → unbind), keep `ref.kreuzakt_id` for the
log line only. Test the case where the row was unbound in the snapshot and bound at mark time, and
assert the **disposition** — a cleanup debt exists and the delete eventually happens — not the returned
string.

### B3 — fence the metadata write (F4). Must land before Step 2.

`deliver_metadata` (`indexing.py:850`) takes no `generation`, so nothing on that path compares the
epoch `kz_doc` came from before the PATCH at `:997`. Carry the generation belonging to the fetched
document (do not fetch a fresh one and stamp old evidence with it), re-read immediately before the
write as `deliver_content:595` does, stop `metadata_cli._walk` when the epoch moves — it already stops
when a gate closes — and cover both the CLI and the worker caller.

Say what the fence does **not** do in the comment: no `await` between check and write means one event
loop cannot interleave, not that another process cannot commit in between (`store.py:650`
`check_same_thread=False`, `:663` WAL). Narrowing, not atomicity.

### B4 — the claims, then hygiene (F5-F9, S1-S9, T2, T3)

Order inside this step is not cosmetic:

1. **S9 first: rejoin the `#:` markers** in `mcp_server.py` / `mcp_tokens.py`, run the gates, commit.
2. **Then** delete the four blank lines that detach them. Gates, commit.

   That split is exactly where the last repair went wrong — `3b923e8` rejoined the sentences and left
   the blocks detached, so its message overstated its diff.
3. Then F6/F7/F8/F9 and S1-S8: code where the doc was right, doc where the code is right, and say what
   is *not* guaranteed. Verify every claim by re-running it, not by reasoning about the code — T2 is
   what happens when you reason.
4. F10, S3, S4, P2, P6 only where the file is already open.

**Do not** do in this phase: delete `contacted`, shorten `_check_exit_code`'s comment, merge the two
middlewares, rename `SKIPPED_SHRINK`, replace the watermark regex with `strptime`, delete `if
limit <= 0`, add a `cleanup_reason` column, or add a page ceiling to `_walk_org_refs`. The reasons are
in the review document, section "Refused, with the reason that matters".

---

## Phase C — decisions, with a recommendation for each

**All five answered on 2026-11-21.** Recorded as decided, with the reason that carried each one, so a
later session argues with the reason instead of re-deriving it. One correction is included: the C2
paragraph this file first had justified the rule by calling the legacy content writer ungated, which
described the code **before `9759018`** and stopped being true there. The re-derived reason is below
and in the README (`### One serve per DATA_DIR`).

**C1. Shrink policy — DECIDED: keep `refuse`.** It is corpus-wide (`store.py:107`, one row for four
buckets), the census cannot inform it, and relaxing it is the irreversible direction. The evidence
comes from Step 1.3: run the 20-document rehearsal and read `refused=` with the `last=org/doc` suffix
on `papra-suite check`. Twenty documents is a measurement; the census would be a guess. Trying
`allow` for one run needs no code change and no permanent decision, because `serve` re-seeds both
rows from the environment (README, the `content shrink:` bullet) — a hand-edited row is a
one-process experiment on purpose.

**C2. Two `serve` processes on one `DATA_DIR` — DECIDED: unsupported, now written down.** The reason
is seeded state, not a racy writer. `serve` writes `index_content_delivery`,
`index_metadata_delivery`, `legacy_workers` and both shrink rows from *its own* environment on every
start (`pipeline.py:614` `_sync_settings_from_config`, called from the startup path at `:405`), so
the last process to start decides the policy the others obey — measured 2026-11-21: rows hand-edited
to `allow` / `0.10` read back `refuse` / `0.5` after one start with the default environment. And
`check` cannot see the second process, because its `content writer:` line is computed from its own
`config.legacy_workers` (`__main__.py:453`). What this is *not*: the queue is safe across processes
— claiming is `UPDATE … WHERE id = ? AND status = 'pending'` with the rowcount deciding
(`store.py:1174-1184`) and `bump_generation` takes `BEGIN IMMEDIATE`. Policy and visibility, not
corruption, which is why the mitigation is a paragraph rather than a lock.

**C3. `_walk_org_refs` page ceiling — DECIDED: leave it.** This pass infers deletion from absence, so
a ceiling that truncates corrupts the inference; a stuck walk is loud and a short one is silent. At
1,183 PDFs a hang is not a live risk. Revisit only if the corpus grows enough for one to be.

**C4. `cleanup_reason` column — DECIDED: deferred, and not before A1.** New schema on a store that
has never been backed up is the wrong order of operations. Today the reason is exactly one INFO line
per voided intent (`cleanup skipped papra=<org>/<doc>:`, tail names which case) and
`papra-suite ledger --status` prints the count. Revisit if that line stops being enough in practice.

**C5. The push — DECIDED: held, and the operator runs it.** `origin/main` stays at `b8b7c17` until
Phase D reaches Step 3 green. Local `main` is at `a7138e2` and is an ancestor of `review-fixes`, so
integration is a fast-forward when it happens; the review doc is on the branch at `03dfb8a`. This is
the assigned owner, not a default: pushing `main` is outside what this session does, so the step
below is written for you to run rather than to approve.

```bash
# Only after Step 3 is green and its output is pasted into the log, from the checkout:
git switch main
git merge --ff-only review-fixes    # refuses outright if it has stopped being a fast-forward
git log --oneline -1                # expect the fix-branch tip at the time you read this
git push origin main
```

Nothing before Step 3 needs the push, and nothing about the stack depends on it: atlas runs whatever
you deploy from whatever ref you deploy, so the push is the record, not the release.

---

## Phase D — the cutover, gated (see the cutover runbook for the reasoning)

**Check the ref you deploy, not the ref you merged into.** Two gates below name commits — "B1 merged"
for Step 1, "B3 merged" for Step 2 — and both are true of `review-fixes` (tip `fd0e827`). They are
**not** true of the branch the cutover runbook names for deployment: `kreuzakt-index-bridge` sits at
`1951595` with 24 commits missing from it at writing, the earliest being `9759018` (B1). Measured, not
inferred: `git merge-base --is-ancestor 9759018 kreuzakt-index-bridge` is false, and so is the same
question about `1d303c9` (B3). Deploying the named branch as written would run Step 1 on the writer
that can shorten Papra's text with no gate and no counter, while the checklist says the gate is met.
So Step 0 deploys a ref containing the fix chain (`review-fixes`, or `main` once C5's push has
happened), and the Step 0.1 `--help` check in the cutover runbook is what catches any difference in
command surface between that build and the one the runbook was written against.

| # | action | gate |
|---|---|---|
| 0 | Step 0 preflight: pinned images, the volume, `OMLX_*`, `DOCUMENTS_OCR_LANGUAGES=deu,eng`, size ceiling, queue baseline (`ledger --status`) | nothing writes before this is recorded |
| 0b | A2 above | listener stays disabled until measured |
| 1 | drain the legacy `ocr` queue, then `index_content_delivery` on for **one** bucket, backfill 20 (`backfill --org-id <one> --limit 20 --dry-run`, then without `--dry-run`), read those 20 in Papra **in German**, check one digital PDF's top band, read `extraction-empty` and `refused=` | **B1 merged.** Rollback is one flag — but read Step 1.7 first: the flag does not undo what was written |
| 2 | drain the title queue, `index_metadata_delivery` on, then the read-only ownership audit | **B3 merged** |
| 3 | finish all buckets, prove the search, record the spec §9 measurement | Step 1-2 clean |
| 4 | the rebuild drill: one document, from Papra's bytes | — |
| 5 | delete the workers | **A1 done and restore proven** |
| 6 | open the listener: `papra-suite mcp --enable`, `mcp-token --create --label <device> --org-id …` (or `--all-buckets`), `--allow-nonloopback` only if A2 says the Host survives the proxy | **A2 done**, and `check` must exit 0 inside the container's environment |

`papra-suite check` exits **2** when the configuration cannot run as written — including "listener
enabled but it would be refused" — so a `check && restart` chain that skips Step 0b stops on purpose.
That is intended; run Step 0b rather than removing the `&&`.

Between every step: `papra-suite check` and `papra-suite ledger --status`, output pasted into the log,
with the exit code.

---

## Periodic, on the dev machine only: reset the scratch Kreuzakt index

Nothing deletes from `kreuzakt-data`, so the scratch index only grows. Measured on 2026-11-21: 1,325
rows after two days of suite runs (18 per run), **all of them suite synthetic**, and
`GET /api/documents?limit=1` vs `GET /api/search?q=rechnung` agreed that every row matches a generic
word — the synthetic PDFs share their body text. So any assertion that asks a non-unique question is
being answered by history. Two integration assertions had already been decided that way before
`RUN_TOKEN` made each run's marker unique.

```bash
# From any directory. Takes ~4 s; the stack comes back healthy.
make stack-reset-kreuzakt
#   resetting project bridge-stack, compose file /…/docker-compose.test.yml
#   kreuzakt index rows after reset: 0
```

Before it, both numbers are worth reading, because they are the reason: `total` from
`/api/documents?limit=1`, and `total` from a search for one word the fixtures use. Afterwards both
must be 0, and the target fails if the first is not.

**Why the target verifies instead of trusting its own exit code.** `docker compose -p <project>
-f <file> down -v` **exits 0 and removes nothing** when `<file>` is not the path recorded in the
container's labels. Measured here on 2026-11-21: this stack had been started from a second checkout,
the reset printed nothing, returned 0 in 65 ms, and the volume was still there. The target therefore
reads the project *and* the compose path off the container (`com.docker.compose.project`,
`…project.config_files`) and then asks the index how many rows it holds.

**What this is not.** It is not a rebuild and it needs no `ledger --reindex-all` and no fresh
`state.db`: every integration test builds its own `Store(tmp_path / "state.db")` and there is no
`state.db` anywhere on this host (searched), so nothing on disk is bound to those Kreuzakt ids. That
pair of steps belongs to **production**, where the ledger really is bound to the index — a wiped
production `/data` without a generation bump leaves the ledger pointing at ids that name nothing.
That is Step 4 of the cutover, with its own procedure.

**Also measured, so a future run does not rediscover it:** `docker compose -p bridge-stack …
up -d --wait` without a service name tries to start Papra and GreenMail under that project too, and
GreenMail fails on a port the real stack already holds — leaving two containers in `Created`. The
target scopes the `up` to `kreuzakt`, which is idempotent (0.6 s when nothing changed).

---

## If something goes wrong

- **A delivery looks wrong.** `index_content_delivery` off, restart. Text already written stays
  written — that is what A1 is for.
- **Search misses something.** `papra-suite ledger --status`, then `check`: `stale`,
  `cleanup-pending`, `skipped`, `refused=` each name a different failure. Do not "repair" by re-running
  with a different flag.
- **A refusal you disagree with.** `check`'s `content shrink:` line ends with the document it refused,
  so the first thing you look at is a document, not a statistic.
- **Anything in Phase B that will not go green with a mutation.** The test is wrong, not the code. Stop
  and say so rather than committing a green suite that cannot fail.
