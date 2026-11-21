# Review of `996ada6..a7138e2` — findings, triage, and what to do before cutover

Reviewed range: `996ada6..a7138e2` — 7 commits, 23 files, +1,963/−78 — in
`.worktrees/kreuzakt-index-bridge`, branch `kreuzakt-index-bridge`.
Date: 2026-11-20. Six review lanes — fence correctness, the HTTP/`check` operational surface, the
content write-path map, a hostile audit of the new tests, and a simplification survey. Every finding
below was re-checked by the controller against a clean checkout of `a7138e2`, and each is labelled
with how firmly it is held:

- **reproduced** — the controller ran it and saw the behaviour, or the code line is quoted and the
  consequence follows from the quoted lines.
- **code-supported, trigger unresolved** — the code is as described; no reachable production trigger
  was demonstrated.
- **reported, not verified** — a lane asserted it and the controller did not confirm it.

Nothing here is fixed yet. This document is the handover. The recommendation is that the fixes land
in a fresh session on an isolated checkout with one writer, not on top of a tree that reviewers are
reading. The same rules that govern the code fixes govern this file: prose edits are made by hand,
one site at a time, never with a bulk rewrapper.

## Gates, re-run on an immutable checkout

The 19:15 gates were run in the shared worktree while another lane was mutating
`papra_suite/indexing.py`; they do not count as validation of `a7138e2`. Re-run in a detached
checkout of exactly `a7138e2` (`git status --porcelain` empty, `indexing.py` byte-identical to the
`a7138e2` blob):

| gate | result |
|---|---|
| `ruff check .` | All checks passed |
| `pytest -m "not integration"` | **1,618 passed**, 52 deselected, exit 0 |
| `PAPRA_REQUIRE_STACK=1 pytest tests/integration` | **52 passed**, exit 0 |

One note worth keeping: a bare `pytest` collects `tests/integration/test_mail_ingestion.py`, which
sends mail to and deletes mail from the **operator's real Yahoo mailbox**. Two of those tests failed
on the first, unfiltered run and passed on the declared gate's run minutes later — the failure mode
is a racing suite touching the same mailbox, not a code defect. The house gates are `-m "not
integration"` and `PAPRA_REQUIRE_STACK=1 pytest tests/integration`; running plain `pytest` in this
repo is not a neutral act.

## Method failure, recorded because it contaminated two lanes

Two lanes (`fence correctness`, `operational surface`) each found the working tree dirty and
changing under them, and both correctly refused to review a moving file and switched to a pinned
checkout. The cause was the `test audit` lane mutating `papra_suite/indexing.py` for mutation
testing while other lanes were reading the same path. Consequences:

- Their "the tree is dirty" evidence is real and should not be read as a defect in the reviewed
  commits.
- Any claim of the form "I ran the suite and N tests failed" from that window is void; the clean
  gates above replace them.
- Mutation testing must run in a **shadow copy or disposable worktree with one writer**, never in a
  tree another agent may read. The `cp` snapshot + `cmp` discipline restores bytes; it cannot
  promise a concurrent reader never saw a mutated file.

---

# Findings, ordered by what they can cost

## F1 — the other content writer is ungated **reproduced** (code) / **default config**

`papra_suite/pipeline.py:250-251`:

```python
    markdown = assemble_markdown(page_markdowns)
    await papra.update_document(job.papra_org_id, job.document_id, content=markdown)
```

Verified by the controller:

- `run_ocr_job(papra, ocr_llm, job, *, config)` at `pipeline.py:207` takes **no `store`**, so it
  cannot read the handover flag. `grep -n 'settings_flag("index_content_delivery")' pipeline.py`
  returns only `:376`, `:381`, `:1150` — startup and enqueue sites, never the write.
- Its guards are `:218` (bytes too large) and `:232` (no pages). `worker_loop` is
  claim → handler → finish with no settings check.
- Three lines below, `run_title_job` refuses its claim: `pipeline.py:311`
  `if store.settings_flag("index_metadata_delivery"):` → log, return, row ends `done` so the drain
  the handover asks for still reaches zero. **The content side has no twin of that.**
- `assemble_markdown` is `"\n\n".join(page_markdowns)` (`ocr.py:58`). A vision endpoint returning
  `200` with `content: ""` and `finish_reason: "stop"` yields `"\n\n"`, which is truthy and reaches
  the PATCH — and the job is marked `done`. This is the same shape as the `limit <= 0` wipe this
  branch already fixed.

In the **default** configuration (`PAPRA_LEGACY_WORKERS=true`, delivery flags off) this worker *is*
the content writer, and it has neither the emptiness guard, the shrink gate, the generation fence,
nor the refuser counter that `deliver_content` has.

Fix shape: pass `store` in; mirror `run_title_job`'s claim-time refusal; and refuse
`indexing.extraction_is_empty(markdown)` before the PATCH. Because OCR contains awaits, a claim-time
check alone does not cover a job that starts before the handover and PATCHes after it — re-check
ownership immediately before the PATCH as well, and make sure a skipped job is not then treated as a
successful extraction by whatever follows it.

## F2 — the gate's baseline reads "Papra did not tell me" as "Papra holds nothing" **code-supported, trigger unresolved**

`papra_suite/indexing.py:575`:

```python
    papra_content = current.get("content") or ""
```

and `:517-520`:

```python
    if not held.strip():
        # Nothing to lose. This is also what keeps `fill_only` useful: a blank column is the case
        # the whole feature exists to fill.
        return None
```

An absent `content` key, a `null`, and a genuinely empty string all collapse to `""`, and `""` is
defined as "nothing to lose", so the gate opens. If a Papra response ever stops carrying `content`,
every diverged reference is "repaired" by overwriting text we never read, with a receipt and a green
`repaired` counter. Three lines away the missing `originalSha256Hash` is read the opposite way on
purpose (`:493-503`, "the absence of a discriminator must not open the gate").

Grep result: no test hands `deliver_content` a Papra record without a `content` key
(`tests/test_content_delivery.py` only ever *assigns* `fake_papra.document["content"]`).

Before changing it, settle the contract deliberately: `null`/absent may legitimately mean
"not extracted yet", which is exactly the case the feature exists to fill — so the fix is not
"refuse everything missing". Distinguish *absent or wrong-typed* (unreadable → no PATCH, no
receipt) from *present and empty* (fillable), and pin each with its own test. The pinned-container
behaviour is asserted only by integration tests, so the trigger is unresolved on purpose.

## F3 — `_apply_mark` decides from a stale snapshot **reproduced** (code, by controller)

`papra_suite/indexing.py:2156-2164`, verified ordering:

```
2156  kreuzakt_id, remaining, marked_generation = store.ledger_mark_deleted(...)
2158  if ref.kreuzakt_id is None:        ← snapshot read at :2593, before up to 20 Papra awaits
2164      return "unbound"
2196  store.ledger_unbind(               ← not reached on the path above
```

The transaction was changed in the previous commit precisely so the caller would not have to trust
its own arithmetic, and this caller still trusts its own stale snapshot. Reachable end state:
`deleted_at` set, `kreuzakt_id` bound, `cleanup_state='none'` — a Kreuzakt document for a document
the user deleted, excluded from `ledger_needs_index`, `ledger_cleanup_due` and `ledger_resolve`, and
counted by nothing. Blast radius is an upstream orphan plus counters that do not add up, not a leak
to the user, which is why it is F3 and not F1.

Fix: branch on the returned triple (`kreuzakt_id > 0 and remaining == 0` → queue; `> 0` → unbind)
and use `ref.kreuzakt_id` only to choose the log line. Test the case where the row is unbound in the
snapshot and bound by the time the mark runs, and assert the *disposition* (cleanup debt exists, then
the delete happens), not just the returned label.

## F4 — the metadata write path performs no generation comparison **code-supported**

```python
async def deliver_metadata(papra, store: Store, ref: LedgerRef, kz_doc: KzDocument, *,
                           fields=None, force: bool = False, dry_run: bool = False)
```

(`indexing.py:850-852`) — no `generation` parameter, and nothing on this path compares the epoch
`kz_doc` came from against the live one before `:997` PATCHes into Papra. (Not "cannot be fenced": it
could be given exactly the re-read `deliver_content` has. The finding is that no evidence-generation
comparison exists here today.) The whole-corpus
`metadata` walk does one Kreuzakt GET per reference (`metadata_cli.py:333`) before writing at
`:340`, so the window is minutes wide, and `bump_generation` is designed to be called from another
process.

Today a `content` write in the same pass usually raises first, which protects the column *by
ordering* — not a fence, and not documented as load-bearing. In the interim state the runbook
documents (`PAPRA_INDEX_METADATA_DELIVERY=true` with content delivery off), there is **no epoch fence
anywhere on the write path**. Wrong titles, dates and notes also corrupt the ownership bookkeeping
that protects genuine renames, so "it is only metadata" is not a mitigating factor: Papra is the
system of record. Fix before the metadata-only phase is used.

Carry the generation that belongs to the fetched document and refuse before the PATCH; do not fetch
a fresh generation later and stamp old evidence with it. Cover both the worker and the CLI caller,
and stop the CLI walk when the epoch moves (it already stops when a gate closes).

## F5 — the fence guarantee is narrower than its prose **reported, not verified** (wording)

`deliver_content`'s comment and the review both rest on "no `await` between the generation re-read
and the PATCH". Controller-verified: `store.py:650` opens the connection with
`check_same_thread=False` and `:663` runs `PRAGMA journal_mode=WAL`. So the property is *one event
loop cannot interleave here* — it is **not** cross-process atomicity: another process can commit
between the read and the write, and the HTTP PATCH is itself a network wait whose outcome the fence
cannot see. The fences narrow the window a great deal and are the right design; the comments should
say what they actually guarantee, in the same voice as the "pre-filter"/"last-sync-point" wording
that this branch already uses well.

## F6 — `check` does not keep its newly written exit-code contract **reproduced** (measured by a lane; code confirmed by controller)

`README.md:967`: "**Exit code: 0 or 2, and 2 means the configuration cannot run as written** … where
the payload is still complete and parseable."

| case | observed |
|---|---|
| `state.db` is not a database | exit **1**, 0 B stdout, `sqlite3.DatabaseError` traceback |
| same, `--json` | exit **1**, 0 B stdout |
| `DATA_DIR` read-only | exit **1**, 0 B stdout, `unable to open database file` |
| missing `PAPRA_BASE_URL`, `--json` | exit 2, stdout **empty**, message on stderr |

Controller confirmed the code: `__main__.py:767-778` opens the store and calls `migrate()` with no
`sqlite3.Error`/`OSError` handler, and `:748-750` returns 2 for `ConfigError` without printing a
payload. Every case is non-zero, so `check && <next>` still stops — the gate is not defeated. But a
`check` that stack-traces exactly when the store is sick undermines the gate this branch made
load-bearing, and `check --json | jq` on a config error gets a parse error rather than a document.

Decide the contract, then make code and README agree on it. Two defensible shapes: catch the store
and config failures and emit the named line plus a complete `--json` payload at exit 2; or keep the
code and write the sentence as "0 when it passes, 2 for a configuration refusal, non-zero
otherwise — stdout may be empty". Do not wrap broadly enough to disguise a programming defect as a
configuration problem.

## F7 — the downgrade redirect was narrowed, not removed **reproduced** (controller's own probe)

Measured on `app_for(store)` at `a7138e2` with redirects not followed
(`app.router.redirect_slashes` is `True`):

```
GET  /mcp/     -> 401  Location=None
POST /mcp/     -> 400  Location=None
GET  /mcp//    -> 307  Location='http://127.0.0.1:8765/mcp'
GET  /mcp///   -> 307  Location='http://127.0.0.1:8765/mcp'
POST /mcp//    -> 400  Location=None
```

So `/mcp/` is fixed and the doubled-slash spellings still receive a scheme-dependent absolute
redirect. Bounded severity: same endpoint, no token in the URL, authentication still required.
Unresolved disagreement: the `operational surface` lane measured `POST /mcp//` → **307** where the
controller measured **400**; both agree on the GET cases and on the remedy.

Fix: keep `TrailingSlashMiddleware` (it is what makes `/mcp/` keep working) **and** set
`app.router.redirect_slashes = False`, so nothing on that path space emits a `Location` at all;
extend `test_the_trailing_slash_never_becomes_a_downgrade_redirect` with `/mcp//`; re-verify the
authenticated `initialize` handshake on both supported spellings. Do not claim `root_path` mount
support — this build is one absolute path on a loopback bind, and a mounted deployment is not a
supported topology here.

## F8 — two measurements in the new prose are wrong **reproduced** (controller's own error)

1. `tests/test_mcp_redirect_scheme.py` docstring (and `mcp_server.py:988-990`): that "`GET /mcp/`
   answered **307**" while `POST /mcp/` reached the handler, and the test comment repeating it.
   A lane measured at the base commit `996ada6` and got **307 for POST as well**, and says
   `starlette/routing.py` `redirect_slashes` never inspects the method. The *decision* stands on its
   own — rewriting `/mcp/` keeps that spelling working where disabling the redirect alone would
   404 it, and it needs no proxy header — but the stated premise must go, because this commit series
   (`a7138e2`) exists precisely to retract claims that outran their evidence. Note honestly that the
   controller did not re-measure the base-commit POST case personally; the lane's log is the source.
2. `README.md:967-973`, see F6.

## F9 — README prose that the schema and the CLI cannot honour **reproduced** (controller, `a7138e2`)

`README.md:1015-1016`, added by this range:

> `papra-suite ledger --status` prints the count, and the rows carry their own explanation.

The first half is true — `ledger_cli.py:535` prints `cleanup skipped: N`, and its neighbour at
`:536-537` even names the remedy for `failed`. The second half is not: `index_ledger`'s cleanup
columns are `cleanup_state / kreuzakt_id / generation / attempts / next_at`, there is no reason
column, and the skip reason goes only to `logger.info`. A `skipped` count points at a log grep, not
at a row. Either give the row a reason or point the sentence at the log line.

Also in this group: `cleanup_skipped` appears in README **once**, inside the `check --json` sample
(`:131`) — the prose section that defines the other cleanup states never names it — and the `--json`
Sample omits `content_shrink` and `index_target` although `:144` promises "Every number in it is the
number the text lines print".

One correction to a lane finding, so it is not chased: the hand-edit hazard *is* documented
(`README.md:922`, "Editing the row by hand beside a running `serve` instead … opens both writers for
the life of that process"). Only the reason column is missing.

And a correction to my own first draft, which repeated the lane's mistake instead of catching it: my
rebuttal said the phrase was "not in the tree". It is, at `README.md:1016` of `a7138e2`. What I
actually grepped was the **main checkout**, which sits on another branch (`simplify-ingest`) and does
not contain this branch's README at all; the `/tmp` review copy, re-grepped with the identical
command, finds the line. Two rules come out of this: a grep must name the revision it read, and when
a lane contradicts something I believe the tree says, the first move is to re-run the lane's command
verbatim rather than to write a correction from memory.

## F10 — minor / hygiene (listed, not argued individually)

- `record_shrink_refusal` (`store.py:787-792`) is a SELECT-then-UPDATE without `BEGIN IMMEDIATE`,
  which the file itself warns about at `store.py:2410-2416`; two processes can both write `N+1`. A
  corrupt row reads as `0` here and `-1` in `check`. **reported, not verified.**
- `:2837-2838` `generation=ref.cleanup_generation if ref.cleanup_generation is not None else current`
  — the `else` is unreachable after the fence at `:2787-2788`; it implies the fence and the unbind
  could disagree. **code-supported.**
- `_index_lacks_document` sits between the mark and `ledger_queue_cleanup`, so a rebuild in that GET
  still queues `id from epoch N` stamped `N`, which `run_cleanup`'s fence then files as terminal
  `skipped`. The previous commit narrowed this from a whole pass to one GET; the comment should say
  the window is narrowed rather than closed. **code-supported.**
- `_require_documents_since` validates a stripped copy and forwards the raw value
  (`kreuzakt_client.py:728-745`, `:800`, `:692`), so `' 2026-11-17'` reaches the wire padded. Latent
  (the only caller strips). Return the stripped value. **reported, not verified.**
- `verify_once` reads the generation once per pass, so after a mid-pass rebuild the rest of the walk
  reports `scanned`/`diverged` for a dead epoch; writes are still fenced, but the pass report lies.
  **code-supported.**
- `raw_path` is invented when the client sent none, contradicting the middleware's own docstring.
  **reproduced** (a lane measured it; the code at `mcp_server.py:1014-1017` is unambiguous).
- Non-`http` scopes skip the Host/Origin guard while the rewriter still touches them; nothing is
  reachable because the app has one HTTP route. Worth one line recording it as a decision.
- Comment/docstring rot left in the new code: `store.py:2004-2010` documents a two-tuple for a
  function returning three (`:1993`), `indexing.py:2166` repeats `(-1, -1)`, and
  `indexing.py:1229-1230` says "any of the four callers" where two exist. **code-supported.**
- Hand-edited shrink rows are re-seeded from env at every `serve` (`pipeline.py:627-628`); one
  README sentence closes it. **code-supported.**

---

# What the range got right

Verified by two independent lanes and by the controller, so it survives the process failure above:

- `run_cleanup` re-reads the epoch **after** the Papra await and **immediately before**
  `ledger_resolve` → `delete_document`, and resolves with the *refreshed* ref so the resolve and the
  fence cannot describe two epochs. The test reproduces the real interleaving.
- `deliver_content`'s fence is the last synchronous step before the PATCH, and the commit's diagnosis
  (the receipt was fenced, the write wasn't — the worse ordering) is the right one.
- `ledger_mark_deleted` answering `(id, remaining, generation)` from inside its own
  `BEGIN IMMEDIATE` is the correct coherence fix, and `bump_generation` taking
  `MAX(cleanup_generation)` means a queued intent can never coincidentally match a *new* epoch.
- `cleanup_skipped` is plumbed all the way through (`LEDGER_STAT_KEYS`, `ledger_stats`, `check`'s
  text line, `check --json`, `BucketStatus`, `ledger --status`) and pins a terminal state that was
  invisible to both existing counters.
- The shrink gate measures against Papra's **current** text from a fresh GET, never `delivered_sha`;
  the ratio boundary is pinned in both directions; a missing hash discriminator reads fail-closed and
  its inverse is caught by exactly the test that names it; and opening the gate at its call site is
  caught 36 ways (both measured by the controller, see the addendum).
- `check` opens no socket, and the MCP listener serves exactly one route with the Host/Origin
  judgement ahead of authentication on every spelling probed (`/mcp//`, `/MCP`, `%6dcp`, `//mcp`,
  `/./mcp`, Origin-only, null Origin, `root_path` mount): nothing reaches a tool handler without a
  token.

# Recommended order of work

Safety before hygiene, and nothing that changes a destructive path lands without its test:

1. **F1, F2, T1** — the two ways Papra's text is lost, one of them in the default configuration, plus
   the missing coverage on the gate that is supposed to catch them. Gate: unit + integration green,
   plus a test that a skipped legacy job is not recorded as an extraction, plus the `fill_only`
   assertion that survives deleting the branch.
2. **F3** — counters that add up and no upstream orphan. Cheap, self-contained.
3. **F4** — before the metadata-only phase of the handover is ever used.
4. **F5, F7, F8, F9, T2, T3** — the claims. Same rules as `a7138e2`: change the code where the doc was
   right, the doc where the code is right, and say what is *not* guaranteed. **S1, S2, S5, S6, S7, S8**
   belong in the same pass: they are the same defect class, and S2 in particular is a commit message
   that overstates its own diff. Every one of these must be written from a re-run experiment, not from
   reasoning about the code — T2 is what happens when they are not.
5. **F10**, **S3**, **S4**, **S9** — only while touching the same file for 1-4.

---

# Simplification survey (lane 5): what to take, what to refuse

The fifth lane was asked to propose, not to fix. Its list is folded in here because several rows are
not cosmetics — three are documentation that is false about its own file, and two are silent-failure
modes. Verdicts below are the controller's, after re-reading each cited line; the lane's own
top-five is at the end with my disagreement on one item.

## Take (all trivial unless stated)

| # | `file:line` @ `a7138e2` | what is wrong | do this |
|---|---|---|---|
| S1 | `mcp_tools.py:104-108` | A `#:` block orphaned by this range: it documents `_SINCE_FORM`, which no longer exists (`grep -c _SINCE_FORM` on the committed file → 0), sits above `class IndexUnavailable`, and claims "copied from `kreuzakt_client`'s own validator" and "matched with `fullmatch` **below**" — the function is `is_document_watermark` in another module now | delete the five comment lines; the surviving facts live at `kreuzakt_client.py:729-742` |
| S2 | `mcp_server.py:117-121, 125-128, 130-135`; `mcp_tokens.py:91-94` | **damage from my own repair commit `3b923e8`**: it rejoined the sentences but left a blank line between each `#:` block and its constant, while the neighbours it was supposed to match (`mcp_server.py:108-110`, `:112-115`; `mcp_tokens.py:86-89`) are attached. A `#:` separated by a blank line is no longer the constant's doc-comment — the exact property that commit claims to have protected | delete the four blank lines |
| S3 | `__main__.py:555`, `:573` | `facts.get("mcp")` and `getattr(config, "kreuzakt_url_from_env", False)` in the gate whose entire purpose is to stop `check` reporting success. `mcp` is set unconditionally by `_check_facts` and `:802` already indexes it directly; the config field is a non-optional dataclass field. A rename today yields exit 0 and a line that misreads the fallback as the operator's choice, with the tests still green because they set what they read | `facts["mcp"]["state"]` and `config.kreuzakt_url_from_env` |
| S4 | `__main__.py:526-528` | `if … last.get("papra_document_id")` then indexes `last['papra_org_id']` — guards the field it tests, not the one it uses. A row with one key and not the other makes `check` traceback, in the group that documents hand-edited rows as its reason for existing | `last.get("papra_org_id")` |
| S5 | `store.py:2517-2526`, `README.md:1011-1015` | The one definition site that four surfaces defer to lists 2 of the **6** reasons `cleanup_state='skipped'` is written (`indexing.py:2745, 2750, 2755, 2763, 2789, 2798`). So `README:1015`'s "read the reasons" is doubly wrong — the reason is also only in `logger.info` (`store.py:2703`), never in the row | replace the enumeration with "every intent the cleanup pass voided rather than performed; the reason is in the log line `cleanup skipped papra=<org>/<doc>`" — fewer words than the list, and it cannot go stale when a seventh reason appears. If the reason should be queryable, that is a `cleanup_reason` column: **new schema, an operator decision, not a cleanup** |
| S6 | `__main__.py:287`, `:294` vs `:322-323` | `_index_line`'s doc-comment still says "the two numbers" and lists two bullets; the line prints three since this range added `skipped` | "three numbers" plus a bullet giving the one fact the renderer owns, pointing at `ledger_stats` for the rest — done together with S5 so the explanation lives once |
| S7 | `README.md:1017-1019` | "the question is *what would this build do to my text*" — but `_content_shrink_facts` reads the **store** (`:491-514`) while the neighbouring `content writer:` line reads config (`:661-662`). On a data dir where `serve` has not run, `PAPRA_CONTENT_SHRINK_POLICY=allow check` prints `policy=refuse`. The code is deliberately store-first and well argued at `:493-501`; the sentence is the wrong one | say what the line reads: "the mode in force in the `settings` table, i.e. what a running writer obeys — `serve` rewrites it from the environment at every start" |
| S8 | `README.md:125-142` | the `--json` sample omits `content_shrink` and `index_target`, though `:947` sends operators to `content_shrink` in `--json` and `:144` promises the sample matches the text lines. Also undocumented: `-1` for a non-numeric refusals row, `{"unparseable": …}` for a non-JSON `last` | add both groups and one sentence on the sentinels (this is the same row as F9) |
| S9 | `config.py:244`, `:268`; `indexing.py:471`, `:499`, `:606`, `:531`; `__main__.py:783-784`; `kreuzakt_client.py:754-756` | wrap artefacts from `a290d19`/`226bfa0`/`2439ae4` that `3b923e8` did not reach — a line containing only `the`, `row is`, `when it`, `# a`, prose ending on the closing quotes, three consecutive blank lines | rejoin word-for-word in one mechanical commit of the same kind as `3b923e8`. **Not** with a bulk tool: by hand, one site at a time, gates between |

## Take only if the file is open anyway

- **P2** (small) — the shrink vocabulary exists in three places that must agree: `config.py:482-484`
  (`_choice_env(..., ("refuse","fill_only","allow"))`, default `0.5`), `indexing.py:383-387` (the
  constants, `SHRINK_POLICIES`, `DEFAULT_SHRINK_RATIO = 0.5`), `tests/test_config.py:705-707` (the
  same three words hardcoded). Add a fourth mode to `SHRINK_POLICIES` and `load_config` refuses it at
  startup while the writer would honour it, and the test still passes. Home: `store.py`, which already
  owns the four `CONTENT_SHRINK_*_SETTING` keys and is stdlib-only, so `config` does not acquire
  `httpx`. This is the only duplication in the range that can change behaviour rather than drift.
- **P6** — `shrink_policy(store)` is read inside `_shrink_refusal_reason` and again at `:615` when
  recording, so a `serve` restart or a hand-edit between the reads records the refusal under a policy
  that did not decide it. Read once in `deliver_content`, pass `policy=`/`ratio=` in, and the helper
  becomes pure. Two round-trips instead of three, and the recorded policy is by construction the
  deciding one.
- **P12** — `get_then_rebuild`, the 6-line mid-await rebuild harness, three near-identical copies
  (`test_content_delivery.py:648-656`, `:680-688`; `test_deletion_propagation.py:547-555`). Worth
  extracting because it is *logic* whose signature must move in lockstep, not fixture data — but three
  copies that were reviewed together are not urgent.
- **P11** — `tests/test_mcp_redirect_scheme.py` uses `MCP_PATH` in some places and `"/mcp/"` in
  others, so if the SDK ever moves the endpoint the test named in `MCP_PATH`'s comment passes
  vacuously on a 404 (the module still fails elsewhere, via `:83`).
- **P13**, **P14** — `_seed_deletion_stamp` is now a special case of `_seed_settings` one screen
  away; `record_shrink_refusal` returns a total no caller reads while the test re-reads the row.

## Refused, with the reason that matters

- **Do not** delete `contacted: False` because it is a constant field — it is the `--json` twin of a
  prose assertion, and a watch loop asserts on it (`tests/test_check_json.py:248`).
- **Do not** make `check` fall back to config for the shrink line (that would put two sources of
  truth in one line and break the property `:493-501` argues for). The prose is the bug, S7.
- **Do not** shorten `_check_exit_code`'s 22-line doc-comment for its 3 lines of code: it records the
  measured `check && restart` incident and the env-vs-settings scope limit, which is what an operator
  needs before trusting the gate.
- **Do not** merge `TrailingSlashMiddleware` into `HostOriginFirstMiddleware`, and do not drop
  `"websocket"` from its scope test: two 8-line middlewares beat one with a mode flag, and the
  alternative is an un-canonicalised path reaching the app.
- **Do not** rename `SKIPPED_SHRINK = "shrink-refused"` — the string never reaches an operator, and
  it would touch 9 assertions for a naming worry nobody can observe.
- **Do not** replace `_DOCUMENTS_SINCE` + the format loop with bare `strptime`: `strptime("%Y-%m-%d")`
  accepts `2026-1-4`, and the regex is the only thing enforcing the two shapes Kreuzakt filters on.
- **Do not** delete `if limit <= 0` in `pipeline.py` because `load_config` now validates
  `OCR_MAX_PAGES` — `tests/test_workers.py:152-177` reaches that function with
  `dataclasses.replace`, so the config layer is not the only producer of the value. This is the
  correct kind of redundancy, and it guards `update_document(content='')`.
- **Keep both** copies of the `cleanup_state='skipped'` predicate (`LEDGER_STAT_KEYS` and the SQL
  `SUM(CASE …)`): one is the row→dict projection, the other the computation, a mismatch raises
  `KeyError` on first call, and merging them would put SQL in a data table.

## The lane's top five, and where I disagree

Its order was P1, P8, P9, P2, P6 (= S1, S3, S4, P2, P6). I agree on all five and put **S2 first**,
which its ranking left in the prose pile: `3b923e8` is a commit that claims to restore doc-comment
attachment and does not, so its message and its diff disagree. A commit whose message overstates its
diff is the failure mode this branch has now been opened for three times.

## Method note on this lane

It cites `git show a7138e2:<path>` rather than the live tree, which is why its line numbers survived
the concurrent mutations; it also refused to assert dead code without a grep, and reported
"not checked" where it had not checked.


## Addendum: the same review, run as a mutation

A lane mutated `if not same_bytes:` → `if False:` and recorded **13 failures**; the test-audit lane
later measured **1** for the same edit, and the controller settled it: **1 failure**
(`test_replaced_bytes_may_legitimately_carry_shorter_text`; `1 failed, 1617 passed, 52 deselected`).
The 13 belongs to a different mutant — neutralising the gate at its call site. The controller ran
that one too (`refusal = _shrink_refusal_reason(...)` → `refusal = None`) and got **36 failures**,
because `refusal = None` also skips the `record_shrink_refusal` call that three of those tests
observe, so it is a wider mutation than "the gate says yes".

Both numbers are worth keeping for what they say about the gate: one narrowly-targeted mutant is
caught by exactly the test whose name describes it, and any mutation that opens the gate at all is
caught many times over. The lane whose count was wrong is the one that also caught the controller's
two errors, which is the argument for measuring rather than remembering.

The process lesson stands separately. Two lanes refused to review a moving tree and switched to a
pinned checkout, and one lane had to write a measurement-integrity notice into its own report because
the file under audit changed under it. A reviewer that notices is lucky; the fix is a tree with one
writer, and `cp`-restore discipline was never enough to give two agents a consistent view.

---

# The test audit (lane 6): which claims about the tests survive mutation

This lane ran every mutation the commit messages claim, and several they do not. It also caught the
controller red-handed twice and said so, which is the reason its findings are worth the weight they
carry. Its method note is the right one: it re-measured with `-m "not integration"` after noticing
that bare `pytest tests/` silently includes the integration suite and inflates counts — the same trap
this session fell into at 19:15.

## T1 — `fill_only` has no behavioural coverage at all **reproduced, by controller mutation**

The controller deleted the whole `SHRINK_POLICY_FILL_ONLY` branch from `_shrink_refusal_reason`
(`indexing.py:521-523`) in a shadow copy of the tree and ran the gate:

```
1618 passed, 52 deselected in 38.67s
```

Green. **The suite cannot tell `fill_only` from `refuse`.** The reason is arithmetic, and it is in
`tests/test_content_delivery.py:491`:

```python
    assert await deliver(store, fake_papra, "better text that is longer than what papra holds "
                                            * 20) == SKIPPED_SHRINK
```

That literal is 980 characters; `held=FULL_TEXT` is 5,600 (`:402`); the refuse threshold is
`0.5 × 5600 = 2800`. So the text is one sixth of what Papra holds — the comment "longer than what
papra holds" is false by a factor of six, and plain `refuse` refuses it too. The second half
(`held=""` → `delivered`) is policy-agnostic as well, because the `not held.strip()` guard at
`:517` returns `None` for every policy. So a mode that is documented in `config.py`, validated by
`_choice_env`, seeded into `settings`, and printed by `check` is entirely unpinned in behaviour.

Fix: `held=DEGRADED_TEXT` (560, already defined at `:401`) with `new=FULL_TEXT` (5,600) under
`fill_only` → assert `SKIPPED_SHRINK`, no PATCH, column unchanged. `refuse` would *deliver* that pair
(5,600 ≥ 280), so the assertion discriminates.

**Acceptance criterion for whoever implements it:** the new test must **fail** when the
`SHRINK_POLICY_FILL_ONLY` branch is deleted — the mutant that is green today — and pass on the
unmodified implementation. The run above demonstrates the gap; it does not validate the replacement
test, which has not been written or run.

## T2 — my own retraction was a second-order error **reproduced, by controller**

`a7138e2` says of the candidate-walk spy: "Five rows under `MAX_DELETIONS_PER_PASS = 20` is inside one
page, so a walk that stopped after page 1 would still mark all five and pass every count assertion
here." The test monkeypatches `VERIFY_PAGE_SIZE = 2` at `:1140` and its own comment at `:1155` reads
"five rows, three pages of two". Five rows are not inside one page, and stopping after page 1 fails
`assert result.refs_marked == len(ids)` — measured by the lane as `assert 2 == 5`.

The original claim (in `be8d521`) was wrong; `a7138e2` replaced it with a different wrong claim,
generated from reasoning about the pass-level cap instead of reading the test's own monkeypatch. The
correct statement is narrower and was also measured: with `after = (page[0] …)` instead of
`page[-1]` — a cursor that advances *wrongly* rather than not at all — every count passes and only
the cursor list fails. So the spy is load-bearing, but for the third case neither version names.

The lesson is not "the spy is fine". It is that a retraction written without re-running the
experiment is as likely to be wrong as the first claim, and this branch now has three instances of
prose that was reasoned about rather than measured.

## T3 — claims I should not have repeated **reproduced, by controller**

| claim | reality |
|---|---|
| `tests/test_store_ledger.py:1250`: "the three cleanup counters are a partition of the intents" | `store.py:2565-2566` is `SUM(CASE WHEN cleanup_state IN ('pending','failed') …)`, so `failed` is a **subset**; the test's own numbers `(2, 1, 1)` sum to 4 from 3 intents, and the comment 16 lines below says exactly that. The assertions are good; the word "partition" is wrong |
| `tests/test_content_delivery.py:1087`: replacing the enclosing condition with `if False` fails "on both halves" in one run | neither reading does, and the two readings fail differently. **Inner** (`if ref.delivered_sha != sha:`): the call still returns `SKIPPED_CURRENT`, so the test gets past `:1099` and fails later on the receipt SHA (`assert None == sha(...)`). **Outer** (`if sha == sha_of(papra_content):`): the outcome is no longer `SKIPPED_CURRENT`, so it fails *at* `:1099` and never reaches the PATCH assertion. Each mutant is caught; no single mutation shows both halves |
| `tests/test_content_delivery.py:575-590`: ratio `3` "refuses every delivery including the first onto a blank column" | the `not held.strip()` guard at `:517` short-circuits before the threshold, so an absurd ratio never refuses onto a blank column — verified by the lane by loading `3` directly |
| `tests/test_content_delivery.py:1103`: `assert after.delivered_generation == store.get_generation()` | measured `1` before the call and `1` after, and `:1097` passes that same value in — so under the delivery-fence mutants tested, this assertion does not discriminate; the neighbouring SHA and patch-count assertions do. Drop it or compare against a generation that differs from the row's stamp |
| commit `226bfa0`: "`shrink_store` asserts `isinstance(fake_kz, FakeKreuzakt)` so the mistake cannot return silently" | the fence test added *inside this range* takes `fake_papra, monkeypatch` and not `fake_kz`, so `indexed(store, fake_kz)` at `:644` resolves to the module-level *function*. `isinstance(..., FakeKreuzakt)` is `False`. Latent, not wrong-green today, but the eradication claim is false and the trap is live |
| `a290d19`: "29 new tests, all red first" | 29 is the right count; "all red" is not — reverting the parsers to their pre-fix forms leaves 9 green (the four `test_one_is_accepted_where_zero_is_not` cases and the leap-day case). Legitimate characterisation tests, wrongly labelled |
| two refusal counts ("12", "13") | measured 13 and 15 by the lane's mutants — understated, which is the safe direction, recorded only because they are not reproducible from the wording |

## What the audit could not fault

Every one of these was reproduced by the audit's own mutants, and the counts matched the commit
messages exactly (the controller spot-checked the two that matter most and both held): the middleware removal (4 of 5 new tests, the fifth builds the class on purpose),
the borrowed-convergence fence (1 test, alone), the keyset mutation character-for-character
(`['doc-000','doc-001'] == ['doc-002','doc-003']`), both cursor mutations for `verify_once` (2 tests,
one of them the pre-existing 150-row paging test), the ratio boundary (1, the boundary test), the
genration stamp (21), the delivery fence (2), the shared-`IndexFailed` swallow (1, alone), all three
config-parser mutations, and the **two-sided** exit-code pair — forcing `return 2` unconditionally
kills the disabled-listener and starts-fine tests, so exit 0 is pinned as hard as exit 2. Four paging
tests were separately confirmed to depend on page 2, not merely on a total.

Add T1 to the fix list at step 1 (it is the shrink gate's own coverage), and T2/T3 to step 4 with the
other claim fixes. T1 is the only one that changes what the suite can detect.

---

## Addendum (2026-11-21): the "unexplained" integration failure is explained

`test_the_keyless_index_title_is_our_upload_name_and_is_never_delivered` failed twice during the B2/B3
work and was recorded in those commit messages as *unexplained, not filed as a flake*. It has now been
reproduced on purpose, with the diagnostic assertions added at the time supplying the evidence, and the
second failure it dragged in names the same mechanism.

**What was measured.** Two failures in one integration run:

- `test_the_keyless_index_title_…`: `the index answered
  'papra-doc-vi7onwqctvjrqiaqziexk0qx-843e5fcd.pdf' … expected …
  'papra-doc-uksa6tdjgsxpdxtmuvfp5jnm-843e5fcd.pdf'`. The row it pointed at, `GET
  /api/documents/93`, answers `added_at` `2026-11-20T04:24:38.813Z` and `stored_filename`
  `843e5fcd620e_papra-doc-vi7onwqctvjrqiaqziexk0qx-843e5fcd.pdf` — a Papra document from an earlier
  run, in an index whose newest row that day was 1196.
- `test_one_reference_going_away_leaves_the_survivor_searchable`: `the survivor stopped being findable:
  936 hit(s) for the marker`. 936 is not a coincidence: the scratch index is never emptied between
  runs, and every run indexed a document containing the same fixed marker text.

**The two things that were actually wrong** are both in the harness, not in the bridge:

1. `search(TEXT_LAYER_MARKER)` used a literal, so the assertion asked about the marker *family*, which
   now has hundreds of rows, and reduced to "is our document on the returned page".
2. The synthetic documents' *text* was a module constant, so the only thing distinguishing one run's
   bytes from another's was a timestamp stamped by the PDF writer. Measured directly: identical text
   hashed the same in two processes started within one second (`8687c3f8…` twice) and differently when
   they were 4 s apart. A test suite cannot be correct on that basis.

**What is still not established**: why the two runs' bytes were equal often enough to bind row 93 at
all — the measurements above say they usually differ. It does not need to be resolved to fix the
harness, and the fix does not assume an answer.

**Fix** (see `tests/integration/conftest.py:RUN_TOKEN`): the run token goes into the *text*, the part
the harness controls; `PAPRA_IT_RUN_TOKEN` pins it to reproduce a run deliberately; the findability
assertion now asks for this run's marker and its message distinguishes "answer truncated, this is
accumulation" from "marker matched nothing else, the survivor is gone". Pinned by
`tests/test_live_suite_hygiene.py` — a literal marker makes every live test green again, so nothing
but that file can notice the regression.

**Operator decision this surfaces**: the scratch Kreuzakt index grows without bound because the daily
loop must not `down -v` the stack. That is fine for correctness and bad for the suite's assumptions.
Either the suite purges its own documents at teardown, or the scratch `/data` gets a periodic reset;
this round changed neither.

---

## Addendum (2026-11-21): F10's disposition, item by item

F10 was "listed, not argued individually", so each line was argued here only by re-running it against
the current tree. Two were already closed by earlier commits in this range, two were real and one of
those was worse than reported, and one report was wrong about how bad it was.

- **`record_shrink_refusal` lost update — real, fixed `0972a1b`.** Reproduced first: a second
  connection committed its refusal between the read and the write, and the method returned `1` and
  persisted `1` while the other process's refusal vanished. It is not "a counter a little low": that
  settings row is the only record that a shrink refusal happened at all. `BEGIN IMMEDIATE` now covers
  the read-modify-write, matching the file's own three precedents.
- **Unreachable `else` after the cleanup fence — real as a claim, fixed `c52be27`.** Behaviour did not
  change, and that was measured rather than argued: restoring the ternary with `else current + 1000`
  left all 1656 tests passing, so the branch is unexercised. The comment now says why the two operands
  are equal wherever the unbind happens.
- **`_index_lacks_document` window comment — already closed.** `indexing.py` says "Narrowed, not
  closed: this await is a window" and names the survivable end state. No change.
- **`_require_documents_since` forwards what it validated — real, and not latent, fixed `ca9b572`.**
  Measured on the pinned container (1235 rows, future cutoff): `since=2030-01-01` → 0 rows,
  `since=" 2030-01-01"` → **1235** rows, trailing space → 0. So a leading space is precisely the
  "re-read everything" answer this guard exists to refuse, and the asymmetry is not guessable from the
  shape. No shipped caller pads, which is the only reason it had not surfaced.
- **`verify_once` read the epoch once per pass — real, fixed `9e68db5`.** The report lying was the
  reported symptom; the sharper one is that an id from the destroyed index is answered by the *new*
  index about a different document, and the equality branch then writes a delivery receipt for a
  comparison that was never made against this document (the repair itself is fenced, and that test
  already existed). The epoch is re-read per reference and a moved epoch stops the pass with one ERROR
  line naming both epochs.
- **`raw_path` invented for a client that sent none — already closed by `dac2497`.** The rewriter
  touches the field only when it was present and held exactly `<path>/`.
- **Non-`http` scopes skip the Host/Origin guard — recorded as a decision.** The guard is a header
  check and `TrailingSlashMiddleware` forwards `websocket` scopes, so the pair needed a sentence.
  Measured on the built app: one route, a `starlette.routing.Route` on `/mcp`, no websocket route; the
  route set is pinned by `test_the_listener_serves_one_route_and_no_other`.
- **Comment and docstring rot — fixed across `c52be27` and `4fd4369`.** `ledger_mark_deleted` returns
  `(kreuzakt_id, remaining, generation)` and its own later paragraphs still said `(-1, -1)` and
  `(7, 0)`; the `stale_bindings` bullet and the stale-binding comment repeated it. The shrink comment
  claimed "any of the four callers" of `deliver_content`: counted through the AST, the package has two
  production call sites (`_outcome`, `verify_once`) and 17 in tests.
- **Shrink rows re-seeded from env at every `serve` — README sentence added, and measured**: rows
  hand-edited to `allow` / `0.10` read back `refuse` / `0.5` after one startup. The README now says a
  hand-edit is a one-process experiment and names the environment variables to change instead.

**Two things this round surfaced that the review did not know.** The wrap-artefact class behind S9 was
larger than the eight sites it listed — 22 found by a length signature, then 15 more when that
signature was corrected from a vocabulary list to a length test (`4fd4369` says why the first scan was
not enough). And `ruff check --select E501` does not report a line carrying a `# noqa:` pragma: a
172-character line passes with the pragma and is flagged the moment the pragma is renamed, which is why
the three remaining 103–107 character lines in the package are all `# noqa: BLE001 - …` lines and all
pre-date this range. Line length has to be measured independently of the lint gate.

---

## Addendum (2026-11-21): the Advisor round on the closure claims, and what measurement changed

A completion review of `a9b2270` challenged five closure claims. Four held up as worded; two did not,
and one of those was a real defect sitting behind a claim of closure. Recorded here because the
pattern is the same one this file keeps recording: a claim stated one step further than the evidence.

**The equality branch recorded a receipt under a dead epoch — real, fixed in this commit.** The
`9e68db5` message said the per-reference epoch check stops a delivery receipt from a comparison that
was never made against this document. It does, for the *next* reference; for the reference already in
flight, nothing checked. The store does not catch it either: `ledger_record_delivery` matches the row
against the generation it is handed, and a rebuild changes which generations resolve *without
rewriting the row*, so the row still agrees with an epoch that no longer exists. Measured before the
fix, with the rebuild landing in Papra's read and the refusal history charged first: outcome
`skipped-current`, `delivered_sha` set to the destroyed index's text, `delivered_at` to that index's
`updated_at`, and `delivery_failures` **4 → 0** in the same statement — a delivery that arrives clears
the refusal history, so the ceiling that stops us re-writing a record Papra has refused four times was
spent by a comparison against bytes this document may not hold. The equality branch now re-reads the
epoch before its write, like the PATCH branch already did. Two mutants: guard never fires (test fails),
guard placed after the write (test fails).

**The Host/Origin reason was wrong, and the test that was supposed to cover it was blind to it.** The
paragraph added in `5c3cef7` said a `websocket` scope "has nothing for it to look at". It has headers,
including `Host` and `Origin`; the skip is harmless because nothing is reachable over such a scope, not
because the fields are missing. That distinction mattered because the pinned test asserted
`[route.path] == ["/mcp"]`, and a `WebSocketRoute("/mcp", …)` satisfies that exactly — measured on a
two-app pair: path lists identical, type lists `Route` vs `WebSocketRoute`. The test now pins the type
as well, which is the assertion the paragraph can point at.

**"Picked up by the next sweep or backfill" was wrong.** `a9b2270`'s message drew that conclusion from
"`failed` does not absorb a fresh ask". Those are different claims, and the second half had not been
measured: `enqueue_ocr_job` records the document as seen immediately after enqueueing, and the sweep
skips seen documents (its own ordering note says so). So for these exact bytes the automatic path is
*nothing* — a fresh row arrives when Papra reports different bytes, or when an operator names the row
with `jobs --reset`, which `test_reset_job_revives_failed_job` pins. The test's docstring now says
that, and names the two store tests that pin each half.

**Two wording rules recorded.** A poisoned branch that leaves the suite green proves the branch is
*unexercised by the suite*; it does not prove unreachability — that rests on the control-flow argument
(the `c52be27` message was already written that way, and stays). And the blank-endpoint test now fails
in the direction it previously did not cover: making `mark_job_failed` never retire a row fails it
(`attempts` 6, `pending`), alongside the two first-attempt mutants. Its assertion list also grew a
`calls["n"] == 3`, which is what pins "the loop stopped" rather than merely "the row says failed".

**Gate hygiene.** The final gates for this batch are full logs, not `| tail` summaries:
`/tmp/gate_ruff.log`, `/tmp/gate_unit.log` (1659 passed, 52 deselected), `/tmp/gate_integration.log`
(52 passed). Line length is checked repo-wide rather than per-touched-file, because two over-length
lines in `tests/test_content_delivery.py` got past a per-file check twice in one day.
