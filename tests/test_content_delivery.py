"""Task 7: the content writer, the blank-page rule, and a convergence pass that sees.

Two decisions give this file its shape, and both are about what the pass is *for*.

**Verification compares Papra's live text against Kreuzakt's live text.** v1 compared
Papra's text against `delivered_sha` — the hash we recorded when we last wrote. After
Papra's own OCR overwrote a document we had delivered, that comparison still said
"delivered": the ledger's memory was right about what we sent and useless about what
Papra holds, which is the one fact the pass exists to know. Every test below therefore
sets Papra's current `content` and expects the answer to change with it.

**The emptiness guard sits before every shortcut.** Kreuzakt answering with nothing is
normal for a blank scan, and writing that nothing over Papra's existing text would be
the most destructive thing this bridge can do — it deletes the record's text using a
flag that was meant to improve it. So the guard runs before the equality shortcut, and
`test_the_emptiness_guard_outranks_the_equality_shortcut` fails if the two are
reordered, which is the failure mode a later "optimisation" would introduce.

The doubles come from `tests/test_index_job.py`: `FakePapra` records every write,
`FakeKreuzakt` is the real client behind a scripted transport. What is asserted about a
write is its recorded body, so "content only" is a fact about the request rather than
about a comment.
"""

import hashlib
import json
import logging
from pathlib import Path

import pytest

import papra_suite.store as store_module
from papra_suite import indexing
from papra_suite.indexing import (
    CONTENT_SHRINK_POLICY_SETTING,
    CONTENT_SHRINK_RATIO_SETTING,
    SKIPPED_CURRENT,
    SKIPPED_SHRINK,
    DeliveryDisabled,
    GenerationSuperseded,
    IndexFailed,
    deliver_content,
    run_index_job,
    truncate_notes,
    verify_once,
)
from papra_suite.kreuzakt_client import KzDocument
from papra_suite.papra_client import PapraError
from papra_suite.store import (
    CONTENT_SHRINK_REFUSALS_SETTING,
    EMPTY_EXTRACTION_SHA,
    Store,
)
from tests.test_config import BASE_ENV
from tests.test_index_job import DOC_ID, HASH, NAME, ORG, FakeKreuzakt, FakePapra, make_job

FIXTURES = Path(__file__).parent / "fixtures"
#: What the scripted index holds for document 7 — the text a delivery writes.
KZ_TEXT = json.loads((FIXTURES / "kreuzakt_document.json").read_text())["content"]
PAPRA_TEXT = "Papra wrote this after us — its own OCR pass over the same bytes"
KZ_UPDATED_AT = "2026-11-17 20:02:42"
#: A second bucket, sorts after `ORG` ("org_1") so a paged walk reaches it last.
OTHER_ORG = "org_2"


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def kz_doc(*, content: str = KZ_TEXT, doc_id: int = 7,
           updated_at: str | None = KZ_UPDATED_AT) -> KzDocument:
    return KzDocument(id=doc_id, title="Rechnung 4711", description="",
                      content=content, document_date=None,
                      original_filename="papra-doc-1-a1b2c3d4.pdf",
                      updated_at=updated_at)


def seed_ref(store, *, org: str = ORG, document_id: str = DOC_ID, kreuzakt_id: int = 7,
             generation: int = 1, delivered_sha: str | None = None) -> None:
    """A ledger row as the index job leaves it: bound, and optionally already delivered.

    `delivered_generation` is stamped by `ledger_set_kreuzakt_id`, and
    `ledger_record_delivery` refuses to write unless the row is bound to the generation
    it names — so a "delivered" row has to be built in that order here too, or the
    fixture would be asserting against a state production cannot produce.
    """
    store.ledger_upsert_reference(papra_org_id=org, papra_document_id=document_id,
                                  file_hash=HASH, papra_original_name=NAME)
    store.ledger_set_kreuzakt_id(papra_org_id=org, papra_document_id=document_id,
                                 kreuzakt_id=kreuzakt_id, generation=generation)
    if delivered_sha is not None:
        store.ledger_record_delivery(papra_org_id=org, papra_document_id=document_id,
                                     delivered_at="2026-11-17 20:03:00",
                                     delivered_sha=delivered_sha, generation=generation)


def indexed(store, fake_kz, *, content: str = KZ_TEXT, kreuzakt_id: int = 7,
            delivered_sha: str | None = None) -> None:
    """One document the index holds AND the ledger is bound to.

    Both halves, always, because the pass reads both sides: a seeded ledger row whose
    Kreuzakt id nothing serves is a lookup error, not a document, and a test that
    forgot to script the index would be testing the failure path by accident.

    The type check is what makes that sentence true. `fake_kz` is a fixture, so a test that
    references it without declaring it as a parameter gets the fixture *function*, and
    `fake_kz.document = …` silently sets an attribute on that function: the index stays empty,
    the ledger row stays bound, and the test reads back its own fiction. Measured here — one test
    did exactly that and passed. A commit in this range claimed this assertion existed; it did not.
    """
    assert isinstance(fake_kz, FakeKreuzakt), (
        f"indexed() got {fake_kz!r}, not a FakeKreuzakt instance: declare `fake_kz` as a test "
        f"parameter, or the assignment below scripts nothing")
    fake_kz.document = kz_doc(content=content, doc_id=kreuzakt_id)
    seed_ref(store, kreuzakt_id=kreuzakt_id, delivered_sha=delivered_sha)


def add_papra_document(fake_papra, document_id: str, *, org: str = ORG,
                       content: str = PAPRA_TEXT) -> None:
    fake_papra.documents[(org, document_id)] = {
        "id": document_id, "organizationId": org, "name": f"{document_id}.pdf",
        "mimeType": "application/pdf", "content": content,
        "originalSha256Hash": HASH, "isDeleted": False, "deletedAt": None,
    }


class SelectivelyRefusingPapra(FakePapra):
    """Papra that refuses the write for one document and answers normally for the rest.

    `FakePapra.raise_on_update` is corpus-wide, which is the right shape for the worker
    tests and useless for the convergence pass: the property worth pinning there is that
    one document Papra refuses does not end the walk over the other four hundred. So the
    refusal has to be addressable. Setting `refusing` to None ends it, which is how a test
    says "and then it started working" without building a second fake.
    """

    def __init__(self, *, refusing: str | None, error: PapraError) -> None:
        super().__init__()
        self.refusing = refusing
        self.error = error

    async def update_document(self, org_id: str, document_id: str, **body) -> dict:
        if self.refusing is None or document_id != self.refusing:
            return await super().update_document(org_id, document_id, **body)
        # Recorded before the raise, exactly as the parent does: the write was attempted.
        self.patch_calls += 1
        self.patched.append((org_id, document_id, body))
        raise self.error



@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.create_org(papra_org_id=ORG, name="Org 1")
    yield store
    store.close()


@pytest.fixture
def fake_papra():
    return FakePapra()


@pytest.fixture
async def fake_kz():
    fake = FakeKreuzakt()
    yield fake
    await fake.aclose()


@pytest.fixture
def job(store):
    return make_job(store=store)


def open_gate(store):
    """Open the one gate this whole module is about.

    A function rather than a fixture, because most tests here need the gate open AND the
    store's contents scripted through the helpers above; a fixture would have ordered the
    two implicitly, and the order is the part that matters.
    """
    store.set_setting("index_content_delivery", "true")
    return store


# --- one gate, every path ---------------------------------------------------------

async def test_delivery_gate_blocks_every_path_that_can_reach_papra(store, fake_papra,
                                                                    fake_kz, job):
    """A flag the scheduler alone obeys can be bypassed by the paths that matter most.

    Convergence, a webhook trigger and a CLI call all reach `deliver_content` without
    going through a loop that was told to be careful, so the gate is inside the writer.
    The worker path gets the opposite treatment — it reports `delivered=False` rather
    than raising, because a closed gate is not a job failure.
    """
    store.set_setting("index_content_delivery", "false")
    indexed(store, fake_kz)
    ref = store.ledger_get(ORG, DOC_ID)

    outcome = await run_index_job(fake_kz, store, job, papra=fake_papra,
                                  poll_s=0, wait_timeout_s=5)
    assert outcome.delivered is False

    with pytest.raises(DeliveryDisabled):
        await deliver_content(fake_papra, store, ref, kz_doc(), generation=1)

    reads_before = fake_papra.get_calls
    assert (await verify_once(store, fake_papra, fake_kz)).repaired == 0
    assert fake_papra.patch_calls == 0
    # and the closed pass did not even read Papra: a gate that reads first and refuses
    # second is a gate that still puts load on the record it is not allowed to touch.
    assert fake_papra.get_calls == reads_before


async def test_the_gate_is_read_from_the_store_on_every_call(store, fake_papra, fake_kz):
    """Toggling the setting mid-process moves the writer, without a restart.

    The flag is the handover's lever, and the handover happens while the container
    runs; a gate captured at import would need a restart to become honest, which is
    exactly the window the two-writer refusal exists to close.
    """
    indexed(store, fake_kz)
    ref = store.ledger_get(ORG, DOC_ID)
    with pytest.raises(DeliveryDisabled):
        await deliver_content(fake_papra, store, ref, kz_doc(), generation=1)

    store.set_setting("index_content_delivery", "true")
    assert await deliver_content(fake_papra, store, ref, kz_doc(),
                                 generation=1) == "delivered"
    assert fake_papra.patch_calls == 1


# --- what a delivery writes -------------------------------------------------------

async def test_a_delivery_writes_content_and_nothing_else(store, fake_papra, fake_kz):
    """Task 7 owns the text column and only the text column.

    Titles, dates and notes are Task 8's, and the handover is deliberately separable:
    "the rename went wrong" and "the text went wrong" have to be distinguishable
    incidents. So the recorded body has exactly one key, and a delivery that also
    touched `name` — the one field a human edits — fails here rather than in the UI.
    """
    open_gate(store)
    indexed(store, fake_kz)
    ref = store.ledger_get(ORG, DOC_ID)

    result = await deliver_content(fake_papra, store, ref, kz_doc(),
                                   generation=store.get_generation())

    assert result == "delivered"
    assert fake_papra.patched == [(ORG, DOC_ID, {"content": KZ_TEXT})]
    assert fake_papra.document["content"] == KZ_TEXT


async def test_a_delivery_records_what_it_sent(store, fake_papra, fake_kz):
    """`delivered_sha` is the text we wrote; `delivered_at` is the index's own timestamp."""
    open_gate(store)
    indexed(store, fake_kz)
    ref = store.ledger_get(ORG, DOC_ID)

    await deliver_content(fake_papra, store, ref, kz_doc(), generation=1)

    ref = store.ledger_get(ORG, DOC_ID)
    assert ref.delivered_sha == sha(KZ_TEXT)
    assert ref.delivered_generation == store.get_generation()
    assert ref.delivered_at == KZ_UPDATED_AT


async def test_a_write_papra_refuses_leaves_the_ledger_claiming_nothing(
        store, fake_papra, fake_kz, caplog):
    """A failed PATCH must not look like a delivery, and must stay retriability intact.

    Three lies the ledger could tell if the write were recorded before the PATCH: that
    we delivered (so `check` counts a document Papra never received), that the current
    hash is ours (so the next pass skips it), and that the job is done (the worker only
    retries what raised). So the exception travels, with its status on it, and the log
    line names the document the operator has to go and look at.
    """
    open_gate(store)
    caplog.set_level(logging.ERROR, logger="papra_suite.indexing")
    indexed(store, fake_kz)
    ref = store.ledger_get(ORG, DOC_ID)
    fake_papra.raise_on_update = PapraError("PATCH document failed: 502 bad gateway", 502)

    with pytest.raises(PapraError) as excinfo:
        await deliver_content(fake_papra, store, ref, kz_doc(), generation=1)

    assert excinfo.value.status == 502      # 5xx: the worker's backoff, not permanence
    assert fake_papra.patch_calls == 1      # the write was attempted, and refused
    after = store.ledger_get(ORG, DOC_ID)
    assert after.delivered_sha is None
    assert after.delivered_at is None
    assert fake_papra.document["content"] == ""
    assert DOC_ID in caplog.text


async def test_the_handler_lets_the_failure_through_so_the_job_stays_retriable(
        store, fake_papra, fake_kz, job):
    """The delivery is part of the job, so a refused write fails the job rather than the corpus.

    Swallowing it here would mark the job done: the document would keep Papra's own text,
    the sweep would consider it seen, and nothing would ask about these bytes again by
    itself.

    It is also where the refused write gets counted, and this path is the one that has to
    work: a first-time index job holds a reference it read before it took the binding, so a
    refusal counted against `ref.kreuzakt_id` would be counted against nothing exactly when
    the document is new. The assertion below is the whole reason the counter is keyed to the
    document whose text was being written.
    """
    open_gate(store)
    fake_papra.raise_on_update = PapraError("PATCH document failed: 502 bad gateway", 502)

    with pytest.raises(PapraError):
        await run_index_job(fake_kz, store, job, papra=fake_papra,
                            poll_s=0, wait_timeout_s=5)

    ref = store.ledger_get(ORG, DOC_ID)
    assert ref.kreuzakt_id == 7                       # the binding is real and kept
    assert ref.delivered_sha is None                  # the delivery is not claimed
    assert ref.delivery_failures == 1                 # and the refusal was not lost


# --- the blank-page rule ----------------------------------------------------------

async def test_empty_kreuzakt_text_never_overwrites_non_empty_papra(store, fake_papra):
    """Mutation check (b) of the plan's gate: delete the guard and this fails.

    The scenario is a scan whose extraction came back empty while Papra's own pass did
    find text. The bridge's job in that moment is to do nothing, and "nothing" includes
    not wiping a paragraph that has been in the record for a year.
    """
    open_gate(store)
    seed_ref(store)
    ref = store.ledger_get(ORG, DOC_ID)
    fake_papra.document["content"] = "Vorhandener Text aus Papras eigener OCR"

    result = await deliver_content(fake_papra, store, ref, kz_doc(content=""),
                                   generation=1)

    assert result == "skipped-empty"
    assert fake_papra.patch_calls == 0
    assert fake_papra.document["content"] == "Vorhandener Text aus Papras eigener OCR"


async def test_whitespace_only_extraction_counts_as_empty(store, fake_papra):
    """`"   \\n "` is empty to a reader and non-empty to `== ""`.

    A VLM that returns a stray newline is the common case, not the exotic one, so the
    guard tests the string the way a human would read it.
    """
    open_gate(store)
    seed_ref(store)
    ref = store.ledger_get(ORG, DOC_ID)
    fake_papra.document["content"] = "Rechnung Nr. 4711"

    assert await deliver_content(fake_papra, store, ref,
                                 kz_doc(content="   \n\t "), generation=1) == "skipped-empty"
    assert fake_papra.patch_calls == 0


async def test_the_emptiness_guard_outranks_the_equality_shortcut(store, fake_papra):
    """The reorder this task is most likely to acquire, pinned by name.

    Both sides empty is byte-equal, so a shortcut placed first would report
    `skipped-current` and stamp the hash of the empty string. The difference is not
    cosmetic: `EMPTY_EXTRACTION_SHA` in `delivered_sha` is the only thing that makes
    `ledger_stats()["extraction_empty"]` count, and that number is the cheap signal
    that separates "a few odd pages" from "the extractor is wrong for this corpus".
    """
    open_gate(store)
    seed_ref(store)
    ref = store.ledger_get(ORG, DOC_ID)
    fake_papra.document["content"] = ""

    assert await deliver_content(fake_papra, store, ref, kz_doc(content=""),
                                 generation=1) == "skipped-empty"

    assert store.ledger_get(ORG, DOC_ID).delivered_sha == EMPTY_EXTRACTION_SHA
    assert store.ledger_stats()["extraction_empty"] == 1


async def test_the_extraction_empty_counter_moves(store, fake_papra):
    """The stat has to be produced by something, or `check` reports a convincing zero.

    Task 4 shipped `extraction_empty` counting a value nothing wrote. This is the write.
    """
    open_gate(store)
    seed_ref(store)
    ref = store.ledger_get(ORG, DOC_ID)
    assert store.ledger_stats()["extraction_empty"] == 0

    await deliver_content(fake_papra, store, ref, kz_doc(content="   "), generation=1)

    stats = store.ledger_stats()
    assert stats["extraction_empty"] == 1
    assert stats["delivered"] == 1              # the row is still of the current generation


# --- a refused write, and a walk that survives one -------------------------------

# -- the shrink gate: never trade a year of text for a worse extraction -----------------------

#: Long enough that "materially shorter" is not a rounding argument, and a shape a real
#: degraded extraction produces: the same document, a fraction of the characters.
DEGRADED_TEXT = "Rechnung 4711 " * 40            # 560 chars: non-blank, and a tenth of the rest
FULL_TEXT = "Rechnung 4711 " * 400               # 5600 chars, the same document extracted properly
#: A whitespace-only extraction: not empty to `len()`, empty to the guard.
BLANK_PAGE = "\n  \t "
#: Longer than `FULL_TEXT`, so a policy that only protects against losing text would deliver it.
#: `fill_only` must not: the column already holds something, and that is the whole promise.
LONGER_TEXT = FULL_TEXT + " Zusatztext"


def shrink_store(store, fake_kz, fake_papra, *, held: str, policy: str | None = None,
                 ratio: str | None = None, papra_hash: str | None = HASH) -> None:
    """One indexed document, Papra holding `held`, and the gate configured.

    The gate reads its policy from the settings rows the daemon seeds, exactly like the delivery
    flag does, so the tests configure the same rows an operator would edit — not a parameter that
    exists only for tests.
    """
    # Not a formality: with the parameter missing from a caller's signature, `fake_kz` resolves
    # to the fixture function at module scope, `indexed` then sets `.document` on a function
    # object, and the test goes on passing against an index that does not exist.
    assert isinstance(fake_kz, FakeKreuzakt), "the caller's signature is missing `fake_kz`"
    open_gate(store)
    indexed(store, fake_kz, content=FULL_TEXT)
    fake_papra.document["content"] = held
    if papra_hash is None:
        fake_papra.document.pop("originalSha256Hash", None)
    else:
        fake_papra.document["originalSha256Hash"] = papra_hash
    if policy is not None:
        store.set_setting(CONTENT_SHRINK_POLICY_SETTING, policy)
    if ratio is not None:
        store.set_setting(CONTENT_SHRINK_RATIO_SETTING, ratio)


async def deliver(store, fake_papra, content: str) -> str:
    ref = store.ledger_get(ORG, DOC_ID)
    return await deliver_content(fake_papra, store, ref, kz_doc(content=content),
                                 generation=store.get_generation())


async def test_a_materially_shorter_text_is_not_written_and_is_counted(store, fake_kz, fake_papra,
                                                                       caplog):
    """The one unrecoverable act in this function, now gated.

    Papra keeps no previous version of `content`, so a write of materially shorter text is not a
    correction waiting to be reviewed — it is the old text gone. The default is to refuse and count,
    because the failure this exists for (a degraded extraction, a page budget set too low, a
    renderer that produced half a page) looks exactly like a successful delivery: 200 from Papra,
    ledger receipt written, document still "indexed".
    """
    caplog.set_level(logging.WARNING, logger="papra_suite.indexing")
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT)

    outcome = await deliver(store, fake_papra, DEGRADED_TEXT)

    assert outcome == SKIPPED_SHRINK
    assert fake_papra.patched == [], (
        f"{len(FULL_TEXT)} characters were replaced by {len(DEGRADED_TEXT)}")
    assert fake_papra.document["content"] == FULL_TEXT
    assert store.ledger_get(ORG, DOC_ID).delivered_sha is None, "a refusal wrote a receipt"
    assert store.get_setting(CONTENT_SHRINK_REFUSALS_SETTING) == "1"
    # The line has to carry both lengths: "refused" without "what was lost" sends an operator to
    # the database instead of telling them whether anything actually was.
    assert str(len(DEGRADED_TEXT)) in caplog.text and str(len(FULL_TEXT)) in caplog.text


async def test_a_longer_text_still_lands_so_the_gate_is_not_a_freeze(store, fake_kz, fake_papra):
    """The gate points one way: it stops text being lost, not the column being improved."""
    shrink_store(store, fake_kz, fake_papra, held=DEGRADED_TEXT)

    assert await deliver(store, fake_papra, FULL_TEXT) == "delivered"
    assert fake_papra.document["content"] == FULL_TEXT


async def test_the_ratio_boundary_is_inclusive(store, fake_kz, fake_papra):
    """Exactly `ratio` of what Papra holds is allowed; strictly less is refused.

    A threshold with an off-by-one in the comparison direction is the kind of thing that turns a
    blast-radius gate into a permanent one, and only a test at the boundary tells them apart.
    """
    shrink_store(store, fake_kz, fake_papra, held="a" * 1000, ratio="0.5")

    assert await deliver(store, fake_papra, "b" * 500) == "delivered"

    # Second boundary case: Papra holds what we last delivered ("a" * 1000), so no conflict;
    # offering 499 chars (< 0.5 * 1000) is refused by the shrink gate.
    shrink_store(store, fake_kz, fake_papra, held="a" * 1000, ratio="0.5")
    store.ledger_record_delivery(papra_org_id=ORG, papra_document_id=DOC_ID,
                                 delivered_at=KZ_UPDATED_AT, delivered_sha=sha("a" * 1000),
                                 generation=store.get_generation())
    assert await deliver(store, fake_papra, "b" * 499) == SKIPPED_SHRINK


async def test_fill_only_never_overwrites_a_non_empty_column_but_fills_an_empty_one(store, fake_kz,
                                                                                   fake_papra):
    """The operator's most conservative mode: this bridge only ever adds text to a blank column.

    The new text here is LONGER than what Papra holds, and that is the whole point of the shape. It
    used to be 980 characters against a 5 600-character baseline whose refuse threshold is 2 800, so
    plain `refuse` refused it for the opposite reason and deleting the `fill_only` branch left the
    whole suite green: the assertion never distinguished the modes. Longer-than-held is the case
    only `fill_only` refuses: `refuse` would deliver it, since a longer replacement loses nothing.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT, policy="fill_only")

    assert await deliver(store, fake_papra, LONGER_TEXT) == SKIPPED_SHRINK
    assert fake_papra.patched == []
    assert fake_papra.document["content"] == FULL_TEXT    # the column is untouched, not blanked

    shrink_store(store, fake_kz, fake_papra, held="", policy="fill_only")
    assert await deliver(store, fake_papra, FULL_TEXT) == "delivered"


async def test_allow_is_the_old_behaviour_and_a_real_escape_hatch(store, fake_kz, fake_papra):
    """If the census says the archive is scans and truncation is not the risk, this must be
    settable.

    A policy with no honest off switch is a policy an operator cannot audit: they would have to read
    this function to learn how to get the old behaviour out of the way.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT, policy="allow")

    assert await deliver(store, fake_papra, DEGRADED_TEXT) == "delivered"
    assert fake_papra.document["content"] == DEGRADED_TEXT
    assert store.get_setting(CONTENT_SHRINK_REFUSALS_SETTING) is None
    # An allowed write is not a refusal, and must not inflate the number the operator reads.


async def test_replaced_bytes_may_legitimately_carry_shorter_text(store, fake_kz, fake_papra):
    """A shorter text on *different* bytes is a document the user replaced, not a worse extraction.

    Without this the gate would freeze a reference forever: the person swaps the file for a shorter
    one, the bridge refuses every delivery after it, and from `check` that looks like a broken index
    rather than a gate working on a premise that has stopped being true.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT,
                 papra_hash="0" * 64)      # Papra now holds other bytes under the same id

    assert await deliver(store, fake_papra, DEGRADED_TEXT) == "delivered"


async def test_a_server_that_publishes_no_hash_is_treated_as_unchanged_bytes(store, fake_kz,
                                                                             fake_papra):
    """`originalSha256Hash` is optional in Papra's listing, and its absence must open nothing.

    The hash is what distinguishes "the extractor got worse" from "the document changed". A server
    that does not publish it cannot support that distinction, so the conservative reading has to be
    the one that keeps the text.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT, papra_hash=None)

    assert await deliver(store, fake_papra, DEGRADED_TEXT) == SKIPPED_SHRINK


async def test_the_emptiness_guard_still_outranks_the_shrink_gate(store, fake_kz, fake_papra):
    """A blank extraction is a different fault, recorded differently, and still refused first.

    `extraction_empty` and the shrink counter must not be able to blur into one another: the first
    says "the index holds nothing for this document", the second says "the index holds less than the
    record does". Both refuse, and the ledger records only the first.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT)

    assert await deliver(store, fake_papra, BLANK_PAGE) == "skipped-empty"
    assert store.ledger_get(ORG, DOC_ID).delivered_sha == EMPTY_EXTRACTION_SHA
    assert store.get_setting(CONTENT_SHRINK_REFUSALS_SETTING) is None


async def test_refusals_accumulate_and_the_last_one_is_findable(store, fake_kz, fake_papra):
    """A refusal nobody counts is a refusal that never happened.

    The counter is cumulative and corpus-wide on purpose, and the last refusal carries the document
    and both lengths: this bridge refusing to write is not a fault of the reference's, so charging
    it to the row — the way refused PATCHes are charged — would retire references for our own
    extractor being worse, which is the misattribution this file already fixed once.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT)

    for _ in range(3):
        assert await deliver(store, fake_papra, DEGRADED_TEXT) == SKIPPED_SHRINK

    assert store.get_setting(CONTENT_SHRINK_REFUSALS_SETTING) == "3"
    last = json.loads(store.get_setting("content_shrink_last"))
    assert last["papra_org_id"] == ORG and last["papra_document_id"] == DOC_ID
    assert last["held_chars"] == len(FULL_TEXT) and last["new_chars"] == len(DEGRADED_TEXT)
    assert last["policy"] == "refuse"


@pytest.mark.parametrize("ratio", ["half", "", "0", "-1", "3", "1e999"])
async def test_an_unusable_ratio_in_the_settings_row_falls_back_to_refusing(
        ratio, store, fake_kz, fake_papra):
    """A hand-edited settings row is a supported interface, and it must fail toward keeping text.

    Both ways of being unusable matter, and they are different paths: a value that will not parse,
    and a number that parses and is not a fraction. `3` is the dangerous one: loaded as written it
    demands that a replacement hold three times the text already there, so every write over a
    non-empty column is refused — and `0` turns the gate off entirely while the readout still prints
    `policy=refuse`. `load_config` refuses both at startup; the writer cannot rely on that, because
    the settings table is the documented interface and any row in it is editable.

    The blank column is the exception, and deliberately so: the nothing-to-lose guard runs
    ahead of the threshold, so even ratio `3` fills an empty column. Checked directly:
    `_shrink_refusal_reason(held='', new='short')` is `None` at ratio 3, while a held
    column of 1 000 characters is refused. An earlier version of this paragraph said `3`
    refused "every delivery including the first onto a blank column" — false, and the wrong
    ambition too: a gate that would not fill an empty column never delivers anything.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT, ratio=ratio)

    assert await deliver(store, fake_papra, DEGRADED_TEXT) == SKIPPED_SHRINK
    assert fake_papra.document["content"] == FULL_TEXT


async def test_an_unknown_policy_name_fails_toward_the_default(store, fake_kz, fake_papra):
    """The seed validates config, but the row is editable with a text editor.

    A typo must not read as "the gate is off": the comparison is against the names this module
    recognises, and anything else takes the default.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT, policy="refuse_me_not")

    assert await deliver(store, fake_papra, DEGRADED_TEXT) == SKIPPED_SHRINK


def test_the_policy_and_ratio_are_seeded_from_config(tmp_path):
    """Config is the operator's interface; the settings rows are what the writer reads."""
    from papra_suite.config import load_config
    from papra_suite.pipeline import _sync_settings_from_config

    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path),
                          "PAPRA_CONTENT_SHRINK_POLICY": "fill_only",
                          "PAPRA_CONTENT_SHRINK_RATIO": "0.8"})
    fresh = Store(tmp_path / "seed.db")
    fresh.migrate()
    try:
        _sync_settings_from_config(fresh, config)
        assert fresh.get_setting(CONTENT_SHRINK_POLICY_SETTING) == "fill_only"
        assert fresh.get_setting(CONTENT_SHRINK_RATIO_SETTING) == "0.8"
    finally:
        fresh.close()


def test_the_default_policy_refuses(tmp_path):
    """The default is the non-destructive one, with no env var set anywhere."""
    from papra_suite.config import load_config

    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    assert config.content_shrink_policy == "refuse"
    assert config.content_shrink_ratio == 0.5


async def test_a_papra_record_without_a_content_key_is_not_read_as_an_empty_column(store, fake_kz,
                                                                                   fake_papra):
    """"Papra did not tell me its text" is not the same sentence as "Papra holds nothing".

    Measured on the pinned container: `GET …/documents/{id}` always answers with `content` as a
    string (`''` before anything has been extracted), while the list endpoint omits the key
    entirely. So this shape is not today's — which is precisely why the failure direction has to be
    the safe one. A Papra that renames the column or answers `null` would otherwise be read as a
    blank column, the gate would open (nothing to lose), and every diverged reference would be
    "repaired" by overwriting text nobody read, with a receipt and a green `repaired` counter.

    Three lines away the same call already reads a missing `originalSha256Hash` fail-closed; this is
    the same conservatism, applied to the field the write actually destroys.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT)
    del fake_papra.document["content"]

    with pytest.raises(IndexFailed, match="did not answer"):
        await deliver(store, fake_papra, FULL_TEXT)

    assert fake_papra.patched == []
    assert "content" not in fake_papra.document     # nothing was written back into the record
    assert store.ledger_get(ORG, DOC_ID).delivered_sha is None    # and no receipt was earned


async def test_a_content_key_that_is_not_text_is_refused_the_same_way(store, fake_kz, fake_papra):
    """`null` is the other unreadable answer, and it must not be read as "" either.

    `current.get("content") or ""` collapses absent, null, and empty into one value. The first two
    mean "I do not know", the third means "there is nothing", and only the third is fillable.
    """
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT)
    fake_papra.document["content"] = None

    with pytest.raises(IndexFailed, match="did not answer"):
        await deliver(store, fake_papra, FULL_TEXT)

    assert fake_papra.patched == []
    assert store.ledger_get(ORG, DOC_ID).delivered_sha is None


async def test_an_empty_column_is_still_fillable(store, fake_kz, fake_papra):
    """The case the gate exists to serve must survive the new refusal.

    A present, empty string is Papra answering "there is nothing here" — not an unreadable record —
    and filling it is the reason `refuse` is not simply "never write".
    """
    shrink_store(store, fake_kz, fake_papra, held="")

    assert await deliver(store, fake_papra, FULL_TEXT) == "delivered"
    assert fake_papra.document["content"] == FULL_TEXT


async def test_a_rebuild_between_the_read_and_the_patch_is_not_written_into_the_record(
        store, fake_papra, fake_kz, monkeypatch):
    """The epoch is read again immediately before the write, for the same reason as the flag.

    Kreuzakt ids are small integers in an index that gets rebuilt, so text read a moment ago can
    have come from an index that no longer exists — where that same integer may now hold different
    bytes. The receipt write below the PATCH was always generation-fenced and the PATCH never was,
    which is the worse of the two orders: Papra ends up holding our text under Papra's own
    extraction flag with no ledger row claiming the delivery, and the next verification pass cannot
    tell that apart from a second writer.

    Refusing costs one pass. The next one reads the text out of the index that actually exists.
    """
    open_gate(store)
    indexed(store, fake_kz)
    fake_papra.document["content"] = PAPRA_TEXT      # differs from the index, so a write is due
    ref = store.ledger_get(ORG, DOC_ID)
    generation = store.get_generation()

    ask = fake_papra.get_document

    async def get_then_rebuild(org_id, document_id):
        result = await ask(org_id, document_id)
        store.bump_generation()                      # `ledger --reindex-all` lands in this await
        return result

    monkeypatch.setattr(fake_papra, "get_document", get_then_rebuild)

    with pytest.raises(GenerationSuperseded):
        await deliver_content(fake_papra, store, ref, kz_doc(), generation=generation)

    assert fake_papra.patched == [], "text from a destroyed index was written into the record"
    assert fake_papra.document["content"] == PAPRA_TEXT
    assert store.ledger_get(ORG, DOC_ID).delivered_sha is None


async def test_a_rebuild_under_the_equality_check_records_no_receipt_and_clears_nothing(
        store, fake_papra, fake_kz, monkeypatch):
    """The branch that writes nothing can still rewrite the ledger, and the epoch stops it.

    The repair above is fenced by a re-read before the PATCH. This branch has no PATCH to fence
    and returned early, so it trusted the caller's epoch for its own write — and
    `ledger_record_delivery` cannot catch it either: its `WHERE delivered_generation = ?` compares
    the row against the epoch the caller was handed, and a rebuild changes what resolves without
    rewriting the row, so the row still agrees with an epoch that no longer exists.

    The stamp that lands is then text from a destroyed index whose integer a restore may have
    reassigned, and `delivery_failures` is zeroed in the same statement because a delivery that
    arrived clears the refusal history. So the document below has four refusals before the call and,
    without the epoch check, has none after it — the ceiling that stops us re-writing a record Papra
    will not take, spent by a comparison that was never made against this document.

    Measured: with the rebuild landing in Papra's read, and the refusal history charged first, this
    fails on all three assertions before the fix and passes after it.
    """
    open_gate(store)
    indexed(store, fake_kz)                        # bound to this epoch; delivered_sha is NULL
    fake_papra.document["content"] = KZ_TEXT       # equal to the index's text, so the branch fires
    ref = store.ledger_get(ORG, DOC_ID)
    generation = store.get_generation()
    for _ in range(4):
        store.ledger_record_delivery_failure(papra_org_id=ORG, papra_document_id=DOC_ID,
                                             expected_kreuzakt_id=7, generation=generation,
                                             reason="papra said no")
    assert store.ledger_get(ORG, DOC_ID).delivery_failures == 4

    ask = fake_papra.get_document

    async def get_then_rebuild(org_id, document_id):
        result = await ask(org_id, document_id)
        store.bump_generation()                    # `ledger --reindex-all` lands in this await
        return result

    monkeypatch.setattr(fake_papra, "get_document", get_then_rebuild)

    with pytest.raises(GenerationSuperseded):
        await deliver_content(fake_papra, store, ref, kz_doc(), generation=generation)

    after = store.ledger_get(ORG, DOC_ID)
    assert after.delivered_sha is None, "a receipt was recorded for text from a destroyed index"
    assert after.delivery_failures == 4, (
        "a comparison under a dead epoch cleared the refusal history")
    assert fake_papra.patch_calls == 0


async def test_a_rebuild_mid_pass_repairs_nothing_and_invents_no_second_writer(
        store, fake_papra, fake_kz, caplog, monkeypatch):
    """A rebuild landing during a repair pass is neither a repair nor a suspicious writer.

    The pass counted the divergence before it wrote, so the honest outcome is "one document
    disagreed, nothing was written, no repair unit spent". What the branch exists to prevent is the
    shared `IndexFailed` handler: it logged a rebuild as *the document was deleted behind the pass*
    and, because suppression is judged from repair counts, an operator reading the pass saw either a
    trash can or a second writer, neither of which was there.
    """
    open_gate(store)
    caplog.set_level(logging.INFO, logger="papra_suite.indexing")
    indexed(store, fake_kz)
    fake_papra.document["content"] = PAPRA_TEXT

    ask = fake_papra.get_document

    async def get_then_rebuild(org_id, document_id):
        result = await ask(org_id, document_id)
        store.bump_generation()
        return result

    monkeypatch.setattr(fake_papra, "get_document", get_then_rebuild)

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.diverged, result.repaired, result.suppressed) == (1, 0, 0)
    assert fake_papra.patched == [], "a repair was written from an index that had been destroyed"
    assert store.ledger_get(ORG, DOC_ID).repair_count == 0, (
        "a write that never happened spent the repair budget")
    assert "superseded by" in caplog.text
    assert "was deleted behind the pass" not in caplog.text
    assert "diverged more than twice in 24h" not in caplog.text


async def test_a_refused_write_does_not_spend_the_repair_budget(store, fake_kz, caplog):
    """The document Papra will not take is not a document we keep losing to.

    The suppression budget answers "how many times did we write this column and see it
    change back". A PATCH Papra refused wrote nothing, so counting it means a document
    whose upload Papra persistently rejects (413, 403, a persistent 5xx) reaches
    suppression having never repaired once, and the pass then reports a second writer that
    does not exist while the real fault is a write that never landed. Because a bump also
    refreshes `last_repair_at`, that state is sticky across passes.
    """
    open_gate(store)
    caplog.set_level(logging.INFO, logger="papra_suite.indexing")
    papra = SelectivelyRefusingPapra(refusing=DOC_ID,
                                     error=PapraError("PATCH document failed: 413 too large", 413))
    indexed(store, fake_kz)
    papra.document["content"] = PAPRA_TEXT

    for _ in range(3):
        result = await verify_once(store, papra, fake_kz)

    assert (result.diverged, result.repaired, result.suppressed) == (1, 0, 0)
    assert result.lookup_errors == 1
    assert papra.patch_calls == 3
    assert store.ledger_get(ORG, DOC_ID).repair_count == 0
    assert store.ledger_stats()["repairs_24h"] == 0
    # and the operator is never sent hunting for a writer that is not there
    assert "diverged more than twice in 24h" not in caplog.text


async def test_a_refused_delivery_is_retried_five_times_and_then_left_alone(store, fake_kz,
                                                                            caplog):
    """The bounded replacement for `test_a_refused_write_is_still_retried_on_the_seventh_pass`.

    That test pinned the world this commit replaces: seven passes, seven refused PATCHes,
    seven ERROR lines, nothing in the ledger recording that the write had ever been
    refused. It went green the day it was written and would have gone green forever, which
    is the shape of a document that is never searchable and never reported.

    The ceiling is five refused writes, and it is a different budget from
    `repairs(24h)`: that one counts writes that LANDED and were overwritten again, and a
    refusal landed nothing. Both properties have to hold at once, so the repair counters are
    asserted here too — a document Papra never accepted must not be reported as one we keep
    losing to a second writer.
    """
    open_gate(store)
    caplog.set_level(logging.INFO, logger="papra_suite.indexing")
    papra = SelectivelyRefusingPapra(refusing=DOC_ID,
                                     error=PapraError("PATCH document failed: 413 too large", 413))
    indexed(store, fake_kz)
    add_papra_document(papra, DOC_ID)

    results = [await verify_once(store, papra, fake_kz) for _ in range(7)]

    assert papra.patch_calls == store_module.DELIVERY_MAX_FAILURES
    assert store.ledger_get(ORG, DOC_ID).delivery_failures == \
        store_module.DELIVERY_MAX_FAILURES
    # The pass still walks the reference and still says what it found.
    assert results[-1].scanned == 1 and results[-1].diverged == 1
    assert results[-1].blocked == 1
    assert results[-1].repaired == 0 and results[-1].suppressed == 0
    assert results[-1].lookup_errors == 0
    # ...without spending the repair budget or blaming a writer that was never there.
    assert store.ledger_get(ORG, DOC_ID).repair_count == 0
    assert store.ledger_stats()["repairs_24h"] == 0
    assert store.ledger_stats()["delivery_blocked"] == 1
    # Loud once, not every pass for the rest of the deployment's life.
    errors = [record.getMessage() for record in caplog.records
              if record.levelno >= logging.ERROR]
    blocked = [line for line in errors if "will not attempt" in line]
    assert len(blocked) == 1, errors
    assert DOC_ID in blocked[0] and "413" in blocked[0]
    assert "diverged more than twice in 24h" not in caplog.text


async def test_a_blocked_document_is_back_in_play_once_it_converges(store, fake_kz):
    """Retiring the retries must not retire the eyes, or the way back.

    The usual end of a refusal is not us asking better: it is someone else putting the
    right text there — Papra's own OCR, a later upload, an operator. The pass still reads
    both sides of a blocked reference, so that convergence is recorded rather than lost,
    and recording it is what clears the counter: the document is a live one again, not one
    that stays retired because of a text it no longer has.
    """
    open_gate(store)
    papra = SelectivelyRefusingPapra(refusing=DOC_ID,
                                     error=PapraError("PATCH document failed: 413", 413))
    indexed(store, fake_kz)
    add_papra_document(papra, DOC_ID)
    for _ in range(store_module.DELIVERY_MAX_FAILURES):
        await verify_once(store, papra, fake_kz)
    assert store.ledger_stats()["delivery_blocked"] == 1

    # Papra's own pass produced the same text we had been trying to send. No write of ours
    # is involved, and none is attempted: the equality branch records the convergence.
    papra.document["content"] = KZ_TEXT
    result = await verify_once(store, papra, fake_kz)

    assert (result.repaired, result.blocked) == (0, 0)
    ref = store.ledger_get(ORG, DOC_ID)
    assert ref.delivered_sha == sha(KZ_TEXT)
    assert (ref.delivery_failures, ref.last_delivery_error_at) == (0, None)
    assert store.ledger_stats()["delivery_blocked"] == 0

    # And it is back in the retry loop rather than merely un-counted: when Kreuzakt produces
    # a newer extraction while Papra still holds our last delivered text, this pass writes
    # because the refusals it had were about a state it no longer is in.
    papra.refusing = None                        # whatever it was about it, it is over
    improved = KZ_TEXT + "\nZweite Seite verbessert"
    fake_kz.document = kz_doc(content=improved)
    result = await verify_once(store, papra, fake_kz)

    assert result.repaired == 1
    assert store.ledger_get(ORG, DOC_ID).delivered_sha == sha(improved)


async def test_a_read_error_does_not_count_toward_the_delivery_ceiling(store, fake_kz):
    """"Would not answer" is not "refused the write", and the two must not share a counter.

    An outage is the common case, and a pass that charged read failures to the ceiling
    would retire half a corpus from convergence on a bad afternoon — silently, since the
    retired references are the ones the pass stops writing.
    """
    open_gate(store)
    papra = FakePapra()
    papra.raise_on_get = PapraError("papra is down: 503", 503)
    indexed(store, fake_kz)

    for _ in range(store_module.DELIVERY_MAX_FAILURES * 2):
        result = await verify_once(store, papra, fake_kz)
        assert result.lookup_errors == 1        # one reference, one unreadable side
        assert result.blocked == 0

    assert store.ledger_get(ORG, DOC_ID).delivery_failures == 0
    assert store.ledger_stats()["delivery_blocked"] == 0


async def test_a_refused_write_is_counted_once_per_attempt_not_per_pass(store, fake_kz):
    """The counter counts attempted writes, so one pass is one attempt.

    `deliver_content` re-reads Papra before it writes, and both the index worker and the
    convergence pass call it. Charging the counter at the writer rather than in the pass is
    what makes that true for both callers, and it is why the ceiling cannot be reached by a
    document that was merely read a lot.
    """
    open_gate(store)
    papra = SelectivelyRefusingPapra(refusing=DOC_ID,
                                     error=PapraError("PATCH document failed: 502", 502))
    indexed(store, fake_kz)
    add_papra_document(papra, DOC_ID)

    await verify_once(store, papra, fake_kz)
    assert store.ledger_get(ORG, DOC_ID).delivery_failures == 1
    with pytest.raises(PapraError):
        await deliver_content(papra, store, store.ledger_get(ORG, DOC_ID), kz_doc(),
                              generation=1)
    assert store.ledger_get(ORG, DOC_ID).delivery_failures == 2


async def test_a_refusal_on_one_document_does_not_end_the_walk(store, fake_kz):
    """One refused PATCH must cost one document, not the corpus.

    Before this, `deliver_content` was awaited outside any `try`, so the PapraError left
    `verify_once` entirely: every reference after the refused one was skipped and the
    pass's whole `VerifyResult` was thrown away by the loop's blanket handler, leaving one
    log line as the only evidence. The pass covers a few hundred documents, so that is a
    corpus-wide blind spot caused by one bad document.
    """
    open_gate(store)
    refusal = PapraError("PATCH document failed: 502 bad gateway", 502)
    papra = SelectivelyRefusingPapra(refusing="doc-001", error=refusal)
    for document_id in ("doc-001", "doc-002"):
        seed_ref(store, document_id=document_id)
        add_papra_document(papra, document_id)
    fake_kz.document = kz_doc()

    result = await verify_once(store, papra, fake_kz)

    assert (result.scanned, result.diverged, result.repaired) == (2, 2, 1)
    assert result.lookup_errors == 1
    assert papra.documents[(ORG, "doc-001")]["content"] == PAPRA_TEXT   # refused, untouched
    assert papra.documents[(ORG, "doc-002")]["content"] == KZ_TEXT
    assert store.ledger_get(ORG, "doc-002").repair_count == 1
    assert store.ledger_get(ORG, "doc-001").repair_count == 0


async def test_a_rebuilt_index_stops_the_pass_before_the_next_reference_of_its_page(
        store, fake_kz, monkeypatch, caplog):
    """An id from a destroyed index must not be asked of the index that replaced it.

    The pass reads the epoch once, then walks pages of references stamped with it. A rebuild
    that lands mid-page therefore leaves the walk holding ids from an index that no longer
    exists, and the next `kz.get_document(kreuzakt_id)` is asked of whatever answers now —
    ids restart at 1 on a restore, so the answer describes some other document. Nothing is
    destroyed by that: `deliver_content` fences on the epoch, which is what
    `test_a_rebuild_mid_pass_repairs_nothing_and_invents_no_second_writer` pins. What that
    fence does not cover is the branch that needs no write: when the foreign text happens to
    equal what Papra holds, the equality branch records a delivery receipt for a comparison
    that was never made against this document, and the pass then reports counts for an epoch
    that has been destroyed.

    So the epoch is re-read before each reference's two reads, and a moved epoch ends the
    pass — `ledger --reindex-all` has scheduled every one of those documents again already.
    Red before that: `papra.get_calls == 2` and `doc-002` came back with a `delivered_sha`
    written from a document that was not it.
    """
    caplog.set_level(logging.ERROR, logger="papra_suite.indexing")
    # Both references arrive in the page the pass is holding when the rebuild lands.
    monkeypatch.setattr(indexing, "VERIFY_PAGE_SIZE", 2)
    open_gate(store)
    papra = FakePapra()
    for document_id in ("doc-001", "doc-002"):
        seed_ref(store, document_id=document_id)
        add_papra_document(papra, document_id, content=KZ_TEXT)   # both already converged
    fake_kz.document = kz_doc()

    real_get = papra.get_document

    async def get_document_with_a_rebuild_inside_it(org, document_id):
        document = await real_get(org, document_id)
        if document_id == "doc-001":
            store.bump_generation()     # `ledger --invalidate` lands mid-flight
        return document

    monkeypatch.setattr(papra, "get_document", get_document_with_a_rebuild_inside_it)

    result = await verify_once(store, papra, fake_kz)

    assert papra.get_calls == 1, "the pass read the next reference after the index was rebuilt"
    assert result.scanned == 1
    assert store.ledger_get(ORG, "doc-002").delivered_sha is None, (
        "a delivery receipt was recorded from a comparison against a different document")
    assert "epoch 1" in caplog.text and "epoch 2" in caplog.text


async def test_a_malformed_index_side_id_costs_one_document_not_the_corpus(store, fake_kz):
    """The sibling of the test above, arriving through the other side of the pass.

    The document endpoint answers with a body whose `id` contradicts its own URL. Handing
    that out as a `KzDocument` looked harmless — an integer is an integer — until the write
    was refused: `deliver_content` charges the refusal to `kz_doc.id`, and
    `ledger_record_delivery_failure` raises `ValueError` for a non-positive one (a fence on
    `kreuzakt_id = NULL` matches no row, so it would silently charge nothing). `ValueError`
    is not a failure this pass may catch — swallowing it would hide real bugs in
    `indexing.py` — so before the client's positivity check it escaped `verify_once` and
    lost every reference after the bad one, which is the corpus-wide blind spot this pass
    promises not to commit.

    The fix is therefore at the boundary that read the value, and what is pinned here is
    the consequence: the malformed response is a lookup error, the pass walks on, and the
    next document is still repaired.
    """
    open_gate(store)
    papra = FakePapra()
    for document_id in ("doc-001", "doc-002"):
        add_papra_document(papra, document_id)
    seed_ref(store, document_id="doc-001", kreuzakt_id=7)
    seed_ref(store, document_id="doc-002", kreuzakt_id=8)
    fake_kz.serve_id_verbatim = True
    fake_kz.document = kz_doc(doc_id=8)                  # the healthy document
    fake_kz.documents[7] = {**fake_kz.documents[8], "id": 0}   # /7 answers "I am document 0"

    result = await verify_once(store, papra, fake_kz)

    assert (result.scanned, result.lookup_errors, result.repaired) == (2, 1, 1)
    assert papra.documents[(ORG, "doc-001")]["content"] == PAPRA_TEXT   # never even attempted
    assert papra.documents[(ORG, "doc-002")]["content"] == KZ_TEXT      # the walk carried on
    assert store.ledger_get(ORG, "doc-001").delivery_failures == 0     # nothing was charged
    assert store.ledger_get(ORG, "doc-002").delivered_sha == sha(KZ_TEXT)


# --- a document the user deleted in Papra ----------------------------------------

async def test_a_document_in_the_papra_trash_is_neither_repaired_nor_charged(
        store, fake_papra, fake_kz):
    """Writing into a deleted document resurrects it by side effect, so we do not write.

    `run_index_job` already refuses deleted documents for exactly this reason, and the
    walk's own SQL excludes `deleted_at` rows for the same reason, but neither the pass's
    fresh read nor the shared writer looked at Papra's own flag: with the ledger still
    calling a trashed document live — which is every soft-deleted document until Task 9's
    `reconcile_deletions` lands — the pass PATCHed the trash twice and then emitted the
    suppression ERROR, spending `repairs(24h)` on a document nobody is fighting over.
    """
    open_gate(store)
    indexed(store, fake_kz)
    fake_papra.document["content"] = PAPRA_TEXT
    fake_papra.document["isDeleted"] = True
    fake_papra.document["deletedAt"] = "2026-11-18 09:00:00"

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.scanned, result.diverged, result.repaired, result.suppressed) == (
        1, 0, 0, 0)
    assert fake_papra.patch_calls == 0
    assert store.ledger_get(ORG, DOC_ID).repair_count == 0
    assert fake_papra.document["content"] == PAPRA_TEXT


async def test_the_writer_refuses_a_document_papra_has_deleted(store, fake_papra, fake_kz):
    """The same guard in `deliver_content`, because that is the shared write boundary.

    The pass checks on its own read, and the worker checks at the top of the job; both
    can be raced by a deletion between the two reads, and a future inbound trigger has no
    such read at all. The permanent flag is the point: a retry answers the same way.
    """
    open_gate(store)
    indexed(store, fake_kz)
    ref = store.ledger_get(ORG, DOC_ID)
    fake_papra.document["content"] = PAPRA_TEXT
    fake_papra.document["deletedAt"] = "2026-11-18 09:00:00"

    with pytest.raises(IndexFailed) as excinfo:
        await deliver_content(fake_papra, store, ref, kz_doc(), generation=1)

    assert excinfo.value.permanent is True
    assert fake_papra.patch_calls == 0
    assert store.ledger_get(ORG, DOC_ID).delivered_sha is None


class DeletingOnSecondReadPapra(FakePapra):
    """Papra where the user deletes the document between the pass's read and the writer's.

    The shape of the race the shared-writer guard exists for: the pass looked at a live
    record, so its own check cannot be the last word, and the refusal arrives from inside
    the repair. What is worth pinning is not the refusal but the walk surviving it.
    """

    def __init__(self, *, deleting: str) -> None:
        super().__init__()
        self.deleting = deleting
        self.reads: dict[str, int] = {}

    async def get_document(self, org_id: str, document_id: str) -> dict:
        document = await super().get_document(org_id, document_id)
        if document_id != self.deleting:
            return document
        self.reads[document_id] = self.reads.get(document_id, 0) + 1
        if self.reads[document_id] > 1:      # live to the pass, trashed to the writer
            document["deletedAt"] = "2026-11-18 09:00:00"
        return document


async def test_a_deletion_between_the_two_reads_costs_one_document_not_the_pass(
        store, fake_kz):
    """The raced deletion is contained like any other refused repair.

    A document deleted between the pass's read and the writer's raises out of
    `deliver_content`, and an uncaught exception there is the Important-#1 failure again:
    the remaining references skipped and the whole `VerifyResult` thrown away. So the pass
    records one document and keeps walking.
    """
    open_gate(store)
    papra = DeletingOnSecondReadPapra(deleting="doc-001")
    for document_id in ("doc-001", "doc-002"):
        seed_ref(store, document_id=document_id)
        add_papra_document(papra, document_id)
    fake_kz.document = kz_doc()

    result = await verify_once(store, papra, fake_kz)

    assert (result.scanned, result.diverged, result.repaired) == (2, 2, 1)
    assert papra.documents[(ORG, "doc-001")]["content"] == PAPRA_TEXT
    assert papra.documents[(ORG, "doc-002")]["content"] == KZ_TEXT
    assert store.ledger_get(ORG, "doc-001").repair_count == 0


# --- the convergence pass ---------------------------------------------------------

async def test_papra_overwriting_us_is_detected_as_conflict_and_not_overwritten(
        store, fake_papra, fake_kz):
    """Slice 13: once we delivered text, unexpected non-empty Papra divergence is a conflict.

    Rather than silently overwriting text in Papra that no longer matches `delivered_sha`,
    the convergence pass records a conflict and leaves Papra untouched until an operator
    explicitly resolves it (Keep Papra or Replace with Kreuzakt).
    """
    open_gate(store)
    indexed(store, fake_kz, delivered_sha=sha(KZ_TEXT))   # we previously delivered KZ_TEXT
    fake_papra.document["content"] = PAPRA_TEXT

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.scanned, result.diverged, result.repaired, result.conflicts) == (1, 1, 0, 1)
    assert fake_papra.patch_calls == 0
    assert fake_papra.document["content"] == PAPRA_TEXT
    ref = store.ledger_get(ORG, DOC_ID)
    assert ref.repair_count == 0
    assert ref.delivery_failures == 0
    assert ref.content_conflict_held_sha == sha(PAPRA_TEXT)
    assert ref.content_conflict_new_sha == sha(KZ_TEXT)


async def test_a_converged_document_is_left_alone(store, fake_papra, fake_kz):
    """Equal text is equal text, whoever wrote it — no write, no repair counted.

    Without this the six-hourly pass would PATCH all five hundred documents every time
    and spend the suppression budget on documents that never diverged, so the number
    that is supposed to mean "this document keeps fighting us" would mean "the pass
    ran".
    """
    open_gate(store)
    indexed(store, fake_kz, delivered_sha=sha(KZ_TEXT))
    fake_papra.document["content"] = KZ_TEXT

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.diverged, result.repaired, result.suppressed) == (0, 0, 0)
    assert fake_papra.patch_calls == 0
    assert store.ledger_get(ORG, DOC_ID).repair_count == 0


async def test_a_row_that_never_recorded_a_delivery_records_one_without_writing(
        store, fake_papra, fake_kz):
    """Papra already holds our text but the ledger never stamped it: fix the ledger only.

    This is the state every document in the corpus reaches the moment the gate opens,
    because the documents were indexed while delivery was off and Papra's own
    extraction produced the same text. A pass that PATCHed on the ledger's memory alone
    would rewrite the archive on the first run after a flag flip.
    """
    open_gate(store)
    indexed(store, fake_kz)                     # bound; delivered_sha is NULL
    fake_papra.document["content"] = KZ_TEXT

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.diverged, result.repaired) == (0, 0)
    assert fake_papra.patch_calls == 0
    assert store.ledger_get(ORG, DOC_ID).delivered_sha == sha(KZ_TEXT)


async def test_the_borrowed_convergence_still_earns_a_receipt(store, fake_papra, fake_kz):
    """Text that arrived from somewhere else is still converged, and the ledger has to say so.

    This is the ordinary end of a handover rather than an edge case: Papra's own extraction and
    the index agree byte for byte, so nothing is owed to the record, while `delivered_sha` and
    `delivered_at` stay null because no write of ours ever happened — the text landed before the
    ledger knew about it. `ledger_stats()["delivered"]` counts `delivered_at IS NOT NULL`, so a
    corpus that converged this way keeps reporting itself as never delivered, and that column is
    how an operator decides the gate may stay open.

    It is pinned on `deliver_content` and not on the pass that walks it, because the writer is
    the shared boundary both live callers reach with the same state: the index job's closing
    write and the convergence pass.

    Two nested conditions, so two mutants, and each is caught differently — measured, not reasoned:

    - disable the inner `if ref.delivered_sha != sha`: the outcome stays `skipped-current`, so the
      call passes the first assertion and fails lower down, on the receipt SHA.
    - disable the outer `if sha == sha_of(papra_content)`: the outcome becomes `delivered`, so it
      fails at the first assertion and takes the sibling test with it.

    No single mutation shows both halves; an earlier version of this paragraph claimed one did. What
    the receipt assertion itself pins is the stamp the write was made under — a fact about
    `ledger_record_delivery`, not a fence: the row cannot disagree with the `generation` passed in
    above. The fence is the rebuild test's job, and it has its own tests.
    """
    open_gate(store)
    indexed(store, fake_kz)                     # bound; delivered_sha is NULL
    fake_papra.document["content"] = KZ_TEXT    # Papra's own pass produced the index's text
    ref = store.ledger_get(ORG, DOC_ID)

    outcome = await deliver_content(fake_papra, store, ref, kz_doc(),
                                    generation=store.get_generation())

    assert outcome == SKIPPED_CURRENT           # nothing owed, so nothing written
    after = store.ledger_get(ORG, DOC_ID)
    assert after.delivered_sha == sha(KZ_TEXT)  # the equality is recorded as a receipt
    assert after.delivered_at == KZ_UPDATED_AT  # the index's own stamp for that extraction
    assert after.delivered_generation == store.get_generation()
    assert fake_papra.patch_calls == 0          # the ledger caught up; the record was not touched
    assert fake_papra.patched == []


async def test_a_convergence_that_already_holds_its_receipt_writes_it_nowhere(
        store, fake_papra, fake_kz, monkeypatch):
    """The same equality with the receipt already present: this path writes nothing at all.

    The guard above the receipt is the difference between a pass that observes a converged
    archive and one that rewrites it. `ledger_record_delivery` stamps `delivered_at` from the
    index document's own `updated_at`, so re-issuing it every pass would quietly redefine the
    column from "when this text was delivered" to "when a pass last looked at it" — and the
    six-hourly walk would spend one ledger write per document to repeat a fact that had not
    changed. The store's own UPDATE is indistinguishable between a fresh receipt and a
    restamped one, so the absence of the write is asserted on the method itself.
    """
    open_gate(store)
    indexed(store, fake_kz, delivered_sha=sha(KZ_TEXT))   # the receipt is already there
    fake_papra.document["content"] = KZ_TEXT
    ref = store.ledger_get(ORG, DOC_ID)
    # Wrapped after the seeding, or the fixture's own `ledger_record_delivery` would land in the
    # list this test reads as "the pass wrote a receipt".
    receipts: list[str] = []
    real = store.ledger_record_delivery

    def spy(**kwargs):
        receipts.append(kwargs["delivered_sha"])
        return real(**kwargs)

    monkeypatch.setattr(store, "ledger_record_delivery", spy)

    outcome = await deliver_content(fake_papra, store, ref, kz_doc(),
                                    generation=store.get_generation())

    assert outcome == SKIPPED_CURRENT
    assert receipts == [], "the equality branch re-issued a receipt it had already written"
    assert fake_papra.patch_calls == 0
    # `seed_ref`'s stamp is later than the index's own, so a re-write would move the column
    # backwards instead of being invisible: it still says when that delivery happened.
    assert store.ledger_get(ORG, DOC_ID).delivered_at == "2026-11-17 20:03:00"


async def test_a_shorter_re_extraction_is_a_refusal_the_convergence_pass_reports(
        store, fake_papra, fake_kz, caplog):
    """The gate and the handover collide, and the collision is the point of the gate.

    A re-index that produces materially shorter text — a model change, a page budget set too low, a
    renderer that gave up on page three — is what the convergence pass would faithfully write into
    Papra, destroying the longer text that was there. Under the default policy it is refused,
    counted once in the corpus counter, and charged to neither the repair budget nor the reference.
    This is the behaviour an operator trades away with `PAPRA_CONTENT_SHRINK_POLICY=allow`, so it is
    pinned here rather than discovered during a handover.
    """
    caplog.set_level(logging.WARNING, logger="papra_suite.indexing")
    shrink_store(store, fake_kz, fake_papra, held=FULL_TEXT)
    # The index now answers with less text for the same document: a re-extraction that lost pages.
    fake_kz.document = kz_doc(content=DEGRADED_TEXT)

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.diverged, result.repaired, result.suppressed) == (1, 0, 0)
    assert fake_papra.patched == []
    assert fake_papra.document["content"] == FULL_TEXT
    assert store.get_setting(CONTENT_SHRINK_REFUSALS_SETTING) == "1"
    assert store.ledger_get(ORG, DOC_ID).repair_count == 0
    assert "will not replace" in caplog.text


async def test_both_sides_are_read_fresh_on_every_pass(store, fake_papra, fake_kz):
    """Nothing is cached across passes, on either side.

    Kreuzakt's text can change under a row — a re-index after a model change, an
    operator's reprocess — and Papra's can change an hour after we wrote it. A pass
    that trusted `delivered_sha` on either side would stop seeing exactly the drift it
    is here for.
    """
    open_gate(store)
    # Pinned to `allow` on purpose. This test is about *which side is read* — nothing cached across
    # passes — and the second half of it re-extracts the document into materially shorter text,
    # which under the default policy is a refusal rather than a repair. That collision is real, and
    # it is
    # tested on its own in
    # `test_a_shorter_re_extraction_is_a_refusal_the_convergence_pass_reports`; leaving this one to
    # inherit the default would have it assert a refusal while claiming to assert a repair.
    store.set_setting(CONTENT_SHRINK_POLICY_SETTING, "allow")
    indexed(store, fake_kz)
    fake_papra.document["content"] = PAPRA_TEXT

    first = await verify_once(store, fake_papra, fake_kz)
    assert (first.diverged, first.repaired) == (1, 1)
    reads_after_first = fake_papra.get_calls
    assert fake_papra.document["content"] == KZ_TEXT

    fake_kz.document = kz_doc(content="Neuer Text nach erneutem Re-Index")
    second = await verify_once(store, fake_papra, fake_kz)

    assert (second.diverged, second.repaired) == (1, 1)
    assert fake_papra.document["content"] == "Neuer Text nach erneutem Re-Index"
    assert fake_papra.get_calls > reads_after_first


async def test_repair_suppressed_after_two_divergences_in_24h(store, fake_papra, fake_kz,
                                                              caplog):
    """A document that flip-flops twice in a day is somebody else's problem, loudly.

    Two writers on one column cannot be won by writing harder: the third repair of the
    same fight burns a VLM round trip and a PATCH to lose the text again. So the pass
    counts the fight, stops joining it, and says so at ERROR.

    The wording is pinned as well as the behaviour, and in both directions: the line names
    the observable and the document and no culprit, because the same counter is reached by
    a second writer, by Papra's own extraction landing again after our write, and by a
    delivery that raced a job nobody is fighting over. Pointing at Kreuzakt's reprocess
    endpoint — or at "two writers" — sends the operator to look for a thing that may not
    exist, which is the opposite of the fix.
    """
    open_gate(store)
    caplog.set_level(logging.INFO, logger="papra_suite.indexing")
    indexed(store, fake_kz)

    for _ in range(3):
        # Papra's column is cleared between every pair of passes (blank column is not a
        # non-empty content conflict, so the pass keeps repairing until the 24h ceiling).
        fake_papra.document["content"] = ""
        result = await verify_once(store, fake_papra, fake_kz)

    assert result.suppressed == 1
    assert fake_papra.patch_calls == 2               # passes 1 and 2 repaired, 3 held back
    assert fake_papra.document["content"] == ""
    assert any("diverged more than twice in 24h" in record.getMessage()
               for record in caplog.records)
    assert "this pass cannot say who wrote it" in caplog.text   # the neutral wording
    assert "two writers are competing" not in caplog.text      # and no verdict
    assert "reprocess" not in caplog.text
    assert DOC_ID in caplog.text


async def test_a_suppressed_document_is_repaired_again_after_the_window(store, fake_papra,
                                                                        fake_kz):
    """The budget is a rolling day, not a lifetime ban on one unlucky document.

    `ledger_bump_repair` resets when the previous repair falls out of the window; a
    suppression that never expired would mean a document which had one bad afternoon is
    abandoned for good, and nothing would say so.
    """
    open_gate(store)
    indexed(store, fake_kz)
    for _ in range(3):
        fake_papra.document["content"] = ""              # the fight, as above
        await verify_once(store, fake_papra, fake_kz)
    assert fake_papra.patch_calls == 2

    # Age the repair record rather than the clock: this is the row the store writes,
    # and moving the wall clock would move the window with it (see test_main.py, which
    # ages rows the same way to test retention).
    with store._conn:
        store._conn.execute("UPDATE index_ledger SET last_repair_at = '2000-01-01 00:00:00'")

    result = await verify_once(store, fake_papra, fake_kz)
    assert (result.diverged, result.repaired, result.suppressed) == (1, 1, 0)


async def test_an_empty_extraction_does_not_spend_the_repair_budget(store, fake_papra,
                                                                    fake_kz):
    """A document we refuse to write is not a document we failed to repair.

    The suppression budget answers "how many times did we try and lose". A blank scan is
    a decision not to try, so it must not consume it — otherwise a document that is
    empty for a day, then gets a real extraction, meets a pass that has already decided
    to leave it alone.
    """
    open_gate(store)
    indexed(store, fake_kz, content="   ")
    fake_papra.document["content"] = "Vorhandener Text"

    for _ in range(3):
        result = await verify_once(store, fake_papra, fake_kz)

    assert (result.suppressed, result.empty) == (0, 1)
    assert result.diverged == 0
    assert fake_papra.patch_calls == 0
    assert store.ledger_get(ORG, DOC_ID).repair_count == 0
    assert fake_papra.document["content"] == "Vorhandener Text"
    assert store.ledger_stats()["extraction_empty"] == 1


async def test_lookup_error_fails_closed_and_is_counted(store, fake_papra, fake_kz):
    """An unreadable side is not a divergence.

    "Papra did not answer" cannot be told apart from "Papra's text is wrong" from here,
    and repairing on that reading means writing text into a document whose state we do
    not know — and spending a repair on it. So the row is counted and left alone.
    """
    open_gate(store)
    indexed(store, fake_kz)
    fake_papra.raise_on_get = PapraError("GET document failed: 500", 500)

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.scanned, result.diverged, result.repaired) == (1, 0, 0)
    assert result.lookup_errors == 1
    assert fake_papra.patch_calls == 0
    assert store.ledger_get(ORG, DOC_ID).repair_count == 0


async def test_a_kreuzakt_that_does_not_answer_is_counted_the_same_way(store, fake_papra,
                                                                       fake_kz):
    """The other side can fail too, and the rule is the same: no answer, no write."""
    open_gate(store)
    indexed(store, fake_kz)
    fake_kz.missing_document_ids.add(7)   # the read endpoint answers 404 for our id

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.diverged, result.repaired) == (0, 0)
    assert result.lookup_errors == 1
    assert fake_papra.patch_calls == 0


async def test_wrong_generation_row_is_not_repaired(store, fake_papra, fake_kz):
    """After a rebuild the ledger's integers describe an index that no longer exists.

    Repairing one would write text we cannot vouch for into Papra while the corpus is
    still being re-indexed, so the walk is generation-scoped and sees nothing at all.
    """
    open_gate(store)
    indexed(store, fake_kz)
    fake_papra.document["content"] = PAPRA_TEXT
    store.bump_generation()

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.scanned, result.diverged, result.repaired) == (0, 0, 0)
    assert fake_papra.patch_calls == 0


async def test_a_deleted_reference_is_not_repaired(store, fake_papra, fake_kz):
    """A document the user deleted is not ours to bring back by writing into it."""
    open_gate(store)
    indexed(store, fake_kz)
    fake_papra.document["content"] = PAPRA_TEXT
    store.ledger_mark_deleted(papra_org_id=ORG, papra_document_id=DOC_ID)

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.scanned, result.repaired) == (0, 0)
    assert fake_papra.patch_calls == 0


async def test_a_row_indexed_while_delivery_was_off_is_the_one_being_repaired(
        store, fake_papra, fake_kz):
    """The population this pass exists for, established rather than asserted of.

    The corpus reaches the gate open with rows bound to the current generation, Papra
    holding its own mangled extraction, and `delivered_sha` empty — indexed while
    delivery was off. If the walk filtered on "we wrote this one", the flip would
    converge nothing and look healthy.
    """
    indexed(store, fake_kz)                          # gate off: indexed, never delivered
    fake_papra.document["content"] = PAPRA_TEXT
    store.set_setting("index_content_delivery", "true")   # the flag flip, same rows

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.scanned, result.diverged, result.repaired) == (1, 1, 1)
    assert fake_papra.document["content"] == KZ_TEXT


async def test_the_walk_pages_the_ledger_and_sees_every_reference_once(store, fake_papra,
                                                                       fake_kz,
                                                                       monkeypatch):
    """Five hundred documents is a page-and-a-half, and a page boundary must not repeat.

    The cursor is the `(papra_org_id, papra_document_id)` key the walk already orders
    by, so a page that came back twice would repair the same documents twice, spend
    their repair budgets, and report the corpus as twice as broken as it is.
    """
    open_gate(store)
    total = 150
    for index in range(total):
        document_id = f"doc-{index:03d}"
        seed_ref(store, document_id=document_id)
        add_papra_document(fake_papra, document_id)
    fake_kz.document = kz_doc()

    cursors: list = []
    real = store.ledger_delivered_refs

    def spy(*, generation, after=None, org_ids=None, limit=100):
        cursors.append(after)
        return real(generation=generation, after=after, org_ids=org_ids, limit=limit)

    monkeypatch.setattr(store, "ledger_delivered_refs", spy)

    result = await verify_once(store, fake_papra, fake_kz)

    assert (result.scanned, result.diverged, result.repaired) == (total, total, total)
    assert fake_papra.patch_calls == total
    assert cursors[0] is None and len(cursors) == 2
    assert cursors[1] == (ORG, "doc-099")


async def test_the_verification_walk_asks_the_index_about_every_row_it_pages_past(
        store, fake_papra, fake_kz, monkeypatch):
    """Six references, two to a ledger page: the walk comes back for rows three to six.

    The paging test above reaches a second page the expensive way — a hundred and fifty
    references against the production page size of a hundred — and it binds every one of them to
    the same Kreuzakt id, so what it proves is that no reference is repaired twice. What nothing
    pinned is the other half: rows that are individually distinguishable on both sides of the
    comparison, and a keyset that has to cross a bucket boundary on the way. So the page size
    moves here, the way `small_pages` moves the listing's in the deletion module — it is a
    constant of the pass — and six rows say what a hundred and fifty said about one.

    The index answers 404 for all six, so no write is in play and "which ids was the walk asked
    about" is the observable. `VerifyResult` cannot carry that claim on its own: it counts the
    references it reached, so a walk that stopped after the first page reports a tidy two scanned
    and two lookup errors out of a bucket of six. The other half of the assertion is the bucket
    boundary — `ledger_delivered_refs` filters on the generation and on `deleted_at` and never on
    the bucket, so the sixth reference, which sits in another one, is row six of the ordering
    rather than invisible.
    """
    open_gate(store)
    monkeypatch.setattr(indexing, "VERIFY_PAGE_SIZE", 2)
    for position in range(5):
        document_id = f"doc-00{position}"
        seed_ref(store, document_id=document_id, kreuzakt_id=11 + position,
                 delivered_sha=sha(KZ_TEXT))
        add_papra_document(fake_papra, document_id)
    seed_ref(store, org=OTHER_ORG, document_id="doc-000", kreuzakt_id=16,
             delivered_sha=sha(KZ_TEXT))
    add_papra_document(fake_papra, "doc-000", org=OTHER_ORG)
    fake_kz.missing_document_ids.update(range(11, 17))   # the index holds none of them

    result = await verify_once(store, fake_papra, fake_kz)

    asked = {int(route.rsplit("/", 1)[1]) for method, route in fake_kz.calls
             if method == "GET" and route.startswith("/api/documents/")}
    assert asked == {11, 12, 13, 14, 15, 16}, "the walk never came back for the next page"
    assert result.scanned == 6              # row six is the other bucket's, and it was read
    assert result.lookup_errors == 6        # an index that will not answer is not a divergence
    assert fake_papra.patch_calls == 0


# --- the notes cap, shipped here because Task 8 writes the field ------------------

async def test_the_extraction_empty_counter_moves_with_the_gate_shut(store, fake_papra,
                                                                     job, fake_kz):
    """`extraction-empty` has to mean something in the configuration every deployment is in.

    Until now the sentinel was written only on the delivery paths, and `verify_once`
    returns the moment the gate is shut — so with `PAPRA_INDEX_CONTENT_DELIVERY=false`,
    which is every deployment until the handover and the state README steps 1-2 tell the
    operator to occupy for days, the number `check` advertises as "the count to look at
    when a document should have been OCR'd and wasn't" could only ever read 0. Recording
    emptiness is a ledger observation about the index, not a delivery, so the gate does
    not govern it.
    """
    store.set_setting("index_content_delivery", "false")     # the default; said out loud
    fake_kz.document = kz_doc(content="   \n")

    outcome = await run_index_job(fake_kz, store, job, papra=fake_papra,
                                  poll_s=0, wait_timeout_s=5)

    assert outcome.delivered is False
    assert fake_papra.patch_calls == 0
    assert store.ledger_stats()["extraction_empty"] == 1
    assert store.ledger_get(ORG, DOC_ID).delivered_sha == EMPTY_EXTRACTION_SHA


def test_short_notes_are_returned_unchanged():
    assert truncate_notes("Rechnung über 1.234,56 €") == "Rechnung über 1.234,56 €"
    assert truncate_notes("") == ""


def test_notes_are_cut_at_the_last_newline_below_the_limit():
    """A note is prose; a cut that keeps whole lines reads like a note.

    The `…` is what tells a reader the sentence went on, so silently dropping the tail
    cannot be mistaken for the document's own ending.
    """
    line = "z" * 100
    text = "\n".join([line] * 200)

    result = truncate_notes(text, limit=2000)

    cut = len(result) - 1
    assert result.endswith("…")
    assert text[:cut] == result[:-1]              # shortened, never rewritten
    assert text[cut] == "\n"                      # the cut landed on a line boundary
    assert "\n" not in text[cut + 1:2000]         # and it was the last one under it
    assert len(result) <= 2001


def test_notes_without_newlines_are_cut_at_a_word():
    """Papra's `notes` is one field, and a cut mid-word is a broken amount or IBAN.

    "1.234,5" is not a truncated number, it is a wrong one, in a field a reader quotes.
    """
    text = "wort " * 900

    result = truncate_notes(text, limit=2000)

    assert result.endswith("wort…")               # a whole word, or none of it
    assert result[:-1].rstrip() == text[:len(result) - 1].rstrip()
    assert len(result) <= 2001


def test_notes_with_no_whitespace_at_all_stay_inside_the_cap():
    result = truncate_notes("x" * 5000, limit=2000)
    assert len(result) == 2001                    # nothing to cut on, so cut at the cap
    assert result.endswith("…")


def test_notes_never_exceed_papras_own_cap():
    """2048 is Papra's limit, and a `limit` argument cannot be allowed to exceed it.

    The field is bounded, so a caller asking for 5000 characters would turn a delivery
    into a 4xx and a failed job rather than a shorter note.
    """
    result = truncate_notes("wort " * 5000, limit=5000)
    assert len(result) <= 2048


# --- Slice 13: fingerprint-protected content delivery & conflict resolution --------


async def test_initial_delivery_with_no_delivered_sha_writes_normally(store, fake_papra, fake_kz):
    """When delivered_sha is None (first delivery), existing Papra text is not a conflict."""
    open_gate(store)
    indexed(store, fake_kz, content=FULL_TEXT, delivered_sha=None)
    fake_papra.document["content"] = DEGRADED_TEXT
    ref = store.ledger_get(ORG, DOC_ID)

    outcome = await deliver_content(fake_papra, store, ref, kz_doc(content=FULL_TEXT),
                                    generation=1)

    assert outcome == indexing.DELIVERED
    assert fake_papra.document["content"] == FULL_TEXT
    after = store.ledger_get(ORG, DOC_ID)
    assert after.delivered_sha == sha(FULL_TEXT)
    assert after.content_conflict_at is None


async def test_subsequent_delivery_updates_cleanly_when_papra_still_matches_delivered_sha(
        store, fake_papra, fake_kz):
    """If Papra still holds our last delivered text, an improved Kreuzakt extraction lands."""
    open_gate(store)
    indexed(store, fake_kz, content=DEGRADED_TEXT, delivered_sha=sha(DEGRADED_TEXT))
    fake_papra.document["content"] = DEGRADED_TEXT
    ref = store.ledger_get(ORG, DOC_ID)

    outcome = await deliver_content(fake_papra, store, ref, kz_doc(content=FULL_TEXT),
                                    generation=1)

    assert outcome == indexing.DELIVERED
    assert fake_papra.document["content"] == FULL_TEXT
    after = store.ledger_get(ORG, DOC_ID)
    assert after.delivered_sha == sha(FULL_TEXT)
    assert after.content_conflict_at is None


async def test_diverged_papra_content_records_conflict_and_skips_without_patching(
        store, fake_papra, fake_kz, caplog):
    """Non-empty Papra text that differs from delivered_sha is never silently overwritten."""
    open_gate(store)
    caplog.set_level(logging.WARNING, logger="papra_suite.indexing")
    indexed(store, fake_kz, content=FULL_TEXT, delivered_sha=sha(DEGRADED_TEXT))
    edited = "Benutzer hat den Text manuell korrigiert"
    fake_papra.document["content"] = edited
    ref = store.ledger_get(ORG, DOC_ID)

    outcome = await deliver_content(fake_papra, store, ref, kz_doc(content=FULL_TEXT),
                                    generation=1)

    assert outcome == indexing.SKIPPED_CONFLICT
    assert fake_papra.patch_calls == 0
    assert fake_papra.document["content"] == edited
    after = store.ledger_get(ORG, DOC_ID)
    assert after.delivered_sha == sha(DEGRADED_TEXT)
    assert after.content_conflict_at is not None
    assert after.content_conflict_held_sha == sha(edited)
    assert after.content_conflict_new_sha == sha(FULL_TEXT)
    assert len(store.ledger_list_content_conflicts()) == 1
    assert "conflict" in caplog.text.lower()
    assert "cas" in caplog.text.lower() or "compare-and-swap" in caplog.text.lower()


async def test_resolve_keep_papra_protects_from_deliver_and_verify(store, fake_papra, fake_kz):
    """Keep Papra sets content_protected=True, clears conflict, and blocks future writes."""
    open_gate(store)
    indexed(store, fake_kz, content=FULL_TEXT, delivered_sha=sha(DEGRADED_TEXT))
    edited = "Manuelle Papra-Version"
    fake_papra.document["content"] = edited
    ref = store.ledger_get(ORG, DOC_ID)
    assert await deliver_content(fake_papra, store, ref, kz_doc(content=FULL_TEXT),
                                 generation=1) == indexing.SKIPPED_CONFLICT

    res = await indexing.resolve_content_conflict(
        fake_papra, fake_kz, store,
        papra_org_id=ORG, papra_document_id=DOC_ID, action="keep_papra",
    )
    assert res == "kept-papra"
    after = store.ledger_get(ORG, DOC_ID)
    assert after.content_protected is True
    assert after.content_conflict_at is None
    assert store.ledger_list_content_conflicts() == []

    # Future deliver_content returns SKIPPED_PROTECTED without PATCHing.
    assert await deliver_content(fake_papra, store, ref, kz_doc(content=FULL_TEXT),
                                 generation=1) == indexing.SKIPPED_PROTECTED
    assert fake_papra.patch_calls == 0
    assert fake_papra.document["content"] == edited

    # Future verify_once skips early and counts protected, with no PATCH.
    reads_before = fake_papra.get_calls
    v = await verify_once(store, fake_papra, fake_kz)
    assert (v.scanned, v.protected, v.diverged, v.repaired, v.conflicts) == (1, 1, 0, 0, 0)
    assert fake_papra.patch_calls == 0
    assert fake_papra.get_calls == reads_before


async def test_resolve_replace_overwrites_even_across_shrink_gate_and_clears_protection(
        store, fake_papra, fake_kz):
    """Explicit Replace overwrites Papra, overrides shrink gate, updates sha, clears protection."""
    open_gate(store)
    # Kreuzakt text is shorter than Papra text so shrink gate would normally refuse.
    indexed(store, fake_kz, content=DEGRADED_TEXT, delivered_sha=sha(KZ_TEXT))
    fake_papra.document["content"] = FULL_TEXT
    store.ledger_record_content_conflict(ORG, DOC_ID, held_sha=sha(FULL_TEXT),
                                         new_sha=sha(DEGRADED_TEXT))
    store.ledger_resolve_content_keep_papra(ORG, DOC_ID)
    assert store.ledger_get(ORG, DOC_ID).content_protected is True

    res = await indexing.resolve_content_conflict(
        fake_papra, fake_kz, store,
        papra_org_id=ORG, papra_document_id=DOC_ID, action="replace",
    )

    assert res == "replaced"
    assert fake_papra.patch_calls == 1
    assert fake_papra.document["content"] == DEGRADED_TEXT
    after = store.ledger_get(ORG, DOC_ID)
    assert after.delivered_sha == sha(DEGRADED_TEXT)
    assert after.content_protected is False
    assert after.content_conflict_at is None
    assert after.content_conflict_held_sha is None
    assert after.content_conflict_new_sha is None


async def test_resolve_replace_still_enforces_generation_fence_and_deleted_guard(
        store, fake_papra, fake_kz, monkeypatch):
    """force_conflict=True never bypasses the generation fence or deleted-document guard."""
    open_gate(store)
    indexed(store, fake_kz, content=FULL_TEXT, delivered_sha=sha(DEGRADED_TEXT))
    fake_papra.document["content"] = PAPRA_TEXT

    # 1. Deleted document in Papra is still refused permanently.
    fake_papra.document["isDeleted"] = True
    with pytest.raises(IndexFailed) as exc_del:
        await indexing.resolve_content_conflict(
            fake_papra, fake_kz, store,
            papra_org_id=ORG, papra_document_id=DOC_ID, action="replace",
        )
    assert exc_del.value.permanent is True
    assert fake_papra.patch_calls == 0
    fake_papra.document["isDeleted"] = False

    # 2. Mid-flight generation bump during Papra GET still raises GenerationSuperseded.
    real_get = fake_papra.get_document

    async def get_then_bump(org_id, doc_id):
        doc = await real_get(org_id, doc_id)
        store.bump_generation()
        return doc

    monkeypatch.setattr(fake_papra, "get_document", get_then_bump)
    with pytest.raises(GenerationSuperseded):
        await indexing.resolve_content_conflict(
            fake_papra, fake_kz, store,
            papra_org_id=ORG, papra_document_id=DOC_ID, action="replace",
        )
    assert fake_papra.patch_calls == 0


async def test_resolve_content_conflict_validation_and_edge_cases(store, fake_papra, fake_kz):
    """Invalid action, missing row, unbound/stale row, and already-current outcomes."""
    open_gate(store)
    with pytest.raises(ValueError):
        await indexing.resolve_content_conflict(
            fake_papra, fake_kz, store,
            papra_org_id=ORG, papra_document_id=DOC_ID, action="invalid",
        )

    with pytest.raises(KeyError):
        await indexing.resolve_content_conflict(
            fake_papra, fake_kz, store,
            papra_org_id=ORG, papra_document_id="missing", action="keep_papra",
        )
    with pytest.raises(KeyError):
        await indexing.resolve_content_conflict(
            fake_papra, fake_kz, store,
            papra_org_id=ORG, papra_document_id="missing", action="replace",
        )

    # Unbound reference raises IndexFailed.
    store.ledger_upsert_reference(papra_org_id=ORG, papra_document_id="doc-unbound",
                                  file_hash=HASH, papra_original_name=NAME)
    with pytest.raises(IndexFailed):
        await indexing.resolve_content_conflict(
            fake_papra, fake_kz, store,
            papra_org_id=ORG, papra_document_id="doc-unbound", action="replace",
        )

    # Stale generation raises IndexFailed.
    indexed(store, fake_kz, content=FULL_TEXT, delivered_sha=sha(DEGRADED_TEXT))
    store.bump_generation()
    with pytest.raises(IndexFailed):
        await indexing.resolve_content_conflict(
            fake_papra, fake_kz, store,
            papra_org_id=ORG, papra_document_id=DOC_ID, action="replace",
        )

    # Rebind to current generation; if Papra already matches, returns skipped-current & clears.
    store.ledger_set_kreuzakt_id(papra_org_id=ORG, papra_document_id=DOC_ID,
                                 kreuzakt_id=7, generation=2)
    store.ledger_resolve_content_keep_papra(ORG, DOC_ID)
    fake_papra.document["content"] = FULL_TEXT
    res = await indexing.resolve_content_conflict(
        fake_papra, fake_kz, store,
        papra_org_id=ORG, papra_document_id=DOC_ID, action="replace",
    )
    assert res == SKIPPED_CURRENT
    assert store.ledger_get(ORG, DOC_ID).content_protected is False
    assert fake_papra.patch_calls == 0


async def test_empty_extraction_preserves_prior_delivered_sha_and_active_conflict(
        store, fake_papra, fake_kz):
    """Empty extraction must never wipe an earlier delivered_sha or active conflict."""
    open_gate(store)
    t1 = "Erste ausgelieferte Transkription"
    t2 = "Manuelle Bearbeitung in Papra"
    t3 = "Spaetere neue Extraktion aus Kreuzakt"
    indexed(store, fake_kz, content=t1, delivered_sha=sha(t1))
    fake_papra.document["content"] = t2
    ref = store.ledger_get(ORG, DOC_ID)

    # First, non-empty divergence records a conflict.
    assert await deliver_content(fake_papra, store, ref, kz_doc(content=t3),
                                 generation=1) == indexing.SKIPPED_CONFLICT
    conflict_before = store.ledger_get(ORG, DOC_ID)
    assert conflict_before.delivered_sha == sha(t1)
    assert conflict_before.content_conflict_at is not None

    # Next, an empty extraction arrives: must NOT wipe delivered_sha or conflict state.
    assert await deliver_content(fake_papra, store, conflict_before, kz_doc(content=""),
                                 generation=1) == indexing.SKIPPED_EMPTY
    after_empty = store.ledger_get(ORG, DOC_ID)
    assert after_empty.delivered_sha == sha(t1)
    assert after_empty.content_conflict_at == conflict_before.content_conflict_at
    assert after_empty.content_conflict_held_sha == sha(t2)
    assert after_empty.content_conflict_new_sha == sha(t3)

    # Later, a non-empty extraction arrives: MUST still detect conflict and not overwrite Papra.
    assert await deliver_content(fake_papra, store, after_empty, kz_doc(content=t3),
                                 generation=1) == indexing.SKIPPED_CONFLICT
    assert fake_papra.patch_calls == 0
    assert fake_papra.document["content"] == t2


async def test_forced_replace_does_not_clear_protection_when_generation_bumps_or_unbinds_mid_patch(
        store, fake_papra, fake_kz, monkeypatch):
    """If generation moves or binding drops during update_content, protection is NOT clobbered."""
    open_gate(store)
    indexed(store, fake_kz, content=FULL_TEXT, delivered_sha=sha(DEGRADED_TEXT))
    fake_papra.document["content"] = PAPRA_TEXT
    store.ledger_record_content_conflict(ORG, DOC_ID, held_sha=sha(PAPRA_TEXT),
                                         new_sha=sha(FULL_TEXT))
    store.ledger_resolve_content_keep_papra(ORG, DOC_ID)
    ref = store.ledger_get(ORG, DOC_ID)
    assert ref.content_protected is True and ref.delivered_sha == sha(DEGRADED_TEXT)

    real_update = fake_papra.update_content

    # (a) Unbind mid-PATCH: ledger_record_delivery refuses on WHERE kreuzakt_id IS NOT NULL.
    async def update_then_unbind(org_id, doc_id, content):
        res = await real_update(org_id, doc_id, content)
        store.ledger_unbind(expected_kreuzakt_id=7, generation=1, reason="mid-patch unbind",
                            papra_org_id=org_id, papra_document_id=doc_id)
        return res

    monkeypatch.setattr(fake_papra, "update_content", update_then_unbind)
    await deliver_content(fake_papra, store, ref, kz_doc(content=FULL_TEXT),
                          generation=1, force_conflict=True)
    after_unbind = store.ledger_get(ORG, DOC_ID)
    assert after_unbind.content_protected is True
    assert after_unbind.delivered_sha == sha(DEGRADED_TEXT)

    # (b) Rebind and bump generation mid-PATCH: raises GenerationSuperseded, nothing clobbered.
    store.ledger_set_kreuzakt_id(papra_org_id=ORG, papra_document_id=DOC_ID,
                                 kreuzakt_id=7, generation=1)
    fake_papra.document["content"] = PAPRA_TEXT
    ref = store.ledger_get(ORG, DOC_ID)

    async def update_then_bump(org_id, doc_id, content):
        res = await real_update(org_id, doc_id, content)
        store.bump_generation()
        return res

    monkeypatch.setattr(fake_papra, "update_content", update_then_bump)
    with pytest.raises(GenerationSuperseded):
        await deliver_content(fake_papra, store, ref, kz_doc(content=FULL_TEXT),
                              generation=1, force_conflict=True)
    after_bump = store.ledger_get(ORG, DOC_ID)
    assert after_bump.content_protected is True
    assert after_bump.delivered_sha == sha(DEGRADED_TEXT)


async def test_reverting_papra_back_to_delivered_sha_clears_stale_conflict_in_deliver_and_verify(
        store, fake_papra, fake_kz):
    """Once Papra converges back to delivered_sha, stale conflict metadata is cleared."""
    open_gate(store)
    t1 = KZ_TEXT
    t2 = PAPRA_TEXT
    indexed(store, fake_kz, content=t1, delivered_sha=sha(t1))

    # 1. Trigger conflict, then revert Papra to t1 -> verify_once clears the conflict.
    fake_papra.document["content"] = t2
    v1 = await verify_once(store, fake_papra, fake_kz)
    assert v1.conflicts == 1
    assert len(store.ledger_list_content_conflicts()) == 1

    fake_papra.document["content"] = t1
    v2 = await verify_once(store, fake_papra, fake_kz)
    assert (v2.diverged, v2.repaired, v2.conflicts) == (0, 0, 0)
    assert fake_papra.patch_calls == 0
    assert store.ledger_list_content_conflicts() == []
    assert store.ledger_get(ORG, DOC_ID).content_conflict_at is None

    # 2. Same scenario via deliver_content directly.
    fake_papra.document["content"] = t2
    ref = store.ledger_get(ORG, DOC_ID)
    assert await deliver_content(fake_papra, store, ref, kz_doc(content=t1),
                                 generation=1) == indexing.SKIPPED_CONFLICT
    assert len(store.ledger_list_content_conflicts()) == 1

    fake_papra.document["content"] = t1
    assert await deliver_content(fake_papra, store, ref, kz_doc(content=t1),
                                 generation=1) == SKIPPED_CURRENT
    assert fake_papra.patch_calls == 0
    assert store.ledger_list_content_conflicts() == []
    assert store.ledger_get(ORG, DOC_ID).content_conflict_at is None


async def test_resolve_replace_unbind_during_papra_get_raises_kreuzakt_id_superseded_without_patch(
        store, fake_papra, fake_kz, monkeypatch):
    """Same-generation unbind during papra.get_document aborts before update_content."""
    open_gate(store)
    indexed(store, fake_kz, content=FULL_TEXT, kreuzakt_id=7, delivered_sha=sha(DEGRADED_TEXT))
    fake_papra.document["content"] = PAPRA_TEXT
    store.ledger_record_content_conflict(ORG, DOC_ID, held_sha=sha(PAPRA_TEXT),
                                         new_sha=sha(FULL_TEXT))

    real_get = fake_papra.get_document

    async def get_then_unbind(org_id, doc_id):
        doc = await real_get(org_id, doc_id)
        store.ledger_unbind(expected_kreuzakt_id=7, generation=1, reason="mid-get unbind",
                            papra_org_id=org_id, papra_document_id=doc_id)
        return doc

    monkeypatch.setattr(fake_papra, "get_document", get_then_unbind)
    with pytest.raises(indexing.KreuzaktIdSuperseded):
        await indexing.resolve_content_conflict(
            fake_papra, fake_kz, store,
            papra_org_id=ORG, papra_document_id=DOC_ID, action="replace",
        )
    assert fake_papra.patch_calls == 0
    assert fake_papra.document["content"] == PAPRA_TEXT


async def test_same_generation_rebind_mid_patch_does_not_stamp_stale_sha_or_clear_protection(
        store, fake_papra, fake_kz, monkeypatch):
    """Same-generation rebind (7 -> 8) mid-PATCH must not stamp id=7's sha or clear protection."""
    open_gate(store)
    indexed(store, fake_kz, content=FULL_TEXT, kreuzakt_id=7, delivered_sha=sha(DEGRADED_TEXT))
    fake_papra.document["content"] = PAPRA_TEXT
    store.ledger_resolve_content_keep_papra(ORG, DOC_ID)
    ref = store.ledger_get(ORG, DOC_ID)
    assert ref.content_protected is True

    real_update = fake_papra.update_content

    async def update_then_rebind(org_id, doc_id, content):
        res = await real_update(org_id, doc_id, content)
        store.ledger_set_kreuzakt_id(papra_org_id=org_id, papra_document_id=doc_id,
                                     kreuzakt_id=8, generation=1)
        return res

    monkeypatch.setattr(fake_papra, "update_content", update_then_rebind)
    await deliver_content(fake_papra, store, ref, kz_doc(content=FULL_TEXT, doc_id=7),
                          generation=1, force_conflict=True)

    after = store.ledger_get(ORG, DOC_ID)
    assert after.kreuzakt_id == 8
    assert after.delivered_generation == 1
    assert after.delivered_sha == sha(DEGRADED_TEXT)
    assert after.content_protected is True
