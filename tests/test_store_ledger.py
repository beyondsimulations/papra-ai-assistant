"""The `index_ledger` API.

The ledger is the authorization boundary: Kreuzakt has no tenancy, so every MCP
handler resolves a Kreuzakt id through these rows and returns Papra identities
only for what comes back. That makes two properties load-bearing rather than
cosmetic, and the tests below are organised around them:

* **Resolution fails closed.** A row whose `delivered_generation` is not the
  current one, or whose `deleted_at` is set, must not resolve — a Kreuzakt id is
  only meaningful inside one index generation, and after a rebuild the same
  integer names a different document.
* **Deletes are reference-counted.** Kreuzakt dedupes by file hash, so identical
  bytes in two Papra buckets produce one Kreuzakt document and two ledger rows.
  Deleting one reference must never be enough to destroy the shared document.
"""

import dataclasses
import sqlite3

import pytest

import papra_suite.store as store_module
from papra_suite.store import EMPTY_EXTRACTION_SHA, LedgerRef, Store

H = "ab" * 32


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    yield store
    store.close()


def two_refs(store):
    """Two buckets, same bytes, therefore one Kreuzakt document (id 7)."""
    for org, doc in (("org-a", "doc-1"), ("org-b", "doc-2")):
        store.ledger_upsert_reference(papra_org_id=org, papra_document_id=doc,
                                      file_hash=H, papra_original_name=f"{doc}.pdf")
        store.ledger_set_kreuzakt_id(papra_org_id=org, papra_document_id=doc,
                                     kreuzakt_id=7, generation=store.get_generation())
    return store


# -- resolution: the security property -----------------------------------------

def test_two_references_share_one_kreuzakt_id(store):        # no unique index
    assert len(two_refs(store).ledger_resolve([7], generation=1)) == 2


def test_resolve_returns_each_reference_own_bucket(store):
    """Resolution returns *references*, not Kreuzakt ids.

    The MCP layer filters these rows on the token's buckets, so a row must carry
    the org it belongs to after a round-trip through a shared kreuzakt_id — if
    resolution collapsed the two rows into one "document 7" answer, a one-bucket
    token would see the other bucket's document.
    """
    refs = two_refs(store).ledger_resolve([7], generation=1)
    assert sorted((r.papra_org_id, r.papra_document_id) for r in refs) == [
        ("org-a", "doc-1"), ("org-b", "doc-2")]
    assert all(r.file_hash == H and r.kreuzakt_id == 7 for r in refs)


def test_stale_generation_resolves_to_nothing(store):        # the rebuild rule
    store = two_refs(store)
    store.bump_generation()
    assert store.ledger_resolve([7], generation=store.get_generation()) == []
    assert [r.papra_document_id for r in store.ledger_needs_index(generation=2)] == [
        "doc-1", "doc-2"]


def test_resolve_excludes_deleted_and_restore_brings_the_row_back(store):
    """Soft delete is the fail-closed state; clearing it is the whole restore.

    Three states, all asserted on the same kreuzakt_id so the only variable is
    `deleted_at`: active resolves, soft-deleted does not, restored does.
    """
    store = two_refs(store)
    generation = store.get_generation()
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1")
    assert [r.papra_document_id for r in
            store.ledger_resolve([7], generation=generation)] == ["doc-2"]
    assert store.ledger_get("org-a", "doc-1").deleted_at is not None
    # the untouched reference is still fully usable
    other = store.ledger_get("org-b", "doc-2")
    assert other.deleted_at is None and other.kreuzakt_id == 7
    store.ledger_mark_restored(papra_org_id="org-a", papra_document_id="doc-1")
    restored = store.ledger_get("org-a", "doc-1")
    assert restored.deleted_at is None
    assert [r.papra_document_id for r in
            store.ledger_resolve([7], generation=generation)] == ["doc-1", "doc-2"]


def test_resolve_of_unknown_ids_is_empty(store):
    two_refs(store)
    assert store.ledger_resolve([999], generation=1) == []
    assert store.ledger_resolve([], generation=1) == []       # never "no filter"


def test_never_resolves_across_generations_even_when_ids_collide(store):
    """After a rebuild, id 7 means a different document — the old row must stay dark."""
    store = two_refs(store)
    store.bump_generation()
    store.ledger_upsert_reference(papra_org_id="org-c", papra_document_id="doc-3",
                                  file_hash=H, papra_original_name="doc-3.pdf")
    store.ledger_set_kreuzakt_id(papra_org_id="org-c", papra_document_id="doc-3",
                                 kreuzakt_id=7, generation=store.get_generation())
    refs = store.ledger_resolve([7], generation=store.get_generation())
    assert [r.papra_document_id for r in refs] == ["doc-3"]


# -- binding a kreuzakt id, with the fence -------------------------------------

def test_set_kreuzakt_id_without_fence_writes_and_returns_true(store):
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    generation = store.get_generation()
    assert store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                        kreuzakt_id=7, generation=generation) is True
    ref = store.ledger_get("org-a", "doc-1")
    assert (ref.kreuzakt_id, ref.delivered_generation) == (7, generation)


def test_set_kreuzakt_id_fenced_write_succeeds_while_generation_holds(store):
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    generation = store.get_generation()
    assert store.ledger_set_kreuzakt_id(
        papra_org_id="org-a", papra_document_id="doc-1", kreuzakt_id=7,
        generation=generation, only_if_generation=generation) is True
    assert store.ledger_get("org-a", "doc-1").kreuzakt_id == 7


def test_set_kreuzakt_id_fenced_refusal_leaves_the_row_untouched(store):
    """Task 6's mid-rebuild race: a stale bind must be a refusal, not a `None`.

    The job read generation 1, Kreuzakt was wiped while it waited, and binding
    the id it got back would point a live reference at a meaningless integer.
    `ledger_set_kreuzakt_id` returning False is what makes the job discard its
    result; a `None`-returning version would make the refusal look like success.
    """
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    stale = store.get_generation()
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                 kreuzakt_id=7, generation=stale)
    store.bump_generation()
    assert store.ledger_set_kreuzakt_id(
        papra_org_id="org-a", papra_document_id="doc-1", kreuzakt_id=42,
        generation=stale, only_if_generation=stale) is False
    ref = store.ledger_get("org-a", "doc-1")
    assert ref.kreuzakt_id == 7                      # the old binding survived intact
    assert ref.delivered_generation == stale


def test_set_kreuzakt_id_on_unknown_reference_is_false(store):
    assert store.ledger_set_kreuzakt_id(papra_org_id="nope", papra_document_id="nope",
                                        kreuzakt_id=7, generation=1) is False


def test_set_kreuzakt_id_refuses_a_stale_stamp_with_a_fresh_fence(store):
    """`generation` and `only_if_generation` describe one moment or the write lies.

    The fence said "the index is still generation 2" while the stamp said "record
    this binding as generation 1". That combination returned True and left a row
    holding a `delivered_generation` no backfill will ever match: the reference
    resolved to nothing, never appeared as stale in a way the sweep could read as
    "rebind me under 2", and reported success the whole time. A mismatch is a
    caller bug, so it raises before anything is written rather than picking one of
    the two numbers.
    """
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    store.bump_generation()
    with pytest.raises(ValueError, match="generation"):
        store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                     kreuzakt_id=7, generation=1,
                                     only_if_generation=store.get_generation())
    ref = store.ledger_get("org-a", "doc-1")
    assert (ref.kreuzakt_id, ref.delivered_generation) == (None, None)


# -- deletion, reference counted ----------------------------------------------

def test_delete_is_reference_counted(store):
    store = two_refs(store)
    assert store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1") \
        == (7, 1, store.get_generation())
    assert [r.papra_document_id for r in store.ledger_resolve([7], generation=1)] == ["doc-2"]
    assert store.ledger_mark_deleted(papra_org_id="org-b", papra_document_id="doc-2") \
        == (7, 0, store.get_generation())
    assert store.ledger_resolve([7], generation=1) == []


def test_delete_counts_only_active_rows_of_the_current_generation(store):
    """`remaining` answers "may we delete upstream?", so it must count what would
    still resolve — a stale-generation sibling protects nothing and must not be
    counted as a reason to keep the Kreuzakt document alive.

    The sibling is made stale the way a rebuild leaves it: the generation moves,
    then the backfill rebinds one reference and not the other. Both rows going
    stale would test the returned id instead (see
    `test_delete_of_a_stale_binding_authorises_nothing`), which is a different rule.
    """
    store = two_refs(store)
    store.bump_generation()
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                 kreuzakt_id=7, generation=store.get_generation())
    # The third element is the point of the rebuild in this fixture: the count and the id came
    # from generation 2, so the caller has to be told generation 2. Stamping the queued intent
    # with anything else is what makes the cleanup veto refuse a delete that is owed.
    assert store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1") == (7, 0, 2)


def test_delete_of_a_stale_binding_authorises_nothing(store):
    """A stale id is not an authorization, so returning it must not look like one.

    `remaining` was already counted over the current generation, which made a
    stale row report `(7, 0)`: "this was the last live reference, go delete 7".
    Task 9's revalidation cannot catch that, because the queued row carries the
    generation it was queued under — current, after a bump — so the generation
    check passes, and `ledger_resolve([7], current)` is empty only because the
    backfill has not rebound anything yet. The delete then fires at a reused
    integer that a volume restore has since given to unrelated content. When the
    row's own `delivered_generation` is not current, the answer is `(-1, -1)`:
    nothing upstream may be deleted on this row's word.
    """
    store = two_refs(store)
    current = store.bump_generation()
    # `(-1, -1, current)`: no id and no permission, and the generation is still named, because a
    # caller that queues nothing must not be tempted to stamp anything with a guess either.
    assert store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1") \
        == (-1, -1, current)
    ref = store.ledger_get("org-a", "doc-1")
    assert ref.deleted_at is not None                       # still a soft delete
    assert (ref.kreuzakt_id, ref.delivered_generation) == (7, current - 1)   # still stale


def test_delete_without_a_kreuzakt_id_reports_minus_one(store):
    """`(-1, -1, g)` means "nothing upstream to delete", distinct from `(7, 0, g)`."""
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    assert store.ledger_mark_deleted(papra_org_id="org-a",
                                     papra_document_id="doc-1") == (-1, -1, 1)
    assert store.ledger_get("org-a", "doc-1").deleted_at is not None   # still marked
    assert store.ledger_mark_deleted(papra_org_id="org-a",
                                     papra_document_id="missing") == (-1, -1, 1)


def test_delete_is_idempotent_and_does_not_double_count(store):
    store = two_refs(store)
    assert store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1") == (7, 1, 1)
    again = store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1")
    assert again == (7, 1, 1)          # the same answer, not (7, 0) twice


def test_mark_deleted_holds_the_write_lock_while_it_counts(store, tmp_path, monkeypatch):
    """The remaining count is an authorization to delete upstream, so nothing may
    move the index between reading the generation and writing `deleted_at`.

    Proven by attempting an independent write from a second connection while
    `mark_deleted` is taking its reading: with the work inside a `BEGIN IMMEDIATE`
    transaction that write is refused. If it were allowed, the count we just
    computed would describe a generation that had already been superseded.
    """
    store = two_refs(store)
    other = Store(tmp_path / "state.db")
    other._conn.execute("PRAGMA busy_timeout=50")
    real_read = Store._read_generation
    observed = []

    def spy(self):
        value = real_read(self)
        try:
            other._conn.execute("BEGIN IMMEDIATE")
            other._conn.execute(
                "UPDATE settings SET value = '99' WHERE key = ?",
                (store_module.INDEX_GENERATION_KEY,),
            )
            other._conn.commit()
            observed.append("second connection wrote during the count")
        except sqlite3.OperationalError:
            observed.append("refused")        # the write lock is held: correct
            other._conn.rollback()
        return value

    monkeypatch.setattr(Store, "_read_generation", spy)
    try:
        assert store.ledger_mark_deleted(papra_org_id="org-a",
                                         papra_document_id="doc-1") == (7, 1, 1)
        assert observed == ["refused"]
    finally:
        other.close()


# -- upsert keeps what it did not come to write --------------------------------

def test_upsert_does_not_clobber_protection(store):
    store = two_refs(store)
    store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field="name")
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="scan.pdf")
    assert store.ledger_get("org-a", "doc-1").name_protected is True
    assert store.ledger_get("org-a", "doc-1").kreuzakt_id == 7


def test_upsert_does_not_clobber_delivery_state(store):
    """Re-ingesting a document must not erase the fact that we already wrote
    Kreuzakt's text into Papra: `delivered_sha` is what the convergence pass
    compares, and losing it would make every redelivery look like a first write."""
    store = two_refs(store)
    generation = store.get_generation()
    store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                 delivered_at="2026-11-17T09:00:00+00:00",
                                 delivered_sha="ca" * 32, generation=generation)
    store.ledger_record_metadata(papra_org_id="org-a", papra_document_id="doc-1",
                                 name="Rechnung 4711")
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="scan.pdf")
    ref = store.ledger_get("org-a", "doc-1")
    assert ref.delivered_at == "2026-11-17T09:00:00+00:00"
    assert ref.delivered_sha == "ca" * 32
    assert ref.delivered_generation == generation
    assert ref.written_name == "Rechnung 4711"


def test_upsert_keeps_the_first_seen_papra_name_as_the_baseline(store):
    """`papra_original_name` is the ownership baseline Task 8 compares against.

    It is the name Papra had the first time we saw the document. Overwriting it
    with a later name would move the baseline under the comparison — and a moved
    baseline either protects a field forever or authorises a rename we did not
    make.
    """
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="first.pdf")
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="later.pdf")
    assert store.ledger_get("org-a", "doc-1").papra_original_name == "first.pdf"


def test_upsert_follows_the_hash_when_the_bytes_change(store):
    """The hash describes today's bytes; keeping yesterday's would make
    `ledger_resolve` prove a claim about content it never saw."""
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash="cd" * 32, papra_original_name="doc-1.pdf")
    assert store.ledger_get("org-a", "doc-1").file_hash == "cd" * 32


def test_changed_bytes_drop_the_binding_and_the_row_becomes_reindexable(store):
    """Kreuzakt indexed those bytes, not these.

    Keeping the id would leave the row resolving to text extracted from a document
    that no longer exists, AND keep it out of `ledger_needs_index` — so the sweep
    would never correct it and search would keep answering with the old file's
    text. Dropping the binding is the only state that is both honest and
    self-healing. A human's protection survives: it is a decision about the
    document, not about which bytes were indexed.
    """
    store = two_refs(store)
    store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field="name")
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash="cd" * 32, papra_original_name="doc-1.pdf")
    ref = store.ledger_get("org-a", "doc-1")
    assert (ref.file_hash, ref.kreuzakt_id, ref.delivered_generation) == (
        "cd" * 32, None, None)
    assert ref.name_protected is True
    assert [r.papra_document_id for r in
            store.ledger_needs_index(generation=1)] == ["doc-1"]
    # the other bucket's reference to the same Kreuzakt document is untouched
    assert [r.papra_document_id for r in store.ledger_resolve([7], generation=1)] == ["doc-2"]


def test_unchanged_bytes_keep_the_binding(store):
    """Re-ingesting the same file must not schedule a pointless re-index."""
    store = two_refs(store)
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    assert store.ledger_get("org-a", "doc-1").kreuzakt_id == 7
    assert store.ledger_needs_index(generation=1) == []


def test_ledger_get_unknown_returns_none(store):
    assert store.ledger_get("org-a", "doc-1") is None


def test_refs_for_document_finds_every_bucket_and_hides_nothing(store):
    """The document tools' read: by Papra id, one row per bucket, states included.

    The mirror of `ledger_resolve`, and deliberately *not* another copy of its filters. `resolve`
    answers "which of these index ids are live references", and the MCP tools that use it want the
    hiding. This one answers "who holds this Papra document id", and the caller has to be able to
    see a soft-deleted row (so that "not yours" is distinguishable from "not any more") and a row
    under an old generation (so that a rebuild is not silently renamed into "no such document").
    Hiding either here would move the scope decision into SQL, where the token is not.

    Ordered by bucket, and a list rather than one row: Papra ids are per organisation, so the same
    id in two buckets is a fact this table can hold and a `fetchone()` would settle arbitrarily.
    """
    store = two_refs(store)
    store.ledger_upsert_reference(papra_org_id="org-c", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    store.ledger_mark_deleted(papra_org_id="org-c", papra_document_id="doc-1")
    store.bump_generation()

    by_doc = {(r.papra_org_id, r.papra_document_id) for r in
              store.ledger_refs_for_document("doc-1")}
    assert by_doc == {("org-a", "doc-1"), ("org-c", "doc-1")}
    assert [r.papra_org_id for r in store.ledger_refs_for_document("doc-1")] == ["org-a", "org-c"]
    # The states are carried, not filtered: the caller decides what each one means.
    stale = store.ledger_refs_for_document("doc-1")[0]
    assert stale.delivered_generation == 1 and stale.deleted_at is None
    assert store.ledger_refs_for_document("doc-1")[1].deleted_at is not None
    assert store.ledger_refs_for_document("doc-nothing") == []


def test_record_delivery_refuses_a_row_it_cannot_vouch_for(store, caplog):
    """Recording a delivery also stamps `delivered_generation`, which is what makes
    a binding resolve — so it is an authorization write, not a receipt.

    Writing the current generation onto a row still bound to a destroyed index
    would make that stale integer resolvable again; writing an old generation onto
    a freshly rebound row would retire a live one. Both are refusals.

    The refusal is visible in the row and in the log, not in the return value:
    this method's contract is `-> None`, and a caller that cannot see the refusal
    in either of those two places would be the bug.
    """
    store = two_refs(store)
    stale = store.get_generation()
    store.bump_generation()
    with caplog.at_level("INFO"):
        assert store.ledger_record_delivery(
            papra_org_id="org-a", papra_document_id="doc-1", delivered_at="x",
            delivered_sha="ca" * 32, generation=store.get_generation()) is None
    assert "delivery refused" in caplog.text
    ref = store.ledger_get("org-a", "doc-1")
    assert ref.delivered_sha is None and ref.delivered_generation == stale
    # recording for the generation the row is actually bound to still works
    assert store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                        delivered_at="x", delivered_sha="ca" * 32,
                                        generation=stale) is None
    ref = store.ledger_get("org-a", "doc-1")
    assert ref.delivered_sha == "ca" * 32
    # an unknown reference is a no-op, not an error for a document nobody tracked
    assert store.ledger_record_delivery(papra_org_id="org-z", papra_document_id="doc-z",
                                        delivered_at="x", delivered_sha="ca" * 32,
                                        generation=stale) is None


def test_a_late_delivery_cannot_restamp_a_rebound_row(store, caplog):
    store = two_refs(store)
    old = store.get_generation()
    store.bump_generation()
    current = store.get_generation()
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                 kreuzakt_id=42, generation=current)
    with caplog.at_level("INFO"):
        store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                     delivered_at="x", delivered_sha="ca" * 32,
                                     generation=old)
    ref = store.ledger_get("org-a", "doc-1")
    assert (ref.kreuzakt_id, ref.delivered_generation) == (42, current)
    assert ref.delivered_sha is None
    assert "delivery refused" in caplog.text


# -- protection ---------------------------------------------------------------

def test_clear_protection_counts_and_scopes(store):
    store = two_refs(store)
    for field in ("name", "date", "notes"):
        store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field=field)
    assert store.ledger_clear_protection(field="name", org_id="org-a") == 1
    ref = store.ledger_get("org-a", "doc-1")
    assert not ref.name_protected and ref.date_protected and ref.notes_protected


def test_clear_protection_without_field_clears_all_three(store):
    """`field=None` means every field; the count is references, not flags.

    One reference with all three flags cleared is 1, because the number the CLI
    prints has to answer "how many documents did this change?") — counting flags
    would multiply the blast radius by three on the same set of documents.
    """
    store = two_refs(store)
    for field in ("name", "date", "notes"):
        store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field=field)
    assert store.ledger_clear_protection(org_id="org-a") == 1
    ref = store.ledger_get("org-a", "doc-1")
    assert (ref.name_protected, ref.date_protected, ref.notes_protected) == (
        False, False, False)
    assert store.ledger_get("org-b", "doc-2").name_protected is False


def test_clear_protection_is_scoped_to_one_document(store):
    store = two_refs(store)
    store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field="name")
    store.ledger_protect(papra_org_id="org-b", papra_document_id="doc-2", field="name")
    assert store.ledger_clear_protection(field="name", org_id="org-a",
                                         document_id="doc-1") == 1
    assert store.ledger_get("org-b", "doc-2").name_protected is True


def test_clear_protection_without_scope_clears_every_bucket(store):
    store = two_refs(store)
    for org, doc in (("org-a", "doc-1"), ("org-b", "doc-2")):
        store.ledger_protect(papra_org_id=org, papra_document_id=doc, field="notes")
    assert store.ledger_clear_protection(field="notes") == 2


def test_protection_field_is_a_closed_set(store):
    """A typo here would protect nothing while the operator believed otherwise."""
    store = two_refs(store)
    with pytest.raises(ValueError, match="field"):
        store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field="tile")
    with pytest.raises(ValueError, match="field"):
        store.ledger_clear_protection(field="titel")


def test_clear_protection_counts_only_references_that_were_protected(store):
    """The number the CLI prints is "how many documents did this change?".

    SQLite reports every row the WHERE matched, protection or not, so without a
    flag predicate a second run of the same command would report the same count
    again and an operator could not tell a real un-protect from a no-op.
    """
    store = two_refs(store)
    store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field="date")
    assert store.ledger_clear_protection(field="name") == 0     # nothing was name-protected
    assert store.ledger_clear_protection(field="date") == 1
    assert store.ledger_clear_protection(field="date") == 0
    assert store.ledger_clear_protection() == 0
    assert store.ledger_get("org-a", "doc-1").date_protected is False


# -- ownership baselines ------------------------------------------------------

def test_record_metadata_records_only_the_fields_given(store):
    store = two_refs(store)
    store.ledger_record_metadata(papra_org_id="org-a", papra_document_id="doc-1",
                                 name="Rechnung 4711")
    ref = store.ledger_get("org-a", "doc-1")
    assert ref.written_name == "Rechnung 4711"
    assert ref.written_date is None and ref.written_notes is None
    store.ledger_record_metadata(papra_org_id="org-a", papra_document_id="doc-1",
                                 date="2026-11-17", notes="aus Kreuzakt")
    ref = store.ledger_get("org-a", "doc-1")
    assert (ref.written_name, ref.written_date, ref.written_notes) == (
        "Rechnung 4711", "2026-11-17", "aus Kreuzakt")


def test_record_metadata_of_nothing_changes_nothing(store):
    store = two_refs(store)
    store.ledger_record_metadata(papra_org_id="org-a", papra_document_id="doc-1",
                                 name="Rechnung 4711")
    store.ledger_record_metadata(papra_org_id="org-a", papra_document_id="doc-1")
    assert store.ledger_get("org-a", "doc-1").written_name == "Rechnung 4711"


def test_record_metadata_does_not_touch_protection(store):
    """Recording what we wrote and lifting a protection are different decisions;
    conflating them would let a delivery silently un-protect a human's rename."""
    store = two_refs(store)
    store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field="name")
    store.ledger_record_metadata(papra_org_id="org-a", papra_document_id="doc-1",
                                 name="unsere Version")
    assert store.ledger_get("org-a", "doc-1").name_protected is True


# -- repair window ------------------------------------------------------------

def test_repair_window_rolls_over(store):
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    assert store.ledger_bump_repair(papra_org_id="o", papra_document_id="d") == 1
    assert store.ledger_bump_repair(papra_org_id="o", papra_document_id="d") == 2
    store._conn.execute("UPDATE index_ledger SET last_repair_at = '2000-01-01T00:00:00+00:00'")
    store._conn.commit()
    assert store.ledger_bump_repair(papra_org_id="o", papra_document_id="d") == 1
    assert store.ledger_get("o", "d").last_repair_at > "2026-01-01"


def test_repair_counter_is_per_reference(store):
    store = two_refs(store)
    assert store.ledger_bump_repair(papra_org_id="org-a", papra_document_id="doc-1") == 1
    assert store.ledger_bump_repair(papra_org_id="org-a", papra_document_id="doc-1") == 2
    assert store.ledger_bump_repair(papra_org_id="org-b", papra_document_id="doc-2") == 1
    assert store.ledger_get("org-b", "doc-2").repair_count == 1


def test_repairs_in_window_reads_the_window_without_spending_it(store):
    """The read-only twin of `ledger_bump_repair`, for a ceiling checked before writing.

    Task 7's review found that bumping before the PATCH let a write Papra *refused* spend
    the suppression budget: a document whose upload Papra persistently rejects reached
    suppression without ever having been repaired once, and the pass then blamed a second
    writer. So the pass asks this question first and spends the unit only when the text
    landed. It must therefore answer one thing exactly: what `ledger_bump_repair` would
    return, minus the unit the caller has not spent yet — 0 in the state where the bump
    returns 1.
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    assert store.ledger_repairs_in_window(papra_org_id="o", papra_document_id="d") == 0

    assert store.ledger_bump_repair(papra_org_id="o", papra_document_id="d") == 1
    assert store.ledger_repairs_in_window(papra_org_id="o", papra_document_id="d") == 1
    assert store.ledger_bump_repair(papra_org_id="o", papra_document_id="d") == 2
    assert store.ledger_repairs_in_window(papra_org_id="o", papra_document_id="d") == 2

    # Reading is not spending: the bump's own arithmetic is untouched.
    assert store.ledger_bump_repair(papra_org_id="o", papra_document_id="d") == 3


def test_repairs_in_window_forgets_a_window_that_rolled_over(store):
    """Same rolling rule as the bump, so a bad week cannot suppress a document forever."""
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_bump_repair(papra_org_id="o", papra_document_id="d")
    store.ledger_bump_repair(papra_org_id="o", papra_document_id="d")
    assert store.ledger_repairs_in_window(papra_org_id="o", papra_document_id="d") == 2

    store._conn.execute("UPDATE index_ledger SET last_repair_at = '2000-01-01T00:00:00+00:00'")
    store._conn.commit()
    assert store.ledger_repairs_in_window(papra_org_id="o", papra_document_id="d") == 0


def test_repairs_in_window_on_unknown_reference_raises(store):
    """The same fail-closed rule as `ledger_bump_repair`: a row we never saw is a caller bug."""
    with pytest.raises(ValueError, match="unknown ledger reference"):
        store.ledger_repairs_in_window(papra_org_id="o", papra_document_id="missing")


def test_bump_repair_on_unknown_reference_raises(store):
    with pytest.raises(ValueError, match="unknown ledger reference"):
        store.ledger_bump_repair(papra_org_id="o", papra_document_id="missing")


def test_bump_repair_holds_the_write_lock_while_it_counts(store, tmp_path, monkeypatch):
    """The repair counter decides a suppression, so a lost increment is a missed one.

    Same hazard the previous two commits fixed in `ledger_mark_deleted` and
    `ledger_cleanup_result`: reading `repair_count`/`last_repair_at` before
    pysqlite opens the transaction lets the daemon's verification pass and an
    operator's forced repair both read 1 and both write 2. Task 7 suppresses on
    "two repairs in 24 h", so the lost increment is a document that keeps
    diverging while the counter says it is new. Proven the same way: the read
    itself attempts an independent write from a second connection, which must be
    refused.
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    assert store.ledger_bump_repair(papra_org_id="o", papra_document_id="d") == 1
    other = Store(tmp_path / "state.db")
    other._conn.execute("PRAGMA busy_timeout=50")
    real_read = Store._read_repair_row
    observed = []

    def spy(self, papra_org_id, papra_document_id):
        row = real_read(self, papra_org_id, papra_document_id)
        try:
            other._conn.execute("BEGIN IMMEDIATE")
            other._conn.execute(
                "UPDATE index_ledger SET repair_count = 99 WHERE papra_document_id = ?",
                (papra_document_id,),
            )
            other._conn.commit()
            observed.append("second connection wrote during the read")
        except sqlite3.OperationalError:
            observed.append("refused")        # the write lock is held: correct
            other._conn.rollback()
        return row

    monkeypatch.setattr(Store, "_read_repair_row", spy)
    try:
        assert store.ledger_bump_repair(papra_org_id="o", papra_document_id="d") == 2
        assert observed == ["refused"]
        assert store.ledger_get("o", "d").repair_count == 2
    finally:
        other.close()


# -- cleanup queue ------------------------------------------------------------

def test_cleanup_due_ignores_done_and_future_rows(store):
    for doc in ("due", "done", "future"):
        store.ledger_upsert_reference(papra_org_id="o", papra_document_id=doc,
                                      file_hash=H, papra_original_name=f"{doc}.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="due",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=store.get_generation())

    def repatch(doc, state, nxt):
        store._conn.execute("UPDATE index_ledger SET cleanup_state=?, cleanup_next_at=? "
                            "WHERE papra_document_id=?", (state, nxt, doc))

    repatch("done", "done", "2026-11-17T00:00:00+00:00")
    repatch("future", "pending", "2099-01-01T00:00:00+00:00")
    store._conn.commit()
    due = store.ledger_cleanup_due(now="2026-11-17T12:00:00+00:00")
    assert [r.papra_document_id for r in due] == ["due"]


def test_queue_cleanup_records_the_intent_on_the_ref(store):
    """`run_cleanup` revalidates from these two columns after a restart: which
    Kreuzakt id it is allowed to delete, and which generation gave it meaning.
    If either were absent, a rebuild would turn the queued delete into a hit on a
    reused integer."""
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    generation = store.get_generation()
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=generation)
    ref = store.ledger_get("o", "d")
    assert ref.cleanup_state == "pending"
    assert ref.cleanup_next_at == "2026-11-17T00:00:00+00:00"
    assert ref.cleanup_kreuzakt_id == 7 and ref.cleanup_generation == generation
    assert ref.cleanup_attempts == 0


def test_cleanup_result_success_marks_done(store):
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=True)
    ref = store.ledger_get("o", "d")
    assert ref.cleanup_state == "done" and ref.cleanup_next_at is None
    assert store.ledger_cleanup_due(now="2026-11-18T00:00:00+00:00") == []


def test_cleanup_result_failure_backs_off_then_stops_persistently(store, caplog):
    """Five failures is the end of automatic retry, and one loud line about it.

    The count and the final state are what `papra-suite ledger --cleanup` needs
    to force a retry; the single ERROR is what stops a polling loop from writing
    the same line every pass forever.
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    for attempt in range(1, store_module.CLEANUP_MAX_ATTEMPTS):
        store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=False,
                                    next_at=f"2026-11-17T0{attempt}:00:00+00:00",
                                    reason="kreuzakt 503")
        ref = store.ledger_get("o", "d")
        assert ref.cleanup_state == "pending"
        assert ref.cleanup_attempts == attempt
        assert ref.cleanup_next_at == f"2026-11-17T0{attempt}:00:00+00:00"
    with caplog.at_level("INFO"):
        store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=False,
                                    reason="kreuzakt 503")
    ref = store.ledger_get("o", "d")
    assert ref.cleanup_state == "failed"
    assert ref.cleanup_attempts == store_module.CLEANUP_MAX_ATTEMPTS
    assert sum("cleanup failed permanently" in r.message for r in caplog.records) == 1
    # a permanently failed row is no longer due: the queue stops grinding on it
    assert store.ledger_cleanup_due(now="2099-01-01T00:00:00+00:00") == []


def test_cleanup_result_without_next_at_is_due_immediately(store):
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=False)
    assert store.ledger_cleanup_due(now="2999-01-01T00:00:00+00:00") != []


def test_cleanup_due_is_ordered_by_due_time_and_capped(store):
    for index in range(5):
        store.ledger_upsert_reference(papra_org_id="o", papra_document_id=f"doc-{index}",
                                      file_hash=H, papra_original_name=f"{index}.pdf")
        store.ledger_queue_cleanup(papra_org_id="o", papra_document_id=f"doc-{index}",
                                   due_at=f"2026-11-17T00:00:0{index}+00:00",
                                   kreuzakt_id=7, generation=1)
    due = store.ledger_cleanup_due(now="2026-11-17T12:00:00+00:00", limit=2)
    assert [r.papra_document_id for r in due] == ["doc-0", "doc-1"]


def test_cleanup_due_includes_a_pending_row_with_no_next_time(store):
    """A `pending` row whose `cleanup_next_at` is NULL is owed, not scheduled away.

    Not reachable through today's API — `ledger_queue_cleanup` always writes a
    time and so does a recorded failure — but the comparison is `cleanup_next_at
    <= ?`, and `NULL <= now` is NULL: a later edit, or an operator repairing the
    queue with a plain `UPDATE`, would leave a queued delete permanently due
    without it ever being reported. The guard costs nothing and keeps "pending"
    meaning "someone still has to do this".
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    store._conn.execute("UPDATE index_ledger SET cleanup_next_at = NULL"
                        " WHERE papra_document_id = 'd'")
    store._conn.commit()
    due = store.ledger_cleanup_due(now="2026-11-17T00:00:00+00:00")
    assert [r.papra_document_id for r in due] == ["d"]


def test_skip_cleanup_parks_a_row_without_retrying_or_failing_it(store, caplog):
    """The state machine needs Task 9's third answer: owed, but not ours to do.

    A queued delete can turn out to be unnecessary rather than failed — the Papra
    document was restored, the generation moved so the id means something else
    now, or a live sibling still resolves to it. Without a `skipped` outcome in
    the machine that pass would have to hand-write SQL against the table the MCP
    server authorizes from, so the machine gained the fourth state. Two properties
    make it the right state rather than a fifth spelling of `done`: it is not due
    again (nothing is waiting for a retry), and it is not counted as a failure
    (nothing is failing).
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    with caplog.at_level("INFO"):
        store.ledger_skip_cleanup(papra_org_id="o", papra_document_id="d",
                                  reason="generation changed")
    ref = store.ledger_get("o", "d")
    assert ref.cleanup_state == "skipped"
    assert ref.cleanup_next_at is None
    assert ref.cleanup_attempts == 0            # skipping is not an attempt
    assert store.ledger_cleanup_due(now="2999-01-01T00:00:00+00:00") == []
    stats = store.ledger_stats()
    assert stats["cleanup_pending"] == 0 and stats["cleanup_failed"] == 0
    assert [r.message for r in caplog.records if "cleanup failed" in r.message] == []
    assert any("cleanup skipped" in r.message for r in caplog.records)


def test_skip_cleanup_on_unknown_reference_raises(store):
    with pytest.raises(ValueError, match="unknown ledger reference"):
        store.ledger_skip_cleanup(papra_org_id="o", papra_document_id="missing")


def test_a_permanently_failed_delete_is_still_counted(store):
    """`check` must not go quiet at the moment a delete stops happening by itself.

    On the fifth failure the row leaves `pending`, so a counter that watches only
    `pending` reports a clean queue exactly when automatic retry ends — the number
    fell to 0 while the debt became permanent. `cleanup_pending` is now the total
    that still owes an upstream delete, and `cleanup_failed` names the subset the
    retries have stopped on, so an operator can tell "still trying" from "this one
    is on you" without either one hiding the other.
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    for _ in range(store_module.CLEANUP_MAX_ATTEMPTS):
        store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d",
                                    ok=False, reason="kreuzakt 503")
    assert store.ledger_get("o", "d").cleanup_state == "failed"
    stats = store.ledger_stats()
    assert stats["cleanup_pending"] == 1
    assert stats["cleanup_failed"] == 1


def test_forced_cleanup_pass_can_give_a_failed_row_a_working_allowance(store):
    """`papra-suite ledger --cleanup` re-queues on purpose, and says so in code.

    With no way to reset, the operator's deliberate command got exactly one try:
    the row was already at `CLEANUP_MAX_ATTEMPTS`, so the first failure after the
    command wrote `failed` again even when the outage had ended. `reset_attempts`
    exists so that pass can be explicit about refilling the allowance. The default
    is False — and has to stay False — because a re-queue that refilled for free
    would let an ingest-driven re-mark top the counter up on every delete and the
    five-attempt cap would never bite.
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    for _ in range(store_module.CLEANUP_MAX_ATTEMPTS):
        store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d",
                                    ok=False, reason="kreuzakt 503")
    # the default: re-queueing changes the schedule, not the allowance
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-18T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    assert store.ledger_get("o", "d").cleanup_attempts == store_module.CLEANUP_MAX_ATTEMPTS
    # the deliberate reset, then one full recovery pass
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-18T00:00:00+00:00",
                               kreuzakt_id=7, generation=1, reset_attempts=True)
    ref = store.ledger_get("o", "d")
    assert (ref.cleanup_state, ref.cleanup_attempts) == ("pending", 0)
    assert [r.papra_document_id for r in
            store.ledger_cleanup_due(now="2026-11-18T12:00:00+00:00")] == ["d"]
    store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=False,
                                next_at="2026-11-18T13:00:00+00:00", reason="kreuzakt 503")
    assert store.ledger_get("o", "d").cleanup_state == "pending"   # not failed again
    store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=True)
    assert store.ledger_get("o", "d").cleanup_state == "done"


@pytest.mark.parametrize("due_at", ["2026-11-17T00:00:00Z", "2026-11-17T00:00:00",
                                    "2026-11-17T00:00:00+01:00", "2026-11-17 00:00:00+00:00",
                                    "tomorrow"])
def test_queue_cleanup_refuses_a_due_at_that_is_not_the_stores_utc_form(store, due_at):
    """Backoffs are compared as text, so the write boundary is the only honest guard.

    `cleanup_next_at <= now` is chronological only while every value carries the
    same `+00:00` offset: a `Z` suffix sorts after every offset, a naive or a
    `+01:00` value is silently hours early or late, and the result is a backoff
    that mis-times with no error anywhere. Refusing the write is cheap; discovering
    it from a delete that fired too early is not.
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    with pytest.raises(ValueError, match="due_at"):
        store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                                   due_at=due_at, kreuzakt_id=7, generation=1)
    ref = store.ledger_get("o", "d")
    assert (ref.cleanup_state, ref.cleanup_next_at) == ("none", None)   # nothing written


def test_cleanup_result_refuses_a_next_at_that_is_not_the_stores_utc_form(store):
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    with pytest.raises(ValueError, match="next_at"):
        store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=False,
                                    next_at="2026-11-17T01:00:00Z", reason="kreuzakt 503")
    ref = store.ledger_get("o", "d")
    assert (ref.cleanup_state, ref.cleanup_attempts) == ("pending", 0)  # attempt not burned


# -- generation ---------------------------------------------------------------

def test_generation_defaults_to_one_and_bumps_monotonically(store):
    assert store.get_generation() == 1
    assert store.bump_generation() == 2
    assert store.bump_generation() == 3
    assert store.get_generation() == 3
    assert store.get_setting("index_generation") == "3"


def test_generation_survives_reopening_the_store(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.bump_generation()
    store.close()
    reopened = Store(tmp_path / "state.db")
    reopened.migrate()
    try:
        assert reopened.get_generation() == 2
    finally:
        reopened.close()


def test_a_corrupt_generation_fails_closed_rather_than_reauthorising_epoch_one(store):
    """Defaulting a corrupt value to 1 would be a fail-open.

    Generation 1 is the namespace the very first index bound into, so a settings
    row that became unreadable mid-life (an operator's note typed over the value,
    a half-applied migration) would silently re-authorise every row that a rebuild
    was supposed to retire. Refusing is the only reading that authorises nothing,
    and the message names the key so the operator knows what to set.
    """
    two_refs(store)
    store.set_setting("index_generation", "rebuild-2026-11-17")
    with pytest.raises(ValueError, match="index_generation"):
        store.get_generation()
    with pytest.raises(ValueError, match="index_generation"):
        store.ledger_stats()
    with pytest.raises(ValueError, match="index_generation"):
        store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1")
    # nothing was written on the way to the refusal
    assert store.ledger_get("org-a", "doc-1").deleted_at is None


def test_bump_generation_repairs_a_corrupt_value_above_every_existing_epoch(store):
    """The rebuild command has to work on a corrupt store, and its answer must not
    be an epoch some existing row already carries — that is the same reauthorising
    mistake in a different place. Deriving the next value from the ledger's highest
    bound generation makes the repair strictly new."""
    store.set_setting("index_generation", "5")
    two_refs(store)                      # bound at generation 5
    store.set_setting("index_generation", "rebuild-2026-11-17")
    assert store.bump_generation() == 6
    assert store.ledger_resolve([7], generation=store.get_generation()) == []
    assert len(store.ledger_needs_index(generation=store.get_generation())) == 2


# -- settings_flag ------------------------------------------------------------

def test_settings_flag_missing_key_is_false(store):
    assert store.settings_flag("index_content_delivery") is False


def test_settings_flag_reads_the_spellings_an_operator_types(store):
    for value in ("1", "true", "True", "TRUE", "yes", "on"):
        store.set_setting("index_content_delivery", value)
        assert store.settings_flag("index_content_delivery") is True, value
    for value in ("0", "false", "False", "no", "off", ""):
        store.set_setting("index_content_delivery", value)
        assert store.settings_flag("index_content_delivery") is False, value


# -- needs_index --------------------------------------------------------------

def test_needs_index_covers_unbound_stale_and_skips_deleted(store):
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="unbound",
                                  file_hash=H, papra_original_name="unbound.pdf")
    generation = store.get_generation()
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="bound",
                                  file_hash=H, papra_original_name="bound.pdf")
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="bound",
                                 kreuzakt_id=7, generation=generation)
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="gone",
                                  file_hash=H, papra_original_name="gone.pdf")
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="gone",
                                 kreuzakt_id=8, generation=generation)
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="gone")
    assert [r.papra_document_id for r in
            store.ledger_needs_index(generation=generation)] == ["unbound"]
    store.bump_generation()
    assert [r.papra_document_id for r in store.ledger_needs_index(generation=2)] == [
        "bound", "unbound"]


def test_needs_index_scopes_to_one_bucket_and_honours_the_limit(store):
    store = two_refs(store)
    store.bump_generation()
    assert [r.papra_document_id for r in
            store.ledger_needs_index(generation=2, org_id="org-b")] == ["doc-2"]
    assert len(store.ledger_needs_index(generation=2, limit=1)) == 1


# -- delivered_refs: Task 7's verification walk ------------------------------------

def many_bound(store, *, count: int, org: str = "org-a", generation: int = 1) -> None:
    for index in range(count):
        document_id = f"doc-{index:03d}"
        store.ledger_upsert_reference(papra_org_id=org, papra_document_id=document_id,
                                      file_hash=H, papra_original_name=f"{document_id}.pdf")
        store.ledger_set_kreuzakt_id(papra_org_id=org, papra_document_id=document_id,
                                     kreuzakt_id=7, generation=generation)


def test_delivered_refs_walks_rows_bound_to_the_generation(store):
    """The filter is "indexed in this generation", not "we have written this one".

    The name says *delivered*, and the rows that matter most after the handover are the
    ones that were never delivered: five hundred documents indexed while content
    delivery was off, holding Papra's own extraction. A walk that filtered on
    `delivered_at` would converge nothing on the first pass after the flag flip and
    report a healthy corpus the whole time.
    """
    many_bound(store, count=2)
    store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-000",
                                 delivered_at="2026-11-17 10:00:00",
                                 delivered_sha=H, generation=1)

    refs = store.ledger_delivered_refs(generation=1)

    assert [ref.papra_document_id for ref in refs] == ["doc-000", "doc-001"]
    assert refs[1].delivered_at is None and refs[1].delivered_sha is None


def test_delivered_refs_skips_stale_unbound_and_deleted(store):
    """Three rows that must not be written into, for three different reasons.

    A stale generation names an index that no longer exists, an unbound row has no text
    to deliver, and a soft-deleted row is a document the user took away. All three are
    exclusion by the same filter the MCP resolver uses, because the reason a stale
    integer must not resolve is the reason it must not be PATCHed over.
    """
    many_bound(store, count=1)                                        # doc-000, gen 1
    many_bound(store, count=1, org="org-stale", generation=2)         # doc-000, gen 2
    store.ledger_upsert_reference(papra_org_id="org-b", papra_document_id="doc-new",
                                  file_hash=H, papra_original_name="doc-new.pdf")
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-000")

    refs = store.ledger_delivered_refs(generation=1)

    assert [(ref.papra_org_id, ref.papra_document_id) for ref in refs] == []
    # and with the deletion undone the row is back, so the exclusion is `deleted_at`
    # rather than the row having been touched by anything else.
    store.ledger_mark_restored(papra_org_id="org-a", papra_document_id="doc-000")
    assert [ref.papra_document_id for ref in store.ledger_delivered_refs(generation=1)] == [
        "doc-000"]
    assert [ref.papra_document_id
            for ref in store.ledger_delivered_refs(generation=2,
                                                  org_ids=["org-stale"])] == ["doc-000"]


def test_delivered_refs_pages_by_keyset_without_repeating(store):
    many_bound(store, count=5)

    first = store.ledger_delivered_refs(generation=1, limit=2)
    second = store.ledger_delivered_refs(generation=1, limit=2,
                                         after=(first[-1].papra_org_id,
                                                first[-1].papra_document_id))
    third = store.ledger_delivered_refs(generation=1, limit=2,
                                        after=(second[-1].papra_org_id,
                                               second[-1].papra_document_id))

    seen = [ref.papra_document_id for page in (first, second, third) for ref in page]
    assert seen == ["doc-000", "doc-001", "doc-002", "doc-003", "doc-004"]
    assert len(third) == 1                       # a short page says "that is the end"


def test_delivered_refs_scopes_to_buckets_and_reads_an_empty_list_as_nothing(store):
    """`org_ids=[]` is "no buckets", matching `ledger_stats` and `ledger_resolve`.

    A token with nothing granted must not receive a corpus-wide walk it can write to.
    """
    many_bound(store, count=1)
    many_bound(store, count=1, org="org-b")

    assert store.ledger_delivered_refs(generation=1, org_ids=[]) == []
    assert [ref.papra_org_id
            for ref in store.ledger_delivered_refs(generation=1, org_ids=["org-b"])] == ["org-b"]


def test_delivered_refs_limit_is_bounded_and_never_zero(store):
    """A limit of 0 would end the walk on its first page, silently and successfully."""
    many_bound(store, count=3)

    assert len(store.ledger_delivered_refs(generation=1, limit=0)) == 1
    assert len(store.ledger_delivered_refs(generation=1, limit=10 ** 6)) == 3


# -- org_refs: the delete pass's walk over one bucket --------------------------------

def test_org_refs_pages_by_keyset_and_hides_none_of_the_states(store):
    """Every row of one bucket, in an order the walk can resume from — including the hidden ones.

    `ledger_org_refs` is the only ledger read that filters on nothing but the bucket, and that
    is why the delete pass uses it: `ledger_resolve` hides soft-deleted and stale rows, and the
    rows a restore has to be discovered in are exactly those. So the seed here is deliberately
    made of the populations the other walks drop — a soft-deleted reference, a reference that was
    never bound to an id at all, and a generation bump that leaves every row bound under an epoch
    that no longer means what it said — plus a neighbouring bucket this walk must never enter.

    The cursor is the load-bearing half. Its caller compares one bucket against a Papra listing
    it walked page by page and then infers from absence, so a cursor that stopped advancing would
    re-offer the first page forever and one that overshot would drop the very references whose
    index entries the pass is deciding whether to destroy. The bounded walk below is the
    difference between those two failures being a failing test and being a hung suite.
    """
    many_bound(store, count=3)                              # org-a: doc-000 .. doc-002
    # bound to nothing, which is the third state this walk keeps and both
    # `ledger_delivered_refs` and `ledger_resolve` drop
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-003",
                                  file_hash=H, papra_original_name="doc-003.pdf")
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-001")
    many_bound(store, count=2, org="org-b")                 # the bucket next door
    store.bump_generation()                                 # every row above is stale now
    # Stale, and said out loud, so "this walk returned them all" cannot be read as "none of
    # them were stale": the authorization boundary sees nothing here, the delete pass sees four.
    assert store.ledger_resolve([7], generation=store.get_generation()) == []

    first = store.ledger_org_refs(org_id="org-a", limit=2)
    assert [ref.papra_document_id for ref in first] == ["doc-000", "doc-001"]

    second = store.ledger_org_refs(org_id="org-a", limit=2,
                                   after=(first[-1].papra_org_id,
                                          first[-1].papra_document_id))
    assert [ref.papra_document_id for ref in second] == ["doc-002", "doc-003"]
    assert not ({r.papra_document_id for r in second}
                & {r.papra_document_id for r in first}), "the cursor is not exclusive"

    walked: list[LedgerRef] = []
    after: tuple[str, str] | None = None
    for _ in range(4):        # bounded: a cursor that stops advancing must fail, not hang
        page = store.ledger_org_refs(org_id="org-a", after=after, limit=2)
        if not page:
            break
        walked.extend(page)
        after = (page[-1].papra_org_id, page[-1].papra_document_id)
    else:
        pytest.fail("the keyset walk never reached an empty page")

    assert [(r.papra_org_id, r.papra_document_id) for r in walked] == [
        ("org-a", f"doc-00{n}") for n in range(4)]
    assert {r.papra_org_id for r in walked} == {"org-a"}, "the walk left its bucket"
    assert [r.papra_document_id for r in walked if r.deleted_at is not None] == ["doc-001"], \
        "the soft-deleted row is the population this walk exists to return"


# -- stats --------------------------------------------------------------------

def test_stats_keys_and_counts(store):
    generation = store.get_generation()
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    store.ledger_upsert_reference(papra_org_id="org-b", papra_document_id="doc-2",
                                  file_hash=H, papra_original_name="doc-2.pdf")
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                 kreuzakt_id=7, generation=generation)
    store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                 delivered_at="2026-11-17T09:00:00+00:00",
                                 delivered_sha="ca" * 32, generation=generation)
    store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field="name")
    store.ledger_protect(papra_org_id="org-a", papra_document_id="doc-1", field="date")
    store.ledger_bump_repair(papra_org_id="org-a", papra_document_id="doc-1")
    store.ledger_queue_cleanup(papra_org_id="org-b", papra_document_id="doc-2",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=generation)
    stats = store.ledger_stats()
    assert set(stats) == {"references", "indexed_current", "delivered", "extraction_empty",
                          "protected_name", "protected_date", "protected_notes",
                          "repairs_24h", "cleanup_pending", "cleanup_failed",
                          "cleanup_skipped", "delivery_blocked", "stale", "unledgered"}
    # A repaired, delivered, cleanup-owing row is none of the things `delivery_blocked`
    # counts: that key counts references whose writes Papra has refused five times running.
    assert stats["delivery_blocked"] == 0
    # ...and the two walks of Task 11 read the fixture the way the eligibility rules do: the
    # org-b row exists to carry cleanup debt and was never bound, so it is backlog, and every
    # `documents` row in this fixture has a reference behind it.
    assert stats["stale"] == 1 and stats["unledgered"] == 0
    assert stats["references"] == 2
    assert stats["indexed_current"] == 1
    assert stats["delivered"] == 1
    assert stats["protected_name"] == 1
    assert stats["protected_date"] == 1
    assert stats["protected_notes"] == 0
    assert stats["repairs_24h"] == 1
    assert stats["cleanup_pending"] == 1
    assert stats["cleanup_failed"] == 0        # queued, but still being retried


def test_a_voided_cleanup_intent_is_counted_rather_than_lost(store):
    """`skipped` is terminal, so it has to carry a number of its own.

    A cancelled upstream delete is not a postponed one: nothing re-arms the row, and the due-queue
    hides it, so no retry will ever look at it again. That makes it the one cleanup state where the
    text of a deleted document can stay searchable indefinitely while both `cleanup_pending` and
    `cleanup_failed` read zero — precisely the silence that let a mistamped generation hide.

    Not a partition, though: `cleanup_pending` counts `pending` and `failed` together, so
    `cleanup_failed` is a subset of it and the three numbers sum past the number of intents (this
    test's own `(2, 1, 1)` comes from three rows). What `cleanup_skipped` adds is the population
    neither of the other two can see, because `pending` excludes `skipped` on purpose — and the
    numbers below are written in that relation, not as a sum.
    """
    generation = store.get_generation()
    for document_id in ("doc-pending", "doc-failed", "doc-voided"):
        store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id=document_id,
                                      file_hash=H, papra_original_name=f"{document_id}.pdf")
        store.ledger_queue_cleanup(papra_org_id="org-a", papra_document_id=document_id,
                                   due_at="2026-11-17T00:00:00+00:00", kreuzakt_id=7,
                                   generation=generation)
    for _ in range(store_module.CLEANUP_MAX_ATTEMPTS):
        store.ledger_cleanup_result(papra_org_id="org-a", papra_document_id="doc-failed",
                                    ok=False, reason="kreuzakt 503")
    store.ledger_skip_cleanup(papra_org_id="org-a", papra_document_id="doc-voided",
                              reason="generation moved under the queued id")

    stats = store.ledger_stats()
    # `cleanup_pending` is the whole debt including the given-up subset, by design: a counter that
    # watched only `pending` would fall to zero exactly when automatic retry stops.
    assert (stats["cleanup_pending"], stats["cleanup_failed"],
            stats["cleanup_skipped"]) == (2, 1, 1)
    # The claim is about populations, not integers: the voided row is in neither one you can act on
    # — it is not due, and it is not on the list `papra-suite ledger --cleanup` settles — so the new
    # counter is the only place in `check` where this document is visible at all.
    due = [r.papra_document_id
           for r in store.ledger_cleanup_due(now="2099-01-01T00:00:00+00:00")]
    assert due == ["doc-pending"]
    assert [r.papra_document_id for r in store.ledger_cleanup_failed()] == ["doc-failed"]


def test_stats_scopes_to_the_requested_buckets(store):
    store = two_refs(store)
    assert store.ledger_stats(org_ids=["org-a"])["references"] == 1
    assert store.ledger_stats(org_ids=["org-a", "org-b"])["references"] == 2
    # an empty scope is "no buckets", never "no filter": a token with nothing
    # granted must not receive the corpus-wide counts
    empty = store.ledger_stats(org_ids=[])
    assert all(value == 0 for value in empty.values())
    assert empty["references"] == 0


def test_stats_counts_only_the_current_generation_as_indexed(store):
    store = two_refs(store)
    store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                 delivered_at="2026-11-17T09:00:00+00:00",
                                 delivered_sha="ca" * 32,
                                 generation=store.get_generation())
    store.bump_generation()
    stats = store.ledger_stats()
    assert stats["references"] == 2            # the rows are still there
    assert stats["indexed_current"] == 0       # but they index nothing any more
    assert stats["delivered"] == 0


def test_extraction_empty_counts_rows_whose_delivered_text_was_empty(store):
    store = two_refs(store)
    generation = store.get_generation()
    store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                 delivered_at="2026-11-17T09:00:00+00:00",
                                 delivered_sha=EMPTY_EXTRACTION_SHA, generation=generation)
    assert store.ledger_stats()["extraction_empty"] == 1
    assert store.ledger_stats()["delivered"] == 1      # the other row was never delivered


def test_stats_repairs_window_ignores_old_repairs(store):
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_bump_repair(papra_org_id="o", papra_document_id="d")
    store._conn.execute("UPDATE index_ledger SET last_repair_at = '2000-01-01T00:00:00+00:00'")
    store._conn.commit()
    assert store.ledger_stats()["repairs_24h"] == 0


# -- the contract itself ------------------------------------------------------

def test_cleanup_success_is_not_reported_as_a_failure(store, caplog):
    """A completed delete must not write the failure line.

    The one place an operator learns that an orphan is gone would otherwise be
    indistinguishable from the place he learns the retry is still failing — the
    state machine said `done` while the log said "will retry".
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    with caplog.at_level("INFO"):
        store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=True)
    assert store.ledger_get("o", "d").cleanup_state == "done"
    assert [r.message for r in caplog.records if "cleanup failed" in r.message] == []


def test_permanent_cleanup_failure_is_announced_once(store, caplog):
    """The transition into `failed` is the news; repeating it every forced retry is
    noise, and "exactly one ERROR" is what a log-scraping operator counts on."""
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    with caplog.at_level("INFO"):
        for _ in range(store_module.CLEANUP_MAX_ATTEMPTS + 2):
            store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d",
                                        ok=False, reason="kreuzakt 503")
    ref = store.ledger_get("o", "d")
    assert ref.cleanup_state == "failed"
    assert ref.cleanup_attempts > store_module.CLEANUP_MAX_ATTEMPTS
    assert sum("cleanup failed permanently" in r.message for r in caplog.records) == 1


def test_cleanup_result_holds_the_write_lock_while_it_counts(store, tmp_path, monkeypatch):
    """Same hazard as the delete count, one layer down.

    The attempt counter and the "did this row just become permanently failed?"
    judgement are a read-modify-write. Read outside the write lock, two migrators
    — the daemon's cleanup pass and an operator's forced `ledger --cleanup` — both
    see attempt 4, both write 5, and the operator hears "we have stopped trying"
    twice about one delete while one increment is lost. Proven by having the read
    itself attempt an independent write from a second connection.
    """
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    store.ledger_queue_cleanup(papra_org_id="o", papra_document_id="d",
                               due_at="2026-11-17T00:00:00+00:00",
                               kreuzakt_id=7, generation=1)
    other = Store(tmp_path / "state.db")
    other._conn.execute("PRAGMA busy_timeout=50")
    real_read = Store._read_cleanup_row
    observed = []

    def spy(self, papra_org_id, papra_document_id):
        row = real_read(self, papra_org_id, papra_document_id)
        try:
            other._conn.execute("BEGIN IMMEDIATE")
            other._conn.execute(
                "UPDATE index_ledger SET cleanup_attempts = 99 WHERE papra_document_id = ?",
                (papra_document_id,),
            )
            other._conn.commit()
            observed.append("second connection wrote during the read")
        except sqlite3.OperationalError:
            observed.append("refused")        # the write lock is held: correct
            other._conn.rollback()
        return row

    monkeypatch.setattr(Store, "_read_cleanup_row", spy)
    try:
        store.ledger_cleanup_result(papra_org_id="o", papra_document_id="d", ok=False,
                                    reason="kreuzakt 503")
        assert observed == ["refused"]
        assert store.ledger_get("o", "d").cleanup_attempts == 1
    finally:
        other.close()


def test_ledger_ref_exposes_the_contract_fields_in_order():
    """Task 8 builds a `LedgerRef` from a dict of defaults, so the field set is an
    interface other modules construct against — pin it here rather than let a
    rename in a migration drift it."""
    names = [field.name for field in dataclasses.fields(LedgerRef)]
    assert names == [
        "papra_org_id", "papra_document_id", "kreuzakt_id", "file_hash",
        "papra_original_name", "delivered_at", "delivered_sha", "delivered_generation",
        "written_name", "name_protected", "written_date", "date_protected",
        "written_notes", "notes_protected", "repair_count", "last_repair_at",
        "deleted_at", "cleanup_state", "cleanup_attempts", "cleanup_next_at",
        # the two cleanup columns the delete-propagation pass revalidates from:
        "cleanup_kreuzakt_id", "cleanup_generation",
        # and the refused-write history the convergence pass reads before it attempts a
        # repair -- defaulted, for the same reason the two above are:
        "delivery_failures", "last_delivery_error_at",
        # Slice 13: content protection and conflict resolution columns, defaulted:
        "content_protected", "content_conflict_at",
        "content_conflict_held_sha", "content_conflict_new_sha",
    ]


def test_protected_flags_are_bools_not_ints(store):
    """`is True` is what the delivery code compares against; a raw 1 would make
    every protection check in the next two tasks silently false."""
    store.ledger_upsert_reference(papra_org_id="o", papra_document_id="d",
                                  file_hash=H, papra_original_name="d.pdf")
    assert store.ledger_get("o", "d").name_protected is False
    store.ledger_protect(papra_org_id="o", papra_document_id="d", field="date")
    assert store.ledger_get("o", "d").date_protected is True


def test_ledger_rows_survive_reopening_the_store(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    store.close()
    reopened = Store(tmp_path / "state.db")
    reopened.migrate()
    try:
        ref = reopened.ledger_get("org-a", "doc-1")
        assert ref is not None and ref.papra_original_name == "doc-1.pdf"
        assert ref.cleanup_state == "none"
    finally:
        reopened.close()


# -- unbinding a binding that cannot be honoured -----------------------------------
#
# `ledger_needs_index` is the eligibility rule the sweep, a rebuild and a backfill share, and
# it excludes exactly one bad state: a row bound and stamped as delivered under the
# generation that is current. A row in that state looks finished forever. The tests below pin
# the state on the row that produces it in anger — a Papra 404 that outlived the job's
# attempts, pinned in `tests/test_index_job.py` — and then the one call that gets out.

def stuck_row(store):
    """Bound, stamped as delivered under the current generation, work permanently spent.

    Not a hypothetical: it is where `run_index_job` leaves a row whose Kreuzakt document
    answers 404 on the attempt that exhausts the job's budget. The row was never read, and
    nothing will look at it again.
    """
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                 kreuzakt_id=7, generation=store.get_generation())
    job_id = store.enqueue_job(kind="index", papra_org_id="org-a", document_id="doc-1",
                               content_hash=H, payload={"file_hash": H})
    store.mark_job_failed(job_id, "kreuzakt document 7 answers 404", max_attempts=1)
    return job_id


def test_the_stuck_row_is_invisible_until_a_fenced_unbind_frees_it(store):
    """The stuck state reproduced rather than described, and the call that ends it.

    Both halves matter. Asserting only the unbind would leave this a test of an UPDATE; the
    first half is what says the state is genuinely unreachable — every pass reads this
    query — and the failed job is what says the queue will not ask for the work either.
    """
    job_id = stuck_row(store)
    generation = store.get_generation()
    ref = store.ledger_get("org-a", "doc-1")
    assert ref.kreuzakt_id == 7 and ref.delivered_generation == generation
    assert store.ledger_needs_index(generation=generation) == []   # every pass walks past it
    assert store.get_job(job_id).status == "failed"
    assert store.claim_next_job("index") is None

    cleared = store.ledger_unbind(expected_kreuzakt_id=7, generation=generation,
                                  reason="kreuzakt document 7 answers 404")

    assert cleared == 1
    after = store.ledger_get("org-a", "doc-1")
    assert after.kreuzakt_id is None and after.delivered_generation is None
    assert [r.papra_document_id for r in store.ledger_needs_index(generation=generation)] \
        == ["doc-1"]


def test_the_unbind_refuses_an_id_it_was_not_given(store):
    """The fence is the point: a caller that named the wrong document clears nothing.

    A row bound to 8 is a claim about a different document than the one 7 names, and an
    unbind that "helpfully" cleared it would be retracting a binding on a document nobody
    said was gone.
    """
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-1",
                                  file_hash=H, papra_original_name="doc-1.pdf")
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                 kreuzakt_id=8, generation=store.get_generation())

    assert store.ledger_unbind(expected_kreuzakt_id=7, generation=store.get_generation(),
                               reason="kreuzakt document 7 is gone") == 0
    assert store.ledger_get("org-a", "doc-1").kreuzakt_id == 8


def test_the_unbind_refuses_a_generation_it_was_not_given(store):
    """The fence is the row's own stamp, which cuts both ways and has to.

    A caller naming the CURRENT generation cannot reach a row still bound under a destroyed
    index — which is the protection that matters, because after a rebuild the same integer may
    name a live document a later pass has just rebound. And naming the stale generation can
    reach it, which the restore path depends on: a binding to an index that no longer exists is
    already meaningless, and freeing it is what makes the row visible to this generation again.
    """
    stuck_row(store)
    stale = store.get_generation()
    store.bump_generation()

    assert store.ledger_unbind(expected_kreuzakt_id=7, generation=store.get_generation(),
                              reason="a current caller must not reach a stale binding") == 0
    assert store.ledger_get("org-a", "doc-1").kreuzakt_id == 7
    assert store.ledger_unbind(expected_kreuzakt_id=7, generation=stale,
                              reason="the binding names an index that no longer exists") == 1
    assert store.ledger_get("org-a", "doc-1").kreuzakt_id is None


@pytest.mark.parametrize("kwargs, message", [
    ({"expected_kreuzakt_id": -1, "generation": 1, "reason": "gone"}, "expected_kreuzakt_id"),
    ({"expected_kreuzakt_id": 0, "generation": 1, "reason": "gone"}, "expected_kreuzakt_id"),
    ({"expected_kreuzakt_id": 7, "generation": 1, "reason": "  "}, "reason"),
    ({"expected_kreuzakt_id": 7, "generation": 1, "reason": "gone",
      "papra_org_id": "org-a"}, "pair"),
])
def test_an_unbind_refuses_an_argument_that_could_only_be_a_bug(store, kwargs, message):
    """Each refusal is a caller that would otherwise write a half-thought clear.

    `-1` is the one that matters: nothing is bound to a non-positive id, so a caller that
    arrived there has lost its place, and an unbind that reported success on the strength of a
    non-answer is how a stale integer earns trust. A scope named on one side only is the same
    class of bug — it would clear a reference the caller never meant to name.
    """
    with pytest.raises(ValueError, match=message):
        store.ledger_unbind(**kwargs)


def test_a_scoped_unbind_leaves_a_live_sibling_bound(store):
    """Two buckets, one document: losing one reference must not unfind the other.

    The unscoped form is for a verdict about the document. Here the document is fine and one
    reference went away, so the scope is the difference between freeing a row and deleting a
    document from search.
    """
    two_refs(store)
    generation = store.get_generation()

    cleared = store.ledger_unbind(expected_kreuzakt_id=7, generation=generation,
                                  reason="papra deleted org-a/doc-1",
                                  papra_org_id="org-a", papra_document_id="doc-1")

    assert cleared == 1
    assert store.ledger_get("org-a", "doc-1").kreuzakt_id is None
    assert store.ledger_get("org-b", "doc-2").kreuzakt_id == 7
    assert [r.papra_document_id for r in store.ledger_resolve([7], generation=generation)] \
        == ["doc-2"]


def test_an_unscoped_unbind_clears_every_reference_to_a_destroyed_document(store):
    """When the index says the document is gone, the verdict covers all of its references.

    Leaving one bound would leave it resolving to a Kreuzakt id that answers 404 — a hit that
    goes nowhere — so the row that "still looks indexed" is the row that lies.
    """
    two_refs(store)

    cleared = store.ledger_unbind(expected_kreuzakt_id=7, generation=store.get_generation(),
                                  reason="kreuzakt 404s for both buckets")

    assert cleared == 2
    assert store.ledger_resolve([7], generation=store.get_generation()) == []


def test_the_unbind_keeps_what_we_wrote_into_papra(store):
    """The binding is a claim about the index; the delivery record is a fact about Papra.

    `delivered_at` and `delivered_sha` say what this bridge last put into Papra's `content`,
    which stays true after the index loses its copy — and the convergence pass needs them to
    stay true, or an unbind would erase the memory that lets it tell its own write from a
    human's.
    """
    stuck_row(store)
    store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                 delivered_at="2026-11-19T09:00:00+00:00",
                                 delivered_sha="be" * 32,
                                 generation=store.get_generation())

    store.ledger_unbind(expected_kreuzakt_id=7, generation=store.get_generation(),
                        reason="kreuzakt document 7 is gone")

    after = store.ledger_get("org-a", "doc-1")
    assert after.delivered_at == "2026-11-19T09:00:00+00:00"
    assert after.delivered_sha == "be" * 32
    assert after.kreuzakt_id is None and after.delivered_generation is None


# -- the refused-write history (migration 005) ---------------------------------------

def bind_ref(store, *, org="org-a", doc="doc-1", kreuzakt_id=7, generation=None):
    """A bound reference, as the index job leaves it before any content delivery."""
    generation = store.get_generation() if generation is None else generation
    store.ledger_upsert_reference(papra_org_id=org, papra_document_id=doc,
                                  file_hash=H, papra_original_name=f"{doc}.pdf")
    store.ledger_set_kreuzakt_id(papra_org_id=org, papra_document_id=doc,
                                 kreuzakt_id=kreuzakt_id, generation=generation)
    return store.ledger_get(org, doc)


def refuse(store, ref, times=1, reason="PATCH document failed: 413 too large"):
    """Charge refusals the way `deliver_content` does, at the write, fenced on the binding."""
    for _ in range(times):
        store.ledger_record_delivery_failure(
            papra_org_id=ref.papra_org_id, papra_document_id=ref.papra_document_id,
            expected_kreuzakt_id=ref.kreuzakt_id, generation=ref.delivered_generation,
            reason=reason)


def test_a_refused_write_is_counted_against_the_binding_that_tried_it(store):
    """The counter belongs to the binding whose PATCH was refused, and to that one only.

    The attempt was made against a document the writer had read as `kreuzakt_id` under
    `generation`. If that binding has gone away underneath the attempt — rebound by a
    re-index, invalidated by a rebuild — the refusal says nothing about the row that
    exists now, and charging it would walk a document that has never been tried into the
    ceiling that retires a document from convergence.
    """
    ref = bind_ref(store)

    assert store.ledger_record_delivery_failure(
        papra_org_id=ref.papra_org_id, papra_document_id=ref.papra_document_id,
        expected_kreuzakt_id=ref.kreuzakt_id, generation=ref.delivered_generation,
        reason="PATCH document failed: 413 too large") == 1
    again = store.ledger_record_delivery_failure(
        papra_org_id=ref.papra_org_id, papra_document_id=ref.papra_document_id,
        expected_kreuzakt_id=ref.kreuzakt_id, generation=ref.delivered_generation,
        reason="PATCH document failed: 403 forbidden")
    assert again == 2
    after = store.ledger_get("org-a", "doc-1")
    assert after.delivery_failures == 2
    assert after.last_delivery_error_at is not None


def test_a_refusal_is_not_charged_to_a_binding_that_no_longer_exists(store):
    """Both halves of the fence: the binding, and the index that binding belongs to.

    A refusal that arrives after a rebuild says something about bytes the rebuild has
    already retired, and charging it would start a brand-new reference at the ceiling — the
    one way this mechanism could lose a document by itself.
    """
    ref = bind_ref(store)
    store.bump_generation()                      # the rebuild this refusal predates

    charged = store.ledger_record_delivery_failure(
        papra_org_id=ref.papra_org_id, papra_document_id=ref.papra_document_id,
        expected_kreuzakt_id=ref.kreuzakt_id, generation=ref.delivered_generation,
        reason="PATCH document failed: 413 too large")

    assert charged is None
    assert store.ledger_get("org-a", "doc-1").delivery_failures == 0

    # The other half, inside one generation: the row was rebound while the write was in
    # flight, so the refusal belongs to a Kreuzakt id this reference no longer holds.
    store.ledger_unbind(papra_org_id="org-a", papra_document_id="doc-1",
                        expected_kreuzakt_id=7, generation=store.get_generation(),
                        reason="re-index")
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                 kreuzakt_id=11, generation=store.get_generation())

    assert store.ledger_record_delivery_failure(
        papra_org_id="org-a", papra_document_id="doc-1", expected_kreuzakt_id=7,
        generation=store.get_generation(), reason="PATCH document failed: 413") is None
    assert store.ledger_get("org-a", "doc-1").delivery_failures == 0


def test_charging_a_refusal_to_no_binding_at_all_is_a_programming_error(store):
    """`kreuzakt_id = NULL` matches nothing, so a None here would mean "never charge".

    The two fence mismatches above answer `None` because they are races a caller can legitimately
    meet. Passing no id is a different thing: the write boundary always holds the Kreuzakt id it
    addressed, so a caller that has none is not mid-race, it is wrong — and the wrong version of
    this method looks like a working one, because the counter simply never moves and every
    document converges forever.
    """
    bind_ref(store)

    with pytest.raises(ValueError, match="positive kreuzakt id"):
        store.ledger_record_delivery_failure(
            papra_org_id="org-a", papra_document_id="doc-1", expected_kreuzakt_id=None,
            generation=store.get_generation(), reason="PATCH document failed: 413")


def test_the_blocked_count_appears_only_at_the_ceiling(store):
    """`delivery_blocked` is "the pass has stopped asking", not "a write failed once".

    One refusal in five is a document having an ordinary bad hour; five in a row is the
    state Task 12 has to print, because it is the one a convergence pass will never
    resolve by itself.
    """
    ref = bind_ref(store)
    for _ in range(store_module.DELIVERY_MAX_FAILURES - 1):
        refuse(store, ref)
        assert store.ledger_stats()["delivery_blocked"] == 0

    refuse(store, ref)

    assert store.ledger_stats()["delivery_blocked"] == 1
    assert store.ledger_get("org-a", "doc-1").delivery_failures == \
        store_module.DELIVERY_MAX_FAILURES


def test_a_delivery_that_lands_clears_the_refusal_history(store):
    """Consecutive, not cumulative: a write that arrives restarts the count.

    A document refused through an outage and then taken is a converged document, and a
    converged document must not be one refused-write away from being retired on its next
    bad day.
    """
    ref = bind_ref(store)
    refuse(store, ref, times=3)

    store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                 delivered_at="2026-11-19T09:00:00+00:00",
                                 delivered_sha="be" * 32,
                                 generation=ref.delivered_generation)

    after = store.ledger_get("org-a", "doc-1")
    assert (after.delivery_failures, after.last_delivery_error_at) == (0, None)


def test_an_empty_extraction_does_not_clear_the_refusal_history(store):
    """Stamping "the index has no text" proves nothing about Papra's willingness.

    `_record_extraction_empty` writes `delivered_sha` too, so a clear hung off that column
    in general would let a blank scan erase the evidence of five refused writes — and the
    pass would start knocking again on a document it had already been told not to write.
    """
    ref = bind_ref(store)
    refuse(store, ref, times=store_module.DELIVERY_MAX_FAILURES)
    assert store.ledger_stats()["delivery_blocked"] == 1

    store.ledger_record_delivery(papra_org_id="org-a", papra_document_id="doc-1",
                                 delivered_at="2026-11-19T09:00:00+00:00",
                                 delivered_sha=EMPTY_EXTRACTION_SHA,
                                 generation=ref.delivered_generation)

    assert store.ledger_get("org-a", "doc-1").delivery_failures == \
        store_module.DELIVERY_MAX_FAILURES
    assert store.ledger_stats()["delivery_blocked"] == 1


def test_a_new_binding_retires_the_refusal_history(store):
    """Different bytes, different document: the old refusals were about something else.

    A re-index is the deliberate act that re-reads a document, so the ceiling the previous
    text earned does not carry over to the new one. Without this, a document whose text
    Papra refused for size would stay retired after the corpus had fixed it.
    """
    ref = bind_ref(store)
    refuse(store, ref, times=store_module.DELIVERY_MAX_FAILURES)
    assert store.ledger_stats()["delivery_blocked"] == 1

    store.ledger_unbind(papra_org_id="org-a", papra_document_id="doc-1",
                        expected_kreuzakt_id=ref.kreuzakt_id,
                        generation=ref.delivered_generation, reason="re-index")
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                 kreuzakt_id=9, generation=store.get_generation())

    after = store.ledger_get("org-a", "doc-1")
    assert (after.delivery_failures, after.last_delivery_error_at, after.kreuzakt_id) \
        == (0, None, 9)
    assert store.ledger_stats()["delivery_blocked"] == 0


# -- the rebuild's two walks (Task 11) -------------------------------------------------

def mark_unseen(store, doc, *, org="org-a", mime="application/pdf", name=None):
    """A document the poller saw and the ledger was never told about.

    That is the pre-handover mail path's shape: intake recorded the document, the index
    bridge of the day recorded nothing, and no count an operator can run notices.
    """
    store.record_document_seen(papra_org_id=org, papra_document_id=doc,
                               name=name or f"{doc}.pdf", mime=mime,
                               ingested_via="mail")


def test_needs_index_walks_a_cursor_the_enqueue_does_not_move(store):
    """The rebuild's first walk has to be able to reach page two.

    Enqueuing index work does not make a reference eligible-for-nothing: it stays in
    `ledger_needs_index` until a job binds an id under this generation. So a walk that
    asked for the same first page twice would sit on it forever, and a walk that used an
    offset would be counting rows it had already queued while new rows shifted into the
    positions it had skipped past. `after` is the only shape that terminates.
    """
    for index in range(5):
        bind_ref(store, org="org-a", doc=f"doc-{index}", kreuzakt_id=index + 1)
    store.bump_generation()                       # every one of them is stale now

    first = store.ledger_needs_index(generation=store.get_generation(), limit=2)
    assert [r.papra_document_id for r in first] == ["doc-0", "doc-1"]
    # Queueing the first page's work changes nothing about who is on it.
    for ref in first:
        store.enqueue_job(kind="index", papra_org_id=ref.papra_org_id,
                          document_id=ref.papra_document_id, content_hash=ref.file_hash,
                          payload={})
    assert store.ledger_needs_index(generation=store.get_generation(), limit=2) == first

    rest = [r.papra_document_id for r in store.ledger_needs_index(
        generation=store.get_generation(), limit=2,
        after=(first[-1].papra_org_id, first[-1].papra_document_id))]
    assert rest == ["doc-2", "doc-3"]


def test_the_unledgered_walk_finds_seen_documents_the_ledger_never_held(store):
    """The population the counts cannot see, made countable.

    `documents` and `index_ledger` are two tables with two jobs, and until this walk
    existed nothing joined them: a document marked seen with no reference is invisible to
    every ledger statistic and to every eligibility rule, because both are derived from the
    ledger.
    """
    bind_ref(store, org="org-a", doc="doc-ledger", kreuzakt_id=7)
    mark_unseen(store, "doc-orphan")
    mark_unseen(store, "doc-also", org="org-b")
    store.record_document_seen(papra_org_id="org-a", papra_document_id="doc-ledger",
                               name="ledger.pdf", mime="application/pdf",
                               ingested_via="mail")        # enrolled: not in the answer

    rows = store.documents_without_reference(limit=10)

    assert [(r.papra_org_id, r.papra_document_id, r.mime, r.ingested_via) for r in rows] \
        == [("org-a", "doc-orphan", "application/pdf", "mail"),
            ("org-b", "doc-also", "application/pdf", "mail")]
    assert store.ledger_stats()["unledgered"] == 2


def test_the_unledgered_walk_survives_the_rows_it_removes(store):
    """Keyset, because this walk's own work shrinks the result it is paging through.

    Enrolling a document takes it out of the anti-join. With an offset the second page
    would start one row past the ones that vanished and skip the documents that slid into
    the gap — and the skip would look like success, because the walk would report having
    seen everything it was asked to look at.
    """
    for index in range(5):
        mark_unseen(store, f"doc-{index}")

    first = store.documents_without_reference(limit=2)
    assert [r.papra_document_id for r in first] == ["doc-0", "doc-1"]

    # Enrol what the first page returned, the way the rebuild does, then walk on.
    for row in first:
        store.ledger_upsert_reference(papra_org_id=row.papra_org_id,
                                      papra_document_id=row.papra_document_id,
                                      file_hash=H, papra_original_name=row.name)
    second = store.documents_without_reference(limit=2, after=(first[-1].papra_org_id,
                                                              first[-1].papra_document_id))

    assert [r.papra_document_id for r in second] == ["doc-2", "doc-3"]
    third = store.documents_without_reference(limit=2, after=(second[-1].papra_org_id,
                                                             second[-1].papra_document_id))
    assert [r.papra_document_id for r in third] == ["doc-4"]


def test_ledger_stats_counts_stale_references_the_way_eligibility_does(store):
    """`stale` must be `ledger_needs_index` as a number, not a similar-sounding idea.

    `check` and `ledger --status` will print it next to `references`, and an operator
    comparing the two is asking "how much of my corpus is not in this index?". A count
    that filtered differently from the eligibility rule would answer that question wrongly
    in the direction that matters.
    """
    bind_ref(store, org="org-a", doc="doc-current", kreuzakt_id=1)
    bind_ref(store, org="org-a", doc="doc-stale", kreuzakt_id=2)
    bind_ref(store, org="org-a", doc="doc-deleted", kreuzakt_id=3)
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-unbound",
                                  file_hash=H, papra_original_name="unbound.pdf")
    store.bump_generation()                       # 1, 2 and 3 are epochs now
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-current",
                                 kreuzakt_id=1, generation=store.get_generation())
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-deleted")

    stats = store.ledger_stats()
    eligible = store.ledger_needs_index(generation=store.get_generation(), limit=10)

    assert stats["stale"] == len(eligible) == 2      # the rebuilt one and the never-bound
    assert {r.papra_document_id for r in eligible} == {"doc-stale", "doc-unbound"}
    assert stats["references"] == 4                  # a deleted row is still a reference
    assert stats["indexed_current"] == 1


def test_a_forced_cleanup_reset_fences_on_the_intent_it_clears(store):
    """Settling a given-up delete re-queues the intent that was recorded, not a new one.

    `cleanup_kreuzakt_id` is an integer that a rebuilt index may have handed to a different
    document, so the reset keeps the generation the intent was queued under — `run_cleanup`
    vetoes on exactly that pair. Re-stamping the current generation here would turn an old
    number into permission to delete whatever holds it now.
    """
    ref = bind_ref(store, org="org-a", doc="doc-1", kreuzakt_id=7)
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1")
    store.ledger_queue_cleanup(papra_org_id="org-a", papra_document_id="doc-1",
                               due_at="2026-11-19T09:00:00+00:00", kreuzakt_id=7,
                               generation=ref.delivered_generation)
    for _ in range(store_module.CLEANUP_MAX_ATTEMPTS):
        store.ledger_cleanup_result(papra_org_id="org-a", papra_document_id="doc-1",
                                    ok=False, reason="upstream 500")
    failed = store.ledger_cleanup_failed(limit=10)
    assert [r.papra_document_id for r in failed] == ["doc-1"]

    # The reset names the intent it is clearing, so a row that moved underneath the
    # operator's `--status` read is refused rather than re-pointed.
    assert store.ledger_queue_cleanup(
        papra_org_id="org-a", papra_document_id="doc-1",
        due_at="2026-11-19T10:00:00+00:00", kreuzakt_id=7,
        generation=ref.delivered_generation, reset_attempts=True,
        expected_state="failed") is True
    after = store.ledger_get("org-a", "doc-1")
    assert after.cleanup_state == "pending" and after.cleanup_attempts == 0
    assert after.cleanup_kreuzakt_id == 7
    assert after.cleanup_generation == ref.delivered_generation

    # And the same call now finds nothing to settle: the row is no longer `failed`.
    assert store.ledger_queue_cleanup(
        papra_org_id="org-a", papra_document_id="doc-1",
        due_at="2026-11-19T10:00:00+00:00", kreuzakt_id=7,
        generation=ref.delivered_generation, reset_attempts=True,
        expected_state="failed") is False
    assert store.ledger_cleanup_failed(limit=10) == []


def test_a_generation_move_makes_the_queued_intent_worthless_not_dangerous(store):
    """A `failed` row from a destroyed index is reported, and not re-queued.

    Re-queueing it would hand `run_cleanup` an id from the old index. Its own generation
    veto is what stops the delete, and `ledger_cleanup_failed` is what lets the operator
    see that the debt exists and cannot be settled any more — the honest answer there is
    "the index this delete belonged to is gone", not a fresh allowance.
    """
    ref = bind_ref(store, org="org-a", doc="doc-1", kreuzakt_id=7)
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1")
    store.ledger_queue_cleanup(papra_org_id="org-a", papra_document_id="doc-1",
                               due_at="2026-11-19T09:00:00+00:00", kreuzakt_id=7,
                               generation=ref.delivered_generation)
    for _ in range(store_module.CLEANUP_MAX_ATTEMPTS):
        store.ledger_cleanup_result(papra_org_id="org-a", papra_document_id="doc-1",
                                    ok=False, reason="upstream 500")
    store.bump_generation()

    stale = store.ledger_cleanup_failed(limit=10)

    assert [(r.papra_document_id, r.cleanup_kreuzakt_id, r.cleanup_generation)
            for r in stale] == [("doc-1", 7, 1)]


def test_clearing_pass_state_is_a_compare_and_swap(store):
    """Clearing a counter has to be cleared against the value that was read.

    `index_marks_rolling` is written by every marking pass, so "clear the brake the operator
    just read about" is a read-then-write on a row that may have moved. Reading and
    deleting is not enough: the pass that moved it may have added marks this minute, and
    clearing that window would re-arm marking on the strength of a stale glance.
    """
    store.set_setting("index_marks_rolling", "2026-11-19T09:00:00+00:00|34")

    assert store.clear_setting("index_marks_rolling", expected="wrong value") is False
    assert store.get_setting("index_marks_rolling") == "2026-11-19T09:00:00+00:00|34"

    assert store.clear_setting("index_marks_rolling",
                               expected="2026-11-19T09:00:00+00:00|34") is True
    assert store.get_setting("index_marks_rolling") is None
    # Nothing to clear is an answer, not an error, and it writes nothing.
    assert store.clear_setting("index_marks_rolling",
                               expected="2026-11-19T09:00:00+00:00|34") is False


def test_content_conflict_lifecycle_and_listing(store):
    """Recording, listing, resolving, and clearing content conflicts via delivery."""
    for doc in ("doc-b", "doc-a", "doc-del"):
        store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id=doc,
                                      file_hash=H, papra_original_name=f"{doc}.pdf")
        store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id=doc,
                                     kreuzakt_id=7, generation=1)

    store.ledger_record_content_conflict("org-a", "doc-b", held_sha="11" * 32, new_sha="22" * 32)
    store.ledger_record_content_conflict("org-a", "doc-a", held_sha="33" * 32, new_sha="44" * 32)
    store.ledger_record_content_conflict("org-a", "doc-del", held_sha="55" * 32, new_sha="66" * 32)
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-del")

    conflicts = store.ledger_list_content_conflicts()
    assert [(r.papra_org_id, r.papra_document_id) for r in conflicts] == [
        ("org-a", "doc-a"), ("org-a", "doc-b"),
    ]
    assert len(store.ledger_list_content_conflicts(limit=1)) == 1
    assert conflicts[0].content_conflict_held_sha == "33" * 32
    assert conflicts[0].content_conflict_new_sha == "44" * 32
    assert conflicts[0].content_conflict_at is not None
    assert conflicts[0].content_protected is False

    # Keep Papra sets content_protected=True and clears conflict metadata.
    assert store.ledger_resolve_content_keep_papra("org-a", "doc-a") is True
    assert store.ledger_resolve_content_keep_papra("org-a", "missing") is False
    kept = store.ledger_get("org-a", "doc-a")
    assert kept.content_protected is True
    assert kept.content_conflict_at is None
    assert kept.content_conflict_held_sha is None
    assert kept.content_conflict_new_sha is None

    # Recording a delivery with clear_protection=True clears both content_protected
    # and conflict metadata under the generation fence.
    store.ledger_record_delivery(
        papra_org_id="org-a", papra_document_id="doc-a",
        delivered_at="2026-12-01T10:00:00+00:00", delivered_sha="33" * 32, generation=1,
        clear_protection=True,
    )
    unprotected = store.ledger_get("org-a", "doc-a")
    assert unprotected.content_protected is False
    assert unprotected.content_conflict_at is None

    # Recording a delivery clears conflict metadata too.
    store.ledger_record_delivery(
        papra_org_id="org-a", papra_document_id="doc-b",
        delivered_at="2026-12-01T10:00:00+00:00", delivered_sha="22" * 32, generation=1,
    )
    delivered = store.ledger_get("org-a", "doc-b")
    assert delivered.content_conflict_at is None
    assert delivered.content_conflict_held_sha is None
    assert delivered.content_conflict_new_sha is None
    assert store.ledger_list_content_conflicts() == []


def test_protected_content_row_rejects_conflict_recording_and_is_excluded_from_listing(store):
    """content_protected=1 rows must never acquire or surface phantom content conflicts."""
    store.ledger_upsert_reference(papra_org_id="org-a", papra_document_id="doc-prot",
                                  file_hash=H, papra_original_name="doc-prot.pdf")
    store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-prot",
                                 kreuzakt_id=7, generation=1)
    assert store.ledger_resolve_content_keep_papra("org-a", "doc-prot") is True

    # Recording a conflict on a protected row is a no-op.
    store.ledger_record_content_conflict("org-a", "doc-prot", held_sha="11" * 32, new_sha="22" * 32)
    ref = store.ledger_get("org-a", "doc-prot")
    assert ref.content_protected is True
    assert ref.content_conflict_at is None
    assert ref.content_conflict_held_sha is None
    assert ref.content_conflict_new_sha is None
    assert store.ledger_list_content_conflicts() == []

    # Even if a protected row already has stale conflict columns in SQLite, listing excludes it.
    with store._conn:
        store._conn.execute(
            "UPDATE index_ledger SET content_conflict_at = ?,"
            " content_conflict_held_sha = ?, content_conflict_new_sha = ?"
            " WHERE papra_org_id = ? AND papra_document_id = ?",
            ("2026-12-01T10:00:00+00:00", "11" * 32, "22" * 32, "org-a", "doc-prot"),
        )
    assert store.ledger_list_content_conflicts() == []


# -- permanent deletion (purge) and bound-reference queries --------------------


def test_ledger_bound_refs_includes_live_and_trashed_of_current_generation(store):
    """`ledger_bound_refs` counts both live and trashed-not-purged holders of a kreuzakt_id."""
    store = two_refs(store)
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1")
    refs = store.ledger_bound_refs([7], generation=1)
    assert sorted((r.papra_org_id, r.papra_document_id) for r in refs) == [
        ("org-a", "doc-1"), ("org-b", "doc-2"),
    ]
    assert store.ledger_bound_refs([7], generation=2) == []
    assert store.ledger_bound_refs([], generation=1) == []


def test_ledger_mark_purged_unbinds_and_counts_live_and_trashed_siblings(store):
    """A purged reference unbinds itself and counts every other bound sibling (live or trashed)."""
    store = two_refs(store)
    # Put org-a/doc-1 in trash (keeps binding); org-b/doc-2 is permanently purged.
    store.ledger_mark_deleted(papra_org_id="org-a", papra_document_id="doc-1")
    trashed_ts = store.ledger_get("org-a", "doc-1").deleted_at

    assert store.ledger_mark_purged(papra_org_id="org-b", papra_document_id="doc-2") == (7, 1, 1)
    purged_b = store.ledger_get("org-b", "doc-2")
    assert purged_b.deleted_at is not None
    assert purged_b.kreuzakt_id is None and purged_b.delivered_generation is None

    # Idempotent: calling again on the already-unbound row does not double-count.
    assert store.ledger_mark_purged(papra_org_id="org-b", papra_document_id="doc-2") == (-1, -1, 1)

    # Now purge trashed org-a/doc-1: preserves original deleted_at, unbinds, remaining == 0,
    # and atomically queues upstream cleanup in the same transaction.
    assert store.ledger_mark_purged(papra_org_id="org-a", papra_document_id="doc-1") == (7, 0, 1)
    purged_a = store.ledger_get("org-a", "doc-1")
    assert purged_a.deleted_at == trashed_ts
    assert purged_a.kreuzakt_id is None and purged_a.delivered_generation is None
    assert purged_a.cleanup_state == "pending"
    assert purged_a.cleanup_kreuzakt_id == 7 and purged_a.cleanup_generation == 1
    assert purged_a.cleanup_attempts == 0 and purged_a.cleanup_next_at is not None
    assert store.ledger_bound_refs([7], generation=1) == []

    # Restoring and rebinding a live row clears prior-lifecycle cleanup columns.
    store.ledger_mark_restored(papra_org_id="org-a", papra_document_id="doc-1")
    assert store.ledger_set_kreuzakt_id(papra_org_id="org-a", papra_document_id="doc-1",
                                        kreuzakt_id=11, generation=1) is True
    rebound = store.ledger_get("org-a", "doc-1")
    assert rebound.cleanup_state == "none" and rebound.cleanup_kreuzakt_id is None
    assert rebound.cleanup_generation is None and rebound.cleanup_next_at is None

    # `already_gone=True` with matching id/generation closes atomically as `'done'`.
    assert store.ledger_mark_purged(
        papra_org_id="org-a", papra_document_id="doc-1",
        already_gone=True, expected_kreuzakt_id=11, expected_generation=1,
    ) == (11, 0, 1)
    closed = store.ledger_get("org-a", "doc-1")
    assert closed.cleanup_state == "done" and closed.cleanup_next_at is None
    assert closed.cleanup_kreuzakt_id == 11 and closed.cleanup_generation == 1


def test_ledger_mark_purged_refuses_stale_binding_and_holds_write_lock(store, tmp_path,
                                                                       monkeypatch):
    """A stale binding returns `(-1, -1, current)` untouched; the write lock covers the count."""
    store = two_refs(store)
    current = store.bump_generation()
    assert store.ledger_mark_purged(papra_org_id="org-a", papra_document_id="doc-1") == (
        -1, -1, current,
    )
    ref = store.ledger_get("org-a", "doc-1")
    assert ref.deleted_at is not None
    assert (ref.kreuzakt_id, ref.delivered_generation) == (7, current - 1)

    # Rebind org-b/doc-2 under current generation and prove BEGIN IMMEDIATE holds the write lock.
    store.ledger_set_kreuzakt_id(papra_org_id="org-b", papra_document_id="doc-2",
                                 kreuzakt_id=9, generation=current)
    other = Store(tmp_path / "state.db")
    other._conn.execute("PRAGMA busy_timeout=50")
    real_read = Store._read_generation
    observed = []

    def spy(self):
        value = real_read(self)
        try:
            other._conn.execute("BEGIN IMMEDIATE")
            other._conn.execute(
                "UPDATE settings SET value = '99' WHERE key = ?",
                (store_module.INDEX_GENERATION_KEY,),
            )
            other._conn.commit()
            observed.append("second connection wrote during the count")
        except sqlite3.OperationalError:
            observed.append("refused")
            other._conn.rollback()
        return value

    monkeypatch.setattr(Store, "_read_generation", spy)
    try:
        assert store.ledger_mark_purged(papra_org_id="org-b", papra_document_id="doc-2") == (
            9, 0, current,
        )
        assert observed == ["refused"]
    finally:
        other.close()
