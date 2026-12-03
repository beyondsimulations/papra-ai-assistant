"""Migration-path tests: what an operator's existing file looks like when the
current code opens it.

`tests/test_store.py` covers the behaviour each migration produces; this module
covers the upgrade edge itself — a database that stopped at an older version,
holds rows, and must arrive at the current one with both its schema and its
data intact. The helper builds those starting states from `MIGRATIONS` itself
rather than from a checked-in `.sql` fixture: a fixture copied out of the schema
drifts the moment someone edits 001, and a drifted fixture tests a database no
operator has.
"""

import sqlite3

import pytest

import papra_suite.store as store_module
from papra_suite.store import Store


def tables(conn) -> set[str]:
    return {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}


def build_store_at_version(path, version: int):
    """Create a database whose schema is exactly `MIGRATIONS[:version]` and
    whose `user_version` is `version`, then close it.

    This is what an operator's file looks like: migration `version` was the last
    one ever applied, so every later migration is pending. Building it by
    *calling* the earlier migrations (instead of executing a frozen dump) keeps
    the past states honest — and it is also the only way a fresh checkout can
    build a "001-era" file, since the schema lives in Python.

    At least one real row is written into a 001-era table, because "the schema
    migrated" and "the rows survived it" are different claims and only the second
    one matters to the operator. `documents` is the table a real deployment has
    rows in, and it is the table `check` reports on.

    Returns the path so a test can read `version` like `Store(path)` would.
    """
    conn = sqlite3.connect(path)
    try:
        for migration in store_module.MIGRATIONS[:version]:
            migration(conn)
        conn.execute(f"PRAGMA user_version = {version}")
        conn.execute(
            "INSERT INTO documents (papra_org_id, papra_document_id, name, mime,"
            " ingested_via, first_seen_at) VALUES (?, ?, ?, ?, ?, ?)",
            ("org_1", "doc_survivor", "rechnung-2026-11.pdf", "application/pdf",
             "mail", "2026-11-16T09:00:00+00:00"),
        )
        conn.commit()
    finally:
        conn.close()
    return path


def test_migration_003_adds_ledger_with_generation_and_cleanup(tmp_path):
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 2)
    store = Store(db_path)
    store.migrate()
    try:
        # A 002 file runs 003 *and* everything after it, so this asserts the current
        # version rather than a literal: what belongs to 003 is the ledger below, and
        # the literal that catches a migration that never ran lives in
        # `test_store.py::test_upgrade_from_001_adds_ingest_events_and_keeps_rows`.
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == len(
            store_module.MIGRATIONS)
        cols = {r["name"] for r in store._conn.execute("PRAGMA table_info(index_ledger)")}
        assert {"papra_original_name", "delivered_generation", "cleanup_state",
                "cleanup_kreuzakt_id", "cleanup_generation",
                "cleanup_attempts", "cleanup_next_at", "written_date", "written_notes",
                "date_protected", "notes_protected"} <= cols
        idx = {r["name"] for r in store._conn.execute("PRAGMA index_list(index_ledger)")}
        assert {"idx_index_ledger_kreuzakt", "idx_index_ledger_hash",
                "idx_index_ledger_cleanup"} <= idx
    finally:
        store.close()


def test_failed_migration_003_leaves_nothing_behind_and_can_be_retried(tmp_path, monkeypatch):
    """A migration that dies partway must leave the file exactly as it was.

    `migrate()` wraps every migration in `BEGIN IMMEDIATE` and rolls back on
    failure, which is what makes a half-applied upgrade retryable on the next
    start. `executescript` voids that contract: it commits the pending
    transaction before it runs, so a statement after the first one failing leaves
    `index_ledger` permanently applied while `user_version` stays 2 — and because
    003 has no `IF NOT EXISTS`, the next `migrate()` dies on "table index_ledger
    already exists" and the store can never be opened again. That is not a corner
    case: it is the upgrade path every operator's file takes.

    The failure is injected *after* the real 003 has run, so this says nothing
    about which statement broke. It demands only the two properties that keep an
    operator's database alive: nothing half-applied remains, and the retry works.
    """
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 2)
    real = store_module._migration_003_index_ledger

    def exploding(conn):
        real(conn)
        raise RuntimeError("simulated: a statement after the table failed")

    monkeypatch.setattr(store_module, "MIGRATIONS",
                        [*store_module.MIGRATIONS[:2], exploding])
    store = Store(db_path)
    try:
        with pytest.raises(RuntimeError, match="simulated"):
            store.migrate()
        assert "index_ledger" not in tables(store._conn)
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 2
    finally:
        store.close()

    # The next start is the one that matters: an unpatched migrate() has to land
    # on the current version rather than die on a table a rolled-back migration
    # left behind.
    monkeypatch.undo()
    store = Store(db_path)
    try:
        store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == len(
            store_module.MIGRATIONS)
        assert "index_ledger" in tables(store._conn)
    finally:
        store.close()


def test_migration_003_upgrade_keeps_001_rows(tmp_path):
    """003 is additive: the row that was already there is still there.

    `index_ledger` is a new table, so nothing here *should* touch `documents` —
    but a migration that committed implicitly could turn a failed upgrade into a
    half-written one, and the row is the canary for exactly that. (003 used to run
    `executescript`, which does commit implicitly; see
    `test_failed_migration_003_leaves_nothing_behind_and_can_be_retried`.) The row
    is the canary.
    """
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 2)
    store = Store(db_path)
    store.migrate()
    try:
        row = store._conn.execute(
            "SELECT papra_org_id, papra_document_id, name FROM documents").fetchone()
        assert tuple(row) == ("org_1", "doc_survivor", "rechnung-2026-11.pdf")
        # and the new table is usable, not merely present
        store.ledger_upsert_reference(papra_org_id="org_1", papra_document_id="doc_1",
                                      file_hash="ab" * 32, papra_original_name="a.pdf")
        assert store.ledger_get("org_1", "doc_1").papra_original_name == "a.pdf"
    finally:
        store.close()


def test_migrate_from_001_lands_on_the_current_version(tmp_path):
    """A file that stopped at 001 runs every later migration, and says so."""
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 1)
    store = Store(db_path)
    store.migrate()
    try:
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == len(
            store_module.MIGRATIONS)
        tables = {row[0] for row in store._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"ingest_events", "index_ledger"} <= tables
    finally:
        store.close()


def test_partial_index_on_kreuzakt_id_excludes_deleted_rows(tmp_path):
    """`idx_index_ledger_kreuzakt` is partial on purpose.

    The planner must be able to satisfy `ledger_resolve` from the index alone:
    the whole security property of the ledger is that a stale-generation or
    deleted row never resolves, and a query that had to scan to learn that would
    get quietly slower as the corpus grows. Asserting the stored SQL is the only
    way to notice if a later migration drops the predicate.
    """
    db_path = tmp_path / "db.sqlite"
    store = Store(db_path)
    store.migrate()
    try:
        sql = store._conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='index'"
            " AND name='idx_index_ledger_kreuzakt'").fetchone()[0]
        assert "deleted_at IS NULL" in sql
        assert "kreuzakt_id IS NOT NULL" in sql
    finally:
        store.close()


# --- migration 004: the jobs queue becomes re-schedulable -------------------------

def seed_job_at_003(path, *, job_id, kind, status, document_id="doc_1", content_hash="a" * 64):
    """Put one job row into a database whose schema stops at 003.

    Written as raw SQL rather than through `Store.enqueue_job` because the point of
    these tests is the file an operator already has: a terminal row that the
    full-table unique index let settle onto the idempotency key, before this build
    knew a queue row was supposed to be re-schedulable.
    """
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "INSERT INTO jobs (id, kind, papra_org_id, document_id, content_hash,"
            " payload, status, attempts, next_attempt_at, error, created_at, updated_at)"
            " VALUES (?, ?, ?, ?, ?, '{}', ?, 3, '2026-11-16T09:00:00+00:00',"
            " 'upstream 502', '2026-11-16T09:00:00+00:00', '2026-11-16T09:30:00+00:00')",
            (job_id, kind, "org_1", document_id, content_hash, status),
        )
        conn.commit()
    finally:
        conn.close()
    return path


def idempotency_index(conn):
    """The index guarding the index queue's idempotency key, by stored SQL.

    Looked up by content rather than by name, so one helper answers "what is there
    now" both before and after the upgrade: 004 replaces the index in place, and a
    test that asked only for a name could not tell a replaced index from a second
    one left next to it.
    """
    rows = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='index' AND tbl_name='jobs'"
        " AND sql LIKE '%content_hash%'").fetchall()
    return [(row["name"], row["sql"]) for row in rows]


def test_migration_004_makes_the_idempotency_index_partial(tmp_path):
    """004 replaces the queue-wide unique index with one over live rows only.

    The stored SQL is asserted because it *is* the contract: with the predicate
    gone the index is a whole-table constraint again, every behaviour built on "a
    terminal row is history, not a lock" quietly stops being true, and nothing else
    in the schema would notice.
    """
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 3)
    store = Store(db_path)
    store.migrate()
    try:
        # What belongs to 004 is the stored SQL below. The version is the current one,
        # because a 003 file runs 005 on the way too; the literal that catches a migration
        # which never ran lives in `test_store.py`.
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == len(
            store_module.MIGRATIONS)
        entries = idempotency_index(store._conn)
        assert len(entries) == 1, f"the old index must be replaced, not doubled: {entries}"
        name, sql = entries[0]
        assert "UNIQUE" in sql.upper()
        assert "WHERE status IN ('pending','running')" in sql
        # The key itself is unchanged: 004 narrows *when* the constraint applies.
        for column in ("kind", "papra_org_id", "document_id", "content_hash"):
            assert column in sql
        assert name == "idx_jobs_idempotency"
    finally:
        store.close()


def test_upgrade_from_003_keeps_terminal_job_rows(tmp_path):
    """The rows an operator's file already holds survive the index swap.

    004 rebuilds an index, not a table, so a completed `index` row and a failed
    `ocr` row have to come out the other side as they went in: they are the audit
    trail of what the bridge already did.
    """
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 3)
    seed_job_at_003(db_path, job_id="job_done", kind="index", status="done")
    seed_job_at_003(db_path, job_id="job_failed", kind="ocr", status="failed",
                    document_id="doc_2")

    store = Store(db_path)
    store.migrate()
    try:
        done = store.get_job("job_done")
        failed = store.get_job("job_failed")
        assert (done.status, done.attempts, done.error) == ("done", 3, "upstream 502")
        assert (failed.status, failed.kind) == ("failed", "ocr")
        assert store._conn.execute(
            "SELECT papra_document_id FROM documents").fetchone()[0] == "doc_survivor"
    finally:
        store.close()


def test_upgrade_from_003_frees_a_completed_index_row(tmp_path):
    """The upgrade itself, not merely the new schema: the trapped document is free.

    This is the file the operator has *today* — a completed `index` row sitting on
    the idempotency key of a document whose Kreuzakt copy went away — run through
    `migrate()` rather than into a hand-built 004 database. Before the upgrade the
    second enqueue collapses onto the completed row; after it the same call yields
    a claimable job. That before/after pair is the migration's whole purpose, so it
    is asserted as one story.
    """
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 3)
    seed_job_at_003(db_path, job_id="job_done", kind="index", status="done")

    before = Store(db_path)
    try:
        # Pinned pre-upgrade so the "after" half cannot be resting on a different
        # starting state: on a 003 file the enqueue is a no-op that hands back the
        # completed row, and there is nothing to claim.
        assert before.enqueue_job(kind="index", papra_org_id="org_1",
                                  document_id="doc_1", content_hash="a" * 64,
                                  payload={}) == "job_done"
        assert before.claim_next_job("index") is None
    finally:
        before.close()

    after = Store(db_path)
    after.migrate()
    try:
        job_id = after.enqueue_job(kind="index", papra_org_id="org_1",
                                   document_id="doc_1", content_hash="a" * 64,
                                   payload={})
        assert job_id != "job_done"
        claimed = after.claim_next_job("index")
        assert claimed is not None and claimed.id == job_id
        # The history row is still there, still done: the queue grew, it did not
        # rewrite what already happened.
        assert after.get_job("job_done").status == "done"
    finally:
        after.close()


def test_failed_migration_004_leaves_nothing_behind_and_can_be_retried(tmp_path, monkeypatch):
    """004 runs statement by statement inside `migrate()`'s transaction.

    The lesson 003 had to learn once: `executescript` commits the pending
    transaction before it runs, so a `DROP INDEX` that landed followed by a
    `CREATE INDEX` that failed would leave the queue with *no* idempotency
    constraint and a `user_version` still at 3. That is worse than 003's version of
    the bug: the retry would not die on an "index already exists" error, because
    nothing would be there — the queue would simply stop deduplicating, and the
    first sign would be duplicate work rather than an exception.

    The failure is injected after the real 004 has run, so this pins the two
    properties that matter and not which statement broke.
    """
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 3)
    real = store_module._migration_004_jobs_live_idempotency

    def exploding(conn):
        real(conn)
        raise RuntimeError("simulated: a statement after the index failed")

    monkeypatch.setattr(store_module, "MIGRATIONS",
                        [*store_module.MIGRATIONS[:3], exploding])
    store = Store(db_path)
    try:
        with pytest.raises(RuntimeError, match="simulated"):
            store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 3
        # The rolled-back file still holds the constraint it started with: a queue
        # with no unique index is the failure this test exists to catch.
        entries = idempotency_index(store._conn)
        assert len(entries) == 1
        assert "WHERE" not in entries[0][1]
    finally:
        store.close()

    monkeypatch.undo()
    store = Store(db_path)
    try:
        store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == len(
            store_module.MIGRATIONS)
        assert "WHERE status IN ('pending','running')" in idempotency_index(store._conn)[0][1]
    finally:
        store.close()


# --- migration 005: the refused-write history ---------------------------------------

def seed_ledger_row_at_004(path, *, doc="doc_survivor", kreuzakt_id=7, delivered_sha=None,
                           generation=1):
    """Put one ledger reference into a database whose schema stops at 004.

    Raw SQL, like `seed_job_at_003`, and for the reason that matters here: 005 is an
    `ALTER TABLE … ADD COLUMN … DEFAULT 0` over a table the operator already has rows in,
    so the row has to exist *before* the upgrade. Written through `Store`'s own API the
    helper would have to open the file, and `Store.migrate()` would apply 005 before the
    row was inserted — the row would then be written into a schema that already had the
    column, by code that fills it in, and the test's own `migrate()` would be a no-op.
    That proves nothing crosses the boundary; a default that landed as `NULL` on a
    populated table would pass it. Only a pre-existing row makes "every existing reference
    arrives saying 'never refused'" an assertion about the migration.
    """
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "INSERT INTO index_ledger (papra_org_id, papra_document_id, kreuzakt_id,"
            " file_hash, papra_original_name, delivered_at, delivered_sha,"
            " delivered_generation, repair_count, cleanup_state, cleanup_attempts)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, 2, 'none', 0)",
            ("org_1", doc, kreuzakt_id, "ab" * 32, f"{doc}.pdf",
             "2026-11-19T09:00:00+00:00", delivered_sha, generation),
        )
        conn.commit()
    finally:
        conn.close()
    return path


def test_migration_005_adds_the_refused_write_history(tmp_path):
    """005 gives the ledger a memory of writes Papra refused, defaulting to "none".

    A fresh column whose default is not the neutral value turns every healthy document
    into a refused one on upgrade day, so the default is the assertion here as much as
    the column's presence is — and a default is only proven against a row the `ALTER TABLE`
    had to rewrite, which is why the row below is seeded into a 004 file by hand.
    """
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 4)
    seed_ledger_row_at_004(db_path, delivered_sha="be" * 32)

    # Pinned pre-upgrade, so the assertions below cannot be resting on a file that had
    # already arrived at 005 by some other route: the row is there, the column is not.
    with sqlite3.connect(db_path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 4
        before = {row[1] for row in conn.execute("PRAGMA table_info(index_ledger)")}
        assert "delivery_failures" not in before and "last_delivery_error_at" not in before
        assert conn.execute("SELECT count(*) FROM index_ledger").fetchone()[0] == 1

    store = Store(db_path)
    store.migrate()
    try:
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 11
        columns = {row["name"]: row for row in
                   store._conn.execute("PRAGMA table_info(index_ledger)")}
        assert columns["delivery_failures"]["notnull"] == 1
        assert columns["delivery_failures"]["dflt_value"] == "0"
        # The row that was already there, read as raw SQL: `DEFAULT 0` on an `ADD COLUMN`
        # is what SQLite calls a "non-NULL default", and the only honest reading of it is
        # that existing rows come out `0`. `IS NULL` here would be the upgrade-day bug this
        # test exists for — every healthy document reading as a refused one.
        existing = store._conn.execute(
            "SELECT delivery_failures, last_delivery_error_at FROM index_ledger"
            " WHERE papra_document_id = 'doc_survivor'").fetchone()
        assert existing["delivery_failures"] == 0 and existing["last_delivery_error_at"] is None
        assert store._conn.execute(
            "SELECT count(*) FROM index_ledger WHERE delivery_failures IS NULL"
        ).fetchone()[0] == 0

        ref = store.ledger_get("org_1", "doc_survivor")
        assert (ref.delivery_failures, ref.last_delivery_error_at) == (0, None)
        # The history that was already there is untouched, including the count 005 left
        # alone: two repairs were spent on this document before the upgrade.
        assert ref.kreuzakt_id == 7 and ref.delivered_sha == "be" * 32
        assert ref.repair_count == 2 and ref.papra_original_name == "doc_survivor.pdf"
        assert store.ledger_stats()["delivery_blocked"] == 0
        # Usable, not merely present: the row that predated the column can be charged, and
        # charging it is what turns "the column exists" into "the ceiling works on a store
        # that was upgraded rather than created".
        charged = store.ledger_record_delivery_failure(
            papra_org_id="org_1", papra_document_id="doc_survivor",
            expected_kreuzakt_id=7, generation=store.get_generation(),
            reason="papra said no")
        assert charged is not None
        assert store.ledger_get("org_1", "doc_survivor").delivery_failures == 1
    finally:
        store.close()


def test_failed_migration_005_leaves_nothing_behind_and_can_be_retried(tmp_path, monkeypatch):
    """Same contract as 004, asserted on 005 because it is 005 that adds statements.

    Two `ALTER TABLE`s look unbreakable, which is exactly why they need the guard: a
    half-applied pair would leave `delivery_failures` present and `last_delivery_error_at`
    absent while `user_version` stayed at 4, and the retry would then die on "duplicate
    column name" forever — an operator's store that can never be opened again. Applied
    statement by statement inside `migrate()`'s transaction, the rollback takes both.
    """
    db_path = tmp_path / "db.sqlite"
    build_store_at_version(db_path, 4)
    real = store_module._migration_005_delivery_refusals

    def exploding(conn):
        real(conn)
        raise RuntimeError("simulated: a statement after the columns failed")

    monkeypatch.setattr(store_module, "MIGRATIONS",
                        [*store_module.MIGRATIONS[:4], exploding])
    store = Store(db_path)
    try:
        with pytest.raises(RuntimeError, match="simulated"):
            store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 4
        columns = {row["name"] for row in
                   store._conn.execute("PRAGMA table_info(index_ledger)")}
        assert "delivery_failures" not in columns
        assert "last_delivery_error_at" not in columns
    finally:
        store.close()

    monkeypatch.undo()
    store = Store(db_path)
    try:
        store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 11
    finally:
        store.close()


def test_migration_006_preserves_mailbox_history_without_inventing_success(tmp_path):
    path = build_store_at_version(tmp_path / "state.db", 5)
    store = Store(path)
    org = store.create_org(papra_org_id="remote", name="Org")
    mailbox = store.create_mailbox(org_id=org, host="imap.test", port=993,
                                   username="user", password="private-password")
    store._conn.execute("UPDATE mailboxes SET last_error='legacy failure', "
                        "last_poll_at='historical' WHERE id=?", (mailbox,))
    store._conn.execute("UPDATE mailboxes SET last_seen_uid=42, uidvalidity='123', "
                        "consecutive_failures=3, enabled=0 WHERE id=?", (mailbox,))
    store._conn.commit()
    before = dict(store._conn.execute("SELECT * FROM mailboxes").fetchone())
    assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 5
    assert "last_success_at" not in before
    assert "last_poll_succeeded" not in before
    store.migrate()
    after = dict(store._conn.execute("SELECT * FROM mailboxes").fetchone())
    assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 11
    assert after.pop("operator_paused") == 0
    for field in ("activated_at", "activation_uidvalidity", "activation_uid_next",
                      "epoch_block_reason", "epoch_block_observed", "epoch_blocked_at",
                      "epoch_verification_token"):
        assert after.pop(field) is None
    assert after.pop("last_success_at") is None
    assert after.pop("last_poll_succeeded") is None
    assert after == before
    column = next(row for row in store._conn.execute("PRAGMA table_info(mailboxes)")
                  if row["name"] == "last_success_at")
    assert column["notnull"] == 0
    assert store.get_mailbox(mailbox).last_success_at is None
    outcome_column = next(row for row in store._conn.execute("PRAGMA table_info(mailboxes)")
                          if row["name"] == "last_poll_succeeded")
    assert outcome_column["notnull"] == 0
    assert store.get_mailbox(mailbox).last_poll_succeeded is None
    store.close()


def test_migration_010_adds_content_conflicts_and_protection(tmp_path):
    """010 adds content protection and conflict metadata columns with safe defaults."""
    db_path = tmp_path / "v9.sqlite"
    build_store_at_version(db_path, 9)
    seed_ledger_row_at_004(db_path, delivered_sha="be" * 32)

    with sqlite3.connect(db_path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 9
        before = {row[1] for row in conn.execute("PRAGMA table_info(index_ledger)")}
        for col in ("content_protected", "content_conflict_at",
                    "content_conflict_held_sha", "content_conflict_new_sha"):
            assert col not in before

    store = Store(db_path)
    store.migrate()
    try:
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 11
        columns = {row["name"]: row for row in
                   store._conn.execute("PRAGMA table_info(index_ledger)")}
        assert columns["content_protected"]["notnull"] == 1
        assert columns["content_protected"]["dflt_value"] == "0"
        for col in ("content_conflict_at", "content_conflict_held_sha",
                    "content_conflict_new_sha"):
            assert col in columns and columns[col]["notnull"] == 0

        ref = store.ledger_get("org_1", "doc_survivor")
        assert ref.content_protected is False
        assert ref.content_conflict_at is None
        assert ref.content_conflict_held_sha is None
        assert ref.content_conflict_new_sha is None

        store.ledger_record_content_conflict(
            "org_1", "doc_survivor", held_sha="11" * 32, new_sha="22" * 32,
        )
        assert len(store.ledger_list_content_conflicts()) == 1
        assert store.ledger_resolve_content_keep_papra("org_1", "doc_survivor") is True
        after = store.ledger_get("org_1", "doc_survivor")
        assert after.content_protected is True
        assert after.content_conflict_at is None
    finally:
        store.close()


def test_failed_migration_010_leaves_nothing_behind_and_can_be_retried(tmp_path, monkeypatch):
    db_path = tmp_path / "v9_retry.sqlite"
    build_store_at_version(db_path, 9)
    real = store_module._migration_010_content_conflicts

    def exploding(conn):
        real(conn)
        raise RuntimeError("simulated: failure after 010 columns")

    monkeypatch.setattr(store_module, "MIGRATIONS",
                        [*store_module.MIGRATIONS[:9], exploding])
    store = Store(db_path)
    try:
        with pytest.raises(RuntimeError, match="simulated"):
            store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 9
        columns = {row["name"] for row in
                   store._conn.execute("PRAGMA table_info(index_ledger)")}
        assert "content_protected" not in columns
        assert "content_conflict_at" not in columns
    finally:
        store.close()

    monkeypatch.undo()
    store = Store(db_path)
    try:
        store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 11
    finally:
        store.close()


def test_migration_011_adds_routing_rules_and_preserves_v10_rows(tmp_path):
    """011 adds routing_rules without disturbing existing v10 ledger or org data."""
    db_path = tmp_path / "v10.sqlite"
    build_store_at_version(db_path, 10)
    seed_ledger_row_at_004(db_path, delivered_sha="be" * 32)

    with sqlite3.connect(db_path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 10
        tables = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert "routing_rules" not in tables

    store = Store(db_path)
    try:
        store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 11
        tables = {
            row[0]
            for row in store._conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert "routing_rules" in tables

        # Existing v10 row survives intact
        ref = store.ledger_get("org_1", "doc_survivor")
        assert ref is not None
        assert ref.kreuzakt_id == 7 and ref.delivered_sha == "be" * 32
        assert ref.papra_original_name == "doc_survivor.pdf"

        # New table is immediately usable
        org_id = store.create_org(papra_org_id="org_1", name="Org 1")
        rule = store.add_routing_rule("uni", org_id)
        assert rule.tag == "uni" and rule.org_id == org_id
    finally:
        store.close()


def test_failed_migration_011_leaves_nothing_behind_and_can_be_retried(tmp_path, monkeypatch):
    """011 omits IF NOT EXISTS so a failed migration must roll back cleanly for retry."""
    db_path = tmp_path / "v10_retry.sqlite"
    build_store_at_version(db_path, 10)
    real = store_module._migration_011_routing_rules

    def exploding(conn):
        real(conn)
        raise RuntimeError("simulated: failure after 011 table")

    monkeypatch.setattr(
        store_module, "MIGRATIONS", [*store_module.MIGRATIONS[:10], exploding]
    )
    store = Store(db_path)
    try:
        with pytest.raises(RuntimeError, match="simulated"):
            store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 10
        tables = {
            row[0]
            for row in store._conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert "routing_rules" not in tables
    finally:
        store.close()

    # Also verify migration 011 itself does not use IF NOT EXISTS: running it twice on
    # a live connection raises OperationalError ("table routing_rules already exists").
    monkeypatch.undo()
    store = Store(db_path)
    try:
        store.migrate()
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 11
        with pytest.raises(sqlite3.OperationalError, match="already exists"):
            store_module._migration_011_routing_rules(store._conn)
    finally:
        store.close()
