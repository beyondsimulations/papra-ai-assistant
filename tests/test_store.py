import os
import sqlite3
import stat
import threading
import time
from datetime import UTC, datetime, timedelta

import pytest

import papra_suite.store as store_module
from papra_suite.store import Store


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    yield store
    store.close()


def test_migrate_is_idempotent(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.migrate()
    store.close()


def test_settings_roundtrip(store):
    assert store.get_setting("missing") is None
    store.set_setting("key", "value")
    assert store.get_setting("key") == "value"


def test_get_job_unknown_returns_none(store):
    # Pins the None guard in get_job: removing it would raise TypeError on
    # unknown ids instead of honouring the advertised Job | None contract.
    assert store.get_job("nonexistent") is None


def test_set_setting_upserts(store):
    # Pins the ON CONFLICT(key) DO UPDATE branch: a plain INSERT would raise
    # an IntegrityError on the second call instead of updating.
    store.set_setting("key", "v1")
    store.set_setting("key", "v2")
    assert store.get_setting("key") == "v2"


def test_enqueue_job_is_idempotent(store):
    first = store.enqueue_job(
        kind="ocr", papra_org_id="org_1", document_id="doc_1",
        content_hash="abc", payload={"page_count": 2},
    )
    second = store.enqueue_job(
        kind="ocr", papra_org_id="org_1", document_id="doc_1",
        content_hash="abc", payload={"page_count": 2},
    )
    assert first == second
    assert len(store.list_jobs()) == 1


def test_different_content_hash_creates_new_job(store):
    a = store.enqueue_job(kind="title", papra_org_id="org_1", document_id="doc_1",
                           content_hash="h1", payload={})
    b = store.enqueue_job(kind="title", papra_org_id="org_1", document_id="doc_1",
                           content_hash="h2", payload={})
    assert a != b
    assert len(store.list_jobs()) == 2


def test_claim_next_job_transitions_to_running(store):
    store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                      content_hash="abc", payload={})
    job = store.claim_next_job("ocr")
    assert job is not None and job.status == "running"
    # claimed job is not claimable again
    assert store.claim_next_job("ocr") is None


def test_concurrent_constructor_waits_for_wal(tmp_path):
    """A racing constructor must not crash on the WAL pragma while another
    connection holds a write lock on a fresh (delete-journal) database: the
    pragma does not honor busy_timeout, so __init__ retries within a bounded
    window until the lock is released."""
    db_path = tmp_path / "state.db"
    # Fresh db file in default delete-journal mode (no Store constructed yet).
    holder = sqlite3.connect(db_path, check_same_thread=False)
    holder.execute("BEGIN IMMEDIATE")
    holder.execute("CREATE TABLE lock_holder (id INTEGER PRIMARY KEY)")

    def release_later():
        time.sleep(1.0)
        holder.commit()
        holder.close()

    releaser = threading.Thread(target=release_later)
    releaser.start()
    try:
        store = Store(db_path)  # must wait for the lock, not raise
    finally:
        releaser.join(timeout=35.0)
    mode = store._conn.execute("PRAGMA journal_mode").fetchone()[0]
    store.close()
    assert mode == "wal"


def test_claim_next_job_is_fifo(store):
    """The oldest pending job must be claimed first (ORDER BY created_at ASC);
    a DESC ordering would starve the oldest job."""
    store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                      content_hash="h1", payload={})
    time.sleep(0.01)
    store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_2",
                      content_hash="h2", payload={})

    first = store.claim_next_job("ocr")
    assert first is not None and first.document_id == "doc_1"
    second = store.claim_next_job("ocr")
    assert second is not None and second.document_id == "doc_2"


def test_concurrent_migrate_no_double_apply(tmp_path):
    """Two migrators race on one file: B's pre-lock user_version read is stale
    after A commits; the in-transaction re-read must skip already-applied
    migrations instead of crashing with 'table orgs already exists'."""
    db_path = tmp_path / "state.db"
    store_a = Store(db_path)
    store_b = Store(db_path)

    class _StaleVersionConn:
        """Proxy forcing the first (pre-lock) user_version read to return the
        stale value 0, simulating B reading before A commits."""

        def __init__(self, conn):
            self._conn = conn
            self._reads = 0

        def execute(self, sql, *args):
            if sql == "PRAGMA user_version":
                self._reads += 1
                if self._reads == 1:
                    return self._conn.execute("SELECT 0")
            return self._conn.execute(sql, *args)

        def __getattr__(self, name):
            return getattr(self._conn, name)

    store_a.migrate()

    real_conn = store_b._conn
    store_b._conn = _StaleVersionConn(real_conn)
    try:
        store_b.migrate()  # must no-op, not raise
    finally:
        store_b._conn = real_conn

    expected = len(store_module.MIGRATIONS)
    assert store_a._conn.execute("PRAGMA user_version").fetchone()[0] == expected
    assert store_b._conn.execute("PRAGMA user_version").fetchone()[0] == expected

    store_a.close()
    store_b.close()


def test_mark_job_done(store):
    job_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                               content_hash="abc", payload={})
    job = store.claim_next_job("ocr")
    store.mark_job_done(job.id)
    done = store.get_job(job_id)
    assert done.status == "done"
    assert done.error is None


def test_mark_job_done_clears_stale_error(store):
    """mark_job_done must clear error = NULL: a job that previously failed
    (and was requeued) carries a stale error that must not survive into the
    done state."""
    job_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                               content_hash="abc", payload={})
    job = store.claim_next_job("ocr")
    store.mark_job_failed(job.id, "boom", backoff_base_s=0)
    assert store.get_job(job_id).status == "pending"

    job = store.claim_next_job("ocr")
    store.mark_job_done(job.id)
    done = store.get_job(job_id)
    assert done.status == "done"
    assert done.error is None


def test_list_jobs_filters_by_status(store):
    first_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                                 content_hash="h1", payload={})
    second_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_2",
                                  content_hash="h2", payload={})
    claimed = store.claim_next_job("ocr")
    running_id = claimed.id
    pending_id = second_id if running_id == first_id else first_id

    pending_jobs = store.list_jobs(status="pending")
    assert [job.id for job in pending_jobs] == [pending_id]
    running_jobs = store.list_jobs(status="running")
    assert [job.id for job in running_jobs] == [running_id]


def test_mark_job_failed_requeues_with_backoff_then_fails(store):
    job_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                               content_hash="abc", payload={})
    job = store.claim_next_job("ocr")

    store.mark_job_failed(job.id, "boom", backoff_base_s=0)
    assert store.get_job(job_id).status == "pending"
    assert store.get_job(job_id).attempts == 1
    # The requeue UPDATE must persist the error too, not just on final failure.
    assert store.get_job(job_id).error == "boom"

    store.claim_next_job("ocr")
    store.mark_job_failed(job_id, "boom", backoff_base_s=0)
    store.claim_next_job("ocr")
    store.mark_job_failed(job_id, "boom", backoff_base_s=0)
    assert store.get_job(job_id).status == "failed"
    assert store.get_job(job_id).attempts == 3
    assert "boom" in store.get_job(job_id).error


def test_reset_job_revives_failed_job(store):
    job_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                               content_hash="abc", payload={})
    for _ in range(3):
        job = store.claim_next_job("ocr")
        store.mark_job_failed(job.id, "boom", backoff_base_s=0)
    assert store.get_job(job_id).status == "failed"

    store.reset_job(job_id)
    revived = store.get_job(job_id)
    assert revived.status == "pending" and revived.attempts == 0 and revived.error is None


def test_reset_job_makes_job_claimable(store):
    job_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                               content_hash="abc", payload={})
    for _ in range(3):
        job = store.claim_next_job("ocr")
        store.mark_job_failed(job.id, "boom", backoff_base_s=0)
    assert store.get_job(job_id).status == "failed"

    store.reset_job(job_id)

    claimed = store.claim_next_job("ocr")
    assert claimed is not None
    assert claimed.id == job_id
    assert claimed.status == "running"


def test_a_terminal_row_does_not_block_a_fresh_enqueue(store):
    """A finished job is history, not a lock — for every kind, not just `index`.

    The constraint is over the idempotency key, so this is the queue-wide rule the
    index bridge depends on: the document whose Kreuzakt copy was deleted can be
    queued again, and so can a `title` job whose row completed under a different
    mind about what the right title was. `ocr` is the third kind and gets the same
    sentence, because a rule that only holds for the kind someone was thinking of
    is not a rule.
    """
    for kind, document_id in (("index", "doc_1"), ("title", "doc_2"), ("ocr", "doc_3")):
        first = store.enqueue_job(kind=kind, papra_org_id="org_1", document_id=document_id,
                                  content_hash="abc", payload={})
        store.mark_job_done(first)

        second = store.enqueue_job(kind=kind, papra_org_id="org_1",
                                   document_id=document_id, content_hash="abc",
                                   payload={})
        assert second != first, f"a done {kind} row absorbed the next enqueue"
        claimed = store.claim_next_job(kind)
        assert claimed is not None and claimed.id == second
        assert store.get_job(first).status == "done"


def test_a_live_row_still_absorbs_the_enqueue(store):
    """The other half of the partial index: live work is still deduplicated.

    Without this, the narrowed constraint would double the queue for every sweep
    that overlaps a running job, and the second worker would upload a document the
    first one is uploading.
    """
    first = store.enqueue_job(kind="index", papra_org_id="org_1", document_id="doc_1",
                              content_hash="abc", payload={})
    store.claim_next_job("index")  # -> running

    assert store.enqueue_job(kind="index", papra_org_id="org_1", document_id="doc_1",
                             content_hash="abc", payload={}) == first
    assert store.claim_next_job("index") is None
    pending = [job for job in store.list_jobs() if job.kind == "index"]
    assert len(pending) == 1


def test_enqueue_job_returns_the_live_row_not_the_completed_one(store):
    """Which row an idempotent enqueue names is a contract, not an accident.

    Several rows can now share one idempotency key, so a lookup that ignores
    status is free to hand back the oldest — a `done` row, whose id callers act
    on. `indexing._readmit_index_job` reads the returned id back and acts on it,
    and `jobs --reset` will take it from an operator, so a stale answer is a wrong
    instruction rather than a harmless detail.
    """
    done_id = store.enqueue_job(kind="index", papra_org_id="org_1", document_id="doc_1",
                                content_hash="abc", payload={})
    store.mark_job_done(done_id)

    fresh = store.enqueue_job(kind="index", papra_org_id="org_1", document_id="doc_1",
                              content_hash="abc", payload={})
    assert fresh != done_id
    # And a second call while that fresh row is live names the *live* row, not the
    # completed one that sorts first by rowid.
    assert store.enqueue_job(kind="index", papra_org_id="org_1", document_id="doc_1",
                             content_hash="abc", payload={}) == fresh


def test_reset_job_refuses_when_the_bytes_already_have_live_work(store):
    """Reviving a terminal row alongside live work would break the new index.

    `reset_job` is what `jobs --reset` will drive, so it has to answer this case in
    words rather than by letting SQLite's IntegrityError escape into a traceback:
    the work is already queued, and reviving the second row would also make
    completed work run twice.
    """
    terminal = store.enqueue_job(kind="index", papra_org_id="org_1", document_id="doc_1",
                                 content_hash="abc", payload={})
    store.mark_job_done(terminal)
    live = store.enqueue_job(kind="index", papra_org_id="org_1", document_id="doc_1",
                             content_hash="abc", payload={})

    with pytest.raises(ValueError, match="already queued"):
        store.reset_job(terminal)

    assert store.get_job(terminal).status == "done"
    assert store.get_job(live).status == "pending"


def test_the_two_reset_refusals_are_types_a_caller_can_tell_apart(store):
    """`reset_job`'s two refusals are different answers, so they are different exceptions.

    "A worker is holding this row" means leave it alone; "this work is already queued under another
    id" means nothing needs doing. `papra-suite jobs --reset` gives them exit `2` and `1` for that
    reason, and it reads the types rather than the sentences — so both stay `ValueError`s for every
    other caller, and the messages can be reworded without moving an exit code.
    """
    running = store.enqueue_job(kind="index", papra_org_id="org-a", document_id="doc-1",
                                content_hash="ab" * 32, payload={})
    store.claim_next_job("index")

    spent = store.enqueue_job(kind="index", papra_org_id="org-a", document_id="doc-2",
                              content_hash="cd" * 32, payload={})
    store.claim_next_job("index")
    store.mark_job_failed(spent, "kreuzakt refused", max_attempts=1)
    store.enqueue_job(kind="index", papra_org_id="org-a", document_id="doc-2",
                      content_hash="cd" * 32, payload={})

    with pytest.raises(store_module.JobIsRunningError):
        store.reset_job(running)
    with pytest.raises(store_module.JobAlreadyQueuedError):
        store.reset_job(spent)
    assert issubclass(store_module.JobIsRunningError, ValueError)
    assert issubclass(store_module.JobAlreadyQueuedError, ValueError)


def test_two_connections_cannot_queue_the_same_live_work(tmp_path):
    """The narrowed constraint still holds across connections.

    Partial unique indexes are enforced by SQLite, not by the caller, but a
    migration that wrote the predicate slightly wrong — `WHERE status = 'pending'`,
    say — would leave `running` rows out of the constraint and let two workers claim
    two jobs for one document. Two stores, one file, one key.
    """
    db_path = tmp_path / "state.db"
    worker_a = Store(db_path)
    worker_a.migrate()
    worker_b = Store(db_path)
    worker_b.migrate()
    try:
        first = worker_a.enqueue_job(kind="index", papra_org_id="org_1",
                                     document_id="doc_1", content_hash="abc", payload={})
        second = worker_b.enqueue_job(kind="index", papra_org_id="org_1",
                                      document_id="doc_1", content_hash="abc", payload={})
        assert first == second
        assert worker_a._conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE kind='index'").fetchone()[0] == 1

        # And across the same pair once that row is terminal: the constraint is
        # gone for the dead row, so the next enqueue must be a new one.
        worker_a.mark_job_done(first)
        fresh = worker_b.enqueue_job(kind="index", papra_org_id="org_1",
                                     document_id="doc_1", content_hash="abc", payload={})
        assert fresh != first
        assert worker_b.claim_next_job("index").id == fresh
    finally:
        worker_a.close()
        worker_b.close()


def test_document_seen_roundtrip(store):
    assert not store.document_seen("org_1", "doc_1")
    store.record_document_seen(papra_org_id="org_1", papra_document_id="doc_1",
                               name="bill.pdf", mime="application/pdf", ingested_via="mail")
    assert store.document_seen("org_1", "doc_1")


def test_record_document_seen_is_idempotent(store):
    # Pins INSERT OR IGNORE: a plain INSERT would raise an IntegrityError on
    # the second call for the same (org, document) pair.
    store.record_document_seen(papra_org_id="org_1", papra_document_id="doc_1",
                                name="bill.pdf", mime="application/pdf", ingested_via="mail")
    store.record_document_seen(papra_org_id="org_1", papra_document_id="doc_1",
                                name="bill.pdf", mime="application/pdf", ingested_via="mail")
    assert store.document_seen("org_1", "doc_1")


def test_dedup_roundtrip(store):
    assert not store.dedup_exists("hash-1")
    store.add_dedup("hash-1")
    assert store.dedup_exists("hash-1")


def test_add_dedup_is_idempotent(store):
    # Pins INSERT OR IGNORE: a plain INSERT would violate the dedup_hashes
    # primary key on the second call.
    store.add_dedup("hash-1")
    store.add_dedup("hash-1")
    assert store.dedup_exists("hash-1")


def test_log_ring_buffer_capped(store):
    for i in range(1200):
        store.append_log_line(ts=f"2026-11-12T00:00:{i % 60:02d}Z", level="INFO", line=f"line {i}")
    lines = store.recent_log_lines(limit=500)
    assert len(lines) == 500
    assert lines[-1][2] == "line 1199"
    retained = store.recent_log_lines(limit=2000)
    assert len(retained) == 1000
    assert retained[0][2] == "line 200"
    assert retained[-1][2] == "line 1199"


def test_failed_migration_is_rolled_back_atomically(tmp_path, monkeypatch):
    def failing_migration(conn):
        conn.execute("CREATE TABLE scratch (id INTEGER PRIMARY KEY)")
        raise RuntimeError("boom")

    monkeypatch.setattr(store_module, "MIGRATIONS", [failing_migration])
    store = Store(tmp_path / "state.db")
    with pytest.raises(RuntimeError, match="boom"):
        store.migrate()
    store.close()

    monkeypatch.undo()
    fresh = Store(tmp_path / "state.db")
    fresh.migrate()
    # the version a clean re-migrate must land on is "every real migration", not
    # the literal 1 this assertion was written against (three since migration 003)
    assert fresh._conn.execute("PRAGMA user_version").fetchone()[0] == len(
        store_module.MIGRATIONS)
    assert fresh._conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'scratch'"
    ).fetchone() is None
    fresh.close()


def test_job_payload_roundtrip(store):
    """The payload dict must survive enqueue -> claim -> get unchanged;
    a mutation like json.dumps({}) must not pass silently."""
    payload = {"page_count": 2, "filename": "a b.pdf"}
    job_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                               content_hash="abc", payload=payload)

    claimed = store.claim_next_job("ocr")
    assert claimed is not None
    assert claimed.payload == payload

    fetched = store.get_job(job_id)
    assert fetched is not None
    assert fetched.payload == payload


def test_list_jobs_respects_limit(store):
    """list_jobs(limit=2) must return exactly 2 jobs; dropping the LIMIT
    clause (or ignoring the limit argument) must fail this test."""
    for i in range(3):
        store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id=f"doc_{i}",
                          content_hash=f"h{i}", payload={})
        time.sleep(0.01)

    assert len(store.list_jobs(limit=2)) == 2


def test_backoff_schedule_is_exponential(store):
    """next_attempt_at must follow backoff_base_s * 4 ** (attempts - 1):
    ~30s after the first failure, ~120s after the second. A constant
    (non-exponential) backoff must fail this test."""
    store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                      content_hash="abc", payload={})
    job = store.claim_next_job("ocr")

    store.mark_job_failed(job.id, "boom")  # default backoff_base_s=30
    next_at = datetime.fromisoformat(store.get_job(job.id).next_attempt_at)
    delta = (next_at - datetime.now(UTC)).total_seconds()
    assert 29 <= delta <= 32, f"first backoff should be ~30s, got {delta}s"

    # The job is now in backoff (next_attempt_at ~ now+30s) and not
    # claimable; age it artificially without touching attempts so the
    # second claim/fail cycle can run.
    with store._lock, store._conn:
        store._conn.execute(
            "UPDATE jobs SET next_attempt_at = ? WHERE id = ?",
            ((datetime.now(UTC) - timedelta(seconds=1)).isoformat(), job.id),
        )

    store.claim_next_job("ocr")
    store.mark_job_failed(job.id, "boom")  # attempts=2 -> 30 * 4 = 120s
    next_at = datetime.fromisoformat(store.get_job(job.id).next_attempt_at)
    delta = (next_at - datetime.now(UTC)).total_seconds()
    assert 119 <= delta <= 122, f"second backoff should be ~120s, got {delta}s"


def test_log_ring_buffer_tuple_order(store):
    """Each entry must be (ts, level, line) in that order; swapping the
    INSERT bind order (level, ts, line) must fail this test."""
    ts = "2026-11-13T00:00:00+00:00"
    store.append_log_line(ts=ts, level="WARNING", line="disk almost full")
    entries = store.recent_log_lines()
    assert len(entries) == 1
    assert entries[0] == (ts, "WARNING", "disk almost full")


def test_list_jobs_newest_first(store):
    """list_jobs must return the newest job first (`ORDER BY rowid DESC`); the dashboard
    queue view and `papra-suite jobs` rely on this ordering.

    `rowid` is the insertion order, and `enqueue_job` stamps `created_at` with `_now()` as it
    inserts, so the newest row is the highest rowid and the newest-first answer is the same either
    way — with one difference that matters on a real queue: the rowid ordering is the table's own
    order, so SQLite reads the tail and stops at the limit instead of sorting the whole `jobs`
    table to answer "what is on screen?". `test_the_bare_listing_read_does_not_sort_the_queue`
    is the pin that keeps it that way.
    """
    a_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_a",
                             content_hash="h1", payload={})
    time.sleep(0.01)
    b_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_b",
                             content_hash="h2", payload={})

    assert [job.document_id for job in store.list_jobs()] == ["doc_b", "doc_a"]
    assert [job.id for job in store.list_jobs()] == [b_id, a_id]


class _RecordingConn:
    """The store's connection, with the statements a call executed left on the table.

    The query-plan pins below need the SQL that actually shipped, not a copy of it in the test:
    a pin written against a hand-copied statement passes while the product code sorts the queue.
    """

    def __init__(self, conn):
        self._conn = conn
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append(sql)
        return self._conn.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def _plan(store, sql):
    """SQLite's own plan for a shipped statement, with plausible values in its placeholders."""
    rows = store._conn.execute("EXPLAIN QUERY PLAN " + sql, ["index"] * sql.count("?"))
    return " | ".join(row[3] for row in rows.fetchall())


def _statements(store, call):
    recorder = _RecordingConn(store._conn)
    store._conn = recorder
    try:
        call()
    finally:
        store._conn = recorder._conn
    assert recorder.statements, "the call read nothing, so a plan pin would pin nothing"
    return recorder.statements


def test_has_live_job_answers_for_one_exact_work_key(store):
    """"Is this exact work queued?"" — one key, one bucket, live rows only.

    `papra-suite backfill` asks this per document to decide whether the request was progress or a
    repeat, and every part of the key is a different wrong answer: another bucket's row, another
    document's row, or another generation's bytes all say "already queued" about work that is not
    queued here, and the document is then never enqueued at all.
    """
    store.enqueue_job(kind="index", papra_org_id="org-a", document_id="doc-1",
                      content_hash="ab" * 32, payload={})

    def asked(kind="index", org="org-a", document_id="doc-1", content_hash="ab" * 32):
        return store.has_live_job(kind=kind, papra_org_id=org, document_id=document_id,
                                  content_hash=content_hash)

    assert asked() is True
    assert asked(org="org-b") is False, "another bucket's live row absorbed this document"
    assert asked(document_id="doc-2") is False
    assert asked(content_hash="cd" * 32) is False, "other bytes are not this work"
    assert asked(kind="ocr") is False


def test_a_settled_row_is_not_live_work_for_the_queue_check(store):
    """Migration 004's rule, on the predicate the backfill reads.

    A `done` or `failed` row is history, not a lock: if this check counted it, a document indexed
    once could never be re-queued by `backfill`, and the corpus would silently stop accepting work
    the second any job finished.
    """
    done = store.enqueue_job(kind="index", papra_org_id="org-a", document_id="doc-done",
                             content_hash="ab" * 32, payload={})
    store.claim_next_job("index")
    store.mark_job_done(done)
    failed = store.enqueue_job(kind="index", papra_org_id="org-a", document_id="doc-failed",
                               content_hash="cd" * 32, payload={})
    store.claim_next_job("index")
    store.mark_job_failed(failed, "kreuzakt refused", max_attempts=1)

    for document_id, content_hash in (("doc-done", "ab" * 32), ("doc-failed", "cd" * 32)):
        assert store.has_live_job(kind="index", papra_org_id="org-a", document_id=document_id,
                                  content_hash=content_hash) is False


def test_the_queue_check_seeks_the_idempotency_index(store):
    """The per-document queue check is a seek, not a scan of everything of that kind.

    `backfill` runs this once per PDF over a corpus of thousands. Read on `kind` + `document_id`
    alone, SQLite takes `idx_jobs_claim` (kind only) and builds a temporary B-tree to sort every
    `index` row for every document in the corpus — on the command whose whole purpose is being the
    bounded way into the index. The full work key plus migration 004's live predicate is a seek on
    `idx_jobs_idempotency`, which is what this asserts on SQLite's own answer.
    """
    statements = _statements(store, lambda: store.has_live_job(
        kind="index", papra_org_id="org-a", document_id="doc-1", content_hash="ab" * 32))
    plan = _plan(store, statements[-1])

    assert "idx_jobs_idempotency" in plan, plan
    assert "TEMP B-TREE" not in plan, plan


def test_the_bare_listing_read_does_not_sort_the_queue(store):
    """`papra-suite jobs` with no filter must read the tail, not sort the table.

    The listing is the first thing an operator types in an incident, on a queue that also carries
    every settled row the system ever wrote. `ORDER BY created_at DESC` has no index behind it, so
    SQLite answers it by putting the whole table in a temporary B-tree before printing fifty rows;
    the rowid ordering is newest-inserted-first, read straight from the table's own order, and
    `enqueue_job` stamps `created_at` as it inserts, so it is that answer without the sort.
    """
    statements = _statements(store, lambda: store.list_jobs())
    plan = _plan(store, statements[-1])

    assert "TEMP B-TREE" not in plan, plan


def test_live_job_kinds_names_every_kind_with_live_rows(store):
    """Which kinds hold work, named — from the table, so no listing cap can hide one.

    `papra-suite jobs --drain` prints these names in its refusal. Derived from a capped listing,
    a queue past that cap loses a kind from the sentence, and the operator goes to look at the
    loop that was already quiet. A kind holding only settled rows stays out: it is history.
    """
    store.enqueue_job(kind="index", papra_org_id="org-a", document_id="doc-1",
                      content_hash="ab" * 32, payload={})
    store.enqueue_job(kind="ocr", papra_org_id="org-a", document_id="doc-1",
                      content_hash="ab" * 32, payload={})
    settled = store.enqueue_job(kind="title", papra_org_id="org-a", document_id="doc-1",
                                content_hash="ab" * 32, payload={})
    store.claim_next_job("title")
    store.mark_job_failed(settled, "no writer left", max_attempts=1)

    assert store.live_job_kinds() == ["index", "ocr"]
    assert store.live_job_kinds("ocr") == ["ocr"]
    assert store.live_job_kinds("title") == []
    assert store.live_job_kinds("no-such-kind") == []


def test_failed_job_is_not_claimable_during_backoff(store):
    job_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                               content_hash="abc", payload={})
    job = store.claim_next_job("ocr")
    store.mark_job_failed(job.id, "boom")  # default backoff_base_s=30
    assert store.get_job(job_id).status == "pending"
    assert store.claim_next_job("ocr") is None


def test_migrate_holds_write_lock_from_begin(tmp_path, monkeypatch):
    """Pins BEGIN IMMEDIATE (vs a deferred BEGIN): the write lock must already
    be held when the migration function runs, otherwise a concurrent migrator
    can slip in between the BEGIN and the first DDL statement."""
    db_path = tmp_path / "state.db"

    def migration(conn: sqlite3.Connection) -> None:
        other = sqlite3.connect(db_path, timeout=0.1)
        try:
            other.execute("PRAGMA busy_timeout=100")
            try:
                other.execute("BEGIN IMMEDIATE")
                other.execute("CREATE TABLE sneaky (id TEXT)")
                other.commit()
            except sqlite3.OperationalError:
                pass  # locked/busy: the write lock IS held from the start
            else:
                raise AssertionError("write lock was not held from the start")
        finally:
            other.close()

    monkeypatch.setattr(store_module, "MIGRATIONS", [migration])

    store = Store(db_path)
    store.migrate()
    store.close()


def test_wal_retry_deadline_raises(tmp_path, monkeypatch):
    """A wedged database (lock never released) must make the constructor
    raise after the 30s deadline — not hang forever. The deadline check is
    pinned by faking the clock: the deadline computation sees t=0 and every
    subsequent monotonic() read is far past it, while time.sleep is a no-op
    so the test itself cannot stall on real sleeps."""
    db_path = tmp_path / "state.db"
    holder = sqlite3.connect(db_path, check_same_thread=False)
    holder.execute("BEGIN IMMEDIATE")
    holder.execute("CREATE TABLE lock_holder (id INTEGER PRIMARY KEY)")

    calls = 0

    def fake_monotonic():
        nonlocal calls
        calls += 1
        if calls > 10_000:
            raise AssertionError("WAL retry clock spun unboundedly")
        return 0.0 if calls == 1 else 1e12  # deadline = 30.0, then far past it

    sleeps = 0

    def fake_sleep(_seconds):
        # A no-op sleep, but bounded: a regression that deletes the deadline
        # raise (and with it every remaining monotonic() call) spins here —
        # fail the test instead of hanging the suite forever.
        nonlocal sleeps
        sleeps += 1
        if sleeps > 10_000:
            raise AssertionError("WAL retry looped past its deadline without raising")

    monkeypatch.setattr(store_module.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(store_module.time, "sleep", fake_sleep)

    start = time.perf_counter()  # real clock for the wall-time bound
    try:
        with pytest.raises(sqlite3.OperationalError):
            Store(db_path)
    finally:
        holder.rollback()
        holder.close()
    assert time.perf_counter() - start < 5.0


# -- orgs and mailboxes -----------------------------------------------------

def test_org_roundtrip(store):
    org_id = store.create_org(papra_org_id="org_abc", name="Test Org")
    org = store.get_org(org_id)
    assert org is not None and org.papra_org_id == "org_abc" and org.name == "Test Org"
    assert store.get_org_by_papra_id("org_abc").id == org_id
    assert store.get_org("nope") is None
    assert store.get_org_by_papra_id("nope") is None


def test_create_org_is_idempotent_on_papra_id(store):
    first = store.create_org(papra_org_id="org_abc", name="A")
    second = store.create_org(papra_org_id="org_abc", name="A")
    assert first == second


def test_mailbox_roundtrip(store):
    org_id = store.create_org(papra_org_id="org_abc", name="Org")
    mailbox_id = store.create_mailbox(
        org_id=org_id, host="imap.example.com", port=993,
        username="user", password="pass", subject_filter=".*rechnung.*",
    )
    mailbox = store.get_mailbox(mailbox_id)
    assert mailbox is not None
    assert mailbox.host == "imap.example.com" and mailbox.port == 993
    assert mailbox.username == "user" and mailbox.password == "pass"
    assert mailbox.ssl_mode == "ssl" and mailbox.poll_interval_s == 300
    assert mailbox.subject_filter == ".*rechnung.*"
    assert mailbox.delete_after_download is False and mailbox.enabled is True
    assert mailbox.last_seen_uid is None and mailbox.uidvalidity is None
    assert mailbox.consecutive_failures == 0
    assert mailbox in store.list_mailboxes()
    store.delete_mailbox(mailbox_id)
    assert store.get_mailbox(mailbox_id) is None


def test_list_mailboxes_enabled_only(store):
    org_id = store.create_org(papra_org_id="org_abc", name="Org")
    disabled = store.create_mailbox(org_id=org_id, host="h1", port=993, username="u", password="p")
    still_enabled = store.create_mailbox(
        org_id=org_id, host="h2", port=993, username="u", password="p"
    )
    # disable the first via three recorded failures
    for _ in range(3):
        store.record_poll_failure(disabled, "auth failed")
    # exact id-set comparison: the enabled mailbox IS returned, the disabled
    # one is not (a filter returning nothing must not pass)
    assert {m.id for m in store.list_mailboxes(enabled_only=True)} == {still_enabled}
    assert {m.id for m in store.list_mailboxes()} == {disabled, still_enabled}


def test_record_poll_success_and_failure_reject_unknown_mailbox(store):
    with pytest.raises(ValueError, match="unknown mailbox"):
        store.record_poll_success("nope", last_seen_uid=1, uidvalidity="1")
    with pytest.raises(ValueError, match="unknown mailbox"):
        store.record_poll_failure("nope", "boom")


def test_record_poll_success_clears_failure_state(store):
    org_id = store.create_org(papra_org_id="org_abc", name="Org")
    mailbox_id = store.create_mailbox(org_id=org_id, host="h", port=993, username="u", password="p")
    store.record_poll_failure(mailbox_id, "boom")
    store.record_poll_success(mailbox_id, last_seen_uid=42, uidvalidity="111")
    mailbox = store.get_mailbox(mailbox_id)
    assert mailbox.last_seen_uid == 42 and mailbox.uidvalidity == "111"
    assert mailbox.last_error is None and mailbox.consecutive_failures == 0
    assert mailbox.last_poll_at is not None


def test_record_poll_failure_disables_after_threshold(store):
    org_id = store.create_org(papra_org_id="org_abc", name="Org")
    mailbox_id = store.create_mailbox(org_id=org_id, host="h", port=993, username="u", password="p")
    store.record_poll_failure(mailbox_id, "boom 1")
    store.record_poll_failure(mailbox_id, "boom 2")
    assert store.get_mailbox(mailbox_id).enabled is True
    assert store.get_mailbox(mailbox_id).consecutive_failures == 2
    store.record_poll_failure(mailbox_id, "boom 3")
    mailbox = store.get_mailbox(mailbox_id)
    assert mailbox.enabled is False
    assert mailbox.consecutive_failures == 3
    assert "boom 3" in mailbox.last_error


def test_record_poll_failure_truncates_long_errors(store):
    org_id = store.create_org(papra_org_id="org_abc", name="Org")
    mailbox_id = store.create_mailbox(org_id=org_id, host="h", port=993, username="u", password="p")
    store.record_poll_failure(mailbox_id, "x" * 5000)
    assert len(store.get_mailbox(mailbox_id).last_error) <= 500


# -- job safety (M2 entry requirements) ---------------------------------------

def test_recover_running_jobs_resets_to_pending(store):
    job_id = store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                                content_hash="abc", payload={})
    store.claim_next_job("ocr")
    assert store.get_job(job_id).status == "running"
    assert store.recover_running_jobs() == 1
    recovered = store.get_job(job_id)
    assert recovered.status == "pending" and recovered.attempts == 0
    # claimable again immediately (next_attempt_at reset to now)
    assert store.claim_next_job("ocr").id == job_id
    assert store.recover_running_jobs() == 0


def test_claim_next_job_survives_lost_race(store):
    # simulate another instance stealing the job between SELECT and UPDATE:
    # enqueue two, claim one externally via raw SQL, then claim via the API
    store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_1",
                      content_hash="h1", payload={})
    store.enqueue_job(kind="ocr", papra_org_id="org_1", document_id="doc_2",
                      content_hash="h2", payload={})
    store._conn.execute("UPDATE jobs SET status = 'done' WHERE document_id = 'doc_1'")
    store._conn.commit()
    job = store.claim_next_job("ocr")
    assert job.document_id == "doc_2" and job.status == "running"


def test_mark_job_failed_unknown_job_raises(store):
    with pytest.raises(ValueError, match="unknown job"):
        store.mark_job_failed("no-such-job", "boom")


def test_wal_retry_raises_fast_on_fatal_error(tmp_path):
    """A non-lock OperationalError at WAL-pragma time (e.g. an unwritable
    data dir: the pre-created db opens read-only, so PRAGMA journal_mode=WAL
    fails with 'attempt to write a readonly database') must fail fast via
    the non-contention screen — not spin through the full 30s retry window.
    (The db file must be pre-created while the dir is still writable so the
    failure lands on the PRAGMA, not on sqlite3.connect.)"""
    db_path = tmp_path / "state.db"
    seed = sqlite3.connect(db_path)  # create a valid, openable db file
    seed.close()
    os.chmod(tmp_path, stat.S_IRUSR | stat.S_IXUSR)  # read-only data dir
    try:
        start = time.monotonic()
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            Store(db_path)
        elapsed = time.monotonic() - start
    finally:
        os.chmod(tmp_path, stat.S_IRWXU)  # let tmp_path cleanup succeed
    assert elapsed < 5.0, f"fatal error should fail fast, took {elapsed:.1f}s"


def test_create_mailbox_rejects_unknown_ssl_mode(store):
    # fail-closed: an unrecognized ssl_mode must never be persisted — the
    # session would otherwise fail-open to plaintext IMAP (cleartext credentials)
    org_id = store.create_org(papra_org_id="org_abc", name="Org")
    for mode in ("TLS", "tls", "SSL", "STARTTLS", "", "secure"):
        with pytest.raises(ValueError, match="ssl_mode"):
            store.create_mailbox(
                org_id=org_id, host="h", port=993, username="u", password="p",
                ssl_mode=mode,
            )


def test_create_mailbox_accepts_valid_ssl_modes(store):
    org_id = store.create_org(papra_org_id="org_abc", name="Org")
    for mode in ("ssl", "starttls", "plain"):
        mailbox_id = store.create_mailbox(
            org_id=org_id, host="h", port=993, username="u", password="p",
            ssl_mode=mode,
        )
        assert store.get_mailbox(mailbox_id).ssl_mode == mode


def test_claim_next_job_retries_when_race_steals_candidate(tmp_path):
    """M2 carry-over: the conditional-claim retry branch, deterministically.

    A steal committed between the claim's SELECT and UPDATE must lead to
    rowcount == 0 and the loop claiming the NEXT pending job — with the
    stolen job untouched by our claim. The store is constructed inside the
    test (not via the fixture) so the thief can open the SAME db file.
    """
    db_path = tmp_path / "race.db"
    store = Store(db_path)
    store.migrate()
    try:
        for i in range(3):
            store.enqueue_job(kind="ocr", papra_org_id="org_1",
                              document_id=f"doc_{i}", content_hash=f"h{i}", payload={})

        class RacingConnection:
            """Delegates to the real connection; steals the first claimed job
            via a second connection between the claim's SELECT and UPDATE."""

            def __init__(self, real):
                self._real = real
                self._stolen = False

            def execute(self, sql, params=()):
                if not self._stolen and sql.startswith("UPDATE jobs SET status = 'running'"):
                    self._stolen = True
                    # the thief commits a steal BEFORE our UPDATE runs
                    thief = sqlite3.connect(db_path, timeout=5)
                    thief.execute("BEGIN IMMEDIATE")
                    thief.execute(
                        "UPDATE jobs SET status = 'running' WHERE document_id = 'doc_0'"
                    )
                    thief.commit()
                    thief.close()
                return self._real.execute(sql, params)

            def __getattr__(self, name):
                return getattr(self._real, name)

            def __enter__(self):
                self._real.__enter__()
                return self

            def __exit__(self, *exc_info):
                return self._real.__exit__(*exc_info)

        original = store._conn
        store._conn = RacingConnection(original)
        try:
            job = store.claim_next_job("ocr")
            assert job.document_id == "doc_1"  # doc_0 was stolen; loop retried
        finally:
            store._conn = original

        # the stolen job's status is untouched by our claim: it stays
        # 'running' from the thief's write, and doc_2 is still pending
        statuses = {
            row["document_id"]: row["status"]
            for row in store._conn.execute(
                "SELECT document_id, status FROM jobs"
            ).fetchall()
        }
        assert statuses == {"doc_0": "running", "doc_1": "running", "doc_2": "pending"}
    finally:
        store.close()


# -- ingest_events ---------------------------------------------------------

def _event_kinds():
    return store_module.INGEST_EVENT_KINDS


def test_migration_002_adds_ingest_events(tmp_path):
    """A database already at migration 001 is upgraded in place to 002."""
    db_path = tmp_path / "state.db"
    store = Store(db_path)
    store.migrate()
    assert store._conn.execute("PRAGMA user_version").fetchone()[0] == len(
        store_module.MIGRATIONS)
    tables = {row[0] for row in store._conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    indexes = {row[0] for row in store._conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'idx_ingest%'")}
    assert "ingest_events" in tables
    assert {"idx_ingest_events_ts", "idx_ingest_events_mailbox"} <= indexes
    store.close()

    # migrating again is a no-op, not a second CREATE that errors
    store = Store(db_path)
    store.migrate()
    store.migrate()
    store.close()


def test_upgrade_from_001_adds_ingest_events_and_keeps_rows(tmp_path):
    """The upgrade a real operator's file goes through: only migration 001 has
    ever been applied, the file holds rows, and the current code opens it. The
    test above starts from an empty database, so it never runs 002 as an upgrade
    and never asks whether 001's data survived it — and its user_version check
    tracks len(MIGRATIONS), so nothing there pins a literal."""
    db_path = tmp_path / "state.db"
    conn = sqlite3.connect(db_path)
    store_module._migration_001_initial(conn)
    conn.execute("PRAGMA user_version = 1")
    conn.execute(
        "INSERT INTO documents (papra_org_id, papra_document_id, name, mime,"
        " ingested_via, first_seen_at) VALUES (?, ?, ?, ?, ?, ?)",
        ("org_1", "doc_1", "rechnung-2026-11.pdf", "application/pdf", "mail",
         "2026-11-16T09:00:00+00:00"),
    )
    conn.execute(
        "INSERT INTO jobs (id, kind, papra_org_id, document_id, content_hash,"
        " payload, status, attempts, next_attempt_at, error, created_at,"
        " updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("job_1", "ocr", "org_1", "doc_1", "a" * 64, '{"pages": 3}', "running",
         1, "2026-11-16T09:00:00+00:00", "upstream 502",
         "2026-11-16T08:00:00+00:00", "2026-11-16T08:30:00+00:00"),
    )
    conn.commit()
    conn.close()

    store = Store(db_path)
    store.migrate()
    try:
        # 005 (the refused-write history) is the migration this path now runs, so the
        # expected value moved 4 -> 5 when it landed. Adding a migration 006 must bump it
        # to 6: that is the intended signal, and pinning the literal rather than
        # len(MIGRATIONS) is the whole point — a test that tracked the list length could
        # not notice a migration that never ran.
        assert store._conn.execute("PRAGMA user_version").fetchone()[0] == 5
        tables = {row[0] for row in store._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        assert "ingest_events" in tables
        document = store._conn.execute(
            "SELECT papra_org_id, papra_document_id, name, mime, ingested_via,"
            " first_seen_at FROM documents").fetchone()
        assert tuple(document) == (
            "org_1", "doc_1", "rechnung-2026-11.pdf", "application/pdf",
            "mail", "2026-11-16T09:00:00+00:00")
        job = store.get_job("job_1")
        assert job is not None
        assert (job.kind, job.papra_org_id, job.document_id) == (
            "ocr", "org_1", "doc_1")
        assert job.content_hash == "a" * 64
        assert job.payload == {"pages": 3}
        assert (job.status, job.attempts, job.error) == ("running", 1, "upstream 502")
        assert job.next_attempt_at == "2026-11-16T09:00:00+00:00"
        assert job.created_at == "2026-11-16T08:00:00+00:00"
        assert job.updated_at == "2026-11-16T08:30:00+00:00"
    finally:
        store.close()


def test_record_and_list_roundtrip_every_kind(store):
    for kind in _event_kinds():
        store.record_ingest_event(
            mailbox_id="mb_1", uid=100, kind=kind, uidvalidity="8813",
            papra_org_id="org_1", filename=f"file-{kind}.pdf",
            sender="billing@example.de", detail="because")
    events = store.list_ingest_events()
    assert {e.kind for e in events} == set(_event_kinds())
    event = events[0]
    assert (event.uid, event.uidvalidity, event.papra_org_id) == (100, "8813", "org_1")
    assert event.sender == "billing@example.de" and event.detail == "because"
    assert event.ts and event.id


def test_unknown_kind_is_refused(store):
    """The closed set is enforced where it is written, so a call-site typo
    fails in the developer's test run instead of inventing a sixth outcome."""
    with pytest.raises(ValueError):
        store.record_ingest_event(mailbox_id="mb_1", uid=1, kind="sender_maybe")


def test_uid_is_required_by_the_schema(store):
    with pytest.raises(sqlite3.IntegrityError):
        store._conn.execute(
            "INSERT INTO ingest_events (ts, mailbox_id, uid, kind)"
            " VALUES ('now', 'mb_1', NULL, 'sender_denied')")


def test_list_orders_newest_first_with_id_tiebreak(store):
    """Rows written inside one clock tick must still have a stable order, or
    'newest first' depends on sqlite's mood."""
    for _ in range(3):
        store.record_ingest_event(mailbox_id="mb_1", uid=1, kind="sender_denied")
    ids = [event.id for event in store.list_ingest_events()]
    assert len(ids) == 3 and ids == sorted(ids, reverse=True)


def test_list_filters(store):
    store.record_ingest_event(mailbox_id="mb_1", uid=1, kind="sender_denied")
    store.record_ingest_event(mailbox_id="mb_2", uid=2, kind="upload_failed")
    assert {e.mailbox_id for e in store.list_ingest_events(mailbox_id="mb_2")} == {"mb_2"}
    assert {e.kind for e in store.list_ingest_events(kinds=["sender_denied"])} == {
        "sender_denied"}
    assert store.list_ingest_events(kinds=[]) == []
    future = (datetime.now(UTC) + timedelta(days=1)).isoformat()
    assert store.list_ingest_events(since=future) == []


def test_list_clamps_limit(store):
    for i in range(5):
        store.record_ingest_event(mailbox_id="mb_1", uid=i, kind="sender_denied")
    assert len(store.list_ingest_events(limit=0)) == 1
    assert len(store.list_ingest_events(limit=-3)) == 1
    assert len(store.list_ingest_events(limit=10_000)) == 5


# -- the untrusted-string boundary ----------------------------------------

def test_sanitise_strips_control_chars_and_collapses_whitespace():
    from papra_suite.store import sanitize_event_text

    assert sanitize_event_text("a\x00b\x1bc\r\nd", limit=100) == "a b c d"
    assert sanitize_event_text("   \x1b  ", limit=100) is None
    assert sanitize_event_text(None, limit=100) is None
    assert sanitize_event_text(42, limit=100) == "42"


def test_sanitise_truncates_within_its_own_budget():
    from papra_suite.store import sanitize_event_text

    out = sanitize_event_text("x" * 500, limit=200)
    assert len(out) <= 200 and out.endswith("…")
    # the limit itself is honoured for a value exactly at the boundary
    assert sanitize_event_text("y" * 200, limit=200) == "y" * 200


def test_sanitise_keeps_quotes_and_does_not_escape():
    """This is SQLite text bound by parameter. HTML-escaping or quote-stripping
    here would destroy the evidence the row exists to preserve."""
    from papra_suite.store import sanitize_event_text

    raw = 'Robert"; DROP TABLE ingest_events; --.pdf'
    assert sanitize_event_text(raw, limit=200) == raw


def test_record_ingest_event_sanitises_every_text_field(store):
    store.record_ingest_event(
        mailbox_id="mb_1", uid=7, kind="attachment_unsupported",
        filename="evil\x00name.pdf", sender="a@b.de\nFAKE ROW",
        detail="PapraError(status=502)")
    event = store.list_ingest_events()[0]
    assert event.filename == "evil name.pdf"
    assert event.sender == "a@b.de FAKE ROW"
    assert "\n" not in event.sender and "\x00" not in event.filename
    assert store._conn.execute(
        "SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 1


def test_prune_keeps_the_window(store):
    old = (datetime.now(UTC) - timedelta(days=91)).isoformat()
    recent = (datetime.now(UTC) - timedelta(days=89)).isoformat()
    for uid, ts in ((1, old), (2, recent)):
        store._conn.execute(
            "INSERT INTO ingest_events (ts, mailbox_id, uid, kind) VALUES (?, 'mb_1', ?,"
            " 'sender_denied')", (ts, uid))
    store._conn.commit()
    store.record_ingest_event(mailbox_id="mb_1", uid=3, kind="sender_denied")
    store.set_setting("ignored", "x")
    assert store.prune_ingest_events(retention_days=90) == 1
    assert sorted(e.uid for e in store.list_ingest_events()) == [2, 3]
    # the recent row survives an idempotent second pass
    assert store.prune_ingest_events(retention_days=90) == 0
    assert store.get_setting("ignored") == "x"


def test_prune_with_a_bounded_window_touches_nothing_fresh(store):
    store.record_ingest_event(mailbox_id="mb_1", uid=1, kind="upload_failed")
    assert store.prune_ingest_events(retention_days=90) == 0


def test_attacker_shaped_values_are_bounded_and_the_table_survives(store):
    """The three shapes that make a "log the raw string" decision embarrassing:
    something enormous, something with control characters, and something that
    looks like an injection. Each is stored, each comes back within its budget and
    with no control characters, and the table is still there to read them from."""
    from papra_suite.store import EVENT_TEXT_LIMITS

    store.record_ingest_event(mailbox_id="mb_1", uid=1,
                              kind="attachment_unsupported", filename="x" * 5000)
    store.record_ingest_event(mailbox_id="mb_1", uid=2,
                              kind="attachment_unsupported",
                              filename="a\x00b\x1bc\r\nd\x7fe")
    store.record_ingest_event(mailbox_id="mb_1", uid=3,
                              kind="attachment_unsupported",
                              filename='Robert"; DROP TABLE ingest_events; --')

    by_uid = {event.uid: event for event in store.list_ingest_events()}
    assert len(by_uid) == 3
    long_name = by_uid[1].filename
    assert len(long_name) == EVENT_TEXT_LIMITS["filename"] and long_name.endswith("…")
    assert by_uid[2].filename == "a b c d e"    # controls became spaces, not holes
    assert by_uid[3].filename == 'Robert"; DROP TABLE ingest_events; --'
    for event in by_uid.values():
        assert not any(ord(ch) < 32 or ord(ch) == 127 for ch in (event.filename or ""))
    assert store._conn.execute(
        "SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 3


def test_detail_budget_is_its_own_and_not_the_filename_one(store):
    """`detail` carries an upstream classification, which can be long. Sharing one
    budget constant across fields is how a filename ends up truncating a reason."""
    from papra_suite.store import EVENT_TEXT_LIMITS

    assert EVENT_TEXT_LIMITS["detail"] != EVENT_TEXT_LIMITS["filename"]
    store.record_ingest_event(mailbox_id="mb_1", uid=1, kind="upload_failed",
                              detail="y" * 4000, filename="z" * 4000)
    event = store.list_ingest_events()[0]
    assert len(event.detail) == EVENT_TEXT_LIMITS["detail"]
    assert len(event.filename) == EVENT_TEXT_LIMITS["filename"]
    assert event.detail.endswith("…")


def test_list_setting_keys_returns_keys_in_a_stable_order(store):
    """Keys only, sorted: the listing an operator may paste must not carry values."""
    store.set_setting("index_marks_rolling", "2026-11-19T00:00:00+00:00|3")
    store.set_setting("sweep_offset:org-2", "40")
    store.set_setting("sweep_offset:org-1", "7")

    assert store.list_setting_keys() == ["index_marks_rolling", "sweep_offset:org-1",
                                          "sweep_offset:org-2"]


def test_list_setting_keys_prefix_matches_literally(store):
    """`_` and `%` in a prefix are characters, not wildcards."""
    store.set_setting("mcp_token:aaa", "{}")
    store.set_setting("mcpXtoken:bbb", "{}")
    store.set_setting("index_generation", "1")

    assert store.list_setting_keys(prefix="mcp_token:") == ["mcp_token:aaa"]
    assert store.list_setting_keys(prefix="nothing:") == []


def test_list_setting_keys_on_an_unmigrated_store_is_an_error(tmp_path):
    """A missing table raises rather than answering "no keys"."""
    fresh = Store(tmp_path / "fresh.db")
    try:
        with pytest.raises(sqlite3.OperationalError):
            fresh.list_setting_keys()
    finally:
        fresh.close()


def test_a_shrink_refusal_holds_the_write_lock_while_it_counts(store, tmp_path, monkeypatch):
    """A refusal that loses its increment is a refusal that never happened, anywhere.

    `record_shrink_refusal` reads the settings row, adds one, and writes it back, and
    pysqlite does not open a transaction until the first DML — so without `BEGIN
    IMMEDIATE` the read sits outside any lock while the write lands inside one. Both
    writers of content can refuse at the same moment (`serve`'s verification pass and an
    operator's `papra-suite backfill`), and the counter is the only place a refusal is
    recorded at all: `check` prints it, and the document keeps Papra's older text with no
    row of its own to say so.

    Measured before this test existed, with an independent connection committing `7`
    between the read and the write: the call returned `1` and the row read `1`. The other
    process's refusal was not counted, and nothing reported a problem. Proven the way the
    three earlier counters were — the read itself attempts a second connection's write,
    which must be refused rather than overwritten.
    """
    from papra_suite.store import CONTENT_SHRINK_REFUSALS_SETTING

    store.set_setting(CONTENT_SHRINK_REFUSALS_SETTING, "1")
    other = Store(tmp_path / "state.db")
    other._conn.execute("PRAGMA busy_timeout=50")
    real_read = Store._read_shrink_refusal_row
    observed = []

    def spy(self):
        value = real_read(self)
        try:
            other._conn.execute("BEGIN IMMEDIATE")
            other._conn.execute("UPDATE settings SET value = '7' WHERE key = ?",
                                (CONTENT_SHRINK_REFUSALS_SETTING,))
            other._conn.commit()
            observed.append("second connection wrote during the read")
        except sqlite3.OperationalError:
            observed.append("refused")        # the write lock is held: correct
            other._conn.rollback()
        return value

    monkeypatch.setattr(Store, "_read_shrink_refusal_row", spy)
    try:
        assert store.record_shrink_refusal(papra_org_id="org_a", papra_document_id="doc-1",
                                           held_chars=900, new_chars=10,
                                           policy="refuse") == 2
        assert observed == ["refused"]
        assert store.get_setting(CONTENT_SHRINK_REFUSALS_SETTING) == "2"
    finally:
        other.close()
