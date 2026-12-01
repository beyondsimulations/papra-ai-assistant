"""Tests pinning the `papra-suite check` command contract.

These call main() directly so mutations of the exit codes or of the
store.migrate() call fail a test.
"""

import asyncio
import sqlite3
import sys

import pytest

import papra_suite.store as store_module
from papra_suite.__main__ import main
from tests.test_config import BASE_ENV


def test_version_flag_prints_version_and_exits_zero(monkeypatch, capsys):
    from papra_suite import __version__

    monkeypatch.setattr(sys, "argv", ["papra-suite", "--version"])
    with pytest.raises(SystemExit) as excinfo:
        main()
    assert excinfo.value.code == 0
    assert __version__ in capsys.readouterr().out


def test_check_success_migrates_and_exits_zero(monkeypatch, tmp_path):
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    db_path = tmp_path / "state.db"
    assert db_path.exists()
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        user_version = conn.execute("PRAGMA user_version").fetchone()[0]
    finally:
        conn.close()
    assert user_version == len(store_module.MIGRATIONS)


def test_check_config_error_exits_two(monkeypatch, capsys, tmp_path):
    env = dict(BASE_ENV)
    del env["PAPRA_API_KEY"]
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 2
    stderr = capsys.readouterr().err
    assert "configuration error" in stderr
    assert "PAPRA_API_KEY" in stderr


def test_serve_subcommand_runs_serve(monkeypatch, tmp_path):
    """Serve-wiring pin: `papra-suite serve` must actually reach
    asyncio.run(serve(config)). A recording coroutine stands in for serve;
    dropping the asyncio.run call (or the subcommand branch) fails here."""
    import papra_suite.pipeline as pipeline_mod

    calls = []

    async def recording_serve(config, **kwargs):
        # serve is now handed the stop event that the signal handlers set
        # (`run_serve`), so the stub takes it and the assertion below pins that
        # wiring too: serve reached with the loaded config AND a stop event.
        calls.append((config, kwargs))

    monkeypatch.setattr(pipeline_mod, "serve", recording_serve)
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "serve"])

    assert main() == 0
    assert len(calls) == 1  # serve was reached with the loaded config
    config, kwargs = calls[0]
    assert config.data_dir == tmp_path
    assert isinstance(kwargs["stop"], asyncio.Event)
async def test_sigint_stops_serve_too(tmp_path, monkeypatch):
    """Ctrl-C keeps working — and now it is the same graceful path rather
    than a KeyboardInterrupt thrown into the running loop."""
    import asyncio
    import os
    import signal

    from papra_suite.__main__ import run_serve
    from papra_suite.config import load_config
    from papra_suite.store import Store

    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.create_org(papra_org_id="org_1", name="Org")

    loop = asyncio.get_running_loop()
    previous = signal.getsignal(signal.SIGINT)
    canary = asyncio.Event()
    loop.add_signal_handler(signal.SIGINT, canary.set)
    task = asyncio.create_task(run_serve(config, store=store))
    try:
        for _ in range(200):                      # let serve reach its stop wait
            await asyncio.sleep(0.01)
        os.kill(os.getpid(), signal.SIGINT)
        await asyncio.wait_for(task, timeout=30)
        assert not canary.is_set(), "SIGINT was not wired to the stop event"
    finally:
        loop.remove_signal_handler(signal.SIGINT)
        signal.signal(signal.SIGINT, previous)
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        store.close()


def _replay_env(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("PAPRA_BASE_URL", "http://papra:1221")
    monkeypatch.setenv("PAPRA_API_KEY", "k")
    monkeypatch.setenv("LLM_BASE_URL", "https://omlx.snowy-byzantine.ts.net")
    monkeypatch.setenv("LLM_API_KEY", "k")
    monkeypatch.setenv("TITLE_MODEL", "t")
    monkeypatch.setenv("OCR_MODEL", "o")
    monkeypatch.setenv("ADMIN_PASSWORD", "p")
    monkeypatch.setenv("PAPRA_ALLOWED_SENDERS", "sender@x.com")
    monkeypatch.setenv("DATA_DIR", str(tmp_path))


def _seed_store(tmp_path, *, last_seen_uid=42):
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    store.migrate()
    org_id = store.create_org(papra_org_id="org_papra", name="Test")
    mailbox_id = store.create_mailbox(
        org_id=org_id, host="imap.test", port=993, username="u", password="p"
    )
    store.record_poll_failure(mailbox_id, "boom")
    store.record_poll_failure(mailbox_id, "boom")
    with store._lock, store._conn:  # set a cursor without a successful poll
        store._conn.execute("UPDATE mailboxes SET last_seen_uid = ? WHERE id = ?",
                            (last_seen_uid, mailbox_id))
        store._conn.commit()
    mailbox = store.get_mailbox(mailbox_id)
    store.close()
    return mailbox_id, mailbox


def _seed_index_corpus(tmp_path):
    """A ledger with one row of each shape `check` has to distinguish.

    Written through the Store API rather than by hand, so the line under test is rendered
    from counts the store actually produces:

    * `doc-1` — indexed and delivered, with an extraction that came back empty, and two
      repairs inside the window.
    * `doc-2` — indexed, never delivered, and owed an upstream delete.
    * `doc-3` — never indexed, and a delete the retries have given up on.

    Three fields are also protected, one per field and with different counts, because
    `protected_*` is the part of this line that tells an operator whether a corpus-wide lock
    exists: the numbers already come out of `ledger_stats`, and today the metadata CLI is the
    only other reader of them.
    """
    from papra_suite.store import EMPTY_EXTRACTION_SHA, Store

    store = Store(tmp_path / "state.db")
    store.migrate()
    generation = store.get_generation()
    for document_id in ("doc-1", "doc-2", "doc-3"):
        store.ledger_upsert_reference(papra_org_id="org_1", papra_document_id=document_id,
                                      file_hash="ab" * 32,
                                      papra_original_name=f"{document_id}.pdf")
    for document_id in ("doc-1", "doc-2"):
        store.ledger_set_kreuzakt_id(papra_org_id="org_1", papra_document_id=document_id,
                                     kreuzakt_id=7, generation=generation)
    store.ledger_record_delivery(papra_org_id="org_1", papra_document_id="doc-1",
                                 delivered_at="2026-11-17 10:00:00",
                                 delivered_sha=EMPTY_EXTRACTION_SHA,
                                 generation=generation)
    store.ledger_bump_repair(papra_org_id="org_1", papra_document_id="doc-1")
    store.ledger_bump_repair(papra_org_id="org_1", papra_document_id="doc-1")
    store.ledger_queue_cleanup(papra_org_id="org_1", papra_document_id="doc-2",
                               due_at="2026-11-17T10:00:00+00:00", kreuzakt_id=7,
                               generation=generation)
    with store._conn:      # the gave-up-on state a cleanup pass reaches after its cap
        store._conn.execute("UPDATE index_ledger SET cleanup_state = 'failed'"
                            " WHERE papra_document_id = 'doc-3'")
    for document_id in ("doc-1", "doc-2"):
        store.ledger_protect(papra_org_id="org_1", papra_document_id=document_id,
                             field="name")
    store.ledger_protect(papra_org_id="org_1", papra_document_id="doc-1", field="date")
    store.ledger_protect(papra_org_id="org_1", papra_document_id="doc-3", field="notes")
    store.close()


def test_check_prints_the_index_counts(monkeypatch, tmp_path, capsys):
    """The corpus line, in the order an operator reads it: what exists, what is indexed,
    what Papra holds, and the two numbers that say the extractor or the cleanup is hurt.

    Format is part of the contract: this line is what gets pasted into a bug report, and
    `extraction-empty` is the one number that separates "a few odd pages" from "the
    extractor is wrong for this corpus" — a silently missing field would remove the
    warning without removing the confidence.
    """
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    _seed_index_corpus(tmp_path)
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    out = capsys.readouterr().out
    # `stale` and `delivery-blocked` joined this line with the MCP status tool, so that the number
    # an
    # agent reads over the wire cannot disagree with the number an operator reads here. `unledgered`
    # is the count the README used to say was missing: documents this suite saw that the ledger
    # never
    # held, which no pass will ever find again on its own.
    assert ("index: 3 refs, 2 current, 1 stale, 0 unledgered, 1 delivered, 1 extraction-empty, "
            "0 delivery-blocked, "
            "protected_name=2 protected_date=1 protected_notes=1, "
            "2 repairs(24h), 2 cleanup-pending (failed 1, skipped 0)") in out


def test_check_counts_an_empty_corpus_without_hiding_it(monkeypatch, tmp_path, capsys):
    """A fresh install says so in the same shape, rather than omitting the line."""
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    assert ("index: 0 refs, 0 current, 0 stale, 0 unledgered, 0 delivered, 0 extraction-empty, "
            "0 delivery-blocked, "
            "protected_name=0 protected_date=0 protected_notes=0, "
            "0 repairs(24h), 0 cleanup-pending (failed 0, skipped 0)"
            in capsys.readouterr().out)


def test_check_reports_an_unreadable_index_instead_of_a_traceback(monkeypatch, tmp_path,
                                                                  capsys):
    """A corrupt generation degrades the line, and says which half is unusable.

    `ledger_stats` fails closed on a generation it cannot read, and `check` is the command
    an operator runs BECAUSE something is wrong — so the failure has to arrive as a
    reason, not as a traceback that hides the config and sender lines above it.
    """
    from papra_suite.store import Store

    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    store = Store(tmp_path / "state.db")
    store.migrate()
    # The same corruption `test_store_ledger` pictures: a settings row that became a
    # note instead of a number, so no generation is current.
    store.set_setting("index_generation", "rebuild-2026-11-17")
    store.close()
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    out = capsys.readouterr().out
    assert "index: " in out and "generation" in out
    assert "Traceback" not in out


def test_check_names_the_content_writer(monkeypatch, tmp_path, capsys):
    """One line answers "who writes Papra's text right now", including when nobody does.

    The three states are the handover: the legacy writer, the bridge, and the window in
    between where nobody owns the column. The last one is legitimate for minutes and
    wrong for days, and there is no other place an operator can see it.
    """
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0
    assert "content writer: suite ocr worker (legacy)" in capsys.readouterr().out

    monkeypatch.setenv("PAPRA_INDEX_CONTENT_DELIVERY", "1")
    monkeypatch.setenv("PAPRA_LEGACY_WORKERS", "0")
    assert main() == 0
    assert "content writer: index bridge" in capsys.readouterr().out

    monkeypatch.setenv("PAPRA_INDEX_CONTENT_DELIVERY", "0")
    assert main() == 0
    assert "content writer: none (handover window)" in capsys.readouterr().out


def test_check_refuses_a_config_with_two_content_writers(monkeypatch, tmp_path, capsys):
    """`check` proves the deployment can start, so it refuses what `serve` would refuse.

    Catching it here rather than in a restart loop is the difference between an operator
    reading the order once and reading a container log twice a day.
    """
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("PAPRA_INDEX_CONTENT_DELIVERY", "1")
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 2

    err = capsys.readouterr().err
    assert "PAPRA_INDEX_CONTENT_DELIVERY" in err
    assert "PAPRA_LEGACY_WORKERS" in err


def test_serve_exits_two_on_a_conflicting_writer_config(monkeypatch, tmp_path, capsys):
    """The same refusal reaches the process exit code, not just a traceback.

    A container that dies with a stack trace gets filed as a crash; one that prints the
    order to fix gets fixed.
    """
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("PAPRA_INDEX_CONTENT_DELIVERY", "1")
    monkeypatch.setattr(sys, "argv", ["papra-suite", "serve"])

    assert main() == 2

    err = capsys.readouterr().err
    assert "configuration error" in err and "quiesc" in err.lower()
    # Deliberately NOT asserted: that stderr holds no traceback. `serve` logs the refusal
    # before `setup_logging` attaches this process's store handler, and in a shared test
    # process a handler left by an earlier test writes into a closed store, which Python
    # prints as "--- Logging error ---" with its own traceback. That is harness noise, not
    # a crash; the contract is the exit code and the message.
    assert "PAPRA_LEGACY_WORKERS" in err and "PAPRA_INDEX_CONTENT_DELIVERY" in err


def test_replay_dry_run_changes_nothing(monkeypatch, tmp_path, capsys):
    from papra_suite.__main__ import main
    from papra_suite.store import Store

    _replay_env(monkeypatch, tmp_path, capsys)
    mailbox_id, before = _seed_store(tmp_path)
    monkeypatch.setattr("sys.argv", ["papra-suite", "replay", "--mailbox-id",
                                     mailbox_id, "--dry-run"])

    assert main() == 0
    assert "dry run" in capsys.readouterr().out

    store = Store(tmp_path / "state.db")
    mailbox = store.get_mailbox(mailbox_id)
    store.close()
    assert mailbox.last_seen_uid == before.last_seen_uid
    assert mailbox.consecutive_failures == 2  # untouched


def test_replay_rewinds_the_cursor_and_clears_failure_state(monkeypatch, tmp_path,
                                                            capsys):
    from papra_suite.__main__ import main
    from papra_suite.store import Store

    _replay_env(monkeypatch, tmp_path, capsys)
    mailbox_id, _ = _seed_store(tmp_path)
    monkeypatch.setattr("sys.argv", ["papra-suite", "replay", "--confirm-replay", "--mailbox-id",
                                     mailbox_id])

    assert main() == 0
    assert "rewound from 42" in capsys.readouterr().out

    store = Store(tmp_path / "state.db")
    mailbox = store.get_mailbox(mailbox_id)
    store.close()
    assert mailbox.last_seen_uid is None
    assert mailbox.consecutive_failures == 0 and mailbox.last_error is None


@pytest.mark.parametrize("operator_paused", [True, False])
def test_replay_disabled_mailbox_feedback_matches_persisted_state(
        monkeypatch, tmp_path, capsys, operator_paused):
    from papra_suite.store import Store

    _replay_env(monkeypatch, tmp_path, capsys)
    store = Store(tmp_path / "state.db")
    store.migrate()
    org_id = store.create_org(papra_org_id="org_papra", name="Test")
    mailbox_id = store.create_mailbox(
        org_id=org_id, host="imap.test", port=993, username="u", password="p",
        operator_paused=operator_paused,
    )
    if not operator_paused:
        for _ in range(5):
            store.record_poll_failure(mailbox_id, "boom")
    assert store.get_mailbox(mailbox_id).enabled is False
    store.close()
    monkeypatch.setattr("sys.argv", ["papra-suite", "replay", "--confirm-replay", "--mailbox-id",
                                     mailbox_id])

    assert main() == 0
    store = Store(tmp_path / "state.db")
    try:
        row = store.get_mailbox(mailbox_id)
        assert row.enabled is (not operator_paused)
        assert row.operator_paused is operator_paused
    finally:
        store.close()
    output = capsys.readouterr().out
    if operator_paused:
        assert "remains paused" in output
        assert "replay did not activate" in output
        assert "re-enabled" not in output
        assert "poll loop restarts" not in output
    else:
        assert ("mailbox was disabled by repeated poll failures and has been "
                "re-enabled") in output
        assert "polling begins on the next serve start" in output
        assert "in flight" not in output and "next interval" not in output


def test_replay_can_resume_after_a_given_uid(monkeypatch, tmp_path, capsys):
    from papra_suite.__main__ import main
    from papra_suite.store import Store

    _replay_env(monkeypatch, tmp_path, capsys)
    mailbox_id, _ = _seed_store(tmp_path, last_seen_uid=99)
    monkeypatch.setattr("sys.argv", ["papra-suite", "replay", "--confirm-replay", "--mailbox-id",
                                     mailbox_id, "--from-uid", "10"])

    assert main() == 0
    store = Store(tmp_path / "state.db")
    # The cursor IS the last uid seen, so uid 10 itself will not be read again.
    # `papra-suite events` prints uids, and its help and README both tell the reader
    # to pass one LESS than the uid they want — an off-by-one here means the message
    # an operator came for is the one message that stays behind. Pinned end-to-end
    # against a real IMAP server in tests/integration/test_mail_ingestion.py.
    assert store.get_mailbox(mailbox_id).last_seen_uid == 10
    store.close()


def test_replay_names_the_known_mailboxes_for_a_typo(monkeypatch, tmp_path, capsys):
    from papra_suite.__main__ import main

    _replay_env(monkeypatch, tmp_path, capsys)
    _seed_store(tmp_path)
    monkeypatch.setattr("sys.argv", ["papra-suite", "replay", "--confirm-replay",
                                     "--mailbox-id", "nope"])

    assert main() == 2
    err = capsys.readouterr().err
    assert "unknown mailbox nope" in err and "known mailboxes:" in err


# -- papra-suite events ------------------------------------------------------

def _events_env(monkeypatch, tmp_path):
    _replay_env(monkeypatch, tmp_path, None)


def _event_columns():
    from papra_suite.__main__ import EVENT_COLUMNS

    return EVENT_COLUMNS


def _seed_events(tmp_path, rows):
    """Rows written straight through the store, so the CLI is tested against
    realistic content rather than against a hand-written fixture."""
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    store.migrate()
    for row in rows:
        store.record_ingest_event(**row)
    store.close()


def _data_lines(output):
    lines = [line for line in output.strip().splitlines() if line]
    return lines[1:] if lines else []


def test_events_prints_the_recorded_disposition(monkeypatch, tmp_path, capsys):
    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(
        mailbox_id="mb_7", uid=512, kind="sender_denied", uidvalidity="8813",
        papra_org_id="org_abc", sender="Stranger <spam@other.net>")])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events"])

    assert main() == 0
    out = capsys.readouterr().out
    assert "kind" in out.splitlines()[0]      # a header, so columns are decidable
    line = _data_lines(out)[0]
    for expected in ("mb_7", "512", "8813", "sender_denied", "org_abc",
                     "spam@other.net"):
        assert expected in line


def test_events_prints_a_dash_for_an_absent_value(monkeypatch, tmp_path, capsys):
    """Absent must not print as nothing: an empty field in a tab-separated row
    shifts every column after it, and "no sender" would look like a parse error."""
    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=9, kind="message_oversized")])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events"])

    assert main() == 0
    fields = _data_lines(capsys.readouterr().out)[0].split("\t")
    assert len(fields) == len(_event_columns())
    assert fields.count("-") == 5   # uidvalidity, org, sender, filename, detail
    assert '""' not in fields


def test_events_quotes_a_value_that_could_forge_a_row(monkeypatch, tmp_path, capsys):
    """Defence in depth: the store sanitises on write, but rows written before
    that rule existed are still in old databases, and a filename with a newline
    in it must not become a second row on the way to a terminal."""
    import sqlite3

    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=1, kind="sender_denied")])
    conn = sqlite3.connect(tmp_path / "state.db")
    conn.execute("UPDATE ingest_events SET filename = ?", ("R\u00f6ntgen\nname.pdf",))
    conn.commit()
    conn.close()
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events"])

    assert main() == 0
    out = capsys.readouterr().out
    assert len(_data_lines(out)) == 1
    assert "\\n" in out            # escaped, so the byte is visible and inert
    assert "R\u00f6ntgen" in out   # readable, not escaped into \u00f6: reading is
                                    # the only job this line has


def test_events_clamps_the_limit(monkeypatch, tmp_path, capsys):
    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=uid, kind="sender_denied")
                            for uid in range(3)])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--limit", "0"])

    assert main() == 0
    assert len(_data_lines(capsys.readouterr().out)) == 1


def test_events_filters_by_kind_and_mailbox(monkeypatch, tmp_path, capsys):
    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [
        dict(mailbox_id="mb_7", uid=1, kind="sender_denied"),
        dict(mailbox_id="mb_8", uid=2, kind="upload_failed"),
    ])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--kind",
                                      "upload_failed", "--mailbox-id", "mb_8"])

    assert main() == 0
    lines = _data_lines(capsys.readouterr().out)
    assert len(lines) == 1 and "upload_failed" in lines[0] and "mb_8" in lines[0]


def test_events_empty_answer_says_what_was_asked(monkeypatch, tmp_path, capsys):
    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=1, kind="sender_denied")])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--kind",
                                      "upload_failed", "--since", "2099-01-01"])

    assert main() == 0
    out = capsys.readouterr().out
    assert "no matching ingest events" in out
    assert "upload_failed" in out and "since 2099-01-01" in out
    assert "90 days" in out       # says what the window is, so empty is readable


def test_events_rejects_a_malformed_since_date(monkeypatch, tmp_path, capsys):
    """`--since` is a date, not a number of days: "7" would silently mean the year
    7 AD to a lexical timestamp comparison, which reads as an empty inbox."""
    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=1, kind="sender_denied")])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--since", "7"])

    assert main() == 2
    assert "2026-11-09" in capsys.readouterr().err   # names the expected shape


def test_events_since_is_a_utc_date_boundary(monkeypatch, tmp_path, capsys):
    """The cutoff is midnight UTC of the given day, and a row from that day is
    inside the window: an off-by-one here silently hides a day of refusals."""
    import sqlite3
    from datetime import UTC, datetime, timedelta

    _events_env(monkeypatch, tmp_path)
    yesterday = datetime.now(UTC) - timedelta(days=1)
    _seed_events(tmp_path, [
        dict(mailbox_id="mb_7", uid=1, kind="sender_denied"),
        dict(mailbox_id="mb_7", uid=2, kind="upload_failed"),
    ])
    # age one row to just before midnight UTC of yesterday, leave the other now
    midnight = yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
    boundary = midnight - timedelta(seconds=1)
    conn = sqlite3.connect(tmp_path / "state.db")
    conn.execute("UPDATE ingest_events SET ts = ? WHERE uid = 2",
                 (boundary.isoformat(),))
    conn.commit()
    conn.close()
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--since",
                                      yesterday.date().isoformat()])

    assert main() == 0
    lines = _data_lines(capsys.readouterr().out)
    assert len(lines) == 1 and "\t2\t" not in lines[0]   # only uid 1 survives


def test_events_rejects_an_unknown_kind(monkeypatch, tmp_path, capsys):
    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=1, kind="sender_denied")])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--kind", "denied"])

    assert main() == 2
    err = capsys.readouterr().err
    assert "unknown kind" in err and "sender_denied" in err


def test_events_refuses_a_missing_database_without_creating_one(
        monkeypatch, tmp_path, capsys):
    """Store.__init__ creates the parent directory AND the file, so checking for a
    missing database after opening one is impossible: the symptom the operator came
    to read would have been replaced by an empty store that answers "no events".
    The file must not exist afterwards, in any size."""
    _events_env(monkeypatch, tmp_path)
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events"])

    assert main() == 2
    err = capsys.readouterr().err
    assert "no database at" in err and "papra-suite check" in err
    assert not (tmp_path / "state.db").exists()


def test_events_on_an_unmigrated_store_says_so_instead_of_tracing_back(
        monkeypatch, tmp_path, capsys):
    """`events` never migrates — a curiosity query must not perform a schema
    change — so a store that predates the table is a stated condition with the fix
    in the message, and the distinction from "no database at all" is preserved."""
    _events_env(monkeypatch, tmp_path)
    (tmp_path / "state.db").touch()      # a database file with no tables
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events"])

    assert main() == 2
    err = capsys.readouterr().err
    assert "no ingest_events table" in err and "papra-suite check" in err


def test_events_json_emits_the_record_fields(monkeypatch, tmp_path, capsys):
    """`--json` is the record, not the display: `-` for absent is a rendering
    convention, and a script reading null as "-" is a bug waiting for a quiet
    day."""
    import dataclasses
    import json

    from papra_suite.store import IngestEvent

    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=512, kind="sender_denied",
                                 sender="Stranger <spam@other.net>")])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--json"])

    assert main() == 0
    rows = json.loads(capsys.readouterr().out)
    assert [row["uid"] for row in rows] == [512]
    assert rows[0]["uidvalidity"] is None
    assert set(rows[0]) == {field.name for field in dataclasses.fields(IngestEvent)}


def test_check_counts_yesterday_and_today_apart(monkeypatch, tmp_path, capsys):
    """`check` is the command an operator already runs, so the counts live there:
    "polling fine, nothing arrives" should be one command, not two."""
    from datetime import UTC, datetime, timedelta

    from papra_suite.store import Store

    _events_env(monkeypatch, tmp_path)
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])
    assert main() == 0
    out = capsys.readouterr().out
    assert "config ok" in out and "events (last 24h): none" in out

    store = Store(tmp_path / "state.db")
    store.record_ingest_event(mailbox_id="mb_7", uid=1, kind="sender_denied")
    store.record_ingest_event(mailbox_id="mb_7", uid=2, kind="sender_denied")
    old = (datetime.now(UTC) - timedelta(days=3)).isoformat()
    store._conn.execute(
        "INSERT INTO ingest_events (ts, mailbox_id, uid, kind) VALUES (?, 'mb_7', 3,"
        " 'upload_failed')", (old,))
    store._conn.commit()
    store.close()

    assert main() == 0
    out = capsys.readouterr().out
    assert "events (last 24h): sender_denied=2" in out
    assert "upload_failed" not in out.split("events (last 24h)")[1]


def test_events_escapes_bytes_a_terminal_would_act_on(monkeypatch, tmp_path, capsys):
    """The threat is not a newline, it is an escape sequence.

    These rows are written straight into the table, bypassing the store's writer,
    because that is exactly the case the renderer exists for: a database written by
    an older build, or by hand while debugging, still contains what the messages
    contained. `\\x1b[2J` clears a screen and C1 CSI (`\\x9b`) starts a control
    sequence; neither contains whitespace, so a quoting rule keyed on whitespace
    alone prints them raw and lets the filename format the terminal showing it.
    """
    import sqlite3

    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=1, kind="sender_denied")])
    hostile = ["\x1b[2Jevil.pdf", "a\x9bQ", "line\u2028break", "zero\u200bwidth"]
    conn = sqlite3.connect(tmp_path / "state.db")
    for index, value in enumerate(hostile):
        conn.execute("INSERT INTO ingest_events (ts, mailbox_id, uid, kind, filename)"
                     " VALUES ('2026-11-16T00:00:00+00:00', 'mb_7', ?, 'sender_denied',"
                     " ?)", (index + 2, value))
    conn.commit()
    conn.close()
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events"])

    assert main() == 0
    out = capsys.readouterr().out
    assert len(_data_lines(out)) == len(hostile) + 1
    for raw in ("\x1b", "\x9b", "\u2028", "\u200b"):
        assert raw not in out                 # never raw
    for escaped in ("\\u001b", "\\u009b", "\\u2028", "\\u200b"):
        assert escaped in out                 # and visible as what it was


def test_events_json_leaves_no_terminal_control_bytes(monkeypatch, tmp_path, capsys):
    """`--json` is machine output, but machine output is piped into `less` and
    pasted into terminals. json.dumps escapes C0 and leaves C1 and U+2028 raw; the
    escaping stays inside the JSON string, so the document is still valid."""
    import json
    import sqlite3

    _events_env(monkeypatch, tmp_path)
    _seed_events(tmp_path, [dict(mailbox_id="mb_7", uid=1, kind="sender_denied",
                                 filename="R\u00f6ntgen.pdf")])
    conn = sqlite3.connect(tmp_path / "state.db")
    conn.execute("INSERT INTO ingest_events (ts, mailbox_id, uid, kind, filename)"
                 " VALUES ('2026-11-16T00:00:00+00:00', 'mb_7', 2, 'sender_denied',"
                 " 'a\x9bb\u2028')")
    conn.commit()
    conn.close()
    monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--json"])

    assert main() == 0
    out = capsys.readouterr().out
    assert "\x9b" not in out and "\u2028" not in out
    rows = json.loads(out)                     # still parseable
    assert rows[0]["filename"] == "R\u00f6ntgen.pdf"   # readable, not \\u00f6
    assert any(row["filename"] == "a\x9bb\u2028" for row in rows)  # value preserved


def test_check_prints_the_last_deletion_pass(monkeypatch, tmp_path, capsys):
    """`aborted` and `capped` have to reach the command an operator actually runs.

    `check` opens no Papra or Kreuzakt client — that is the point of it — so it cannot run a
    pass to find out what the pass would do. The pass therefore stamps its outcome into the
    store, and this is the half that makes the signal usable: an aborted pass stops delete
    propagation for every bucket until someone notices, and from the ledger alone that is
    indistinguishable from a corpus where nobody deleted anything.
    """
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    from papra_suite import indexing
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    store.migrate()
    store.set_setting(indexing.LAST_DELETION_PASS_SETTING,
                      "aborted: org-a page 0: listing failed: PapraError: 503")
    store.close()
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    out = capsys.readouterr().out
    assert "deletions: aborted: org-a page 0" in out, "the abort reason belongs in check"


def test_check_says_delete_propagation_never_ran(monkeypatch, tmp_path, capsys):
    """A fresh install says so, rather than printing a pass summary that never happened."""
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    assert "deletions: never ran" in capsys.readouterr().out


def _check_run(monkeypatch, tmp_path, capsys, **settings):
    """Run `papra-suite check` over a store whose settings rows the caller scripted."""
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    store.migrate()
    for key, value in settings.items():
        store.set_setting(key, value)
    store.close()
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0
    return capsys.readouterr().out


def test_check_prints_the_buckets_the_last_pass_set_aside(monkeypatch, tmp_path, capsys):
    """A quarantine is exactly the thing `check` is asked about, so it has to be printed.

    Nothing is blocked by a quarantine, which is precisely why it needs a loud surface: while a
    bucket is set aside, nothing about its contents is propagated, and from the ledger that is
    indistinguishable from a bucket that is empty.
    """
    from papra_suite import indexing

    out = _check_run(monkeypatch, tmp_path, capsys, **{
        indexing.LAST_DELETION_PASS_SETTING: "ok marked=0 queued=0 closed=0 restored=0 "
                                             "stale=0 capped=0 quarantined=1 brake_held=0",
        indexing.DELETION_QUARANTINE_SETTING: "org-b",
    })

    assert "set aside: org-b" in out
    assert "not re-read" not in out, "a fresh set-aside list was labelled stale"


def test_check_marks_a_set_aside_list_the_last_pass_could_not_reconfirm(monkeypatch, tmp_path,
                                                                       capsys):
    """The list is rewritten only by a walk that finished, so it can outlive its reason.

    After an abort the row still holds the previous pass's buckets. Printed unqualified it reads
    as a current verdict, which is the same class of staleness the row was rewritten to avoid.
    """
    from papra_suite import indexing

    out = _check_run(monkeypatch, tmp_path, capsys, **{
        indexing.LAST_DELETION_PASS_SETTING: "aborted: org-a page 0: listing failed",
        indexing.DELETION_QUARANTINE_SETTING: "org-b",
    })

    assert "set aside: org-b" in out
    assert "not re-read by the last pass" in out


def test_check_prints_the_marks_counter_the_walk_gate_and_the_probe_queue(monkeypatch, tmp_path,
                                                                         capsys):
    """The two brakes and the two clocks, on the one line the README names for this question."""
    from datetime import UTC, datetime

    from papra_suite import indexing

    now = datetime.now(UTC).isoformat()
    out = _check_run(monkeypatch, tmp_path, capsys, **{
        indexing.LAST_DELETION_PASS_SETTING: "ok marked=0 queued=0 closed=0 restored=0 "
                                             "stale=0 capped=0 quarantined=0 brake_held=2",
        indexing.MARKS_ROLLING_SETTING: f"{now}|34",
        indexing.LISTING_WALK_STAMP_SETTING: now,
        indexing.LIVENESS_PROBE_UNANSWERED_SETTING: f"{now}|11,12,13",
    })

    assert "marks this window: 34" in out, "the counter that can stop the pass is invisible"
    assert indexing.MARKS_ROLLING_SETTING in out, "check must name the row to clear"
    # ...and the subcommand that clears it, because the plan's rule for both operator resets is
    # "subcommands, not SQL": a line that ends at the row name is an invitation to edit a table
    # four writers depend on, and the row name is only there so the sentence is checkable.
    assert "papra-suite ledger --clear-marks" in out, \
        "check names the state but not the command that clears it"
    assert "gated until" in out, "a skipped pass read as a pass that just ran"
    assert "probe re-reads: 3" in out


# --- the oversized line ---------------------------------------------------------------


def _seed_oversized(tmp_path, *, size=157286400, limit=104857600, extra=None):
    """Two documents refused for size, written the way a pass writes them."""
    from papra_suite.oversized import record_oversized_skip
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    store.migrate()
    record_oversized_skip(store, papra_org_id="org_1", document_id="doc-scan",
                          size=size, limit=limit, now="2026-11-19T10:00:00+00:00")
    for doc, doc_size in (extra or []):
        record_oversized_skip(store, papra_org_id="org_1", document_id=doc, size=doc_size,
                              limit=limit, now="2026-11-19T10:00:01+00:00")
    store.close()


def test_check_prints_the_oversized_counts(monkeypatch, tmp_path, capsys):
    """One line with the count, the largest size seen, and the limit in force.

    The wording is the contract: "N oversized seen since <pass>" is what the record knows, because
    it holds what the passes walked. "Your corpus has N oversized documents" would claim a census of
    documents nobody listed — the confident wrong answer, printed by the one command an operator
    trusts. There is no dashboard yet, so this line and the MCP `index_status` field are the two
    places the reason is written down.
    """
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    _seed_oversized(tmp_path, extra=[("doc-scan-2", 209715200)])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    out = capsys.readouterr().out
    assert "oversized: 2 seen since 2026-11-19T10:00:00+00:00" in out
    assert "largest 209715200" in out
    assert "limit in force 104857600" in out
    assert "compress" in out and "papra" in out


def test_check_prints_the_oversized_line_even_with_nothing_to_report(monkeypatch, tmp_path,
                                                                      capsys):
    """The line doubles as "what is the ceiling set to", so an empty record still prints it."""
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    out = capsys.readouterr().out
    assert "oversized: none seen" in out
    assert "104857600" in out


def test_check_says_so_when_the_ceiling_moved_under_the_record(monkeypatch, tmp_path, capsys):
    """Raise the knob and the record still describes the ceiling that refused them.

    Printing "150 MB oversized, ceiling 500 MB" is a contradiction, and an operator who just raised
    `PAPRA_MAX_DOCUMENT_BYTES` needs telling the count is about the old rule and clears on the
    next walk — not sent off to compress a document that now fits.
    """
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("PAPRA_MAX_DOCUMENT_BYTES", "524288000")
    _seed_oversized(tmp_path)
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    out = capsys.readouterr().out
    assert "limit in force 524288000" in out
    assert "refused at 104857600" in out


def test_check_says_which_refusals_the_cap_left_out(monkeypatch, tmp_path, capsys):
    """The count outlives the listing, and the line has to say so rather than imply less."""
    from papra_suite.oversized import OVERSIZED_RECORD_LIMIT

    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    _seed_oversized(tmp_path, extra=[(f"doc-{index}", 200)
                                     for index in range(OVERSIZED_RECORD_LIMIT)])
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 0

    out = capsys.readouterr().out
    assert f"oversized: {OVERSIZED_RECORD_LIMIT + 1} seen since" in out
    assert "50" in out


def _check_env(monkeypatch, tmp_path, *argv):
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check", *argv])


def test_check_refuses_a_store_that_is_not_a_database(monkeypatch, tmp_path, capsys):
    """A sick store is a refusal the operator can read, not a stack trace.

    `check` is the gate this suite is driven through, and the moment its readout matters most is the
    one where the database is hurt. The command used to exit 1 with `sqlite3.DatabaseError` and an
    empty stdout, which is a correct exit code and a useless report: the traceback names a `PRAGMA`,
    and the operator has to work out from it that the file is not the database they thought it was.

    Exit 2 is the contract README states — 0 or 2, and 2 means it cannot run as written — and an
    unopenable store is exactly that. Non-zero either way, so `check && <next>` still stops.
    """
    (tmp_path / "state.db").write_text("definitely not a sqlite database\n")
    _check_env(monkeypatch, tmp_path)

    assert main() == 2

    captured = capsys.readouterr()
    # A `check refused` here means the narrowness itself broke: the sibling test below pins that a
    # `TypeError` from the fact-gathering still propagates.
    assert "check refused" in captured.err, captured.err
    assert "state.db" in captured.err
    assert captured.out == "", "empty stdout on a refusal; a partial report is worse than none"
    assert "Traceback" not in captured.err, "a named refusal, not a stack trace"


def test_check_refuses_a_data_dir_that_is_a_file(monkeypatch, tmp_path, capsys):
    """The same refusal one step earlier: the directory itself cannot be made.

    `mkdir` is inside the guarded step precisely so this OSError is answered in the same words as a
    database error. It also covers the read-only-mount case, which cannot be staged portably here.
    """
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("a file where DATA_DIR points\n")
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(blocker / "sub"))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])

    assert main() == 2

    captured = capsys.readouterr()
    assert "check refused" in captured.err, captured.err
    assert "Traceback" not in captured.err


def test_check_json_on_a_refusal_prints_nothing_and_exits_two(monkeypatch, tmp_path, capsys):
    """The `--json` half of the contract, written down because it was contradicted.

    `check --json` promises one parseable document on stdout. On a store it cannot open there is no
    document to print: the numbers the payload carries are the store's, and synthesising them would
    put invented counts in the machine surface an operator polls. So the payload is empty and the
    refusal is on stderr with exit 2, which is the honest shape of "`check --json | jq` gets nothing
    here", and the sentence in README now says so.
    """
    (tmp_path / "state.db").write_text("definitely not a sqlite database\n")
    _check_env(monkeypatch, tmp_path, "--json")

    assert main() == 2

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "check refused" in captured.err


def test_check_does_not_disguise_a_defect_as_a_refusal(monkeypatch, tmp_path):
    """The catch is narrow on purpose: only a store that will not open is a refusal.

    Without this pin, the tests above would be satisfied by an `except Exception` that also turned a
    programming error into a tidy exit 2 and a one-line message. That is the failure mode this
    contract exists to avoid: a crash in `_check_facts` is a bug to fix, not a configuration to
    correct. A `TypeError` from the fact-gathering must still reach the operator as a traceback.
    """
    import papra_suite.__main__ as entry

    _check_env(monkeypatch, tmp_path)

    def broken(store, config):
        raise TypeError("bad operand")

    monkeypatch.setattr(entry, "_check_facts", broken)

    with pytest.raises(TypeError):
        main()


def test_check_does_not_swallow_a_store_misuse_when_opening(monkeypatch, tmp_path):
    """The opening guard is narrow too — the pin above only proved the second one.

    Written after a mutant showed it: widening the first `except` to `Exception` left the suite
    green, because the sibling test reaches `_check_facts`, which lives in the *later* try block.
    Half the narrowness this contract depends on was untested, and the untested half wraps
    `Store(...)`.

    `ValueError` is the exception the store raises for its own misuse (a closed or wrong-ordered
    database), which is a defect here rather than a refusal, so it has to propagate.
    """
    _check_env(monkeypatch, tmp_path)

    class Misused:
        def __init__(self, db_path):
            raise ValueError("database is closed")

    monkeypatch.setattr(store_module, "Store", Misused)

    with pytest.raises(ValueError):
        main()


async def test_run_serve_refuses_before_store_or_pipeline_even_if_injected(tmp_path, monkeypatch):
    from papra_suite.__main__ import run_serve
    from papra_suite.config import load_config
    from papra_suite.instance_lock import InstanceLockError, instance_lock
    from papra_suite.store import Store

    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.set_setting("legacy_workers", "sentinel")

    def forbidden(*args, **kwargs):
        pytest.fail("refusal must precede Store construction/migration/settings sync and pipeline")

    monkeypatch.setattr("papra_suite.pipeline.serve", forbidden)
    monkeypatch.setattr(store_module, "Store", forbidden)
    try:
        with instance_lock(tmp_path):
            for kwargs in ({}, {"store": store}):
                with pytest.raises(InstanceLockError, match="already serving"):
                    await run_serve(config, **kwargs)
        assert store.get_setting("legacy_workers") == "sentinel"
    finally:
        store.close()


@pytest.mark.parametrize("outcome", ["success", "exception", "cancel"])
async def test_run_serve_holds_lock_through_teardown_and_signal_restore(
    tmp_path, monkeypatch, outcome,
):
    from papra_suite.__main__ import run_serve
    from papra_suite.config import load_config
    from papra_suite.instance_lock import InstanceLockError, instance_lock

    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    entered = asyncio.Event()
    loop = asyncio.get_running_loop()
    remove_signal_handler = loop.remove_signal_handler
    restored = []

    def assert_locked():
        with pytest.raises(InstanceLockError, match="already serving"):
            with instance_lock(tmp_path):
                pytest.fail("released too soon")

    def restore(sig):
        assert_locked()
        restored.append(sig)
        return remove_signal_handler(sig)

    async def serve(config, **kwargs):
        entered.set()
        try:
            if outcome == "cancel":
                await asyncio.Event().wait()
            if outcome == "exception":
                raise ValueError("pipeline failure")
        finally:
            assert_locked()

    monkeypatch.setattr("papra_suite.pipeline.serve", serve)
    monkeypatch.setattr(loop, "remove_signal_handler", restore)
    task = asyncio.create_task(run_serve(config))
    await entered.wait()
    if outcome == "cancel":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    elif outcome == "exception":
        with pytest.raises(ValueError, match="pipeline failure"):
            await task
    else:
        await task
    assert restored
    with instance_lock(tmp_path):
        pass


def test_serve_lock_refusal_exit_two_and_check_allowed(tmp_path, monkeypatch, capsys):
    from papra_suite.instance_lock import instance_lock

    for key, value in {**BASE_ENV, "DATA_DIR": str(tmp_path)}.items():
        monkeypatch.setenv(key, value)
    with instance_lock(tmp_path):
        monkeypatch.setattr(sys, "argv", ["papra-suite", "serve"])
        assert main() == 2
        stderr = capsys.readouterr().err
        assert "already serving" in stderr
        assert "Traceback" not in stderr
        assert not (tmp_path / "state.db").exists()
        monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])
        assert main() == 0
        monkeypatch.setattr(sys, "argv", ["papra-suite", "events", "--json"])
        assert main() == 0
        assert capsys.readouterr().err == ""


def test_serve_lock_filesystem_refusal_exit_two(tmp_path, monkeypatch, capsys):
    for key, value in {**BASE_ENV, "DATA_DIR": str(tmp_path)}.items():
        monkeypatch.setenv(key, value)
    (tmp_path / "serve.lock").mkdir()
    monkeypatch.setattr(sys, "argv", ["papra-suite", "serve"])
    assert main() == 2
    stderr = capsys.readouterr().err
    assert "permissions" in stderr
    assert "already serving" not in stderr
    assert "Traceback" not in stderr
    assert not (tmp_path / "state.db").exists()


def test_preflight_subcommand_is_not_registered(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["papra-suite", "preflight", "--help"])
    with pytest.raises(SystemExit) as excinfo:
        main()
    assert excinfo.value.code == 2
    err = capsys.readouterr().err
    assert "invalid choice: 'preflight'" in err

    monkeypatch.setattr(sys, "argv", ["papra-suite", "model-preflight", "--help"])
    with pytest.raises(SystemExit) as model_exc:
        main()
    assert model_exc.value.code == 0
    assert "model-preflight" in capsys.readouterr().out


def test_check_and_check_json_succeed_without_legacy_llm_vars_when_legacy_workers_false(
        monkeypatch, tmp_path, capsys):
    import json

    for var in ("LLM_BASE_URL", "LLM_API_KEY", "TITLE_MODEL", "OCR_MODEL"):
        monkeypatch.delenv(var, raising=False)
    for key, value in BASE_ENV.items():
        if key not in ("LLM_BASE_URL", "LLM_API_KEY", "TITLE_MODEL", "OCR_MODEL"):
            monkeypatch.setenv(key, value)
    monkeypatch.setenv("PAPRA_LEGACY_WORKERS", "false")
    monkeypatch.setenv("DATA_DIR", str(tmp_path))

    monkeypatch.setattr(sys, "argv", ["papra-suite", "check"])
    assert main() == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    assert "config ok; store migrated" in captured.out
    assert "content writer: none (handover window)" in captured.out

    monkeypatch.setattr(sys, "argv", ["papra-suite", "check", "--json"])
    assert main() == 0
    captured_json = capsys.readouterr()
    assert captured_json.err == ""
    payload = json.loads(captured_json.out)
    assert payload["content_writer"]["legacy_workers"] is False
    assert payload["metadata_writer"]["legacy_workers"] is False
