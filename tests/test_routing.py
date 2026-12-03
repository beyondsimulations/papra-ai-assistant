"""Tag-based mail routing: normalization, store CRUD/migration, extraction, resolution, poller."""

from __future__ import annotations

import logging
import sqlite3
from email.message import EmailMessage

import pytest

from papra_suite.allowlist import parse_allowlist
from papra_suite.mail import parse_message, poll_mailbox_once
from papra_suite.store import Org, Store
from tests.test_mail_poller import FakeSession, StubClient
from tests.test_store_migrations import build_store_at_version

PDF_BYTES = b"%PDF-1.4 routing test"
ALLOW = parse_allowlist("x.com")


def _build_routing_raw(
    *,
    subject: str = "Invoice",
    to: str | list[str] = "box@example.com",
    delivered_to: list[str] | None = None,
    x_original_to: list[str] | None = None,
    sender: str = "Sender <sender@x.com>",
    message_id: str = "<route-1@x.com>",
    attachments: tuple[tuple[str, bytes, tuple[str, str]], ...] = (
        ("doc.pdf", PDF_BYTES, ("application", "pdf")),
    ),
) -> bytes:
    msg = EmailMessage()
    if isinstance(to, list):
        for value in to:
            msg["To"] = value
    else:
        msg["To"] = to
    for value in delivered_to or []:
        msg["Delivered-To"] = value
    for value in x_original_to or []:
        msg["X-Original-To"] = value
    msg["From"] = sender
    msg["Subject"] = subject
    msg["Message-ID"] = message_id
    for filename, content, mime in attachments:
        msg.add_attachment(content, maintype=mime[0], subtype=mime[1], filename=filename)
    return msg.as_bytes()


# --- 1. Tag normalization & validation --------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("uni", "uni"),
        ("  UNI  ", "uni"),
        ("[Uni]", "uni"),
        ("#Taxes_2026", "taxes_2026"),
        ("+work-1", "work-1"),
        ("a", "a"),
        ("0", "0"),
        ("a" * 32, "a" * 32),
        ("  [Tax-2026_Q1]  ", "tax-2026_q1"),
    ],
)
def test_normalize_routing_tag_valid(raw, expected):
    from papra_suite.store import normalize_routing_tag

    assert normalize_routing_tag(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "   ",
        "[]",
        "#",
        "+",
        "-leading",
        "_leading",
        "a" * 33,
        "has space",
        "has/slash",
        "has.dot",
        "über",
        "##double",
        "++double",
        "[[double]]",
        "[#mixed]",
        "[+mixed]",
        "tag\nnewline",
        None,
        123,
    ],
)
def test_normalize_routing_tag_invalid(raw):
    from papra_suite.store import normalize_routing_tag

    with pytest.raises(ValueError, match="^invalid_routing_tag$"):
        normalize_routing_tag(raw)


# --- 2. Store migration 011, CRUD, cascade ----------------------------------


def test_migration_011_adds_routing_rules_table(tmp_path):
    db_path = tmp_path / "v10.sqlite"
    build_store_at_version(db_path, 10)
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
        org_id = store.create_org(papra_org_id="org_uni", name="University")
        rule = store.add_routing_rule("uni", org_id)
        assert rule.tag == "uni"
        assert rule.org_id == org_id
    finally:
        store.close()


def test_store_routing_rules_crud_and_org_delete_cascade(tmp_path):
    from papra_suite.store import RoutingRule

    store = Store(tmp_path / "state.db")
    store.migrate()
    try:
        org_a = store.create_org(papra_org_id="org_a", name="Org A")
        org_b = store.create_org(papra_org_id="org_b", name="Org B")

        assert store.list_routing_rules() == []

        r_z = store.add_routing_rule("[Zebra]", org_a)
        r_a = store.add_routing_rule("#alpha", org_b)
        r_m = store.add_routing_rule("+middle_1", org_a)

        assert isinstance(r_z, RoutingRule)
        assert r_z.tag == "zebra" and r_z.org_id == org_a and len(r_z.id) == 32
        assert r_z.created_at.endswith("+00:00")

        # Ordered by tag ASC
        listed = store.list_routing_rules()
        assert [r.tag for r in listed] == ["alpha", "middle_1", "zebra"]
        assert listed == [r_a, r_m, r_z]

        # Duplicate tag rejected regardless of decoration/case
        with pytest.raises(ValueError, match="^routing_tag_exists$"):
            store.add_routing_rule("ALPHA", org_a)

        # Unknown org rejected
        with pytest.raises(ValueError, match="^unknown_local_organisation$"):
            store.add_routing_rule("taxes", "nonexistent_org")

        # Invalid tag rejected
        with pytest.raises(ValueError, match="^invalid_routing_tag$"):
            store.add_routing_rule("bad tag!", org_a)

        # Delete existing & missing
        assert store.delete_routing_rule(r_m.id) is True
        assert store.delete_routing_rule(r_m.id) is False
        assert store.delete_routing_rule("does-not-exist") is False
        assert [r.tag for r in store.list_routing_rules()] == ["alpha", "zebra"]

        # Cascade when parent org is deleted
        with store._conn:
            store._conn.execute("DELETE FROM orgs WHERE id = ?", (org_a,))
        assert [r.tag for r in store.list_routing_rules()] == ["alpha"]
    finally:
        store.close()


# --- 3. Tag extraction & resolution -----------------------------------------


def test_extract_message_tags_recipient_headers():
    from papra_suite.routing import extract_message_tags

    tags = extract_message_tags(
        None,
        [
            "Alice <box+Uni@icloud.com>, plain@example.com",
            "box+Taxes_2026@icloud.com",
            "box+uni@icloud.com",  # duplicate, already discovered
            "box+invalid!tag@icloud.com",  # invalid chars -> ignored
            "box+@icloud.com",  # empty sub -> ignored
            "box+a+b@icloud.com",  # contains '+' -> invalid tag -> ignored
            f"box+{'x' * 33}@icloud.com",  # > 32 chars -> ignored
            "not-an-address",
        ],
    )
    assert tags == ["uni", "taxes_2026"]


def test_extract_message_tags_subject_brackets_and_hashtags():
    from papra_suite.routing import extract_message_tags

    assert extract_message_tags("Re: [Uni] Vorlesung #Taxes_2026!", []) == ["uni", "taxes_2026"]
    assert extract_message_tags("#first [second] (#third) [#fourth]", []) == [
        "first",
        "second",
        "third",
        "fourth",
    ]
    assert extract_message_tags("See https://example.com/a#uni and foo#bar and #a#b", []) == []
    assert extract_message_tags(f"[{'a' * 33}] #{'b' * 33}", []) == []
    assert extract_message_tags("Rechnung #uni, bitte prüfen; #work.", []) == ["uni", "work"]
    # Discovery order: recipient headers first, then subject, deduplicated
    assert extract_message_tags("[work] #uni", ["box+uni@icloud.com"]) == ["uni", "work"]


def test_parse_message_extracts_recipient_headers_and_german_subject():
    from papra_suite.routing import extract_message_tags

    raw = _build_routing_raw(
        subject="Prüfungsbescheid über Gebühren [Uni] #Steuer_2026",
        to="Töbias <box+privat@example.com>",
        delivered_to=["archive+uni@example.com"],
        x_original_to=["orig+work@example.com"],
    )
    parsed = parse_message(raw)
    assert len(parsed.recipient_headers) == 3
    tags = extract_message_tags(parsed.subject, parsed.recipient_headers)
    assert tags == ["privat", "uni", "work", "steuer_2026"]


def test_resolve_target_org_cases():
    from papra_suite.routing import resolve_target_org
    from papra_suite.store import RoutingRule

    org_default = Org(id="o_def", papra_org_id="papra_default", name="Default")
    org_uni = Org(id="o_uni", papra_org_id="papra_uni", name="University")
    org_tax = Org(id="o_tax", papra_org_id="papra_tax", name="Taxes")
    orgs_by_id = {o.id: o for o in (org_default, org_uni, org_tax)}
    rules = [
        RoutingRule(id="r1", tag="uni", org_id="o_uni", created_at="2026-01-01T00:00:00+00:00"),
        RoutingRule(id="r2", tag="study", org_id="o_uni", created_at="2026-01-01T00:00:00+00:00"),
        RoutingRule(id="r3", tag="taxes", org_id="o_tax", created_at="2026-01-01T00:00:00+00:00"),
        RoutingRule(id="r4", tag="home", org_id="o_def", created_at="2026-01-01T00:00:00+00:00"),
        RoutingRule(id="r5", tag="ghost", org_id="missing", created_at="2026-01-01T00:00:00+00:00"),
    ]

    # Single match via +alias
    target, tag, ambig = resolve_target_org(
        org_default,
        subject="Semesterbescheinigung",
        recipient_headers=["user+uni@icloud.com"],
        rules=rules,
        orgs_by_id=orgs_by_id,
    )
    assert (target, tag, ambig) == (org_uni, "uni", False)

    # Same-org double match (+uni and [study] both -> org_uni): NOT ambiguous
    target, tag, ambig = resolve_target_org(
        org_default,
        subject="[study] transcript",
        recipient_headers=["user+uni@icloud.com"],
        rules=rules,
        orgs_by_id=orgs_by_id,
    )
    assert (target, tag, ambig) == (org_uni, "uni", False)

    # Multi-org ambiguity (uni + taxes -> 2 distinct orgs): fallback to default, ambiguous=True
    target, tag, ambig = resolve_target_org(
        org_default,
        subject="[taxes] receipt",
        recipient_headers=["user+uni@icloud.com"],
        rules=rules,
        orgs_by_id=orgs_by_id,
    )
    assert (target, tag, ambig) == (org_default, None, True)

    # Multi-org ambiguity including default org (home + uni -> 2 distinct orgs)
    target, tag, ambig = resolve_target_org(
        org_default,
        subject="#home #uni",
        recipient_headers=[],
        rules=rules,
        orgs_by_id=orgs_by_id,
    )
    assert (target, tag, ambig) == (org_default, None, True)

    # Untagged or only unknown/ghost tags -> default, ambiguous=False
    target, tag, ambig = resolve_target_org(
        org_default,
        subject="[unknown] #ghost hello",
        recipient_headers=["user+other@icloud.com"],
        rules=rules,
        orgs_by_id=orgs_by_id,
    )
    assert (target, tag, ambig) == (org_default, None, False)


# --- 4. End-to-end poller integration ---------------------------------------


async def test_poll_routes_to_tagged_orgs_and_falls_back_on_ambiguous_or_untagged(
    tmp_path, monkeypatch, caplog
):
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.set_setting("legacy_workers", "false")
    try:
        def_id = store.create_org(papra_org_id="papra_default", name="Default")
        uni_id = store.create_org(papra_org_id="papra_uni", name="University")
        tax_id = store.create_org(papra_org_id="papra_tax", name="Taxes")
        store.add_routing_rule("uni", uni_id)
        store.add_routing_rule("taxes", tax_id)

        mb_id = store.create_mailbox(
            org_id=def_id,
            host="imap.test",
            port=993,
            username="box@example.com",
            password="secret",
        )
        mailbox = store.get_mailbox(mb_id)
        default_org = store.get_org(def_id)

        raw_plus = _build_routing_raw(
            subject="Bescheinigung",
            to="box+uni@example.com",
            message_id="<m1@x.com>",
            attachments=(("uni.pdf", b"%PDF-uni", ("application", "pdf")),),
        )
        raw_subj = _build_routing_raw(
            subject="Steuererklärung #taxes",
            to="box@example.com",
            message_id="<m2@x.com>",
            attachments=(
                ("tax.pdf", b"%PDF-tax", ("application", "pdf")),
                ("notes.txt", b"not a pdf", ("text", "plain")),
            ),
        )
        raw_ambig = _build_routing_raw(
            subject="[taxes] mixed",
            to="box+uni@example.com",
            message_id="<m3@x.com>",
            attachments=(("ambig.pdf", b"%PDF-ambig", ("application", "pdf")),),
        )
        raw_untagged = _build_routing_raw(
            subject="Plain invoice",
            to="box@example.com",
            message_id="<m4@x.com>",
            attachments=(("plain.pdf", b"%PDF-plain", ("application", "pdf")),),
        )

        session = FakeSession(
            raws=[(1, raw_plus), (2, raw_subj), (3, raw_ambig), (4, raw_untagged)]
        )
        monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
        client = StubClient()

        with caplog.at_level(logging.INFO, logger="papra_suite.mail"):
            result = await poll_mailbox_once(store, client, mailbox, default_org, allowlist=ALLOW)

        assert result.error is None
        assert result.documents_uploaded == 4
        assert result.attachments_skipped == 1
        assert [(org_id, name) for org_id, name, _ in client.uploads] == [
            ("papra_uni", "uni.pdf"),
            ("papra_tax", "tax.pdf"),
            ("papra_default", "ambig.pdf"),
            ("papra_default", "plain.pdf"),
        ]

        # Index jobs and ledger rows land in the routed papra_org_id
        jobs = store.list_jobs(kind="index")
        assert {(j.papra_org_id, j.document_id) for j in jobs} == {
            ("papra_uni", "doc_0"),
            ("papra_tax", "doc_1"),
            ("papra_default", "doc_2"),
            ("papra_default", "doc_3"),
        }
        assert store.ledger_get("papra_uni", "doc_0") is not None
        assert store.ledger_get("papra_tax", "doc_1") is not None
        assert store.ledger_get("papra_default", "doc_2") is not None
        assert store.ledger_get("papra_default", "doc_3") is not None

        # Unsupported attachment event recorded against routed org
        events = store.list_ingest_events(kinds=["attachment_unsupported"])
        assert len(events) == 1
        assert events[0].papra_org_id == "papra_tax"
        assert events[0].filename == "notes.txt"

        # Logs: routed info and ambiguous warning
        assert any(
            rec.levelno == logging.INFO
            and "routed message uid=1 via tag=uni to org=papra_uni" in rec.getMessage()
            for rec in caplog.records
        )
        expected_warn = (
            "message uid=3 matched multiple routing orgs; "
            "falling back to default org=papra_default"
        )
        assert any(
            rec.levelno == logging.WARNING and expected_warn in rec.getMessage()
            for rec in caplog.records
        )
    finally:
        store.close()


async def test_poll_records_upload_failed_event_under_routed_org(tmp_path, monkeypatch):
    store = Store(tmp_path / "state.db")
    store.migrate()
    try:
        def_id = store.create_org(papra_org_id="papra_default", name="Default")
        uni_id = store.create_org(papra_org_id="papra_uni", name="University")
        store.add_routing_rule("uni", uni_id)
        mb_id = store.create_mailbox(
            org_id=def_id, host="imap.test", port=993, username="box@example.com", password="secret"
        )
        raw = _build_routing_raw(
            subject="[uni] broken",
            attachments=(("bad.pdf", PDF_BYTES, ("application", "pdf")),),
        )
        session = FakeSession(raws=[(1, raw)])
        monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session)
        client = StubClient(fail_for={"bad.pdf"})

        result = await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), store.get_org(def_id), allowlist=ALLOW
        )
        assert result.messages_failed == 1
        events = store.list_ingest_events(kinds=["upload_failed"])
        assert len(events) == 1
        assert events[0].papra_org_id == "papra_uni"
    finally:
        store.close()


async def test_poll_fails_cleanly_if_routing_rules_read_errors(tmp_path, monkeypatch):
    store = Store(tmp_path / "state.db")
    store.migrate()
    try:
        def_id = store.create_org(papra_org_id="papra_default", name="Default")
        mb_id = store.create_mailbox(
            org_id=def_id, host="imap.test", port=993, username="box@example.com", password="secret"
        )

        def boom():
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(store, "list_routing_rules", boom)
        connected = []
        monkeypatch.setattr(
            "papra_suite.mail.MailboxSession",
            lambda **kw: connected.append(kw),
        )

        result = await poll_mailbox_once(
            store, StubClient(), store.get_mailbox(mb_id), store.get_org(def_id), allowlist=ALLOW
        )
        assert result.error == "mailbox_preflight_read_failed"
        assert connected == []
    finally:
        store.close()


# --- 5. Review hardening: RFC 2047 spoofing, folding, org-scoped dedup, live reload, FK ---


def test_rfc2047_encoded_display_name_cannot_spoof_recipient_and_benign_parses():
    from papra_suite.routing import extract_message_tags

    # Cross-org spoofing attempt: base64 decodes to "user+taxes@evil.com, Foo".
    # Decoding RFC 2047 before getaddresses() would inject user+taxes@evil.com!
    spoof_raw = (
        b"From: sender@x.com\r\n"
        b"To: =?utf-8?B?dXNlcit0YXhlc0BldmlsLmNvbSwgRm9v?= <box@icloud.com>\r\n"
        b"Subject: Ordinary invoice\r\n"
        b"Message-ID: <spoof@x.com>\r\n"
        b"MIME-Version: 1.0\r\n"
        b"Content-Type: text/plain\r\n\r\nhello\r\n"
    )
    spoof_parsed = parse_message(spoof_raw)
    assert extract_message_tags(spoof_parsed.subject, spoof_parsed.recipient_headers) == []

    # Benign RFC 2047 display name ("M\xc3\xbcller" / "M\"üller") with real +uni recipient
    benign_raw = (
        b"From: sender@x.com\r\n"
        b"To: =?utf-8?B?TSLDvGxsZXI=?= <box+uni@icloud.com>\r\n"
        b"Subject: Bescheid\r\n"
        b"Message-ID: <benign@x.com>\r\n"
        b"MIME-Version: 1.0\r\n"
        b"Content-Type: text/plain\r\n\r\nhello\r\n"
    )
    benign_parsed = parse_message(benign_raw)
    assert extract_message_tags(benign_parsed.subject, benign_parsed.recipient_headers) == ["uni"]

    # RFC 2047 encoded word inside the address itself must be skipped
    assert extract_message_tags(None, ["=?utf-8?Q?user+uni?=@icloud.com"]) == []


def test_rfc2047_q_encoded_display_name_cannot_inject_recipient_tag():
    from papra_suite.routing import extract_message_tags

    raw = (
        b"From: sender@x.com\r\n"
        b"To: =?utf-8?Q?Foo,_user+taxes@evil.com,Bar?= <box@icloud.com>\r\n"
        b"Subject: Ordinary invoice\r\n"
        b"Message-ID: <q-spoof@x.com>\r\n"
        b"MIME-Version: 1.0\r\n"
        b"Content-Type: text/plain\r\n\r\nhello\r\n"
    )

    parsed = parse_message(raw)

    assert extract_message_tags(parsed.subject, parsed.recipient_headers) == []


def test_duplicate_subjects_contribute_all_routing_tags_and_trigger_ambiguity():
    from papra_suite.routing import extract_message_tags, resolve_target_org
    from papra_suite.store import RoutingRule

    raw = (
        b"From: sender@x.com\r\n"
        b"Subject: [uni] first\r\n"
        b"Subject: [taxes] second\r\n"
        b"To: box@icloud.com\r\n"
        b"Message-ID: <duplicate-subject@x.com>\r\n"
        b"MIME-Version: 1.0\r\n"
        b"Content-Type: text/plain\r\n\r\nhello\r\n"
    )
    parsed = parse_message(raw)
    org_default = Org(id="o_def", papra_org_id="papra_default", name="Default")
    org_uni = Org(id="o_uni", papra_org_id="papra_uni", name="University")
    org_tax = Org(id="o_tax", papra_org_id="papra_tax", name="Taxes")
    rules = [
        RoutingRule(id="r1", tag="uni", org_id="o_uni", created_at="2026-01-01T00:00:00+00:00"),
        RoutingRule(id="r2", tag="taxes", org_id="o_tax", created_at="2026-01-01T00:00:00+00:00"),
    ]

    tags = extract_message_tags(parsed.subject, parsed.recipient_headers)
    target, tag, ambiguous = resolve_target_org(
        org_default,
        subject=parsed.subject,
        recipient_headers=parsed.recipient_headers,
        rules=rules,
        orgs_by_id={org.id: org for org in (org_default, org_uni, org_tax)},
    )

    assert tags == ["uni", "taxes"]
    assert (target, tag, ambiguous) == (org_default, None, True)


def test_folded_quoted_display_name_in_recipient_header_extracts_plus_tag():
    from papra_suite.routing import extract_message_tags

    folded_header = '"Department of\r\n Mathematics" <box+uni@icloud.com>'
    raw = (
        b"From: sender@x.com\r\n"
        b'To: "Department of\r\n Mathematics" <box+uni@icloud.com>\r\n'
        b"Subject: Notice\r\n"
        b"Message-ID: <folded@x.com>\r\n"
        b"MIME-Version: 1.0\r\n"
        b"Content-Type: text/plain\r\n\r\nhello\r\n"
    )
    parsed = parse_message(raw)
    assert extract_message_tags(parsed.subject, parsed.recipient_headers) == ["uni"]
    # Direct caller passing an unfolded/folded raw header also succeeds
    assert extract_message_tags(None, [folded_header]) == ["uni"]


def test_resolve_target_org_exact_same_tag_in_header_and_subject():
    from papra_suite.routing import resolve_target_org
    from papra_suite.store import RoutingRule

    org_default = Org(id="o_def", papra_org_id="papra_default", name="Default")
    org_uni = Org(id="o_uni", papra_org_id="papra_uni", name="University")
    orgs_by_id = {org_default.id: org_default, org_uni.id: org_uni}
    rules = [
        RoutingRule(id="r1", tag="uni", org_id="o_uni", created_at="2026-01-01T00:00:00+00:00")
    ]
    target, tag, ambig = resolve_target_org(
        org_default,
        subject="[uni] transcript",
        recipient_headers=["box+uni@icloud.com"],
        rules=rules,
        orgs_by_id=orgs_by_id,
    )
    assert (target, tag, ambig) == (org_uni, "uni", False)


async def test_poll_org_scoped_dedup_allows_multi_alias_and_replay_after_rule_added(
    tmp_path, monkeypatch
):
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.set_setting("legacy_workers", "false")
    try:
        def_id = store.create_org(papra_org_id="papra_default", name="Default")
        uni_id = store.create_org(papra_org_id="papra_uni", name="University")
        tax_id = store.create_org(papra_org_id="papra_tax", name="Taxes")
        store.add_routing_rule("uni", uni_id)
        store.add_routing_rule("taxes", tax_id)

        mb_id = store.create_mailbox(
            org_id=def_id, host="imap.test", port=993, username="box@example.com", password="secret"
        )
        default_org = store.get_org(def_id)

        # A. Multi-alias delivery: identical Message-ID and PDF bytes delivered to +uni and +taxes
        raw_uni = _build_routing_raw(
            subject="Shared receipt",
            to="box+uni@example.com",
            message_id="<shared-1@x.com>",
            attachments=(("receipt.pdf", PDF_BYTES, ("application", "pdf")),),
        )
        raw_tax = _build_routing_raw(
            subject="Shared receipt",
            to="box+taxes@example.com",
            message_id="<shared-1@x.com>",
            attachments=(("receipt.pdf", PDF_BYTES, ("application", "pdf")),),
        )
        session1 = FakeSession(raws=[(1, raw_uni), (2, raw_tax)])
        monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session1)
        client = StubClient()

        res1 = await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), default_org, allowlist=ALLOW
        )
        assert res1.error is None
        assert res1.documents_uploaded == 2
        assert [(org_id, name) for org_id, name, _ in client.uploads] == [
            ("papra_uni", "receipt.pdf"),
            ("papra_tax", "receipt.pdf"),
        ]

        # B. Replay after adding a new routing rule: message arrives BEFORE rule 'work' exists
        # -> goes to papra_default; after adding rule 'work' -> papra_work and replaying cursor,
        # org-scoped dedup must allow delivery to papra_work (and dedup on a subsequent replay).
        work_id = store.create_org(papra_org_id="papra_work", name="Work")
        raw_work = _build_routing_raw(
            subject="[work] contract",
            to="box@example.com",
            message_id="<work-1@x.com>",
            attachments=(("contract.pdf", b"%PDF-work", ("application", "pdf")),),
        )
        session2 = FakeSession(raws=[(3, raw_work)])
        monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session2)
        res2 = await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), default_org, allowlist=ALLOW
        )
        assert res2.documents_uploaded == 1
        assert client.uploads[-1][0] == "papra_default"

        # Now add the rule and rewind cursor to replay uid 3
        store.add_routing_rule("work", work_id)
        store.reset_mailbox_cursor(mb_id, from_uid=2, confirmed=True)
        session3 = FakeSession(raws=[(3, raw_work)])
        monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session3)
        res3 = await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), default_org, allowlist=ALLOW
        )
        assert res3.documents_uploaded == 1
        assert client.uploads[-1][0] == "papra_work"

        # Replaying again with the same rule MUST dedup cleanly (0 new uploads)
        store.reset_mailbox_cursor(mb_id, from_uid=2, confirmed=True)
        session4 = FakeSession(raws=[(3, raw_work)])
        monkeypatch.setattr("papra_suite.mail.MailboxSession", lambda **kw: session4)
        res4 = await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), default_org, allowlist=ALLOW
        )
        assert res4.documents_uploaded == 0
    finally:
        store.close()


async def test_poll_live_reloads_routing_rules_across_polls(tmp_path, monkeypatch):
    store = Store(tmp_path / "state.db")
    store.migrate()
    store.set_setting("legacy_workers", "false")
    try:
        def_id = store.create_org(papra_org_id="papra_default", name="Default")
        uni_id = store.create_org(papra_org_id="papra_uni", name="University")
        mb_id = store.create_mailbox(
            org_id=def_id, host="imap.test", port=993, username="box@example.com", password="secret"
        )
        default_org = store.get_org(def_id)
        client = StubClient()

        # Poll 1: no rule -> default org
        r1 = _build_routing_raw(subject="[uni] one", message_id="<lr1@x.com>")
        monkeypatch.setattr(
            "papra_suite.mail.MailboxSession", lambda **kw: FakeSession(raws=[(1, r1)])
        )
        await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), default_org, allowlist=ALLOW
        )
        assert client.uploads[-1][0] == "papra_default"

        # Poll 2: add rule -> routes to papra_uni
        rule = store.add_routing_rule("uni", uni_id)
        r2 = _build_routing_raw(subject="[uni] two", message_id="<lr2@x.com>")
        monkeypatch.setattr(
            "papra_suite.mail.MailboxSession", lambda **kw: FakeSession(raws=[(2, r2)])
        )
        await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), default_org, allowlist=ALLOW
        )
        assert client.uploads[-1][0] == "papra_uni"

        # Poll 3: delete rule -> back to default org
        assert store.delete_routing_rule(rule.id) is True
        r3 = _build_routing_raw(subject="[uni] three", message_id="<lr3@x.com>")
        monkeypatch.setattr(
            "papra_suite.mail.MailboxSession", lambda **kw: FakeSession(raws=[(3, r3)])
        )
        await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), default_org, allowlist=ALLOW
        )
        assert client.uploads[-1][0] == "papra_default"
    finally:
        store.close()


async def test_poll_routes_legacy_ocr_job_when_legacy_writers_enabled(tmp_path, monkeypatch):
    store = Store(tmp_path / "state.db")
    store.migrate()
    # legacy_workers defaults to enabled (true)
    try:
        def_id = store.create_org(papra_org_id="papra_default", name="Default")
        uni_id = store.create_org(papra_org_id="papra_uni", name="University")
        store.add_routing_rule("uni", uni_id)
        mb_id = store.create_mailbox(
            org_id=def_id, host="imap.test", port=993, username="box@example.com", password="secret"
        )
        raw = _build_routing_raw(
            subject="[uni] legacy",
            attachments=(("legacy.pdf", PDF_BYTES, ("application", "pdf")),),
        )
        monkeypatch.setattr(
            "papra_suite.mail.MailboxSession", lambda **kw: FakeSession(raws=[(1, raw)])
        )
        client = StubClient()

        res = await poll_mailbox_once(
            store, client, store.get_mailbox(mb_id), store.get_org(def_id), allowlist=ALLOW
        )
        assert res.error is None and res.documents_uploaded == 1
        assert client.uploads == [("papra_uni", "legacy.pdf", PDF_BYTES)]
        ocr_jobs = store.list_jobs(kind="ocr")
        assert len(ocr_jobs) == 1
        assert ocr_jobs[0].papra_org_id == "papra_uni"
        assert store.document_seen("papra_uni", "doc_0")
    finally:
        store.close()


def test_add_routing_rule_classifies_fk_integrity_error_vs_unique_and_unexpected(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    try:
        org_id = store.create_org(papra_org_id="papra_1", name="Org 1")

        # Simulate a FK IntegrityError during INSERT (e.g. concurrent org deletion between
        # any check and INSERT) -> must map to unknown_local_organisation, NOT routing_tag_exists.
        class _FKProxy:
            def __init__(self, real_conn):
                self._real = real_conn

            def execute(self, sql, params=()):
                if sql.startswith("INSERT INTO routing_rules"):
                    err = sqlite3.IntegrityError("FOREIGN KEY constraint failed")
                    err.sqlite_errorcode = getattr(sqlite3, "SQLITE_CONSTRAINT_FOREIGNKEY", 787)
                    raise err
                return self._real.execute(sql, params)

            def __getattr__(self, name):
                return getattr(self._real, name)

        real_conn = store._conn
        store._conn = _FKProxy(real_conn)
        try:
            with pytest.raises(ValueError, match="^unknown_local_organisation$"):
                store.add_routing_rule("uni", org_id)
        finally:
            store._conn = real_conn

        # Unexpected IntegrityError (e.g. NOT NULL) must be re-raised, not misclassified
        class _NotNullProxy:
            def __init__(self, real_conn):
                self._real = real_conn

            def execute(self, sql, params=()):
                if sql.startswith("INSERT INTO routing_rules"):
                    err = sqlite3.IntegrityError("NOT NULL constraint failed: routing_rules.id")
                    err.sqlite_errorcode = getattr(sqlite3, "SQLITE_CONSTRAINT_NOTNULL", 1299)
                    raise err
                return self._real.execute(sql, params)

            def __getattr__(self, name):
                return getattr(self._real, name)

        store._conn = _NotNullProxy(real_conn)
        try:
            with pytest.raises(sqlite3.IntegrityError, match="NOT NULL"):
                store.add_routing_rule("uni", org_id)
        finally:
            store._conn = real_conn
    finally:
        store.close()
