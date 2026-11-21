"""`papra-suite check --json`: the same readout, for a script instead of an eye.

The reason this command exists is the corpus backfill. Extraction on the operator's hardware costs
two to three minutes a page, so a full pass is a multi-day job, and "how far along is it?" becomes a
question worth asking on a timer rather than by hand. A terminal line answers it; a shell that wants
to graph it has to parse that line, and parsing prose is how a monitoring script ends up reading a
number out of the wrong clause the day somebody rewords a sentence.

What these tests are therefore built to protect is not the JSON's shape but the *agreement* between
the two renderings of one read: nearly every assertion here builds the expected text line out of the
JSON payload and requires that exact text in the human output. If a future change computes a number
twice and gets it wrong once, that is what fails.
"""
import json
import sys

from tests.test_config import BASE_ENV
from tests.test_main import _seed_index_corpus, _seed_oversized


def _run(monkeypatch, tmp_path, capsys, *extra):
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["papra-suite", "check", *extra])
    from papra_suite.__main__ import main

    code = main()
    return code, capsys.readouterr().out


def _seed_events(tmp_path):
    """Three refusals, two kinds, so `by_kind` has more than one shape to get wrong."""
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    try:
        store.migrate()
        for uid in (7, 8):
            store.record_ingest_event(mailbox_id="mb_1", uid=uid, kind="upload_failed",
                                      papra_org_id="org_1", filename="scan.pdf",
                                      sender="a@x.com", detail="papra said no")
        store.record_ingest_event(mailbox_id="mb_1", uid=9, kind="sender_malformed",
                                  sender="Not a header <",
                                  detail="unparseable From")
    finally:
        store.close()


def _seed_deletion_stamp(tmp_path, stamp="ok 2026-11-19T10:00:00+00:00 walked 4 buckets"):
    """The last delete pass's own verdict, which is a settings row `check` only reads."""
    from papra_suite import indexing
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    try:
        store.migrate()
        store.set_setting(indexing.LAST_DELETION_PASS_SETTING, stamp)
    finally:
        store.close()


def _seed_listener(tmp_path):
    """One live credential and a listener the config would start, so the mcp group has state.

    With the listener off and no tokens, the payload is `{"state": "disabled", 0, 0}` and a payload
    built from anything else that also says "disabled, 0, 0" passes — which is a mutant, not a
    feature. Enabled, with a token, every field in the group has a different value to be wrong
    about.
    """
    from papra_suite import indexing
    from papra_suite.mcp_tokens import mint_token
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    try:
        store.migrate()
        store.set_setting("mcp_server_enabled", "1")
        store.set_setting(indexing.LAST_DELETION_PASS_SETTING,
                          "ok 2026-11-19T10:00:00+00:00 walked 4 buckets")
        mint_token(store, label="hermes", org_ids=["org_1"])
    finally:
        store.close()


def test_check_json_is_one_document_and_no_prose(monkeypatch, tmp_path, capsys):
    """stdout is exactly one JSON value: a pipe to `jq` must not need `tail -1`.

    A header line here would be harmless to a human and would break every script written against
    it, so the assertion is that the whole of stdout parses.
    """
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    payload = json.loads(out)
    assert isinstance(payload, dict)
    # The keys are the contract a script codes against; a rename is a breaking change and this
    # assertion is what makes it a decision rather than a side effect.
    assert set(payload) == {
        "data_dir", "max_document_bytes", "senders", "events", "index", "index_unavailable",
        "deletions", "oversized", "content_writer", "metadata_writer", "content_shrink",
        "index_target", "mcp"}


def test_check_json_still_migrates_and_reports_the_data_dir(monkeypatch, tmp_path, capsys):
    """`--json` is the same command, not a lighter one: it migrates, and says where."""
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    payload = json.loads(out)
    assert payload["data_dir"] == str(tmp_path)
    assert (tmp_path / "state.db").exists()
    assert payload["max_document_bytes"] == 104857600


def test_the_json_index_counts_and_the_text_line_agree(monkeypatch, tmp_path, capsys):
    """One read, two renderings — asserted by rebuilding the sentence out of the payload.

    The fixture is the seeded three-document corpus, whose counts are not all distinct, which is
    exactly why this test reconstructs the whole line from the payload rather than spot-checking a
    field: a payload that swapped `indexed_current` for `repairs_24h` (both 2 here) would still
    print a line that disagrees with the payload in ordering, and this catches it.
    """
    _seed_index_corpus(tmp_path)

    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")
    assert code == 0
    stats = json.loads(out)["index"]

    assert stats == {
        "references": 3, "indexed_current": 2, "stale": 1, "unledgered": 0, "delivered": 1,
        "extraction_empty": 1, "delivery_blocked": 0, "protected_name": 2, "protected_date": 1,
        "protected_notes": 1, "repairs_24h": 2, "cleanup_pending": 2, "cleanup_failed": 1,
        "cleanup_skipped": 0}
    assert (f"index: {stats['references']} refs, {stats['indexed_current']} current, "
            f"{stats['stale']} stale, {stats['unledgered']} unledgered, "
            f"{stats['delivered']} delivered, {stats['extraction_empty']} extraction-empty, "
            f"{stats['delivery_blocked']} delivery-blocked, "
            f"protected_name={stats['protected_name']} "
            f"protected_date={stats['protected_date']} "
            f"protected_notes={stats['protected_notes']}, "
            f"{stats['repairs_24h']} repairs(24h), {stats['cleanup_pending']} "
            f"cleanup-pending (failed {stats['cleanup_failed']}, "
            f"skipped {stats['cleanup_skipped']})") in text


def _seed_settings(tmp_path, **settings):
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    try:
        store.migrate()
        for key, value in settings.items():
            store.set_setting(key, value)
    finally:
        store.close()


def test_a_listener_that_cannot_start_is_exit_two(monkeypatch, tmp_path, capsys):
    """`enabled but refused` is a configuration error, and the exit code has to say so.

    Measured before this test existed: the line reads `mcp: enabled but refused: refusing to bind
    0.0.0.0:8765: …` and `check` returns 0. A deploy driven by `papra-suite check && …`, which is
    how this suite is operated over ssh, therefore reports success and then sits with a container
    that will not come up. `check` already exits 2 for the two-writer configuration and for an
    unparseable `PAPRA_MCP_URL`; a listener the operator asked for and the code will not build is
    the same class of fact, said more quietly.
    """
    _seed_settings(tmp_path, mcp_server_enabled="1")
    monkeypatch.setenv("PAPRA_MCP_HOST", "0.0.0.0")
    monkeypatch.setenv("PAPRA_MCP_URL", "https://x.ts.net")

    code, text = _run(monkeypatch, tmp_path, capsys)

    assert "enabled but refused" in text, text
    assert code == 2, "a refused listener printed its refusal and reported success"

    code_json, out = _run(monkeypatch, tmp_path, capsys, "--json")
    assert code_json == 2, "the machine surface must fail the same way the terminal does"
    assert json.loads(out)["mcp"]["state"] == "refused"


def test_enabled_without_a_public_url_is_exit_two(monkeypatch, tmp_path, capsys):
    """The other half of the refusal, and the one an operator reaches for by accident.

    The non-loopback case above needs a deliberate permission row. This one is a single `papra-suite
    mcp --enable` on a box where the tailscale measurement (runbook Step 0b) has not been done yet,
    which is exactly what an operator doing the steps out of order produces. It is refused because
    the Host and Origin allow-lists are built from the public URL, so with no URL the listener
    cannot tell which requests are addressed to it. Exit 0 here would report a listener that is
    coming.
    """
    _seed_settings(tmp_path, mcp_server_enabled="1")

    code, text = _run(monkeypatch, tmp_path, capsys)

    assert "enabled but refused" in text, text
    assert code == 2, text


def test_a_disabled_listener_is_still_exit_zero(monkeypatch, tmp_path, capsys):
    """The counterpart: "nothing listens" is a supported state and the default one.

    Without this the previous test could be satisfied by failing `check` on anything mentioning the
    listener, which would break every deployment that does not run one.
    """
    code, text = _run(monkeypatch, tmp_path, capsys)

    assert "mcp: disabled" in text
    assert code == 0


def test_a_listener_that_can_start_is_exit_zero(monkeypatch, tmp_path, capsys):
    _seed_settings(tmp_path, mcp_server_enabled="1")
    monkeypatch.setenv("PAPRA_MCP_URL", "https://x.ts.net")

    code, text = _run(monkeypatch, tmp_path, capsys)

    assert "mcp: enabled on 127.0.0.1" in text
    assert code == 0


def test_the_index_target_is_reported_and_says_whether_it_was_named(monkeypatch, tmp_path,
                                                                    capsys):
    """Which index this build would talk to, and whether the operator is the one who said so.

    `PAPRA_KREUZAKT_URL` unset does not mean "no index": the parser falls back to the container
    address and there is no no-index mode. So the value alone is not the truth — a readout printing
    `http://kreuzakt:3000` cannot be told apart from one where that
    address was typed on purpose, and
    that difference is the difference between "the index is on the
    suite network" and "I pointed this
    build at something".

    Printing it is not a reachability claim, and the line says it is not: `check` opens no Kreuzakt
    client, which is the property runbook A.1b documents and which this keeps.
    """
    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    assert "index target: http://kreuzakt:3000 (default)" in text
    assert "not contacted by this command" in text
    group = json.loads(out)["index_target"]
    assert group["base_url"] == "http://kreuzakt:3000"
    assert group["from_env"] is False
    assert group["contacted"] is False


def test_an_index_target_the_operator_named_says_so(monkeypatch, tmp_path, capsys):
    """The other half: naming it must be visible, not silently identical to the fallback."""
    monkeypatch.setenv("PAPRA_KREUZAKT_URL", "http://127.0.0.1:12400")
    _, text = _run(monkeypatch, tmp_path, capsys)
    _code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert "index target: http://127.0.0.1:12400 (PAPRA_KREUZAKT_URL)" in text
    assert json.loads(out)["index_target"]["from_env"] is True


def test_the_shrink_gate_is_reported_in_both_renderings(monkeypatch, tmp_path, capsys):
    """The mode in force is printed even when it has refused nothing.

    During a handover the question is "what would this build do to my text if it ran now", and a
    readout that only speaks up after a refusal cannot answer it. One read, two renderings, like
    every other group here: the line and the payload must not be able to disagree about the mode.
    """
    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    assert "content shrink: policy=refuse ratio=0.5 refused=0" in text
    assert json.loads(out)["content_shrink"] == {"policy": "refuse", "ratio": 0.5,
                                                 "refusals": 0, "last": None}


def test_a_refusal_is_reported_with_the_document_it_concerned(monkeypatch, tmp_path, capsys):
    """A count without a document is a statistic; the operator needs somewhere to look.

    The last refusal carries the identity and both lengths because the counter is corpus-wide on
    purpose — the refusal is not the reference's fault, so it is not charged to the row — and
    without this suffix `refused=412` sends an operator to the database with no starting point.
    """
    from papra_suite.store import Store

    store = Store(tmp_path / "state.db")
    try:
        store.migrate()
        for _ in range(3):
            store.record_shrink_refusal(papra_org_id="org_1", papra_document_id="doc-1",
                                        held_chars=5600, new_chars=560, policy="refuse")
        store.set_setting("content_shrink_policy", "fill_only")
        store.set_setting("content_shrink_ratio", "0.8")
    finally:
        store.close()

    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    assert "content shrink: policy=fill_only ratio=0.8 refused=3 last=org_1/doc-1 " \
           "(5600->560 chars)" in text
    payload = json.loads(out)["content_shrink"]
    assert payload["refusals"] == 3
    assert payload["policy"] == "fill_only" and payload["ratio"] == 0.8
    assert payload["last"]["papra_document_id"] == "doc-1"


def test_the_json_counts_agree_with_the_store_itself(monkeypatch, tmp_path, capsys):
    """The payload is `ledger_stats()`, not a second query that can grow a different opinion."""
    from papra_suite.store import Store

    _seed_index_corpus(tmp_path)
    store = Store(tmp_path / "state.db")
    try:
        direct = store.ledger_stats()
    finally:
        store.close()

    _, _ = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    assert json.loads(out)["index"] == direct


def test_the_json_oversized_and_writer_and_mcp_fields_agree_with_the_text(
        monkeypatch, tmp_path, capsys):
    """Every remaining group, tied to its line the same way.

    The oversized record is deliberately seeded with a ceiling *different* from the one in force:
    with both at 104857600, printing the record's ceiling where the current one belongs is
    undetectable, and that swap is exactly the kind of mistake this test exists to catch. The
    content flag is turned on for the same reason: with both writer flags off, the two writer lines
    are the
    same sentence, and a payload that swapped the two groups would agree with the terminal forever.
    """
    monkeypatch.setenv("PAPRA_INDEX_CONTENT_DELIVERY", "true")
    # Delivery without turning the legacy worker off is the two-writer arrangement, and `check`
    # refuses it at the door — so the discriminating configuration is delivery on, legacy off.
    monkeypatch.setenv("PAPRA_LEGACY_WORKERS", "false")
    _seed_index_corpus(tmp_path)
    _seed_oversized(tmp_path, limit=524288000, extra=[("doc-scan-2", 209715200)])
    _seed_deletion_stamp(tmp_path)

    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")
    assert code == 0
    payload = json.loads(out)

    over = payload["oversized"]
    assert over["count"] == 2 and over["largest"] == 209715200
    assert over["limit"] == 524288000 and over["limit_in_force"] == 104857600
    assert f"oversized: {over['count']} seen since {over['since']}" in text
    assert f"largest {over['largest']} bytes" in text
    assert f"limit in force {over['limit_in_force']}" in text
    assert f"refused at {over['limit']}" in text

    assert payload["deletions"]["stamp"] == "ok 2026-11-19T10:00:00+00:00 walked 4 buckets"
    assert f"deletions: {payload['deletions']['stamp']}" in text

    assert payload["senders"]["describe"] in text
    assert f"senders: {payload['senders']['describe']}" in text
    assert f"content writer: {payload['content_writer']['state']}" in text
    assert f"metadata writer: {payload['metadata_writer']['state']}" in text
    assert payload["content_writer"]["delivery"] is True
    assert payload["metadata_writer"]["delivery"] is False
    assert payload["content_writer"]["legacy_workers"] is False
    # The two states must be different words, or the assertion above cannot tell the groups apart.
    assert payload["content_writer"]["state"] != payload["metadata_writer"]["state"]


def test_the_json_mcp_group_agrees_with_the_line_when_the_listener_is_on(
        monkeypatch, tmp_path, capsys):
    """The enabled branch, which the disabled store in every other test cannot reach.

    `mcp: disabled` is what a fresh install prints, so a payload that reported the listener's state
    from thin air would agree with the line in that one case forever. Enabled, with one credential
    and a resolved bind, each field has to come from the store: state, both counts, and the bind the
    line prints.
    """
    monkeypatch.setenv("PAPRA_MCP_URL", "https://papra-mcp.ts.net")
    _seed_listener(tmp_path)

    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")
    assert code == 0
    mcp = json.loads(out)["mcp"]

    assert mcp["state"] == "enabled"
    assert mcp["tokens_active"] == 1 and mcp["tokens_revoked"] == 0
    assert mcp["bind"] == "127.0.0.1:8765"
    assert mcp["bind_host"] == "127.0.0.1" and mcp["bind_port"] == 8765
    assert f"mcp: enabled on {mcp['bind']}" in text
    assert f"{mcp['tokens_active']} active, {mcp['tokens_revoked']} revoked" in text
    # The label is not in the payload: `check` output gets pasted into issues, and a label names a
    # device. `mcp-token --list` is the command for names.
    assert "hermes" not in out


def test_the_events_group_names_kinds_and_counts_the_line_does(monkeypatch, tmp_path, capsys):
    """An empty table is `none` in the line and `{}` in the payload — then a populated one is both.

    The empty case alone would let a payload that dropped every count pass, so the seeded case is
    the one that matters: each kind and each count has to appear in the line the operator reads.
    """
    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    assert json.loads(out)["events"] == {"window_hours": 24, "by_kind": {}}
    assert "events (last 24h): none" in text

    _seed_events(tmp_path)
    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    events = json.loads(out)["events"]
    assert events["by_kind"] == {"upload_failed": 2, "sender_malformed": 1}
    assert "events (last 24h): sender_malformed=1, upload_failed=2" in text
    # `--json` must not invent a window the line does not claim: the line says 24 hours, the
    # payload says 24, and a script that assumed a day is not reading a different horizon.
    assert events["window_hours"] == 24


def test_check_json_reports_a_corrupt_generation_as_null_and_still_exits_zero(
        monkeypatch, tmp_path, capsys):
    """The `index: unavailable` case, which is the one case a script must not have to string-match.

    A corrupt `index_generation` means no generation is current, so every generation-scoped count
    would be a guess; the store refuses to produce one, and `check` says so and stays at exit 0. In
    JSON that refusal is `index: null` plus the reason — because a payload that reported all-zero
    counts here would tell a watching script the corpus had been emptied.
    """
    from papra_suite.store import Store

    _seed_index_corpus(tmp_path)
    store = Store(tmp_path / "state.db")
    try:
        store.set_setting("index_generation", "rebuild-2026-11-17")
    finally:
        store.close()

    _, text = _run(monkeypatch, tmp_path, capsys)
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    payload = json.loads(out)
    assert payload["index"] is None
    assert "index_generation" in payload["index_unavailable"]
    assert "index: unavailable" in text
    # The other lines still render: one unreadable group must not cost the operator the readout
    # they came for, in either format.
    assert payload["oversized"]["count"] == 0
    assert payload["mcp"]["state"] == "disabled"


def test_check_json_carries_no_credential_material(monkeypatch, tmp_path, capsys):
    """`--json` is the output that gets piped into a file, a log, or an agent's context.

    `check` loads the whole config, so it *holds* the Papra key, the LLM key and the admin password.
    Holding them is fine; printing them would send a corpus key into whatever collects the script's
    output, and the whole point of `--json` is that the output travels further than a terminal line.
    The canaries are the values `BASE_ENV` already uses, so this fails if a field is ever added that
    dumps config verbatim.
    """
    code, out = _run(monkeypatch, tmp_path, capsys, "--json")

    assert code == 0
    for secret in (BASE_ENV["PAPRA_API_KEY"], BASE_ENV["LLM_API_KEY"],
                   BASE_ENV["ADMIN_PASSWORD"]):
        assert secret not in out
    assert "api_key" not in out and "password" not in out


def test_check_text_output_is_unchanged_by_the_flag(monkeypatch, tmp_path, capsys):
    """The human lines are what gets pasted into bug reports; `--json` adds a mode, not a reword."""
    _seed_index_corpus(tmp_path)
    _, text = _run(monkeypatch, tmp_path, capsys)

    assert "config ok; store migrated" in text
    assert "index: 3 refs, 2 current" in text
    assert "oversized: none seen" in text
    assert "content writer:" in text and "metadata writer:" in text
    assert "{" not in text


def _readme_json_samples():
    """Every fenced ```json block in README, parsed. The README is documentation and a promise."""
    import pathlib
    import re

    readme = pathlib.Path(__file__).resolve().parent.parent / "README.md"
    blocks = re.findall(r"```json\n(.*?)\n```", readme.read_text(), re.S)
    parsed = []
    for block in blocks:
        try:
            parsed.append(json.loads(block))
        except json.JSONDecodeError as error:
            # A sample that does not parse is a wrong sample, not a documentation quibble.
            raise AssertionError(f"README ships a json block that does not parse: {error}") \
                from error
    return parsed


def test_the_readme_json_sample_carries_every_group_the_command_emits(monkeypatch, tmp_path):
    """The documented payload and the real payload must name the same groups.

    README says "Every number in it is the number the text lines print", and a test in this file
    enforces that for the terminal. The sample itself had no such pin: `content_shrink` and
    `index_target` were both missing from it while README sent operators to read `content_shrink` in
    `--json`, so a script written against the documented document was missing two of the thirteen
    groups. That is the same defect class as a prose claim the code cannot honour, and a comparison
    fixes it rather than another re-reading of the sentence.
    """
    import papra_suite.__main__ as entry
    from papra_suite.config import load_config
    from papra_suite.store import Store

    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))

    sample = [d for d in _readme_json_samples() if "data_dir" in d]
    assert len(sample) == 1, f"expected exactly one check payload sample, found {len(sample)}"

    config = load_config()
    store = Store(config.data_dir / "state.db")
    try:
        store.migrate()
        facts = entry._check_facts(store, config)
    finally:
        store.close()

    missing = sorted(set(facts) - set(sample[0]))
    extra = sorted(set(sample[0]) - set(facts))
    assert not missing, f"README's sample omits: {missing}"
    assert not extra, f"README's sample documents groups that no longer exist: {extra}"


def test_a_missing_group_is_a_bug_not_a_pass(monkeypatch, tmp_path):
    """`_check_exit_code` indexes its groups, so a rename cannot report success.

    This is the gate: `papra-suite check && restart` runs over ssh, and the whole reason a refused
    listener exits 2 is that a status of 0 here is taken as permission to start a container. Reading
    `facts.get("mcp")` made that permission the DEFAULT — rename the group, or build the facts dict
    from another code path, and the refused listener is green again with the line still printing
    `refused` above it.
    """
    import pytest

    import papra_suite.__main__ as entry

    facts = {"mcp": {"state": "refused", "reason": "no public url"}}
    assert entry._check_exit_code(facts) == 2
    del facts["mcp"]
    with pytest.raises(KeyError):
        entry._check_exit_code(facts)


def test_the_index_target_reports_the_config_field_rather_than_a_default(monkeypatch, tmp_path):
    """`from_env` has no fallback, because the fallback is the misreading this group prevents.

    `kreuzakt_url_from_env` is a required dataclass field, so `getattr(config, ..., False)` could
    only have fired on a rename — and then `check` would print `(default)` beside a URL the operator
    did set, which is the one sentence this readout exists to make impossible.
    """
    import types

    import pytest

    import papra_suite.__main__ as entry
    from papra_suite.config import load_config

    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("PAPRA_KREUZAKT_URL", "http://kreuzakt:3000")
    config = load_config()

    assert entry._index_target_facts(config)["from_env"] is True

    stripped = types.SimpleNamespace(kreuzakt_base_url=config.kreuzakt_base_url)
    with pytest.raises(AttributeError):
        entry._index_target_facts(stripped)


def test_a_hand_edited_shrink_row_with_no_org_is_printed_not_raised():
    """The group that reports on hand-edited settings rows must survive one it cannot read.

    `content shrink:` is rendered from `settings`, which README documents as an interface an
    operator may edit. The sentence printed the org and the document id while guarding only the
    id, so a row with an id and no org raised KeyError — and `check` is the command meant to
    tell the operator the row is odd.
    """
    import papra_suite.__main__ as entry

    group = {"policy": "refuse", "ratio": 0.5, "refusals": 1,
             "last": {"papra_document_id": "doc-1", "held_chars": 900, "new_chars": 10}}
    line = entry._content_shrink_line(group)
    assert "refused=1" in line
    assert "last=" not in line, "the tail was printed from a row with no org to name"

    whole = {"policy": "refuse", "ratio": 0.5, "refusals": 1,
             "last": {"papra_document_id": "doc-1", "papra_org_id": "org-a",
                      "held_chars": 900, "new_chars": 10}}
    assert "last=org-a/doc-1" in entry._content_shrink_line(whole)
