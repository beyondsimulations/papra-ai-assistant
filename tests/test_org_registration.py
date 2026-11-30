"""Explicit opt-in registration, with real SQLite and metadata-only Papra fakes."""
import argparse
import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from papra_suite.config import load_config
from papra_suite.store import Store
from tests.test_config import BASE_ENV


@pytest.fixture
def ctx(tmp_path):
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    store = Store(tmp_path / "state.db")
    store.migrate()
    yield store, config
    store.close()


@pytest.fixture
def remote(monkeypatch):
    calls = []

    async def listing(self, org_id, **kwargs):
        calls.append((org_id, kwargs))
        return [], 0

    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", listing)
    return calls


def cli(config, *argv):
    from papra_suite.orgs_cli import add_subparser, run_orgs
    parser = argparse.ArgumentParser()
    add_subparser(parser.add_subparsers(dest="command", required=True))
    return run_orgs(config, parser.parse_args(["orgs", "add", *argv]))


async def test_register_repeat_conflict_and_mailbox_onboarding(ctx, remote, monkeypatch):
    from papra_suite.mailbox_ops import onboard_mailbox
    from papra_suite.org_ops import OrganisationRegistrationError, register_organisation
    store, config = ctx
    monkeypatch.setattr("papra_suite.mail.MailboxSession.connect",
                        lambda self: pytest.fail("registration must not use IMAP"))
    oid = await register_organisation(store, config, papra_org_id="remote", name="Org")
    assert store.list_mailboxes() == []
    assert store.get_org(oid).papra_org_id == "remote"
    assert await register_organisation(
        store, config, papra_org_id="remote", name="Org") == oid
    with pytest.raises(OrganisationRegistrationError, match="^organisation_name_conflict$"):
        await register_organisation(store, config, papra_org_id="remote", name="Rename")
    assert remote == [("remote", {"page_size": 1})] * 2
    mid = await onboard_mailbox(store, config, host="imap", port=993, username="user",
                               password="secret", org_id=oid)
    assert store.get_mailbox(mid).org_id == oid
    assert store.get_mailbox(mid).operator_paused
    assert not store.get_mailbox(mid).enabled
    assert store.get_org(oid).name == "Org"


@pytest.mark.parametrize("org_id", ["", " ", ".", "..", "../x", "a/b", "a\\b", "a?b",
                                       "a#b", "%2e", "x\n", "x\x00", "x\u202e"])
@pytest.mark.parametrize("entry", ["org", "mailbox"])
async def test_invalid_ids_before_network_or_writes(ctx, remote, org_id, entry):
    from papra_suite.mailbox_ops import OnboardingError, onboard_mailbox
    from papra_suite.org_ops import register_organisation
    store, config = ctx
    with pytest.raises(OnboardingError, match="^invalid_organisation_id$"):
        if entry == "org":
            await register_organisation(store, config, papra_org_id=org_id, name="Org")
        else:
            await onboard_mailbox(store, config, host="imap", port=993, username="user",
                                   password="secret", papra_org_id=org_id, org_name="Org")
    assert remote == []
    assert store.list_orgs() == store.list_mailboxes() == []


@pytest.mark.parametrize("name", [None, "", " ", "x\n", "x\x00", "x\u202e"])
async def test_unknown_mapping_requires_valid_name(ctx, remote, name):
    from papra_suite.org_ops import OrganisationRegistrationError, register_organisation
    store, config = ctx
    with pytest.raises(OrganisationRegistrationError, match="^organisation_name_required$"):
        await register_organisation(store, config, papra_org_id="remote", name=name)
    assert remote == []
    assert store.list_orgs() == store.list_mailboxes() == []


@pytest.mark.parametrize("response", [None, ({}, 0), (["bad"], 1), ([], -1), ([], True),
                                      ([{}, {}], 2)])
async def test_denied_unknown_or_malformed_listing_has_no_state(ctx, monkeypatch, response):
    from papra_suite.org_ops import OrganisationRegistrationError, register_organisation
    store, config = ctx

    async def listing(*args, **kwargs):
        if response is None:
            raise RuntimeError("unknown or denied remote organisation")
        return response

    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", listing)
    with pytest.raises(OrganisationRegistrationError, match="^organisation_access_failed$"):
        await register_organisation(store, config, papra_org_id="remote", name="Org")
    assert store.list_orgs() == store.list_mailboxes() == []


async def test_database_abort_rolls_back_and_is_fixed_error(ctx, remote):
    from papra_suite.org_ops import OrganisationRegistrationError, register_organisation
    store, config = ctx
    store._conn.execute("CREATE TRIGGER abort_org AFTER INSERT ON orgs "
                        "BEGIN SELECT RAISE(ABORT, 'raw-db-canary'); END")
    store._conn.commit()
    with pytest.raises(OrganisationRegistrationError, match="^organisation_registration_failed$"):
        await register_organisation(store, config, papra_org_id="remote", name="Org")
    assert not store._conn.in_transaction
    assert store.list_orgs() == store.list_mailboxes() == []


@pytest.mark.parametrize("same_name", [False, True])
def test_concurrent_registration_never_silently_overwrites(ctx, monkeypatch, same_name):
    from papra_suite.org_ops import OrganisationRegistrationError, register_organisation
    store, config = ctx
    barrier = Barrier(2)

    async def listing(*args, **kwargs):
        # Both operations resolve an absent mapping before either may insert.
        barrier.wait(timeout=5)
        return [], 0

    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", listing)

    def register(name):
        local = Store(config.data_dir / "state.db")
        try:
            try:
                return asyncio.run(register_organisation(
                    local, config, papra_org_id="remote", name=name))
            except OrganisationRegistrationError as error:
                return str(error)
        finally:
            local.close()

    names = ["First", "First" if same_name else "Second"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(register, names))
    org, = store.list_orgs()
    if same_name:
        assert results == [org.id, org.id]
    else:
        assert sorted(results) == sorted([org.id, "organisation_name_conflict"])
        assert org.name == names[results.index(org.id)]
    assert store.list_mailboxes() == []


async def test_zero_mailboxes_direct_upload_reaches_existing_sweep_durably(ctx, remote):
    from papra_suite.org_ops import register_organisation
    from papra_suite.pipeline import sweep_once
    from tests.test_pipeline import StubPapraListing
    store, config = ctx
    await register_organisation(store, config, papra_org_id="remote", name="Org")
    assert store.list_mailboxes() == []
    papra = StubPapraListing([{"id": "direct-pdf", "name": "direct.pdf",
                               "mimeType": "application/pdf", "originalSize": 20,
                               "originalSha256Hash": "a" * 64}])
    first = await sweep_once(store, papra)
    assert (first.documents_checked, first.documents_enqueued, first.errors) == (1, 1, 0)
    again = await sweep_once(store, papra)
    assert (again.documents_checked, again.documents_enqueued, again.errors) == (1, 0, 0)
    assert papra.downloads == 0
    reopened = Store(config.data_dir / "state.db")
    try:
        assert reopened.list_mailboxes() == []
        assert reopened.ledger_get("remote", "direct-pdf").file_hash == "a" * 64
        job = reopened.claim_next_job("index")
        assert job.document_id == "direct-pdf" and job.papra_org_id == "remote"
        assert reopened.claim_next_job("index") is None
    finally:
        reopened.close()


@pytest.mark.parametrize("json_mode", [False, True])
@pytest.mark.parametrize("denied", [False, True])
def test_cli_allowlist_and_secrets_before_request(ctx, monkeypatch, capsys, json_mode, denied):
    from papra_suite.logging_setup import SECRET_REGISTRY
    store, config = ctx
    monkeypatch.setattr(SECRET_REGISTRY, "_secrets", set())
    oid = store.create_org(papra_org_id="legacy", name="Legacy")
    store.create_mailbox(org_id=oid, host="imap", port=993, username="old",
                         password="legacy-raw-canary")
    secrets = [config.papra_api_key, config.llm_api_key, config.admin_password,
               "legacy-raw-canary"]
    # Put secrets across and beyond the display bound; redact BEFORE truncating.
    name = "prefix " + " ".join(secrets) + "x" * 2000

    async def listing(*args, **kwargs):
        assert all(secret not in SECRET_REGISTRY.redact(secret) for secret in secrets)
        if denied:
            raise RuntimeError(" ".join(secrets))
        return [], 0

    monkeypatch.setattr("papra_suite.papra_client.PapraClient.list_documents", listing)
    assert cli(config, "--papra-org-id", "remote", "--name", name,
               *(["--json"] if json_mode else [])) == (2 if denied else 0)
    output = capsys.readouterr()
    assert not any(secret in output.out + output.err for secret in secrets)
    assert output.err == ""
    if json_mode:
        payload = json.loads(output.out)
        assert set(payload) == ({"error"} if denied else {"org_id", "papra_org_id", "name"})
        if not denied:
            assert len(payload["name"]) <= 500
    assert len(store.list_orgs()) == (1 if denied else 2)
    assert len(store.list_mailboxes()) == 1


def test_main_dispatch_and_config_error(ctx, monkeypatch, capsys):
    import sys

    from papra_suite.__main__ import main
    from papra_suite.config import ConfigError
    _, config = ctx
    monkeypatch.setattr(sys, "argv", ["papra-suite", "orgs", "add", "--papra-org-id",
                                      "remote", "--name", "Org", "--json"])
    monkeypatch.setattr("papra_suite.__main__.load_config", lambda: config)
    seen = []
    monkeypatch.setattr("papra_suite.orgs_cli.run_orgs",
                        lambda conf, args: seen.append((conf, args.papra_org_id)) or 0)
    assert main() == 0
    assert seen == [(config, "remote")]

    def invalid():
        raise ConfigError("config-secret-canary")

    monkeypatch.setattr("papra_suite.__main__.load_config", invalid)
    assert main() == 2
    output = capsys.readouterr()
    assert "config-secret-canary" not in output.out + output.err


async def test_repeat_requires_name_before_network(ctx, remote):
    from papra_suite.org_ops import OrganisationRegistrationError, register_organisation
    store, config = ctx
    oid = store.create_org(papra_org_id="remote", name="Org")
    with pytest.raises(OrganisationRegistrationError, match="^organisation_name_required$"):
        await register_organisation(store, config, papra_org_id="remote", name=None)
    assert remote == []
    assert store.get_org(oid).name == "Org"
    assert store.list_mailboxes() == []


async def test_real_client_only_issues_existing_metadata_get(ctx, monkeypatch):
    import httpx

    from papra_suite.org_ops import register_organisation
    store, config = ctx
    calls = []

    async def request(self, method, path, **kwargs):
        calls.append((method, path, kwargs))
        return httpx.Response(200, json={"documents": [], "documentsCount": 0})

    monkeypatch.setattr("papra_suite.papra_client.PapraClient._request", request)
    await register_organisation(store, config, papra_org_id="remote", name="Org")
    assert calls == [("GET", "/api/organizations/remote/documents", {
        "params": {"pageIndex": 0, "pageSize": 1,
                   "sortField": "createdAt", "sortOrder": "desc"}})]
    assert store.list_mailboxes() == []
    assert store.list_jobs() == []
