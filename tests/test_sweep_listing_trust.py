"""Discovery cursors are retry hints, never destructive listing proof."""
import pytest

from papra_suite import indexing, pipeline
from papra_suite.store import Store


@pytest.fixture
def store(tmp_path):
    value = Store(tmp_path / 'state.db')
    value.migrate()
    value.create_org(papra_org_id='a', name='A')
    yield value
    value.close()


def pdf(doc_id='pdf', **kwargs):
    return {'id': doc_id, 'name': 'document.pdf', 'mimeType': 'application/pdf',
            'originalSha256Hash': 'fixture-hash', **kwargs}


class Listing:
    def __init__(self, pages):
        self.pages = pages
        self.calls = []
        self.downloads = []

    async def list_documents(self, org_id, *, page_index, **kwargs):
        self.calls.append((org_id, page_index))
        value = self.pages[org_id][page_index]
        if isinstance(value, Exception):
            raise value
        return value

    async def download_file(self, org_id, document_id, *, max_bytes):
        self.downloads.append((org_id, document_id, max_bytes))
        raise RuntimeError('CANARY upstream response credentials')


@pytest.mark.parametrize('rows', [None, {}, 'bad', [pdf(), {}], [None],
                                 [pdf('')], [pdf('bad\nid')], [pdf(3)],
                                 [pdf(str(n)) for n in range(51)]])
async def test_bad_page_is_atomic_visible_retry_and_org_isolated(store, rows, monkeypatch, caplog):
    store.create_org(papra_org_id='b', name='B')
    store.set_setting('sweep_offset:a', '2')
    papra = Listing({'a': {2: (rows, 101)}, 'b': {0: ([pdf('good')], 1)}})
    stages = []

    async def reconcile(*args):
        stages.append('reconcile')
        return indexing.DeletionResult()

    async def cleanup(*args):
        stages.append('cleanup')
        return indexing.CleanupResult()

    async def probe(*args):
        stages.append('probe')

    monkeypatch.setattr(indexing, 'reconcile_deletions', reconcile)
    monkeypatch.setattr(indexing, 'run_cleanup', cleanup)
    monkeypatch.setattr(indexing, 'probe_index_liveness', probe)
    result = await pipeline.sweep_once(store, papra, kreuzakt=object())
    assert result.errors == 1
    assert result.incomplete_orgs == 1
    assert result.documents_enqueued == 1
    assert store.get_setting('sweep_offset:a') == '2'
    assert not store.document_seen('a', 'pdf')
    assert store.document_seen('b', 'good')
    assert stages == ['reconcile', 'cleanup', 'probe']
    assert 'incomplete' in caplog.text
    assert 'bad\nid' not in caplog.text


@pytest.mark.parametrize('total', [101, 150])
async def test_contradicted_short_page_retries_current_page(store, total):
    store.set_setting('sweep_offset:a', '1')
    papra = Listing({'a': {1: ([pdf(str(n)) for n in range(50)], total),
                           2: ([], 0)}})
    result = await pipeline.sweep_once(store, papra)
    assert result.errors == result.incomplete_orgs == 1
    assert store.get_setting('sweep_offset:a') == '2'
    assert papra.calls == [('a', 1), ('a', 2)]


async def test_transport_failure_retries_failed_page_without_leaking_body(store, caplog):
    papra = Listing({'a': {0: ([pdf(str(n)) for n in range(50)], 60),
                           1: RuntimeError('CANARY upstream response credentials')}})
    result = await pipeline.sweep_once(store, papra)
    assert result.errors == result.incomplete_orgs == 1
    assert store.get_setting('sweep_offset:a') == '1'
    assert 'CANARY' not in caplog.text
    papra.pages['a'][1] = ([pdf('tail')], 51)
    assert (await pipeline.sweep_once(store, papra)).documents_enqueued == 1
    assert store.get_setting('sweep_offset:a') == '0'


@pytest.mark.parametrize('total', [None, True, -1, '51', 51.0])
async def test_unknown_total_archive_cycle_returns_to_new_prefix(store, monkeypatch, total):
    monkeypatch.setattr(pipeline, 'MAX_SWEEP_PAGES', 1)
    papra = Listing({'a': {0: ([pdf(str(n)) for n in range(50)], total),
                           1: ([pdf('tail')], total)}})
    first = await pipeline.sweep_once(store, papra)
    assert first.incomplete_orgs == first.capped_orgs == 1
    assert store.get_setting('sweep_offset:a') == '1'
    second = await pipeline.sweep_once(store, papra)
    assert second.incomplete_orgs == 1
    assert second.documents_enqueued == 1
    assert store.get_setting('sweep_offset:a') == '0'
    papra.pages['a'][0] = ([pdf('new-prefix')], total)
    third = await pipeline.sweep_once(store, papra)
    assert third.incomplete_orgs == 1
    assert store.document_seen('a', 'new-prefix')


@pytest.mark.parametrize('deleted', [{'isDeleted': True}, {'deletedAt': 'yesterday'}])
async def test_trash_does_not_poison_restored_id(store, deleted):
    papra = Listing({'a': {0: ([pdf(**deleted, originalSize=10**12)], 1)}})
    result = await pipeline.sweep_once(store, papra)
    assert result.trash_skipped == 1
    assert result.documents_enqueued == result.oversized_skipped == 0
    assert not store.document_seen('a', 'pdf')
    assert store.ledger_refs_for_document('pdf') == []
    assert store.list_jobs() == []
    papra.pages['a'][0] = ([pdf()], 1)
    assert (await pipeline.sweep_once(store, papra)).documents_enqueued == 1
    assert (await pipeline.sweep_once(store, papra)).documents_enqueued == 0
    assert papra.downloads == []


@pytest.mark.parametrize('bad', [{'name': 42}, {'mimeType': []},
                                {'originalSize': 'big'}, {'originalSize': True},
                                {'originalSize': -1}])
async def test_malformed_metadata_is_not_permanently_seen(store, bad):
    papra = Listing({'a': {0: ([pdf(**bad)], 1)}})
    result = await pipeline.sweep_once(store, papra)
    assert result.errors == 1
    assert not store.document_seen('a', 'pdf')
    papra.pages['a'][0] = ([pdf()], 1)
    assert (await pipeline.sweep_once(store, papra)).documents_enqueued == 1


@pytest.mark.parametrize('row,expected', [(pdf(), 1),
    (pdf(mimeType='application/octet-stream'), 1),
    (pdf(name='no-extension'), 1),
    (pdf(name='notes.txt', mimeType='text/plain'), 0)])
async def test_pdf_semantics_and_honest_short_completion(store, row, expected):
    store.set_setting('sweep_offset:a', '-10')
    papra = Listing({'a': {0: ([row], 1)}})
    result = await pipeline.sweep_once(store, papra)
    assert result.documents_enqueued == expected
    assert result.incomplete_orgs == result.errors == 0
    assert store.get_setting('sweep_offset:a') == '0'
    assert papra.downloads == []


async def test_unavailable_original_stays_retryable_and_bounded(store, caplog):
    papra = Listing({'a': {0: ([pdf(originalSha256Hash=None)], 1)}})
    result = await pipeline.sweep_once(store, papra, max_document_bytes=1234)
    assert result.errors == 1
    assert not store.document_seen('a', 'pdf')
    assert papra.downloads == [('a', 'pdf', 1234)]
    assert 'CANARY' not in caplog.text


async def test_listing_identifiers_use_central_redaction_and_bounds(store, monkeypatch, caplog):
    from papra_suite import logging_setup

    registry = logging_setup.SecretRegistry()
    registry.add('CANARY-secret')
    monkeypatch.setattr(logging_setup, 'SECRET_REGISTRY', registry)
    row_id = 'CANARY-secret-' + 'x' * 500
    papra = Listing({'a': {0: ([pdf(row_id, originalSha256Hash=None)], 1)}})
    await pipeline.sweep_once(store, papra)
    assert 'CANARY-secret' not in caplog.text
    assert '[REDACTED]' in caplog.text
    assert row_id not in caplog.text


async def test_unknown_discovery_never_authorizes_actual_deletion_walker(store):
    from tests.test_deletion_propagation import FakeIndex

    store.ledger_upsert_reference(papra_org_id='a', papra_document_id='absent',
                                  file_hash='existing-hash')
    store.ledger_set_kreuzakt_id(papra_org_id='a', papra_document_id='absent',
                               kreuzakt_id=7, generation=store.get_generation())
    papra = Listing({'a': {0: ([pdf('visible')], None)}})
    index = FakeIndex()
    try:
        result = await pipeline.sweep_once(store, papra, kreuzakt=index)
    finally:
        await index.aclose()
    assert result.incomplete_orgs == 1
    assert result.deletions_aborted is True
    assert result.deletions_marked == result.cleanup_attempted == 0
    assert store.ledger_get('a', 'absent').deleted_at is None
    assert store.ledger_stats()['cleanup_pending'] == 0


async def test_loop_summary_exposes_incomplete_capped_and_trash(store, monkeypatch, caplog):
    import logging

    calls = []

    async def sweep(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise KeyboardInterrupt()
        return pipeline.SweepResult(incomplete_orgs=1, capped_orgs=2, trash_skipped=3)

    monkeypatch.setattr(pipeline, 'sweep_once', sweep)
    with caplog.at_level(logging.INFO), pytest.raises(KeyboardInterrupt):
        await pipeline._sweep_loop(store, None, interval_s=0)
    assert len(calls) == 2
    assert '1 incomplete orgs, 2 capped orgs, 3 trash skipped' in caplog.text
