"""Submission policy and durable outage deferral, without model network traffic."""
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from papra_suite.kreuzakt_client import KreuzaktClient
from papra_suite.store import Store

APPROVED = 'https://omlx.snowy-byzantine.ts.net'
HEALTH = {'status': 'ok', 'openai_base_url': APPROVED + '/v1',
          'ocr_base_url': APPROVED + '/v1'}


@pytest.mark.parametrize('operation', ['upload', 'retry'])
async def test_each_submission_checks_both_origins_fresh(operation):
    from papra_suite.model_policy import ModelPolicyRefusal

    calls = []
    health = dict(HEALTH)

    def transport(request):
        calls.append((request.method, request.url.path, request.content))
        if request.url.path == '/api/health':
            assert request.method == 'GET' and not request.content
            assert 'authorization' not in request.headers
            return httpx.Response(200, json=health)
        return httpx.Response(200, json={'files': [{'relativePath': 'a.pdf'}]})

    async with KreuzaktClient('http://fake', transport=httpx.MockTransport(transport)) as client:
        async def submit():
            if operation == 'upload':
                await client.upload('a.pdf', b'secret-document')
            else:
                await client.retry_queue(1)
        await submit()
        assert [method for method, _, _ in calls] == ['GET', 'POST']
        for key in ('openai_base_url', 'ocr_base_url'):
            health.update(HEALTH)
            health[key] = 'https://secret-key@unsafe.invalid/v1'
            with pytest.raises(ModelPolicyRefusal, match='reported_model_origin_unapproved'):
                await submit()
        assert [method for method, _, _ in calls] == ['GET', 'POST', 'GET', 'GET']
        assert all(not body for method, _, body in calls if method == 'GET')


@pytest.fixture
def store(tmp_path):
    with_store = Store(tmp_path / 'state.db')
    with_store.migrate()
    yield with_store
    with_store.close()


def claimed(store):
    identity = store.enqueue_job(kind='index', papra_org_id='org', document_id='doc',
                                 content_hash='hash', payload={'keep': 'identity'})
    return store.claim_next_job('index'), identity


def test_defer_preserves_attempts_identity_and_future_claim_boundary(store, monkeypatch):
    import papra_suite.store as module

    now = datetime(2030, 1, 1, tzinfo=UTC)
    monkeypatch.setattr(module, '_now', lambda: now.isoformat())
    job, identity = claimed(store)
    for _ in range(10):
        store.defer_job(job, 'health_unavailable')
        row = store.get_job(identity)
        assert row.status == 'pending' and row.attempts == 0
        assert row.payload == job.payload and row.content_hash == job.content_hash
        assert row.next_attempt_at == (now + timedelta(seconds=30)).isoformat()
        assert store.claim_next_job('index') is None
        now += timedelta(seconds=30)
        job = store.claim_next_job('index')
        assert job.id == identity
    store.mark_job_done(identity)
    with pytest.raises(ValueError):
        store.defer_job(job, 'health_unavailable')
    assert store.get_job(identity).status == 'done'


def test_defer_rejects_stale_claim_and_rolls_back_abort(store):
    import sqlite3

    job, identity = claimed(store)
    store._conn.execute('CREATE TRIGGER abort_defer BEFORE UPDATE ON jobs '
                        "WHEN NEW.status = 'pending' BEGIN SELECT RAISE(ABORT, 'no'); END")
    with pytest.raises(sqlite3.IntegrityError):
        store.defer_job(job, 'health_unavailable')
    assert store.get_job(identity) == job
    store._conn.execute('DROP TRIGGER abort_defer')
    store._conn.execute("UPDATE jobs SET updated_at = 'newer' WHERE id = ?", (identity,))
    store._conn.commit()
    with pytest.raises(ValueError):
        store.defer_job(job, 'health_unavailable')
    assert store.get_job(identity).updated_at == 'newer'


@pytest.mark.parametrize('reason,delay', [('secret reflected', 30), ('health_unavailable', 0),
                                        ('health_unavailable', -1), ('health_unavailable', 31)])
def test_defer_rejects_unapproved_inputs(store, reason, delay):
    job, identity = claimed(store)
    with pytest.raises(ValueError):
        store.defer_job(job, reason, delay_s=delay)
    assert store.get_job(identity) == job


async def run_one(store, handler):
    import asyncio

    from papra_suite.pipeline import worker_loop

    original = store.claim_next_job
    count = 0

    def claim(kind):
        nonlocal count
        count += 1
        if count > 1:
            raise asyncio.CancelledError
        return original(kind)

    store.claim_next_job = claim
    try:
        with pytest.raises(asyncio.CancelledError):
            await worker_loop(store, kind='index', handler=handler, idle_sleep_s=0)
    finally:
        store.claim_next_job = original


@pytest.mark.parametrize('source,status', [('llm', None), ('llm', 429), ('llm', 503),
                                         ('papra', None), ('papra', 500),
                                         ('index', None), ('index', 503), ('timeout', None)])
async def test_known_outages_defer_then_recover_same_job(store, source, status, caplog):
    from papra_suite.indexing import IndexTimeout
    from papra_suite.kreuzakt_client import KreuzaktError
    from papra_suite.llm_client import LLMError
    from papra_suite.papra_client import PapraError

    identity = store.enqueue_job(kind='index', papra_org_id='org', document_id='doc',
                                 content_hash='hash', payload={'keep': True})
    error = (IndexTimeout('secret-key') if source == 'timeout' else
             {'llm': LLMError, 'papra': PapraError, 'index': KreuzaktError}[source](
                 'secret-key', status))

    if status is None and source != 'timeout':
        error.__cause__ = httpx.ConnectError('offline')

    async def unavailable(job):
        raise error

    for _ in range(5):
        await run_one(store, unavailable)
        row = store.get_job(identity)
        assert row.status == 'pending' and row.attempts == 0
        assert datetime.fromisoformat(row.next_attempt_at) > datetime.now(UTC)
        assert row.error == {'llm': 'llm_unavailable', 'papra': 'papra_unavailable',
                             'index': 'index_unavailable', 'timeout': 'index_unavailable'}[source]
        assert 'secret-key' not in caplog.text
        store._conn.execute('UPDATE jobs SET next_attempt_at = created_at WHERE id = ?',
                            (identity,))
        store._conn.commit()

    async def healthy(job):
        assert job.id == identity and job.payload == {'keep': True}

    await run_one(store, healthy)
    assert store.get_job(identity).status == 'done'
    assert store.get_job(identity).attempts == 0


@pytest.mark.parametrize('body,status', [({}, 200), ([], 200), ({'status': 'unknown'}, 200),
                                       ({**HEALTH, 'ocr_base_url': None}, 200),
                                       ({**HEALTH, 'ocr_base_url': ''}, 200),
                                       ({'secret': 'key'}, 503), ({}, 307), ({}, None)])
@pytest.mark.parametrize('operation', ['upload', 'retry'])
async def test_unavailable_unknown_health_never_posts_or_reflects_secrets(body, status, operation):
    from papra_suite.model_policy import ModelPolicyRefusal

    calls = []

    def transport(request):
        calls.append(request)
        assert request.method == 'GET' and request.url == 'http://fake/api/health'
        if status is None:
            raise httpx.ConnectError('secret-key', request=request)
        return httpx.Response(status, json=body, headers={'Location': APPROVED + '/models'})

    async with KreuzaktClient('http://fake', transport=httpx.MockTransport(transport)) as client:
        with pytest.raises(ModelPolicyRefusal) as error:
            if operation == 'upload':
                await client.upload('secret-document.pdf', b'secret-bytes')
            else:
                await client.retry_queue(1)
    assert len(calls) == 1 and not calls[0].content
    assert 'secret' not in str(error.value)


async def test_policy_outage_restart_same_job_and_safe_jobs_json(store, capsys):
    import json
    from types import SimpleNamespace

    from papra_suite.jobs_cli import run_jobs
    from papra_suite.model_policy import ModelPolicyRefusal
    from tests.test_jobs_cli import cli_args

    identity = store.enqueue_job(kind='index', papra_org_id='org', document_id='doc',
                                 content_hash='hash', payload={'keep': True})

    async def refused(job):
        raise ModelPolicyRefusal('reported_model_origin_unapproved')

    for _ in range(5):
        await run_one(store, refused)
        row = store.get_job(identity)
        assert row.attempts == 0 and row.status == 'pending'
        assert len(store.list_jobs()) == 1
        assert run_jobs(SimpleNamespace(), cli_args(json=True), store=store) == 0
        report = json.loads(capsys.readouterr().out)
        assert report  # Full shape and safe queue fields are pinned below.
        assert row.error == 'reported_model_origin_unapproved'
        assert row.next_attempt_at in json.dumps(report)
        assert row.error in json.dumps(report)
        assert run_jobs(SimpleNamespace(), cli_args(drain=True), store=store) == 1
        capsys.readouterr()
        # A separate SQLite connection represents restart, preserving the deadline.
        path = store._conn.execute('PRAGMA database_list').fetchone()[2]
        restarted = Store(Path(path))
        try:
            assert restarted.recover_running_jobs() == 0
            assert restarted.get_job(identity) == row
            assert restarted.claim_next_job('index') is None
        finally:
            restarted.close()
        store._conn.execute('UPDATE jobs SET next_attempt_at = created_at WHERE id = ?',
                            (identity,))
        store._conn.commit()

    async def healthy(job):
        assert job.id == identity

    await run_one(store, healthy)
    assert store.get_job(identity).status == 'done'


@pytest.mark.parametrize('state', ['pending', 'done', 'failed', 'missing', 'reclaimed'])
def test_old_claim_cannot_overwrite_reset_settled_or_reclaimed_row(store, state):
    job, identity = claimed(store)
    if state == 'missing':
        store._conn.execute('DELETE FROM jobs WHERE id = ?', (identity,))
    elif state == 'reclaimed':
        store.recover_running_jobs()
        store.claim_next_job('index')
    else:
        store._conn.execute('UPDATE jobs SET status = ? WHERE id = ?', (state, identity))
    store._conn.commit()
    before = store.get_job(identity)
    with pytest.raises(ValueError):
        store.defer_job(job, 'health_unavailable')
    assert store.get_job(identity) == before


@pytest.mark.parametrize('error', [RuntimeError('bug'), ValueError('bad data')])
async def test_unknown_errors_still_spend_bounded_attempts(store, error):
    job, identity = claimed(store)
    store.recover_running_jobs()

    async def broken(job):
        raise error

    for attempt in range(1, 4):
        await run_one(store, broken)
        assert store.get_job(identity).attempts == attempt
        store._conn.execute('UPDATE jobs SET next_attempt_at = created_at WHERE id = ?',
                            (identity,))
        store._conn.commit()
    assert store.get_job(identity).status == 'failed'


async def test_refused_real_index_handler_cannot_deliver_bind_or_mark_empty(store):
    from papra_suite.indexing import run_index_job
    from papra_suite.model_policy import ModelPolicyRefusal
    from tests.test_index_job import DOC_ID, HASH, ORG, FakePapra, make_job

    papra = FakePapra()
    store.create_org(papra_org_id=ORG, name='Org')
    store.set_setting('index_content_delivery', '1')
    job = make_job(store=store)
    calls = []

    def transport(request):
        calls.append((request.method, request.url.path))
        assert request.method == 'GET'
        if request.url.path == '/api/queue':
            return httpx.Response(200, json={'entries': []})
        assert request.url.path == '/api/health'
        return httpx.Response(200, json={**HEALTH, 'openai_base_url': 'https://unsafe.invalid'})

    async with KreuzaktClient('http://fake', transport=httpx.MockTransport(transport)) as client:
        with pytest.raises(ModelPolicyRefusal):
            await run_index_job(client, store, job, papra=papra)
    assert calls == [('GET', '/api/queue'), ('GET', '/api/health')]
    ref = store.ledger_get(ORG, DOC_ID)
    assert ref.file_hash == HASH  # First sight enrollment is legitimate.
    assert ref.kreuzakt_id is None and ref.delivered_sha is None
    assert ref.delivered_generation is None
    assert papra.patch_calls == 0 and papra.patched == []


async def test_historical_q0_health_is_a_negative_submission_report():
    import json

    from papra_suite.model_policy import ModelPolicyRefusal

    captured = json.loads((Path(__file__).parent / 'fixtures' / 'kreuzakt_health.json').read_text())
    calls = []

    def transport(request):
        calls.append(request.method)
        return httpx.Response(200, json=captured)

    async with KreuzaktClient('http://fake', transport=httpx.MockTransport(transport)) as client:
        with pytest.raises(ModelPolicyRefusal, match='reported_model_origin_unapproved'):
            await client.upload('a.pdf', b'document')
    assert calls == ['GET']


@pytest.mark.parametrize('status', [400, 404, 503, None])
async def test_explicit_permanent_wins_over_transient_status(store, status):
    from papra_suite.llm_client import LLMError

    _, identity = claimed(store)
    store.recover_running_jobs()

    async def truncated(job):
        raise LLMError('truncated output', status, permanent=True) from httpx.ReadTimeout('offline')

    await run_one(store, truncated)
    row = store.get_job(identity)
    assert row.status == 'failed' and row.attempts == 1


async def test_failed_deferral_records_only_fixed_failure_log(store, caplog):
    from papra_suite.model_policy import ModelPolicyRefusal

    _, identity = claimed(store)
    store.recover_running_jobs()

    async def deleted(job):
        store._conn.execute('DELETE FROM jobs WHERE id = ?', (identity,))
        store._conn.commit()
        raise ModelPolicyRefusal('health_unavailable')

    await run_one(store, deleted)
    assert 'deferral_record_failed' in caplog.text
    assert ' deferred:' not in caplog.text


@pytest.mark.parametrize('body', [
    {'failedCount': 1, 'files': [], 'errors': ['unsupported document']},
    {'files': []},
])
async def test_successful_http_rejected_upload_spends_bounded_attempts(store, body):
    from papra_suite.indexing import run_index_job
    from tests.test_index_job import DOC_ID, ORG, FakePapra, make_job

    papra = FakePapra()
    store.create_org(papra_org_id=ORG, name='Org')
    store.set_setting('index_content_delivery', '1')
    job = make_job(store=store)
    calls = []

    def transport(request):
        calls.append((request.method, request.url.path))
        if request.url.path == '/api/queue':
            return httpx.Response(200, json={'entries': []})
        if request.url.path == '/api/health':
            assert request.method == 'GET'
            return httpx.Response(200, json=HEALTH)
        assert calls[-2] == ('GET', '/api/health')
        assert request.method == 'POST' and request.url.path == '/api/upload'
        return httpx.Response(200, json=body)

    async with KreuzaktClient('http://fake', transport=httpx.MockTransport(transport)) as client:
        async def rejected(job):
            await run_index_job(client, store, job, papra=papra)

        for attempt in range(1, 4):
            await run_one(store, rejected)
            assert store.get_job(job.id).attempts == attempt
            store._conn.execute('UPDATE jobs SET next_attempt_at = created_at WHERE id = ?',
                                (job.id,))
            store._conn.commit()
    row = store.get_job(job.id)
    assert row.status == 'failed' and row.attempts == 3
    assert calls.count(('POST', '/api/upload')) == 3
    ref = store.ledger_get(ORG, DOC_ID)
    assert ref.kreuzakt_id is None and ref.delivered_sha is None
    assert ref.delivered_generation is None
    assert papra.patch_calls == 0 and papra.patched == []
    assert len(store.list_jobs()) == 1


@pytest.mark.parametrize('client_type', ['index', 'papra', 'download', 'llm'])
@pytest.mark.parametrize('transport_error', [httpx.ConnectError, httpx.ReadTimeout])
async def test_real_client_transport_exhaustion_defers_then_recovers(
        store, client_type, transport_error):
    from papra_suite.llm_client import LLMClient
    from papra_suite.papra_client import PapraClient

    _, identity = claimed(store)
    store.recover_running_jobs()
    unavailable = True

    def transport(request):
        if unavailable:
            raise transport_error('offline', request=request)
        return httpx.Response(200, json={'status': 'ok', 'document': {}, 'choices': [
            {'message': {'content': 'healthy'}, 'finish_reason': 'stop'}]})

    mock = httpx.MockTransport(transport)
    if client_type == 'index':
        client = KreuzaktClient('http://fake', transport=mock)
    elif client_type == 'llm':
        client = LLMClient(APPROVED, 'key', 'model', transport=mock, backoff_base_s=0)
    else:
        client = PapraClient('http://fake', 'key', transport=mock, backoff_base_s=0)

    async with client:
        async def handle(job):
            if client_type == 'index':
                await client.health()
            elif client_type == 'llm':
                await client.chat([{'role': 'user', 'content': 'test'}])
            elif client_type == 'download':
                await client.download_file('org', 'doc', max_bytes=1000)
            else:
                await client.get_document('org', 'doc')

        async def verify_transport_cause(job):
            try:
                await handle(job)
            except Exception as error:
                assert isinstance(error.__cause__, transport_error)
                raise

        await run_one(store, verify_transport_cause)
        row = store.get_job(identity)
        assert row.status == 'pending' and row.attempts == 0
        assert datetime.fromisoformat(row.next_attempt_at) > datetime.now(UTC)
        unavailable = False
        store._conn.execute('UPDATE jobs SET next_attempt_at = created_at WHERE id = ?',
                            (identity,))
        store._conn.commit()
        await run_one(store, handle)
    assert store.get_job(identity).status == 'done'
    assert store.get_job(identity).attempts == 0


@pytest.mark.parametrize('source', ['llm', 'papra', 'index', 'image'])
async def test_statusless_client_errors_are_not_transport_outages(store, source):
    from papra_suite.kreuzakt_client import KreuzaktError
    from papra_suite.llm_client import LLMClient, LLMError
    from papra_suite.papra_client import PapraError

    _, identity = claimed(store)
    store.recover_running_jobs()
    async with LLMClient(APPROVED, 'key', 'model', transport=httpx.MockTransport(
            lambda request: pytest.fail('image validation must not send'))) as client:
        async def broken(job):
            if source == 'image':
                await client.chat([], image=b'image')
            raise {'llm': LLMError, 'papra': PapraError,
                   'index': KreuzaktError}[source]('bad response')

        for attempt in range(1, 4):
            await run_one(store, broken)
            assert store.get_job(identity).attempts == attempt
            store._conn.execute('UPDATE jobs SET next_attempt_at = created_at WHERE id = ?',
                                (identity,))
            store._conn.commit()
    assert store.get_job(identity).status == 'failed'


async def test_worker_retries_only_defer_write_until_sqlite_recovers(store, monkeypatch):
    import asyncio

    import papra_suite.store as store_module
    from papra_suite.model_policy import ModelPolicyRefusal
    from papra_suite.pipeline import worker_loop

    _, identity = claimed(store)
    store.recover_running_jobs()
    store._conn.execute('CREATE TRIGGER abort_defer BEFORE UPDATE ON jobs '
                        "WHEN NEW.status = 'pending' BEGIN SELECT RAISE(ABORT, 'no'); END")
    calls = 0
    sleeps = 0
    original_now = store_module._now
    original_defer = store.defer_job
    persisted = False

    def defer(job, reason):
        nonlocal persisted
        original_defer(job, reason)
        persisted = True
        row = store.get_job(identity)
        assert row.status == 'pending' and row.attempts == 0
        assert datetime.fromisoformat(row.next_attempt_at) > datetime.now(UTC)

    async def handler(job):
        nonlocal calls
        calls += 1
        assert job.id == identity
        if calls == 1:
            raise ModelPolicyRefusal('health_unavailable')
        assert persisted
        assert calls == 2

    async def sleep(delay):
        nonlocal sleeps
        sleeps += 1
        if sleeps == 1:
            assert delay > 0  # idle_sleep_s=0 must not make DB retry a busy loop.
            assert calls == 1 and not persisted
            assert store.get_job(identity).status == 'running'
            assert store.claim_next_job('index') is None
            store._conn.execute('DROP TRIGGER abort_defer')
        elif sleeps == 2:
            assert persisted and calls == 1
            assert store.get_job(identity).status == 'pending'
            assert len(store.list_jobs()) == 1
            assert store.claim_next_job('index') is None
            now = datetime.fromisoformat(original_now()) + timedelta(seconds=31)
            monkeypatch.setattr(store_module, '_now', lambda: now.isoformat())
        else:
            assert store.get_job(identity).status == 'done'
            raise asyncio.CancelledError

    monkeypatch.setattr(store, 'defer_job', defer)
    monkeypatch.setattr(asyncio, 'sleep', sleep)
    with pytest.raises(asyncio.CancelledError):
        await worker_loop(store, kind='index', handler=handler, idle_sleep_s=0)
    assert calls == 2 and len(store.list_jobs()) == 1
    assert store.get_job(identity).attempts == 0


async def test_worker_cancellation_during_defer_retry_preserves_claim(store, monkeypatch):
    import asyncio

    from papra_suite.model_policy import ModelPolicyRefusal
    from papra_suite.pipeline import worker_loop

    _, identity = claimed(store)
    store.recover_running_jobs()
    store._conn.execute('CREATE TRIGGER abort_defer BEFORE UPDATE ON jobs '
                        "WHEN NEW.status = 'pending' BEGIN SELECT RAISE(ABORT, 'no'); END")
    calls = 0

    async def handler(job):
        nonlocal calls
        calls += 1
        raise ModelPolicyRefusal('health_unavailable')

    async def sleep(delay):
        assert delay > 0
        raise asyncio.CancelledError

    monkeypatch.setattr(asyncio, 'sleep', sleep)
    with pytest.raises(asyncio.CancelledError):
        await worker_loop(store, kind='index', handler=handler, idle_sleep_s=0)
    assert calls == 1
    assert store.get_job(identity).status == 'running'
    assert store.get_job(identity).attempts == 0
