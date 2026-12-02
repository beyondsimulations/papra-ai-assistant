"""Model endpoint origin policy and operator preflight, without model traffic."""
import json
import socket
import sys
from pathlib import Path

import httpx
import pytest

from papra_suite.config import ConfigError, load_config
from papra_suite.llm_client import LLMClient, LLMError
from tests.test_config import BASE_ENV

APPROVED = 'https://bifrost.example.ts.net'
BAD_URLS = [
    'https://openrouter.ai/api/v1', 'http://127.0.0.1:8000', 'http://localhost',
    'https://10.0.0.1', 'https://other.ts.net', 'https://example.ts.net',
    'https://sub.bifrost.example.ts.net', APPROVED + '.evil',
    APPROVED.replace('https:', 'http:'), APPROVED + ':80', APPROVED + ':444',
    APPROVED + ':', APPROVED + ':0', APPROVED + ':99999', APPROVED + ':bad',
    APPROVED + ':0443',
    APPROVED.replace('https://', 'https://secret@'),
    APPROVED.replace('https://', 'https://user:secret@'),
    APPROVED.replace('bifrost', '%62ifrost'), APPROVED.replace('bifrost', 'bifros%74'),
    APPROVED + '?secret', APPROVED + '?', APPROVED + '#secret', APPROVED + '#',
    APPROVED + '/v1', APPROVED + '/secret', APPROVED + '//',
    APPROVED + '\\@evil', APPROVED + '\\secret', APPROVED + '\n',
    ' ' + APPROVED, APPROVED + '\t', APPROVED + '\x00',
    'https://[invalid]', '//bifrost.example.ts.net', '',
]
MALFORMED_ORIGINS = [
    '', '   ', 'ftp://bifrost.example.ts.net', '//bifrost.example.ts.net',
    'https://', 'https://secret@bifrost.example.ts.net',
    'https://user:secret@bifrost.example.ts.net',
    'https://%62ifrost.example.ts.net',
    'https://bifrost.example.ts.net/v1', 'https://bifrost.example.ts.net//',
    'https://bifrost.example.ts.net?secret', 'https://bifrost.example.ts.net#secret',
    'https://bifrost.example.ts.net\\secret',
    'https://bifrost.example.ts.net:', 'https://bifrost.example.ts.net:0',
    'https://bifrost.example.ts.net:99999', 'https://bifrost.example.ts.net:bad',
    'https://bifrost.example.ts.net:0443',
    ' ' + APPROVED, APPROVED + '\t', APPROVED + '\n', APPROVED + '\x00',
    'https://[invalid]', 'http://[v1.secret]', 'http://[v1.secret:80]', 'http://☃.net',
    'http://xn--invalid---', 'http://xn--invalid---.example',
]


def test_no_hardcoded_origin_constant_in_package():
    import re

    from papra_suite import model_policy

    assert not hasattr(model_policy, 'APPROVED_MODEL_ORIGIN')
    package_dir = Path(model_policy.__file__).resolve().parent
    for path in sorted(package_dir.glob('*.py')):
        source = path.read_text(encoding='utf-8')
        assert not re.search(r'(?<!PAPRA_)APPROVED_MODEL_ORIGIN\b', source), path.name
        assert '.ts.net' not in source, path.name


@pytest.mark.parametrize('raw,expected', [
    (APPROVED, APPROVED),
    (APPROVED + '/', APPROVED),
    (APPROVED.upper(), APPROVED),
    (APPROVED + ':443', APPROVED),
    ('https://bifrost.example.ts.net:8443/', 'https://bifrost.example.ts.net:8443'),
    ('http://127.0.0.1:8080', 'http://127.0.0.1:8080'),
    ('http://127.0.0.1:8080/', 'http://127.0.0.1:8080'),
    ('http://127.0.0.1:80', 'http://127.0.0.1'),
    ('http://[::1]:8080', 'http://[::1]:8080'),
    ('https://[::1]:443', 'https://[::1]'),
])
def test_parse_approved_origin_canonicalizes(raw, expected):
    from papra_suite.model_policy import parse_approved_origin

    assert parse_approved_origin(raw) == expected


@pytest.mark.parametrize('bad_origin', MALFORMED_ORIGINS)
def test_malformed_approved_origin_rejected_safely(bad_origin):
    from papra_suite.model_policy import parse_approved_origin

    with pytest.raises(ValueError, match='model_origin_unapproved') as parse_err:
        parse_approved_origin(bad_origin)
    assert 'secret' not in str(parse_err.value)
    if bad_origin:
        with pytest.raises(
            ConfigError, match='PAPRA_APPROVED_MODEL_ORIGIN: model_origin_unapproved'
        ) as cfg_err:
            load_config({**BASE_ENV, 'PAPRA_APPROVED_MODEL_ORIGIN': bad_origin,
                         'LLM_BASE_URL': APPROVED})
        assert 'secret' not in str(cfg_err.value)


@pytest.mark.parametrize('url', BAD_URLS)
def test_config_and_direct_client_reject_before_http(url, monkeypatch):
    def no_client(**kwargs):
        pytest.fail('invalid model URL reached HTTP constructor')
    monkeypatch.setattr(httpx, 'AsyncClient', no_client)
    with pytest.raises(ConfigError, match='LLM_BASE_URL: model_origin_unapproved') as config_error:
        load_config({**BASE_ENV, 'PAPRA_APPROVED_MODEL_ORIGIN': APPROVED, 'LLM_BASE_URL': url})
    with pytest.raises(ValueError, match='model_origin_unapproved') as client_error:
        LLMClient(url, 'secret-api-key', 'm', approved_origin=APPROVED)
    assert 'secret' not in str(config_error.value) + str(client_error.value)


def test_unset_approved_origin_allows_any_valid_llm_base_url():
    env = {**BASE_ENV, 'LLM_BASE_URL': 'http://127.0.0.1:8080/'}
    env.pop('PAPRA_APPROVED_MODEL_ORIGIN', None)
    config = load_config(env)
    assert config.approved_model_origin == ''
    assert config.llm_base_url == 'http://127.0.0.1:8080'
    client = LLMClient('http://127.0.0.1:8080', 'k', 'm')
    assert str(client._client.base_url) == 'http://127.0.0.1:8080'


@pytest.mark.parametrize('url', [APPROVED, APPROVED + '/', APPROVED.upper(), APPROVED + ':443'])
async def test_canonical_approved_root(url):
    config = load_config({**BASE_ENV, 'PAPRA_APPROVED_MODEL_ORIGIN': APPROVED,
                          'LLM_BASE_URL': url})
    assert config.approved_model_origin == APPROVED
    assert config.llm_base_url == APPROVED
    async with LLMClient(url, 'k', 'm', approved_origin=APPROVED, transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={
            'choices': [{'message': {'content': 'ok'}}]}))) as llm:
        assert await llm.chat([{'role': 'user', 'content': 'test'}]) == 'ok'


def test_custom_port_origin_enforces_exact_port():
    origin = 'http://127.0.0.1:8080'
    config = load_config({**BASE_ENV, 'PAPRA_APPROVED_MODEL_ORIGIN': origin + '/',
                          'LLM_BASE_URL': origin + '/'})
    assert config.approved_model_origin == origin
    assert config.llm_base_url == origin
    for wrong in ['http://127.0.0.1', 'http://127.0.0.1:8081', 'https://127.0.0.1:8080']:
        with pytest.raises(ConfigError, match='LLM_BASE_URL: model_origin_unapproved'):
            load_config({**BASE_ENV, 'PAPRA_APPROVED_MODEL_ORIGIN': origin,
                         'LLM_BASE_URL': wrong})


def test_health_paths_are_explicit_not_extra_origins():
    from papra_suite.model_policy import validate_model_url

    assert (validate_model_url(APPROVED + '/v1', approved_origin=APPROVED, allow_path=True)
            == APPROVED + '/v1')
    for url in [APPROVED + '/v1?key=secret', APPROVED + '/v1#',
                'https://openrouter.ai/api/v1', APPROVED + '/\\evil']:
        with pytest.raises(ValueError, match='model_origin_unapproved'):
            validate_model_url(url, approved_origin=APPROVED, allow_path=True)


@pytest.mark.parametrize('target', [APPROVED + '/other', 'https://openrouter.ai/v1'])
async def test_redirect_never_followed(target):
    calls = []

    def handler(request):
        calls.append(str(request.url))
        return httpx.Response(307, headers={'Location': target})

    async with LLMClient(APPROVED, 'k', 'm', approved_origin=APPROVED,
                         transport=httpx.MockTransport(handler)) as llm:
        with pytest.raises(LLMError):
            await llm.chat([{'role': 'user', 'content': 'test'}])
    assert calls == [APPROVED + '/v1/chat/completions']


async def test_retry_never_switches_origin():
    calls = []

    def handler(request):
        calls.append(str(request.url))
        raise httpx.ConnectError('unavailable', request=request)

    async with LLMClient(APPROVED, 'k', 'm', approved_origin=APPROVED, backoff_base_s=0,
                         transport=httpx.MockTransport(handler)) as llm:
        with pytest.raises(LLMError):
            await llm.chat([{'role': 'user', 'content': 'test'}])
    assert calls == [APPROVED + '/v1/chat/completions'] * 3


def test_client_transport_options_explicit(monkeypatch):
    from papra_suite.kreuzakt_client import KreuzaktClient

    calls = []
    monkeypatch.setenv('HTTPS_PROXY', 'http://unapproved.invalid:9999')
    monkeypatch.setenv('ALL_PROXY', 'http://unapproved.invalid:9999')
    monkeypatch.setenv('SSL_CERT_FILE', '/not/a/trusted/certificate')
    monkeypatch.setattr(httpx, 'AsyncClient', lambda **kwargs: calls.append(kwargs))
    LLMClient(APPROVED, 'k', 'm', approved_origin=APPROVED)
    KreuzaktClient('http://kreuzakt:3000')
    assert len(calls) == 2
    for kwargs in calls:
        assert kwargs['trust_env'] is False
        assert kwargs['follow_redirects'] is False
        assert kwargs.get('verify', True) is True
        assert 'auth' not in kwargs and 'proxy' not in kwargs


async def test_serve_passes_approved_origin_to_llm_clients(tmp_path, monkeypatch):
    import asyncio

    from papra_suite import pipeline
    from papra_suite.store import Store

    seen_origins = []
    real_llm_client = pipeline.LLMClient

    class RecordingLLMClient(real_llm_client):
        def __init__(self, *args, approved_origin=None, **kwargs):
            seen_origins.append(approved_origin)
            super().__init__(*args, approved_origin=approved_origin, **kwargs)

    monkeypatch.setattr(pipeline, 'LLMClient', RecordingLLMClient)
    config = load_config({
        **BASE_ENV,
        'PAPRA_APPROVED_MODEL_ORIGIN': APPROVED,
        'LLM_BASE_URL': APPROVED,
        'DATA_DIR': str(tmp_path),
        'SWEEP_INTERVAL_S': '0',
    })
    store = Store(tmp_path / 'state.db')
    store.migrate()
    stop = asyncio.Event()
    stop.set()
    try:
        await pipeline.serve(config, stop=stop, store=store)
    finally:
        store.close()
    assert seen_origins == [APPROVED, APPROVED]


def test_production_hostname_network_fence():
    for host in ('any-model.example-tailnet.ts.net', 'model.example.test'):
        with pytest.raises(AssertionError, match='production model network forbidden'):
            socket.getaddrinfo(host, 443)


@pytest.mark.parametrize('origin', ['', '   '])
async def test_require_reported_model_policy_fails_closed_when_unset(origin):
    from papra_suite.kreuzakt_client import KreuzaktClient
    from papra_suite.model_policy import ModelPolicyRefusal, require_reported_model_policy

    def no_http(request):
        pytest.fail('unset approved_origin must fail closed without HTTP')

    async with KreuzaktClient('http://kreuzakt:3000',
                              transport=httpx.MockTransport(no_http)) as client:
        with pytest.raises(ModelPolicyRefusal, match='approved_model_origin_missing'):
            await require_reported_model_policy(client, approved_origin=origin)


@pytest.mark.parametrize('origin', [
    APPROVED + '/v1',
    'http://[v1.secret:80]',
    'http://☃.net',
])
async def test_require_reported_model_policy_rejects_malformed_origin_before_http(origin):
    from papra_suite.kreuzakt_client import KreuzaktClient
    from papra_suite.model_policy import require_reported_model_policy

    def no_http(request):
        pytest.fail('malformed approved_origin must fail before HTTP')

    async with KreuzaktClient('http://kreuzakt:3000',
                              transport=httpx.MockTransport(no_http)) as client:
        with pytest.raises(ValueError, match='model_origin_unapproved'):
            await require_reported_model_policy(client, approved_origin=origin)


async def test_reported_policy_validates_approved_origin_before_constructing_client(monkeypatch):
    from types import SimpleNamespace

    from papra_suite.model_policy import _reported_policy

    def no_client(*args, **kwargs):
        pytest.fail('KreuzaktClient must not be constructed for missing/malformed approved_origin')

    monkeypatch.setattr('papra_suite.kreuzakt_client.KreuzaktClient', no_client)

    whitespace_cfg = SimpleNamespace(
        approved_model_origin='   ', kreuzakt_base_url='http://kreuzakt:3000'
    )
    assert await _reported_policy(whitespace_cfg) == {
        'status': 'refused', 'reason': 'approved_model_origin_missing'
    }

    malformed_cfg = SimpleNamespace(
        approved_model_origin=APPROVED + '/v1', kreuzakt_base_url='http://kreuzakt:3000'
    )
    with pytest.raises(ValueError, match='model_origin_unapproved'):
        await _reported_policy(malformed_cfg)


def test_run_model_preflight_validates_approved_origin_before_constructing_client(
        monkeypatch, capsys):
    from types import SimpleNamespace

    from papra_suite.model_policy import run_model_preflight

    def no_client(*args, **kwargs):
        pytest.fail('KreuzaktClient must not be constructed for missing/malformed approved_origin')

    monkeypatch.setattr('papra_suite.kreuzakt_client.KreuzaktClient', no_client)

    whitespace_cfg = SimpleNamespace(
        approved_model_origin='   ', kreuzakt_base_url='http://kreuzakt:3000'
    )
    assert run_model_preflight(whitespace_cfg, SimpleNamespace(json=True)) == 2
    assert json.loads(capsys.readouterr().out) == {
        'scope': 'point_in_time_reported_configuration',
        'status': 'refused',
        'reason': 'approved_model_origin_missing',
    }

    malformed_cfg = SimpleNamespace(
        approved_model_origin=APPROVED + '/v1', kreuzakt_base_url='http://kreuzakt:3000'
    )
    with pytest.raises(ValueError, match='model_origin_unapproved'):
        run_model_preflight(malformed_cfg, SimpleNamespace(json=True))


@pytest.mark.parametrize('as_json', [False, True])
def test_preflight_fails_closed_without_http_when_approved_origin_unset(
        monkeypatch, tmp_path, capsys, as_json):
    from papra_suite import __main__ as cli

    monkeypatch.delenv('PAPRA_APPROVED_MODEL_ORIGIN', raising=False)
    for key, value in {**BASE_ENV, 'LLM_BASE_URL': APPROVED,
                       'DATA_DIR': str(tmp_path / 'must-not-exist'),
                       'PAPRA_KREUZAKT_URL': 'http://kreuzakt:3000'}.items():
        monkeypatch.setenv(key, value)

    def no_http(*args, **kwargs):
        pytest.fail('unset PAPRA_APPROVED_MODEL_ORIGIN must not make HTTP calls')

    monkeypatch.setattr(httpx, 'AsyncClient', no_http)
    monkeypatch.setattr(sys, 'argv', ['papra-suite', 'model-preflight',
                                      *(['--json'] if as_json else [])])
    assert cli.main() == 2
    out = capsys.readouterr()
    assert out.err == ''
    assert not (tmp_path / 'must-not-exist').exists()
    facts = {'scope': 'point_in_time_reported_configuration',
             'status': 'refused', 'reason': 'approved_model_origin_missing'}
    if as_json:
        assert json.loads(out.out) == facts
    else:
        assert out.out == '; '.join(f'{key}: {value}' for key, value in facts.items()) + '\n'


def _cli(monkeypatch, tmp_path, body, *, as_json, status=200):
    from papra_suite import __main__ as cli
    from papra_suite.kreuzakt_client import KreuzaktClient

    for key, value in {**BASE_ENV, 'PAPRA_APPROVED_MODEL_ORIGIN': APPROVED,
                       'LLM_BASE_URL': APPROVED,
                       'DATA_DIR': str(tmp_path / 'must-not-exist'),
                       'PAPRA_KREUZAKT_URL': 'http://kreuzakt:3000'}.items():
        monkeypatch.setenv(key, value)
    calls = []

    def handler(request):
        calls.append((request.method, str(request.url), request.content))
        assert 'authorization' not in request.headers
        if status is None:
            raise httpx.ConnectError('captured-secret', request=request)
        return httpx.Response(status, json=body, headers={
            'Location': 'https://unapproved.invalid/health'})

    class client(KreuzaktClient):
        def __init__(self, url, **kwargs):
            super().__init__(url, transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr('papra_suite.kreuzakt_client.KreuzaktClient', client)
    monkeypatch.setattr(sys, 'argv', ['papra-suite', 'model-preflight',
                                      *(['--json'] if as_json else [])])
    result = cli.main()
    assert calls == [('GET', 'http://kreuzakt:3000/api/health', b'')]
    assert not (tmp_path / 'must-not-exist').exists()
    return result


@pytest.mark.parametrize('as_json', [False, True])
def test_preflight_approved_allowlist_only(monkeypatch, tmp_path, capsys, as_json):
    body = {'status': 'ok', 'openai_base_url': APPROVED + '/v1',
            'ocr_base_url': APPROVED + '/v1', 'api_key': 'captured-secret'}
    assert _cli(monkeypatch, tmp_path, body, as_json=as_json) == 0
    out = capsys.readouterr()
    assert 'captured-secret' not in out.out + out.err
    assert 'point_in_time_reported_configuration' in out.out
    if as_json:
        assert json.loads(out.out) == {
            'scope': 'point_in_time_reported_configuration', 'status': 'approved',
            'reason': 'reported_origins_approved', 'suite_origin': APPROVED,
            'openai_origin': APPROVED, 'ocr_origin': APPROVED}


@pytest.mark.parametrize('as_json', [False, True])
@pytest.mark.parametrize('body,status,reason', [
    ({'status': 'ok'}, 200, 'reported_model_url_missing'),
    ({'status': 'ok', 'openai_base_url': APPROVED}, 200, 'reported_model_url_missing'),
    ({'status': 'ok', 'openai_base_url': '', 'ocr_base_url': APPROVED},
     200, 'reported_model_url_unknown'),
    ({'status': 'ok', 'openai_base_url': [], 'ocr_base_url': APPROVED},
     200, 'reported_model_url_unknown'),
    ({'status': 'ok', 'openai_base_url': APPROVED, 'ocr_base_url': None},
     200, 'reported_model_url_unknown'),
    ({'status': 'ok', 'openai_base_url': 'https://secret@openrouter.ai/api/v1',
      'ocr_base_url': APPROVED}, 200, 'reported_model_origin_unapproved'),
    ({'status': 'ok', 'openai_base_url': APPROVED,
      'ocr_base_url': 'https://openrouter.ai/api/v1'}, 200, 'reported_model_origin_unapproved'),
    (['captured-secret'], 200, 'health_unavailable'),
    ({}, None, 'health_unavailable'),
    ({'status': 'ok', 'openai_base_url': APPROVED, 'ocr_base_url': 42},
     200, 'reported_model_url_unknown'),
    ({'status': 'ok', 'openai_base_url': APPROVED, 'ocr_base_url': ''},
     200, 'reported_model_url_unknown'),
    ({'status': 42}, 200, 'health_unavailable'),
    ({'status': 'unknown'}, 200, 'health_status_unknown'),
    ({'secret': 'captured-secret'}, 503, 'health_unavailable'),
    ({'secret': 'captured-secret'}, 307, 'health_unavailable'),
])
def test_preflight_refuses_safely(monkeypatch, tmp_path, capsys, as_json, body, status, reason):
    assert _cli(monkeypatch, tmp_path, body, as_json=as_json, status=status) == 2
    out = capsys.readouterr()
    assert reason in out.out
    assert 'secret' not in out.out + out.err
    if as_json:
        assert json.loads(out.out) == {'scope': 'point_in_time_reported_configuration',
                                       'status': 'refused', 'reason': reason}


@pytest.mark.parametrize('as_json', [False, True])
def test_preflight_config_errors_secret_safe(monkeypatch, capsys, as_json):
    from papra_suite import __main__ as cli

    for key, value in {**BASE_ENV, 'PAPRA_APPROVED_MODEL_ORIGIN': APPROVED,
                       'LLM_BASE_URL': APPROVED,
                       'OCR_MAX_PAGES': 'secret-config-value'}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, 'argv', ['papra-suite', 'model-preflight',
                                      *(['--json'] if as_json else [])])
    assert cli.main() == 2
    out = capsys.readouterr()
    assert 'secret' not in out.out + out.err
    assert 'invalid_configuration' in out.err


def test_test_compose_keeps_optional_omlx_base_url():
    source = Path('docker-compose.test.yml').read_text(encoding='utf-8')
    assert 'OCR_VLM_BASE_URL: "${OMLX_BASE_URL:-}"' in source
    assert 'OPENAI_BASE_URL: "${OMLX_BASE_URL:-}"' in source


@pytest.mark.parametrize('as_json', [False, True])
@pytest.mark.parametrize('url', [
    'http://[v1.secret]', 'http://☃.net',
    'http://[v1.url-secret-canary]',
    'http://☃.secret-canary.net',
])
def test_preflight_invalid_httpx_url_refuses_safely(
        monkeypatch, tmp_path, capsys, as_json, url):
    from papra_suite import __main__ as cli

    env = {**BASE_ENV, 'PAPRA_APPROVED_MODEL_ORIGIN': APPROVED,
           'LLM_BASE_URL': APPROVED,
           'PAPRA_KREUZAKT_URL': url,
           'LLM_API_KEY': 'api-key-secret-canary',
           'DATA_DIR': str(tmp_path / 'must-not-exist')}
    # Exercise the existing config contract, not a synthetic config/client error.
    assert load_config(env).kreuzakt_base_url == url
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    def no_network(*args, **kwargs):
        pytest.fail('invalid HTTPX URL reached DNS or HTTP transport')

    monkeypatch.setattr(socket, 'getaddrinfo', no_network)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', no_network)
    monkeypatch.setattr(sys, 'argv', ['papra-suite', 'model-preflight',
                                      *(['--json'] if as_json else [])])
    assert cli.main() == 2
    out = capsys.readouterr()
    assert out.err == ''
    assert not (tmp_path / 'must-not-exist').exists()
    for untrusted in [url, 'v1.secret', '☃', 'secret-canary', 'Traceback']:
        assert untrusted not in out.out + out.err
    facts = {'scope': 'point_in_time_reported_configuration',
             'status': 'refused', 'reason': 'health_unavailable'}
    if as_json:
        assert json.loads(out.out) == facts
    else:
        assert out.out == '; '.join(f'{key}: {value}' for key, value in facts.items()) + '\n'
