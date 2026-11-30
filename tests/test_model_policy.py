"""12a: exact operator approval, no model traffic (all HTTP is mocked)."""
import json
import socket
import sys
from pathlib import Path

import httpx
import pytest

from papra_suite.config import ConfigError, load_config
from papra_suite.llm_client import LLMClient, LLMError
from tests.test_config import BASE_ENV

APPROVED = 'https://omlx.snowy-byzantine.ts.net'
BAD_URLS = [
    'https://openrouter.ai/api/v1', 'http://127.0.0.1:8000', 'http://localhost',
    'https://10.0.0.1', 'https://other.ts.net', 'https://snowy-byzantine.ts.net',
    'https://sub.omlx.snowy-byzantine.ts.net', APPROVED + '.evil',
    APPROVED.replace('https:', 'http:'), APPROVED + ':80', APPROVED + ':444',
    APPROVED + ':', APPROVED + ':0', APPROVED + ':99999', APPROVED + ':bad',
    APPROVED.replace('https://', 'https://secret@'),
    APPROVED.replace('https://', 'https://user:secret@'),
    APPROVED.replace('omlx', '%6fmlx'), APPROVED.replace('omlx', 'oml%78'),
    APPROVED + '?secret', APPROVED + '?', APPROVED + '#secret', APPROVED + '#',
    APPROVED + '/v1', APPROVED + '/secret', APPROVED + '//',
    APPROVED + '\\@evil', APPROVED + '\\secret', APPROVED + '\n',
    ' ' + APPROVED, APPROVED + '\t', APPROVED + '\x00',
    'https://[invalid]', '//omlx.snowy-byzantine.ts.net', '',
]


@pytest.mark.parametrize('url', BAD_URLS)
def test_config_and_direct_client_reject_before_http(url, monkeypatch):
    def no_client(**kwargs):
        pytest.fail('invalid model URL reached HTTP constructor')
    monkeypatch.setattr(httpx, 'AsyncClient', no_client)
    with pytest.raises(ConfigError, match='LLM_BASE_URL') as config_error:
        load_config({**BASE_ENV, 'LLM_BASE_URL': url})
    with pytest.raises(ValueError, match='model_origin_unapproved') as client_error:
        LLMClient(url, 'secret-api-key', 'm')
    assert 'secret' not in str(config_error.value) + str(client_error.value)


@pytest.mark.parametrize('url', [APPROVED, APPROVED + '/', APPROVED.upper(), APPROVED + ':443'])
async def test_canonical_approved_root(url):
    config = load_config({**BASE_ENV, 'LLM_BASE_URL': url})
    assert config.llm_base_url == APPROVED
    async with LLMClient(url, 'k', 'm', transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={
            'choices': [{'message': {'content': 'ok'}}]}))) as llm:
        assert await llm.chat([{'role': 'user', 'content': 'test'}]) == 'ok'


def test_health_paths_are_explicit_not_extra_origins():
    from papra_suite.model_policy import validate_model_url
    assert validate_model_url(APPROVED + '/v1', allow_path=True) == APPROVED + '/v1'
    for url in [APPROVED + '/v1?key=secret', APPROVED + '/v1#',
                'https://openrouter.ai/api/v1', APPROVED + '/\\evil']:
        with pytest.raises(ValueError, match='model_origin_unapproved'):
            validate_model_url(url, allow_path=True)


@pytest.mark.parametrize('target', [APPROVED + '/other', 'https://openrouter.ai/v1'])
async def test_redirect_never_followed(target):
    calls = []
    def handler(request):
        calls.append(str(request.url))
        return httpx.Response(307, headers={'Location': target})
    async with LLMClient(APPROVED, 'k', 'm', transport=httpx.MockTransport(handler)) as llm:
        with pytest.raises(LLMError):
            await llm.chat([{'role': 'user', 'content': 'test'}])
    assert calls == [APPROVED + '/v1/chat/completions']


async def test_retry_never_switches_origin():
    calls = []
    def handler(request):
        calls.append(str(request.url))
        raise httpx.ConnectError('unavailable', request=request)
    async with LLMClient(APPROVED, 'k', 'm', backoff_base_s=0,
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
    LLMClient(APPROVED, 'k', 'm')
    KreuzaktClient('http://kreuzakt:3000')
    assert len(calls) == 2
    for kwargs in calls:
        assert kwargs['trust_env'] is False
        assert kwargs['follow_redirects'] is False
        assert kwargs.get('verify', True) is True
        assert 'auth' not in kwargs and 'proxy' not in kwargs


def test_production_hostname_network_fence():
    with pytest.raises(AssertionError, match='production model network forbidden'):
        socket.getaddrinfo('omlx.snowy-byzantine.ts.net', 443)


def _cli(monkeypatch, tmp_path, body, *, as_json, status=200):
    from papra_suite import __main__ as cli
    from papra_suite.kreuzakt_client import KreuzaktClient
    for key, value in {**BASE_ENV, 'LLM_BASE_URL': APPROVED,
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
    for key, value in {**BASE_ENV, 'LLM_BASE_URL': APPROVED,
                       'OCR_MAX_PAGES': 'secret-config-value'}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, 'argv', ['papra-suite', 'model-preflight',
                                    *(['--json'] if as_json else [])])
    assert cli.main() == 2
    out = capsys.readouterr()
    assert 'secret' not in out.out + out.err
    assert 'invalid_configuration' in out.err


def test_compose_and_readme_require_explicit_nonempty_model_url():
    for path in ['docker-compose.test.yml', 'README.md']:
        source = Path(path).read_text()
        assert '${OMLX_BASE_URL:-}' not in source
        assert 'OCR_VLM_BASE_URL: "${OMLX_BASE_URL:?' in source
        assert 'OPENAI_BASE_URL: "${OMLX_BASE_URL:?' in source


@pytest.mark.parametrize('as_json', [False, True])
@pytest.mark.parametrize('url', [
    'http://[v1.secret]', 'http://☃.net',
    'http://[v1.url-secret-canary]',
    'http://☃.secret-canary.net',
])
def test_preflight_invalid_httpx_url_refuses_safely(
        monkeypatch, tmp_path, capsys, as_json, url):
    from papra_suite import __main__ as cli

    env = {**BASE_ENV, 'LLM_BASE_URL': APPROVED,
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
