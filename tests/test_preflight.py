"""Offline ownership proof at the Docker/HTTP boundaries; no live writes."""
import asyncio
import copy
import json
import time
from types import SimpleNamespace

import httpx
import pytest

from papra_suite import preflight

PIN = ('ghcr.io/papra-hq/papra@sha256:'
       'd1f596a35332ad04d8a69d88a5e19bc82acd47f2bc2fe687dd2145b1ef5a8b19')
SHA = '3078ac59e953ee9a96e8f5ad7a967ae39e594037'
SECRET = 'secret-canary-DO-NOT-PRINT'


class BytesStream(httpx.AsyncByteStream):
    def __init__(self, content):
        self.content = content

    async def __aiter__(self):
        yield self.content


def mock_transport(handler):
    async def http(request):
        response = handler(request)
        # Mock JSON/content responses are eagerly read by HTTPX. Recreate the
        # wire stream so production aiter_raw tests real bounded raw reads.
        if response.is_stream_consumed:
            return httpx.Response(response.status_code, headers=response.headers,
                                  stream=BytesStream(response.content))
        return response
    return httpx.MockTransport(http)


@pytest.fixture
def proof(monkeypatch):
    monkeypatch.delenv('DOCKER_HOST', raising=False)
    container = {'Id': 'a' * 64, 'Image': 'sha256:' + 'b' * 64,
                 'State': {'Running': True, 'Restarting': False, 'Status': 'running',
                           'StartedAt': '2026-11-16T12:00:00Z'},
                 'Mounts': [],
                 'Config': {'WorkingDir': '/app', 'User': '',
                            'Entrypoint': ['docker-entrypoint.sh'],
                            'Cmd': ['pnpm', 'start:with-migrations'],
                            'Image': 'untrusted-tag',
                            'Env': ['DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false', SECRET]},
                 'NetworkSettings': {'Ports': {'1221/tcp': [
                     {'HostIp': '127.0.0.1', 'HostPort': '12210'}]}}}
    image = {'Id': container['Image'], 'RepoDigests': [PIN],
             'Config': {'WorkingDir': '/app', 'User': '',
                            'Entrypoint': ['docker-entrypoint.sh'],
                        'Cmd': ['pnpm', 'start:with-migrations'], 'Volumes': None, 'Env': []}}
    context = {'Name': 'desktop-linux', 'Endpoints': {'docker': {'Host': 'unix:///tmp/docker.sock'}}}
    calls = []
    state = SimpleNamespace(container=container, image=image, context=context,
                            second=None, response=None, calls=calls, requests=[])

    def docker(args):
        calls.append(args)
        if args[:2] == ['context', 'inspect']:
            return [state.context]
        if args[-3:-1] == ['container', 'inspect']:
            count = sum(c[-3:-1] == ['container', 'inspect'] for c in calls)
            return [state.second if count == 2 and state.second is not None else state.container]
        assert args[-3:-1] == ['image', 'inspect']
        return [state.image]

    def http(request):
        state.requests.append(request)
        assert request.method == 'GET' and str(request.url) == 'http://127.0.0.1:12210/api/config'
        assert 'authorization' not in request.headers and 'cookie' not in request.headers
        if state.response is not None:
            return state.response
        return httpx.Response(200, json={'config': {'version': '26.7.1', 'gitCommitSha': SHA,
                                                   SECRET: SECRET}})

    monkeypatch.setattr(preflight, '_docker_json', docker)
    state.transport = mock_transport(http)
    return state


def run(proof, **kwargs):
    return preflight.verify_ownership(
        SimpleNamespace(legacy_workers=False, papra_base_url='http://127.0.0.1:12210',
                        papra_api_key=SECRET),
        'scratch-papra', transport=proof.transport, **kwargs)


def test_complete_proof_and_allowlisted_output(proof):
    assert run(proof) == {'result': 'PASS', 'papra_extraction': 'disabled',
                          'reason': 'verified_disabled', 'legacy_workers': 'disabled',
                          'scope': 'point_in_time_configuration'}
    assert len(proof.calls) == 4 and len(proof.requests) == 1
    assert SECRET not in json.dumps(run(proof))


@pytest.mark.parametrize(('env', 'status'), [
    ([], 'enabled'), (['CONTENT_EXTRACTION_ENABLED=false'], 'enabled'),
    (['DOCUMENTS_CONTENT_EXTRACTION_ENABLED=true'], 'enabled'),
    (['DOCUMENTS_CONTENT_EXTRACTION_ENABLED=FALSE'], 'unknown'),
    (['DOCUMENTS_CONTENT_EXTRACTION_ENABLED='], 'unknown'),
    (['DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false'] * 2, 'unknown'),
])
def test_only_exact_running_environment_is_evidence(proof, env, status):
    proof.container['Config']['Env'] = env
    result = run(proof)
    assert result['result'] == 'FAIL' and result['papra_extraction'] == status


@pytest.mark.parametrize('change', [
    lambda p: p.container['State'].update(Running=False),
    lambda p: p.container['State'].update(Restarting=True),
    lambda p: p.image.update(RepoDigests=['wrong@sha256:abc']),
    lambda p: p.image.update(Id='wrong'),
    lambda p: p.context['Endpoints']['docker'].update(Host='ssh://host'),
    lambda p: p.context['Endpoints']['docker'].update(Host='tcp://127.0.0.1:2375'),
    lambda p: p.container['NetworkSettings']['Ports']['1221/tcp'][0].update(HostPort='12211'),
    lambda p: p.container['NetworkSettings']['Ports']['1221/tcp'][0].update(HostIp='0.0.0.0'),
    lambda p: p.container['NetworkSettings']['Ports'].update({'80/tcp': [
        {'HostIp': '127.0.0.1', 'HostPort': '12210'}]}),
])
def test_unproven_identity_fails_closed(proof, change):
    change(proof)
    assert run(proof)['result'] == 'FAIL'


@pytest.mark.parametrize('url', ['https://127.0.0.1:12210', 'http://localhost:12210',
    'http://127.0.0.1:12210/proxy', 'http://u:p@127.0.0.1:12210',
    'http://127.0.0.1:12210?q=secret', 'http://127.0.0.1:12210/#f',
    'http://100.64.0.1:12210'])
def test_only_direct_literal_loopback_origin(proof, url):
    assert run(proof, papra_url=url)['result'] == 'FAIL'
    assert not proof.requests


@pytest.mark.parametrize('field', ['Id', 'Image', 'State', 'Config', 'NetworkSettings', 'Mounts'])
def test_changed_snapshot_refused(proof, field):
    proof.second = copy.deepcopy(proof.container)
    proof.second[field] = None
    assert run(proof)['reason'] == 'container_changed'


@pytest.mark.parametrize('response', [
    httpx.Response(200, text='<html>' + SECRET),
    httpx.Response(200, content=b'{', headers={'content-type': 'application/json'}),
    httpx.Response(200, json={'config': {'version': SECRET, 'gitCommitSha': SHA}}),
    httpx.Response(200, json={'version': '26.7.1', 'gitCommitSha': SHA}),
    httpx.Response(302, headers={'location': 'http://remote/' + SECRET}),
    httpx.Response(200, content=b'x' * 65537, headers={'content-type': 'application/json'}),
    httpx.Response(200, content=b'', headers={'content-type': 'application/json',
                                           'content-encoding': 'gzip'}),
])
def test_public_api_never_trusts_spa_redirect_encoding_or_reflected_secrets(proof, response):
    proof.response = response
    result = run(proof)
    assert result['result'] == 'FAIL'
    assert SECRET not in json.dumps(result)
    assert len(proof.requests) == 1


def test_docker_host_override_refused_before_commands(proof, monkeypatch):
    monkeypatch.setenv('DOCKER_HOST', 'unix:///tmp/other.sock')
    assert run(proof)['result'] == 'FAIL'
    assert not proof.calls


@pytest.mark.parametrize('identifier', ['-x', 'name\nother', 'a;echo secret', ''])
def test_container_identifier_not_options_or_shell(proof, identifier):
    result = preflight.verify_ownership(SimpleNamespace(legacy_workers=False), identifier)
    assert result['result'] == 'FAIL' and not proof.calls


def test_legacy_invocation_on_refused(proof):
    result = preflight.verify_ownership(
        SimpleNamespace(legacy_workers=True, papra_base_url='http://127.0.0.1:12210'),
        'scratch', transport=proof.transport)
    assert result['result'] == 'FAIL' and result['legacy_workers'] == 'enabled'


@pytest.mark.parametrize('error', [OSError(SECRET), TimeoutError(SECRET)])
def test_docker_errors_are_fixed_metadata(proof, monkeypatch, error):
    def fail(args):
        raise error
    monkeypatch.setattr(preflight, '_docker_json', fail)
    result = run(proof)
    assert result['result'] == 'FAIL' and SECRET not in json.dumps(result)


def test_cli_dispatch_and_secret_config_guard(monkeypatch, capsys):
    import sys

    from papra_suite import __main__
    from papra_suite.config import ConfigError
    monkeypatch.setattr(sys, 'argv', ['papra-suite', 'preflight', '--json',
                                    '--papra-container', 'scratch'])
    monkeypatch.setattr(__main__, 'load_config', lambda: SimpleNamespace())
    monkeypatch.setattr(preflight, 'run_preflight', lambda c, a: 42)
    assert __main__.main() == 42

    def bad():
        raise ConfigError(SECRET)
    monkeypatch.setattr(__main__, 'load_config', bad)
    assert __main__.main() == 2
    assert SECRET not in capsys.readouterr().err


def test_public_client_disables_ambient_credentials_proxies_and_redirects(proof, monkeypatch):
    original = httpx.AsyncClient
    seen = []

    def client(**kwargs):
        seen.append(kwargs)
        return original(**kwargs)
    monkeypatch.setattr(preflight.httpx, 'AsyncClient', client)
    assert run(proof)['result'] == 'PASS'
    assert seen[0]['trust_env'] is False and seen[0]['follow_redirects'] is False
    assert set(seen[0]) == {'trust_env', 'follow_redirects', 'timeout', 'transport'}


def test_cli_fixed_json_text_and_exit_status(proof, capsys, monkeypatch):
    monkeypatch.setattr(preflight, 'verify_ownership', lambda *a, **k: {
        'result': 'FAIL', 'reason': 'papra_extraction_enabled', 'papra_extraction': 'enabled',
        'legacy_workers': 'disabled', 'scope': 'point_in_time_configuration'})
    args = SimpleNamespace(json=True, papra_container='scratch', papra_url=None)
    assert preflight.run_preflight(SimpleNamespace(), args) == 2
    facts = json.loads(capsys.readouterr().out)
    assert set(facts) == {'result', 'reason', 'papra_extraction', 'legacy_workers', 'scope'}
    args.json = False
    assert preflight.run_preflight(SimpleNamespace(), args) == 2
    output = capsys.readouterr().out
    assert 'FAIL' in output and 'invocation only' in output and SECRET not in output


@pytest.mark.parametrize('kind', ['success', 'error', 'large', 'timeout', 'invalid'])
def test_real_bounded_runner_with_fake_process_boundary(monkeypatch, kind):
    """Real selector/pipe reads, fake executable only; no Docker commands executed."""
    import subprocess
    import sys

    popen = subprocess.Popen
    calls = []
    scripts = {
        'success': "print('[{\"Name\": \"local\"}]')",
        'error': f"import sys; print('{SECRET}', file=sys.stderr); sys.exit(2)",
        'large': "import os; os.write(1, b'x' * 100000)",
        'timeout': "import time; time.sleep(5)",
        'invalid': f"print('{SECRET}')",
    }

    def fake(command, **kwargs):
        calls.append((command, kwargs))
        return popen([sys.executable, '-c', scripts[kind]], **kwargs)
    monkeypatch.setattr(preflight.subprocess, 'Popen', fake)
    monkeypatch.setattr(preflight, 'DOCKER_LIMIT', 1024)
    monkeypatch.setattr(preflight, 'TIMEOUT', 0.2)
    if kind == 'success':
        assert preflight._docker_json(['context', 'inspect']) == [{'Name': 'local'}]
    else:
        # JSON errors too must be converted to fixed reasons by verify_ownership.
        with pytest.raises((preflight.Refusal, ValueError)):
            preflight._docker_json(['context', 'inspect'])
    assert calls[0][0] == ['docker', 'context', 'inspect']
    assert calls[0][1] == {'stdin': subprocess.DEVNULL, 'stdout': subprocess.PIPE,
                           'stderr': subprocess.DEVNULL, 'shell': False, 'env': None}


@pytest.mark.parametrize('body', [
    b'{"config":{"version":"26.7.1","gitCommitSha":"' + SHA.encode() +
    b'","version":"26.7.1"}}',
    b'{"config":{"version":"26.7.1","gitCommitSha":"' + SHA.encode() + b'"},"x":NaN}',
])
def test_strict_json_rejects_duplicate_keys_and_nonfinite_values(proof, body):
    proof.response = httpx.Response(200, content=body, headers={'content-type': 'application/json'})
    assert run(proof)['result'] == 'FAIL'


def test_exact_read_only_docker_allowlist(proof):
    assert run(proof)['result'] == 'PASS'
    prefix = ['--host', 'unix:///tmp/docker.sock']
    assert proof.calls == [
        ['context', 'inspect'], [*prefix, 'container', 'inspect', 'scratch-papra'],
        [*prefix, 'image', 'inspect', proof.container['Image']],
        [*prefix, 'container', 'inspect', 'scratch-papra']]


@pytest.mark.parametrize('bad', [None, {}, [], {'config': []}, {'config': {'version': SECRET}}])
def test_unexpected_api_shapes_never_reflect_data(proof, bad):
    proof.response = httpx.Response(200, json=bad)
    result = run(proof)
    assert result['result'] == 'FAIL' and SECRET not in json.dumps(result)


@pytest.mark.parametrize('change', [
    lambda c: c['State'].update(StartedAt='2026-11-16T13:00:00Z'),
    lambda c: c['Config'].update(Env=['DOCUMENTS_CONTENT_EXTRACTION_ENABLED=true']),
    lambda c: c['NetworkSettings']['Ports']['1221/tcp'][0].update(HostPort='12211'),
])
def test_restart_environment_or_binding_change_invalidates_disabled_proof(proof, change):
    proof.second = copy.deepcopy(proof.container)
    change(proof.second)
    result = run(proof)
    assert result['reason'] == 'container_changed'
    assert result['papra_extraction'] == 'unknown' and result['result'] == 'FAIL'


def test_wrong_commit_refused_even_with_matching_version(proof):
    proof.response = httpx.Response(200, json={'config': {'version': '26.7.1',
                                                       'gitCommitSha': SECRET}})
    assert run(proof)['reason'] == 'public_build_unmeasured'


def test_no_http_for_unrelated_container(proof):
    proof.container['NetworkSettings']['Ports'] = {'1221/tcp': [
        {'HostIp': '127.0.0.1', 'HostPort': '19999'}]}
    assert run(proof)['reason'] == 'published_binding_mismatch'
    assert not proof.requests


def test_duplicate_binding_refused(proof):
    proof.container['NetworkSettings']['Ports']['1221/tcp'] *= 2
    assert run(proof)['result'] == 'FAIL'
    assert not proof.requests


def test_ipv6_literal_binding_proof(proof):
    proof.container['NetworkSettings']['Ports']['1221/tcp'][0]['HostIp'] = '::1'

    def http(request):
        assert str(request.url) == 'http://[::1]:12210/api/config'
        return httpx.Response(200, json={'config': {'version': '26.7.1', 'gitCommitSha': SHA}})
    proof.transport = mock_transport(http)
    assert run(proof, papra_url='http://[::1]:12210')['result'] == 'PASS'


@pytest.mark.parametrize('mode', ['oversize', 'slow', 'connect_error'])
def test_streamed_body_limits_and_http_errors_are_bounded(proof, monkeypatch, mode):
    closed = False

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            if mode == 'slow':
                await asyncio.sleep(0.1)
            yield b' ' * 32768
            yield b' ' * 32768
            yield b' '

        async def aclose(self):
            nonlocal closed
            closed = True

    def http(request):
        if mode == 'connect_error':
            raise httpx.ConnectError(SECRET)
        return httpx.Response(200, stream=Stream(), headers={'content-type': 'application/json'})
    if mode == 'slow':
        monkeypatch.setattr(preflight, 'TIMEOUT', 0.02)
    proof.transport = mock_transport(http)
    started = time.monotonic()
    result = run(proof)
    assert result['result'] == 'FAIL' and SECRET not in json.dumps(result)
    assert time.monotonic() - started < 0.5
    assert closed or mode == 'connect_error'


@pytest.mark.parametrize('change', [
    lambda p: p.container['Config'].update(Entrypoint=['sh', '-c',
        'export DOCUMENTS_CONTENT_EXTRACTION_ENABLED=true; exec pnpm start:with-migrations']),
    lambda p: p.container['Config'].update(Cmd=['node', 'custom.js']),
    lambda p: p.container['Config'].update(WorkingDir='/tmp'),
    lambda p: p.container['Config'].update(User='other'),
    lambda p: p.container['Config']['Env'].append('HOME=/tmp'),
    lambda p: p.container['Config'].pop('Entrypoint'),
    lambda p: p.image['Config'].pop('Cmd'),
    lambda p: p.container['Config'].update(Cmd='pnpm start:with-migrations'),
    lambda p: p.container.update(Mounts=[{'Destination': '/app'}]),
    lambda p: p.container.update(Mounts=[{'Destination': '/usr/local/bin/docker-entrypoint.sh'}]),
    lambda p: p.container.update(Mounts=[{'Destination': '/unknown'}]),
    lambda p: p.container.pop('Mounts'),
    lambda p: p.image['Config'].pop('Volumes'),
    lambda p: p.container['Config']['Env'].append('NODE_OPTIONS=--require=/tmp/inject.js'),
    lambda p: p.container['Config']['Env'].append('NODE_PATH=/tmp/modules'),
    lambda p: p.container['Config']['Env'].append('LD_PRELOAD=/tmp/inject.so'),
    lambda p: p.container['Config']['Env'].append('PATH=/tmp/bin'),
    lambda p: p.container['Config']['Env'].append('BASH_ENV=/tmp/startup'),
])
def test_unmeasured_launch_refused_before_http(proof, change):
    change(proof)
    result = run(proof)
    assert result['reason'] == 'container_launch_unknown'
    assert result['papra_extraction'] == 'unknown' and result['result'] == 'FAIL'
    assert not proof.requests


def test_only_image_declared_data_mounts_and_baseline_runtime_env_allowed(proof):
    proof.image['Config']['Volumes'] = {'/var/lib/papra-data': {}}
    proof.container['Mounts'] = [{'Destination': '/var/lib/papra-data', 'Type': 'volume'}]
    proof.image['Config']['Env'] = ['NODE_OPTIONS=--max-old-space-size=512']
    proof.container['Config']['Env'].extend(proof.image['Config']['Env'])
    assert run(proof)['result'] == 'PASS'


def test_context_switch_after_initial_inspection_cannot_retarget_daemon(proof, monkeypatch):
    original = preflight._docker_json

    def docker(args):
        result = copy.deepcopy(original(args))
        if args == ['context', 'inspect']:
            proof.context['Endpoints']['docker']['Host'] = 'ssh://other-daemon'
        return result
    monkeypatch.setattr(preflight, '_docker_json', docker)
    monkeypatch.setenv('DOCKER_CONTEXT', 'mutable-context')
    assert run(proof)['result'] == 'PASS'
    assert all(c[:2] == ['--host', 'unix:///tmp/docker.sock'] for c in proof.calls[1:])
    assert all('--context' not in c for c in proof.calls[1:])


def test_overall_deadline_includes_slow_headers_and_informational_phase(proof, monkeypatch):
    closed = False
    cancelled = False
    body_entered = False

    class Body(BytesStream):
        async def __aiter__(self):
            nonlocal body_entered
            body_entered = True
            async for chunk in super().__aiter__():
                yield chunk

    class SlowHeaders(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            # Models response headers/1xx trickling without final response headers.
            nonlocal cancelled
            try:
                for _ in range(200):
                    await asyncio.sleep(0.005)
                return httpx.Response(200, stream=Body(b'{}'),
                                      headers={'content-type': 'application/json'})
            finally:
                cancelled = True

        async def aclose(self):
            nonlocal closed
            closed = True

    proof.transport = SlowHeaders()
    monkeypatch.setattr(preflight, 'TIMEOUT', 0.03)
    started = time.monotonic()
    result = run(proof)
    assert result['result'] == 'FAIL'
    assert time.monotonic() - started < 0.5
    assert closed and cancelled and not body_entered


def test_pinned_endpoint_runner_removes_selector_and_tls_environment(monkeypatch):
    import subprocess
    import sys

    original = subprocess.Popen
    calls = []
    overrides = {'DOCKER_HOST', 'DOCKER_CONTEXT', 'DOCKER_TLS', 'DOCKER_TLS_VERIFY',
                 'DOCKER_CERT_PATH'}
    for key in overrides:
        monkeypatch.setenv(key, SECRET)

    def fake(command, **kwargs):
        calls.append((command, kwargs))
        return original([sys.executable, '-c', "print('[]')"], **kwargs)

    monkeypatch.setattr(preflight.subprocess, 'Popen', fake)
    args = ['--host', 'unix:///tmp/docker.sock', 'container', 'inspect', 'scratch']
    assert preflight._docker_json(args) == []
    assert calls[0][0] == ['docker', *args]
    assert not overrides.intersection(calls[0][1]['env'])
    assert calls[0][1]['env']['PATH'] == preflight.os.environ['PATH']
