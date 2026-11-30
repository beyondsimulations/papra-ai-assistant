"""Host-only, read-only point-in-time extraction ownership verification.

Docker operator trust is assumed. Nothing here changes a service or opens SQLite.
Only the measured image has known environment semantics; other builds fail closed.
"""
import asyncio
import json
import os
import re
import selectors
import subprocess
import time
from urllib.parse import urlsplit

import httpx

REPO_DIGEST = ('ghcr.io/papra-hq/papra@sha256:'
               'd1f596a35332ad04d8a69d88a5e19bc82acd47f2bc2fe687dd2145b1ef5a8b19')
VERSION = '26.7.1'
COMMIT = '3078ac59e953ee9a96e8f5ad7a967ae39e594037'
EXTRACTION_ENV = 'DOCUMENTS_CONTENT_EXTRACTION_ENABLED'
DOCKER_LIMIT = 1024 * 1024
HTTP_LIMIT = 65536
TIMEOUT = 5
IDENTIFIER = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z')
IMAGE_ID = re.compile(r'sha256:[0-9a-f]{64}\Z')


class Refusal(Exception):
    """Only fixed reason codes, never foreign error messages."""


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Refusal('json_invalid')
        result[key] = value
    return result


def _nonfinite(value):
    raise Refusal('json_invalid')


def _json(data):
    return json.loads(data, object_pairs_hook=_unique_object, parse_constant=_nonfinite)


def _docker_json(args):
    """Bound stdout while reading; discard stderr, kill/reap on timeout or overflow.

    No shell, no environment dump, no unbounded communicate() buffering. This
    host command uses selectors on pipe descriptors (Unix host required).
    """
    # Context selection is used only for discovery. --host pins all daemon reads;
    # remove selector/TLS environment so it cannot change CLI flag precedence.
    env = {key: value for key, value in os.environ.items()
           if key not in {'DOCKER_CONTEXT', 'DOCKER_HOST', 'DOCKER_TLS',
                          'DOCKER_TLS_VERIFY', 'DOCKER_CERT_PATH'}} if '--host' in args else None
    with subprocess.Popen(['docker', *args], env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          shell=False) as process:
        try:
            data = bytearray()
            deadline = time.monotonic() + TIMEOUT
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not selector.select(remaining):
                        raise Refusal('docker_timeout')
                    chunk = os.read(process.stdout.fileno(), 65536)
                    if not chunk:
                        break
                    data.extend(chunk)
                    if len(data) > DOCKER_LIMIT:
                        raise Refusal('docker_output_limit')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise Refusal('docker_timeout')
            if process.wait(timeout=remaining) != 0:
                raise Refusal('docker_unavailable')
            return _json(data)
        finally:
            if process.poll() is None:
                process.kill()
            process.wait()


def _single(args):
    rows = _docker_json(args)
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise Refusal('docker_metadata_invalid')
    return rows[0]


def _local_context():
    if 'DOCKER_HOST' in os.environ:
        raise Refusal('docker_host_override')
    context = _single(['context', 'inspect'])
    name = context['Name']
    host = context['Endpoints']['docker']['Host']
    if not isinstance(name, str) or not IDENTIFIER.fullmatch(name):
        raise Refusal('docker_context_unknown')
    # Only local socket endpoints: a TCP loopback endpoint could forward elsewhere.
    if not isinstance(host, str) or not host.startswith('unix:///'):
        raise Refusal('docker_context_not_local')
    endpoint = urlsplit(host)
    if endpoint.netloc or endpoint.query or endpoint.fragment or not endpoint.path.startswith('/'):
        raise Refusal('docker_context_not_local')
    return ['--host', host]


def _origin(raw):
    if not isinstance(raw, str) or len(raw) > 256 or any(ord(c) <= 32 for c in raw):
        raise Refusal('direct_loopback_required')
    parsed = urlsplit(raw)
    if (parsed.scheme != 'http' or parsed.username is not None or parsed.password is not None
            or parsed.path not in ('', '/') or parsed.query or parsed.fragment
            or '?' in raw or '#' in raw or '\\' in raw):
        raise Refusal('direct_loopback_required')
    host = parsed.hostname
    if host not in ('127.0.0.1', '::1') or parsed.port is None:
        raise Refusal('direct_loopback_required')
    # Exact literal forms only, avoiding URL parser normalization surprises.
    authority = f'[{host}]' if host == '::1' else host
    origin = f'http://{authority}:{parsed.port}'
    if raw not in (origin, origin + '/'):
        raise Refusal('direct_loopback_required')
    return origin, host, parsed.port


def _snapshot(container, host, port):
    state = container['State']
    if (state['Running'] is not True or state['Restarting'] is not False
            or state['Status'] != 'running' or not state['StartedAt']):
        raise Refusal('container_not_running')
    if not re.fullmatch(r'[0-9a-f]{64}', container['Id']):
        raise Refusal('docker_metadata_invalid')
    if not IMAGE_ID.fullmatch(container['Image']):
        raise Refusal('docker_metadata_invalid')
    ports = container['NetworkSettings']['Ports']
    matches = []
    for backend, bindings in ports.items():
        for binding in bindings or []:
            if binding['HostPort'] == str(port):
                # Wildcard and alternate IP bindings on this port are ambiguous.
                matches.append((backend, binding['HostIp']))
    if matches != [('1221/tcp', host)]:
        raise Refusal('published_binding_mismatch')
    env = container['Config']['Env']
    if not isinstance(env, list) or any(not isinstance(item, str) for item in env):
        raise Refusal('docker_metadata_invalid')
    values = [item.partition('=')[2] for item in env
              if item.partition('=')[0] == EXTRACTION_ENV]
    if not values:
        extraction = 'enabled'  # measured default in the pinned release
    elif values == ['false']:
        extraction = 'disabled'
    elif values == ['true']:
        extraction = 'enabled'
    else:
        extraction = 'unknown'
    return extraction


def _normal_launch(container, image):
    """Only measured image defaults, with no unmeasured startup/code overrides."""
    try:
        actual, baseline = container['Config'], image['Config']
        for key in ('Entrypoint', 'Cmd'):
            # A missing key is not evidence of an explicitly null image default.
            for config in (actual, baseline):
                value = config[key]
                if value is not None and (not isinstance(value, list)
                        or any(not isinstance(part, str) for part in value)):
                    raise Refusal('container_launch_unknown')
            if actual[key] != baseline[key]:
                raise Refusal('container_launch_unknown')
        for key in ('WorkingDir', 'User'):
            if (not isinstance(baseline[key], str) or not isinstance(actual[key], str)
                    or actual[key] != baseline[key]):
                raise Refusal('container_launch_unknown')
        volumes = baseline['Volumes']
        if volumes is not None and (not isinstance(volumes, dict)
                or any(not isinstance(path, str) or not path.startswith('/')
                       or metadata != {} for path, metadata in volumes.items())):
            raise Refusal('container_launch_unknown')
        mounts = container['Mounts']
        if not isinstance(mounts, list):
            raise Refusal('container_launch_unknown')
        for mount in mounts:
            if (not isinstance(mount, dict) or mount['Destination'] not in (volumes or {})
                    or mount['Type'] not in ('volume', 'bind')):
                raise Refusal('container_launch_unknown')

        def runtime_env(config):
            env = config['Env']
            if not isinstance(env, list) or any(not isinstance(item, str) for item in env):
                raise Refusal('container_launch_unknown')
            # Node, pnpm/corepack, dynamic loader and shell startup/search hooks.
            # Values must match the trusted image, including absence/duplicates.
            names = {'PATH', 'ENV', 'BASH_ENV', 'SHELLOPTS', 'BASHOPTS', 'IFS',
                     'CDPATH', 'HOME', 'USER', 'LOGNAME', 'SHELL', 'XDG_CONFIG_HOME',
                     'XDG_DATA_HOME', 'GCONV_PATH', 'LOCPATH', 'OPENSSL_CONF',
                     'OPENSSL_MODULES', 'SSL_CERT_FILE', 'SSL_CERT_DIR'}
            prefixes = ('NODE_', 'LD_', 'DYLD_', 'NPM_', 'npm_', 'PNPM_', 'COREPACK_')
            return sorted(item for item in env
                          if item.partition('=')[0] in names
                          or item.partition('=')[0].startswith(prefixes))

        if runtime_env(actual) != runtime_env(baseline):
            raise Refusal('container_launch_unknown')
    except (KeyError, TypeError, AttributeError):
        raise Refusal('container_launch_unknown') from None


async def _public_build(origin, transport):
    # One cancellation deadline covers connect, headers (including 1xx), and body.
    # Deliberately NOT PapraClient: no keys, cookies, proxy environment or redirects.
    async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=TIMEOUT,
                                 transport=transport) as client:
        async with asyncio.timeout(TIMEOUT):
            async with client.stream('GET', origin + '/api/config',
                                     headers={'Accept': 'application/json',
                                              'Accept-Encoding': 'identity'}) as response:
                if (response.status_code != 200
                        or response.headers.get('content-type', '').split(';')[0].strip().lower()
                        != 'application/json'
                        or response.headers.get('content-encoding', 'identity').lower()
                        != 'identity'):
                    raise Refusal('public_config_invalid')
                length = response.headers.get('content-length')
                if length is not None and (not length.isdecimal() or int(length) > HTTP_LIMIT):
                    raise Refusal('public_config_invalid')
                body = bytearray()
                async for chunk in response.aiter_raw():
                    body.extend(chunk)
                    if len(body) > HTTP_LIMIT:
                        raise Refusal('public_config_invalid')
                payload = _json(body)
                if (payload['config']['version'] != VERSION
                        or payload['config']['gitCommitSha'] != COMMIT):
                    raise Refusal('public_build_unmeasured')


def verify_ownership(config, container, *, papra_url=None, transport=None):
    """Return an exact, fixed vocabulary: never return raw Docker/HTTP/config data."""
    legacy = 'enabled' if config.legacy_workers else 'disabled'
    result = {'result': 'FAIL', 'papra_extraction': 'unknown',
              'reason': 'verification_unavailable', 'legacy_workers': legacy,
              'scope': 'point_in_time_configuration'}
    try:
        if not isinstance(container, str) or not IDENTIFIER.fullmatch(container):
            raise Refusal('invalid_container_identifier')
        origin, host, port = _origin(papra_url if papra_url is not None else config.papra_base_url)
        context = _local_context()
        command = [*context, 'container', 'inspect', container]
        before = _single(command)
        extraction = _snapshot(before, host, port)
        image = _single([*context, 'image', 'inspect', before['Image']])
        if (image['Id'] != before['Image'] or not isinstance(image['RepoDigests'], list)
                or REPO_DIGEST not in image['RepoDigests']):
            raise Refusal('image_unmeasured')
        _normal_launch(before, image)
        asyncio.run(_public_build(origin, transport))
        after = _single(command)
        # Compare all relevant raw fields without ever exporting them.
        if any(before[key] != after.get(key) for key in
               ('Id', 'Image', 'State', 'Config', 'NetworkSettings', 'Mounts')):
            raise Refusal('container_changed')
        _snapshot(after, host, port)
        result['papra_extraction'] = extraction
        if extraction == 'enabled':
            result['reason'] = 'papra_extraction_enabled'
        elif extraction == 'unknown':
            result['reason'] = 'papra_extraction_unknown'
        elif legacy != 'disabled':
            result['reason'] = 'legacy_workers_enabled'
        else:
            result.update(result='PASS', reason='verified_disabled')
    except Refusal as error:
        result['reason'] = str(error)
    except (OSError, TimeoutError, subprocess.SubprocessError, ValueError, TypeError,
            KeyError, AttributeError, RecursionError, httpx.HTTPError):
        # No foreign error strings: inspect/API responses and config may carry secrets.
        result['reason'] = 'verification_unavailable'
        result['papra_extraction'] = 'unavailable'
    return result


def add_subparser(sub):
    parser = sub.add_parser('preflight', help='host-only read-only extraction ownership snapshot')
    parser.add_argument('--papra-container', required=True,
                        help='explicit local container name or ID')
    parser.add_argument('--papra-url', help='direct HTTP literal-loopback published origin')
    parser.add_argument('--json', action='store_true')


def run_preflight(config, args):
    facts = verify_ownership(config, args.papra_container, papra_url=args.papra_url)
    if args.json:
        print(json.dumps(facts))
    else:
        print(f"extraction ownership: {facts['result']} ({facts['reason']})")
        print(f"Papra extraction: {facts['papra_extraction']}; "
              f"legacy workers (invocation only): {facts['legacy_workers']}")
        print('Point-in-time configuration only; not deployment readiness or daemon config proof.')
    return 0 if facts['result'] == 'PASS' else 2
