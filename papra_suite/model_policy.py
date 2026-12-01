"""Operator-configured model origin policy and reported-config preflight.

When PAPRA_APPROVED_MODEL_ORIGIN is configured, suite startup and LLMClient
enforce that exact canonical origin (e.g. a Bifrost or local/tailnet router).
`model-preflight` is a point-in-time read-only operator check of Kreuzakt's
reported health configuration; health reports configuration, not backend egress.
"""
import asyncio
import ipaddress
import json
from urllib.parse import urlsplit

from httpx import URL, InvalidURL

SCOPE = 'point_in_time_reported_configuration'


def parse_approved_origin(value: str) -> str:
    """Validate and canonicalize an explicit http(s) origin (`scheme://netloc`)."""
    refusal = 'model_origin_unapproved'
    if (not isinstance(value, str) or not value
            or any(c.isspace() or not c.isprintable() for c in value)
            or any(c in value for c in ('\\', '?', '#'))):
        raise ValueError(refusal)
    try:
        parsed = urlsplit(value)
        scheme = parsed.scheme.lower()
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        raise ValueError(refusal) from None
    if (scheme not in ('http', 'https')
            or not hostname
            or parsed.username is not None or parsed.password is not None
            or '%' in parsed.netloc
            or parsed.path not in ('', '/')):
        raise ValueError(refusal)
    if ':' in hostname:
        try:
            ipaddress.IPv6Address(hostname)
        except ValueError:
            raise ValueError(refusal) from None
        host_part = f'[{hostname}]'
    else:
        host_part = hostname
    if port is None:
        if parsed.netloc.lower() != host_part:
            raise ValueError(refusal)
        canonical = f'{scheme}://{host_part}'
    else:
        if not (1 <= port <= 65535) or parsed.netloc.lower() != f'{host_part}:{port}':
            raise ValueError(refusal)
        default_port = 443 if scheme == 'https' else 80
        netloc = host_part if port == default_port else f'{host_part}:{port}'
        canonical = f'{scheme}://{netloc}'
    try:
        _ = URL(canonical).host
    except (InvalidURL, ValueError):
        raise ValueError(refusal) from None
    return canonical


def validate_model_url(value: str, *, approved_origin: str, allow_path: bool = False) -> str:
    """Return a canonical URL or a fixed, credential-safe refusal before HTTP.

    Suite clients require a root base; only reported Kreuzakt configuration may
    carry a path (the measured upstream contract requires /v1). No origin discovery,
    DNS, redirects, environment override or network-range exemption is involved.
    """
    refusal = 'model_origin_unapproved'
    canonical_origin = parse_approved_origin(approved_origin)
    if (not isinstance(value, str) or not value
            or any(c.isspace() or not c.isprintable() for c in value)
            or any(c in value for c in ('\\', '?', '#'))):
        raise ValueError(refusal)
    try:
        parsed = urlsplit(value)
        approved = urlsplit(canonical_origin)
        default_port = 443 if approved.scheme == 'https' else 80
        approved_port = approved.port or default_port
        host_part = f'[{approved.hostname}]' if ':' in approved.hostname else approved.hostname
        # Match the raw authority too: urlsplit/httpx normalization must not
        # erase empty ports, userinfo, encoded hostnames or ambiguous syntax.
        authorities = ({host_part, f'{host_part}:{default_port}'}
                       if approved_port == default_port
                       else {f'{host_part}:{approved_port}'})
        parsed_port = parsed.port
        if (parsed.scheme.lower() != approved.scheme
                or parsed.netloc.lower() not in authorities
                or parsed.hostname != approved.hostname
                or (parsed_port if parsed_port is not None else default_port) != approved_port
                or parsed.username is not None or parsed.password is not None
                or '%' in parsed.netloc
                or (not allow_path and parsed.path not in ('', '/'))):
            raise ValueError(refusal)
    except ValueError:
        raise ValueError(refusal) from None
    path = parsed.path if allow_path else ''
    return canonical_origin + path


def add_subparser(sub):
    parser = sub.add_parser('model-preflight', help=(
        'read-only point-in-time check of reported Kreuzakt model origins; not egress proof'))
    parser.add_argument('--json', action='store_true', help='emit allowlisted facts as JSON')


POLICY_REFUSAL_REASONS = frozenset({
    'approved_model_origin_missing',
    'health_unavailable', 'health_status_unknown', 'reported_model_url_missing',
    'reported_model_url_unknown', 'reported_model_origin_unapproved',
})


class ModelPolicyRefusal(Exception):
    """Fixed allowlisted reason; never includes reported URLs or health bodies."""

    def __init__(self, reason: str):
        if reason not in POLICY_REFUSAL_REASONS:
            raise ValueError('invalid_policy_reason')
        self.reason = reason
        super().__init__(reason)


async def require_reported_model_policy(client, *, approved_origin: str):
    """Fresh read through the submission client's own safe health transport."""
    from papra_suite.kreuzakt_client import KreuzaktError

    if not isinstance(approved_origin, str) or not approved_origin.strip():
        raise ModelPolicyRefusal('approved_model_origin_missing')
    canonical = parse_approved_origin(approved_origin)
    try:
        body = await client.health()
    except (KreuzaktError, ValueError, InvalidURL):
        raise ModelPolicyRefusal('health_unavailable') from None
    facts = _health_policy(body, approved_origin=canonical)
    if facts['status'] != 'approved':
        raise ModelPolicyRefusal(facts['reason'])
    return facts


async def _reported_policy(config):
    from papra_suite.kreuzakt_client import KreuzaktClient, KreuzaktError

    origin = config.approved_model_origin
    if not isinstance(origin, str) or not origin.strip():
        return {'status': 'refused', 'reason': 'approved_model_origin_missing'}
    canonical = parse_approved_origin(origin)
    try:
        async with KreuzaktClient(config.kreuzakt_base_url, timeout_s=5.0) as client:
            return await require_reported_model_policy(
                client, approved_origin=canonical
            )
    except ModelPolicyRefusal as error:
        return {'status': 'refused', 'reason': error.reason}
    except (KreuzaktError, ValueError, InvalidURL):
        return {'status': 'refused', 'reason': 'health_unavailable'}


def _health_policy(body, *, approved_origin: str):
    if not isinstance(approved_origin, str) or not approved_origin.strip():
        return {'status': 'refused', 'reason': 'approved_model_origin_missing'}
    try:
        canonical_origin = parse_approved_origin(approved_origin)
    except ValueError:
        return {'status': 'refused', 'reason': 'reported_model_origin_unapproved'}
    if not isinstance(body, dict):
        return {'status': 'refused', 'reason': 'health_unavailable'}
    if body.get('status') != 'ok':
        return {'status': 'refused', 'reason': 'health_status_unknown'}
    origins = {}
    for key, fact in [('openai_base_url', 'openai_origin'), ('ocr_base_url', 'ocr_origin')]:
        if key not in body:
            return {'status': 'refused', 'reason': 'reported_model_url_missing'}
        value = body[key]
        if not isinstance(value, str) or not value:
            return {'status': 'refused', 'reason': 'reported_model_url_unknown'}
        try:
            validate_model_url(value, approved_origin=canonical_origin, allow_path=True)
        except ValueError:
            return {'status': 'refused', 'reason': 'reported_model_origin_unapproved'}
        origins[fact] = canonical_origin
    return {'status': 'approved', 'reason': 'reported_origins_approved',
            'suite_origin': canonical_origin, **origins}


def run_model_preflight(config, args):
    # load_config has already validated the suite root URL. No Store, migrations,
    # model request, credential requirement or service lifecycle action belongs here.
    origin = config.approved_model_origin
    if not isinstance(origin, str) or not origin.strip():
        result = {'status': 'refused', 'reason': 'approved_model_origin_missing'}
    else:
        parse_approved_origin(origin)
        result = asyncio.run(_reported_policy(config))
    facts = {'scope': SCOPE, **result}
    if args.json:
        print(json.dumps(facts, sort_keys=True))
    else:
        print('; '.join(f'{key}: {value}' for key, value in facts.items()))
    return 0 if facts['status'] == 'approved' else 2
