"""ROADMAP12a exact operator-approved model origin and reported-config preflight.

Approval provenance: the user explicitly approved this origin verbatim for both
LLM_BASE_URL and OMLX_BASE_URL. It is not approval of private networks or Tailscale
in general. Health reports configuration, not enforcement of backend egress.
"""
import asyncio
import json
from urllib.parse import urlsplit

from httpx import InvalidURL

APPROVED_MODEL_ORIGIN = 'https://omlx.snowy-byzantine.ts.net'
SCOPE = 'point_in_time_reported_configuration'


def validate_model_url(value: str, *, allow_path: bool = False) -> str:
    """Return a canonical URL or a fixed, credential-safe refusal before HTTP.

    Suite clients require a root base; only reported Kreuzakt configuration may
    carry a path (the measured upstream contract requires /v1). No origin discovery,
    DNS, redirects, environment override or network-range exemption is involved.
    """
    refusal = 'model_origin_unapproved'
    if (not isinstance(value, str) or not value
            or any(c.isspace() or not c.isprintable() for c in value)
            or any(c in value for c in ('\\', '?', '#'))):
        raise ValueError(refusal)
    try:
        parsed = urlsplit(value)
        approved = urlsplit(APPROVED_MODEL_ORIGIN)
        default_port = 443 if approved.scheme == 'https' else 80
        port = approved.port or default_port
        # Match the raw authority too: urlsplit/httpx normalization must not
        # erase empty ports, userinfo, encoded hostnames or ambiguous syntax.
        authorities = {approved.netloc.lower(), f'{approved.hostname}:{port}'}
        if (parsed.scheme.lower() != approved.scheme
                or parsed.netloc.lower() not in authorities
                or parsed.hostname != approved.hostname
                or (parsed.port or default_port) != port
                or parsed.username is not None or parsed.password is not None
                or '%' in parsed.netloc
                or (not allow_path and parsed.path not in ('', '/'))):
            raise ValueError(refusal)
    except ValueError:
        raise ValueError(refusal) from None
    path = parsed.path if allow_path else ''
    return APPROVED_MODEL_ORIGIN + path


def add_subparser(sub):
    parser = sub.add_parser('model-preflight', help=(
        'read-only point-in-time check of reported Kreuzakt model origins; not egress proof'))
    parser.add_argument('--json', action='store_true', help='emit allowlisted facts as JSON')


POLICY_REFUSAL_REASONS = frozenset({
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


async def require_reported_model_policy(client):
    """Fresh read through the submission client's own safe health transport."""
    from papra_suite.kreuzakt_client import KreuzaktError

    try:
        body = await client.health()
    except (KreuzaktError, ValueError, InvalidURL):
        raise ModelPolicyRefusal('health_unavailable') from None
    facts = _health_policy(body)
    if facts['status'] != 'approved':
        raise ModelPolicyRefusal(facts['reason'])
    return facts


async def _reported_policy(config):
    from papra_suite.kreuzakt_client import KreuzaktClient, KreuzaktError

    try:
        async with KreuzaktClient(config.kreuzakt_base_url, timeout_s=5.0) as client:
            return await require_reported_model_policy(client)
    except ModelPolicyRefusal as error:
        return {'status': 'refused', 'reason': error.reason}
    except (KreuzaktError, ValueError, InvalidURL):
        return {'status': 'refused', 'reason': 'health_unavailable'}


def _health_policy(body):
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
            validate_model_url(value, allow_path=True)
        except ValueError:
            return {'status': 'refused', 'reason': 'reported_model_origin_unapproved'}
        origins[fact] = APPROVED_MODEL_ORIGIN
    return {'status': 'approved', 'reason': 'reported_origins_approved',
            'suite_origin': APPROVED_MODEL_ORIGIN, **origins}


def run_model_preflight(config, args):
    # load_config has already validated the suite root URL. No Store, migrations,
    # model request, credential requirement or service lifecycle action belongs here.
    facts = {'scope': SCOPE, **asyncio.run(_reported_policy(config))}
    if args.json:
        print(json.dumps(facts, sort_keys=True))
    else:
        print('; '.join(f'{key}: {value}' for key, value in facts.items()))
    return 0 if facts['status'] == 'approved' else 2
