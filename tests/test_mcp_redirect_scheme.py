"""One spelling of the MCP endpoint, and no redirect on the way to it.

`tests/test_mcp_server_auth.py` covers what the listener answers, and
`tests/test_mcp_listener_lifecycle.py` covers whether the process
survives. Neither noticed an oddity
of the built app, measured before it was fixed: `GET /mcp/` answered **307** with

    location: http://127.0.0.1:8765/mcp

— Starlette's slash redirect, building its target from the **inbound** request. Behind
`tailscale serve` the inbound request is plain http on loopback and the real scheme travels only in
`X-Forwarded-Proto`. `proxy_headers` with `FORWARDED_ALLOW_IPS` is what makes uvicorn honour that
header, and it is configured; but whether `tailscale serve` sends the header at all is a deployment
fact nobody has measured here (runbook Step 0b exists to measure it).
When it does not, the client is
handed a downgrade it is right to refuse — on the one method that gets redirected. The result is a
listener that passes every localhost test and answers no proxied `GET`, which reads like a network
problem and is not one.

So the redirect is removed rather than corrected: `/mcp/` is presented to the app as `/mcp`. That
needs no header, no proxy, and no measurement, and it cannot disagree with the public URL.
"""

import httpx
import pytest

from papra_suite.mcp_server import MCP_PATH, TrailingSlashMiddleware
from papra_suite.mcp_tokens import mint_token, revoke_token
from papra_suite.store import Store
from tests.test_mcp_server_auth import app_for, client_for, initialize, initialize_headers

LOCAL_ORIGIN = "http://127.0.0.1:8765"


@pytest.fixture
def store(tmp_path):
    opened = Store(tmp_path / "state.db")
    opened.migrate()
    try:
        yield opened
    finally:
        opened.close()


def _client(store):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app_for(store)),
                             base_url=LOCAL_ORIGIN, follow_redirects=False)


async def test_the_trailing_slash_never_becomes_a_downgrade_redirect(store):
    """The measured bug, in one assertion: nothing on this path may answer with a Location.

    A `Location` built from the inbound request is `http://` in the
    only deployment that exists, and a
    client that refuses the downgrade is correct to refuse it.
    """
    async with _client(store) as client:
        response = await client.get("/mcp/", headers={"accept": "application/json"})

    assert response.headers.get("location") is None, response.headers.get("location")
    assert response.status_code != 307


async def test_both_spellings_of_the_path_answer_alike(store):
    """`/mcp/` is `/mcp`, for every method, and that is the whole rule.

    The statuses matter as much as the absence of a redirect. `POST
    /mcp/` already reached the handler
    while `GET /mcp/` was redirected, so switching Starlette's slash
    redirect off wholesale would have
    turned a POST that works today into a 404 — a fix that breaks a working path to close a bug on
    another one. Here both are refused by the auth layer (no bearer
    token), which is what they should
    be, and is the same answer `/mcp` gets.
    """
    async with _client(store) as client:
        answers = {}
        for method, path in (("POST", "/mcp"), ("POST", "/mcp/"),
                             ("GET", "/mcp"), ("GET", "/mcp/")):
            response = await client.request(method, path, headers={"accept": "application/json"})
            answers[(method, path)] = (response.status_code, response.headers.get("location"))

    assert answers[("GET", "/mcp")] == answers[("GET", "/mcp/")], answers
    assert answers[("POST", "/mcp")] == answers[("POST", "/mcp/")], answers
    assert answers[("GET", "/mcp")][0] == 401, answers
    assert all(location is None for _code, location in answers.values()), answers


async def test_the_query_string_survives_the_normalisation(store):
    """Rewriting a path must not quietly drop what the client was asking about.

    The MCP session id travels in a header today, so this is cheap
    insurance — but the normalisation is
    a path edit, and one that lost a query string would be a mystery
    to debug from the client's side.
    The header-by-header proof is in the recording test below; this one only rules out the visible
    regression at the transport.
    """
    async with _client(store) as client:
        with_slash = await client.get("/mcp/?session_id=abc&x=1",
                                      headers={"accept": "text/event-stream"})
        without = await client.get("/mcp?session_id=abc&x=1",
                                   headers={"accept": "text/event-stream"})

    assert with_slash.status_code == without.status_code
    assert with_slash.headers.get("location") is None


async def test_an_authenticated_session_handshakes_on_both_spellings(store):
    """The proof that two agreeing 401s could never give: the real handshake works on both.

    Two unauthenticated refusals can agree for the wrong reason — both dying at the bearer gate says
    nothing about whether the protocol handler downstream ever saw a
    session. So this drives an actual
    `initialize` with a minted token, through the lifespan-running client, on each spelling, and
    requires the same success on both; then requires the same refusal
    when the credential is missing or
    revoked, and the same 421 when the Host is somebody else's. The
    point is that the trailing slash is
    not a softer door.
    """
    token = mint_token(store, label="slash", org_ids=["org_a"])
    revoked = mint_token(store, label="gone", org_ids=["org_a"])
    revoke_token(store, label="gone")

    with client_for(app_for(store)) as client:
        ok_slash = initialize(client, token, path=f"{MCP_PATH}/")
        ok_plain = initialize(client, token, path=MCP_PATH)
        no_token_slash = client.post(f"{MCP_PATH}/", headers=initialize_headers())
        no_token_plain = client.post(MCP_PATH, headers=initialize_headers())
        revoked_slash = client.post(f"{MCP_PATH}/", headers=initialize_headers(revoked))
        wrong_host = client.post(f"{MCP_PATH}/",
                                 headers=initialize_headers(token, host="evil.example"))

    assert ok_slash[0].status_code == ok_plain[0].status_code == 200, (
        ok_slash[0].status_code, ok_plain[0].status_code)
    assert ok_slash[1], f"no session id on the trailing-slash form: {ok_slash[0].text[:200]}"
    assert ok_plain[1], f"no session id on the plain form: {ok_plain[0].text[:200]}"
    assert no_token_slash.status_code == no_token_plain.status_code == 401
    assert revoked_slash.status_code == 401
    assert wrong_host.status_code == 421, wrong_host.status_code


async def test_the_middleware_forwards_everything_but_the_path_it_rewrites():
    """Field by field, against a recording app: what the handler
    receives, not what a status implies.

    Outside the auth boundary, "the endpoint answers" is not enough.
    The property is that the security
    layer and the handler see one and the same request, so everything that is not the rewrite must
    arrive unchanged — and no other path may be touched at all.
    """
    seen = []

    async def recorder(scope, receive, send):
        seen.append(dict(scope))

    app = TrailingSlashMiddleware(recorder, path=MCP_PATH)
    headers = [(b"authorization", b"Bearer t"), (b"host", b"127.0.0.1:8765")]

    async def call(path, raw=None, root=""):
        await app({"type": "http", "method": "POST", "path": path,
                   "raw_path": raw if raw is not None else path.encode("ascii"),
                   "query_string": b"session_id=abc&x=1", "root_path": root,
                   "headers": headers, "scheme": "http", "server": ("127.0.0.1", 8765)},
                  None, None)

    await call("/mcp/")
    await call("/mcp")
    await call("/mcp/extra")
    await call("/elsewhere/")
    await call("/mcp/", raw=b"/prefix/mcp/", root="/prefix")

    rewritten, untouched, nested, other, mounted = seen
    assert (rewritten["path"], rewritten["raw_path"]) == ("/mcp", b"/mcp")
    assert (untouched["path"], untouched["raw_path"]) == ("/mcp", b"/mcp")
    assert (nested["path"], nested["raw_path"]) == ("/mcp/extra", b"/mcp/extra")
    assert (other["path"], other["raw_path"]) == ("/elsewhere/", b"/elsewhere/")
    # A root-mounted deployment keeps the prefix in `raw_path`: it is not ours to discard.
    assert (mounted["path"], mounted["raw_path"]) == ("/mcp", b"/prefix/mcp/")
    for scope in seen:
        assert scope["query_string"] == b"session_id=abc&x=1"
        assert scope["headers"] == headers
        assert scope["method"] == "POST"
