import json
import time

import httpx
import pytest

from papra_suite.papra_client import PapraClient, PapraError


async def test_timeout_is_passed_to_underlying_client():
    client = PapraClient("http://papra.test", "ppapi_test", timeout_s=12.5)
    try:
        assert client._client.timeout.connect == 12.5
    finally:
        await client.aclose()


async def test_backoff_default_is_not_zero():
    client = PapraClient("http://papra.test", "ppapi_test")
    try:
        assert client._backoff_base_s == 0.5
    finally:
        await client.aclose()

ORG = "org_123"
DOC = {"id": "doc_1", "name": "bill.pdf", "mimeType": "application/pdf"}


def make_client(handler, **kwargs):
    return PapraClient(
        "http://papra.test", "ppapi_test", backoff_base_s=0.0,
        transport=httpx.MockTransport(handler), **kwargs,
    )


async def test_bearer_auth_header_is_sent():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["auth"] = request.headers.get("Authorization")
        seen["path"] = request.url.path
        seen["method"] = request.method
        return httpx.Response(200, json={"document": DOC})

    async with make_client(handler) as client:
        await client.get_document(ORG, "doc_1")
    assert seen["auth"] == "Bearer ppapi_test"
    assert seen["method"] == "GET"
    assert seen["path"] == "/api/organizations/org_123/documents/doc_1"


async def test_retries_5xx_then_succeeds():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(500)
        return httpx.Response(200, json={"document": DOC})

    async with make_client(handler) as client:
        document = await client.get_document(ORG, "doc_1")
    assert document["id"] == "doc_1" and calls["n"] == 3


async def test_backoff_sleeps_between_attempts():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(500)
        return httpx.Response(200, json={"document": DOC})

    client = PapraClient(
        "http://papra.test", "ppapi_test", backoff_base_s=0.05,
        transport=httpx.MockTransport(handler),
    )
    start = time.monotonic()
    async with client:
        await client.get_document(ORG, "doc_1")
    elapsed = time.monotonic() - start
    assert calls["n"] == 3
    assert elapsed >= 0.24  # two sleeps: 0.05 + 0.20 = 0.25s total


async def test_501_is_retried_then_succeeds():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(501)
        return httpx.Response(200, json={"document": DOC})

    async with make_client(handler) as client:
        document = await client.get_document(ORG, "doc_1")
    assert document["id"] == "doc_1" and calls["n"] == 2


async def test_persistent_5xx_raises_with_status():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(503)

    async with make_client(handler) as client:
        with pytest.raises(PapraError) as excinfo:
            await client.get_document(ORG, "doc_1")
    assert excinfo.value.status == 503
    assert calls["n"] == 3


async def test_4xx_raises_immediately_without_retry():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(404, json={"code": "document.not_found"})

    async with make_client(handler) as client:
        with pytest.raises(PapraError) as excinfo:
            await client.get_document(ORG, "doc_1")
    assert excinfo.value.status == 404
    assert calls["n"] == 1


async def test_429_is_retried():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429)
        return httpx.Response(200, json={"document": DOC})

    async with make_client(handler) as client:
        await client.get_document(ORG, "doc_1")
    assert calls["n"] == 2


async def test_network_error_retried_then_raises():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        raise httpx.ConnectError("connection refused")

    async with make_client(handler) as client:
        with pytest.raises(PapraError, match="connection refused"):
            await client.get_document(ORG, "doc_1")
    assert calls["n"] == 3


async def test_update_document_sends_only_provided_fields():
    bodies = []
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(request.read())
        seen["method"] = request.method
        seen["path"] = request.url.path
        return httpx.Response(200, json={"document": DOC})

    async with make_client(handler) as client:
        await client.update_document(ORG, "doc_1", name="New title")
        await client.update_document(ORG, "doc_1", content="# markdown")
    assert seen["method"] == "PATCH"
    assert seen["path"] == "/api/organizations/org_123/documents/doc_1"
    import json

    assert json.loads(bodies[0]) == {"name": "New title"}
    assert json.loads(bodies[1]) == {"content": "# markdown"}


async def test_update_content_sends_the_content_field_alone():
    """The one write Task 7 makes, narrowed to a single field by the method itself.

    `update_document` takes name, content, tags and note, and any of them left out is
    left alone. That flexibility is the hazard once the bridge owns the text column:
    one stray argument and a content delivery renames a document a human titled. This
    pins the wire body rather than the call site, so the guarantee holds for the next
    caller too.
    """
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.read())
        return httpx.Response(200, json={"document": DOC})

    async with make_client(handler) as client:
        assert await client.update_content(ORG, "doc_1", "Kreuzakt's text") is None

    assert seen["method"] == "PATCH"
    assert seen["path"] == "/api/organizations/org_123/documents/doc_1"
    assert seen["body"] == {"content": "Kreuzakt's text"}


async def test_update_content_reports_a_refused_write_with_its_status():
    """502 keeps its status so the worker backs off; a 404 stays permanent.

    The delivery's retriability is read off this exception by `worker_loop`, so the
    narrow method must not swallow the status that decides between the two.
    """
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, text="bad gateway")

    async with make_client(handler) as client:
        with pytest.raises(PapraError) as excinfo:
            await client.update_content(ORG, "doc_1", "text")

    assert excinfo.value.status == 502


async def test_list_documents_passes_search_query():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["params"] = dict(request.url.params)
        seen["path"] = request.url.path
        return httpx.Response(200, json={"documents": [DOC], "documentsCount": 7})

    async with make_client(handler) as client:
        documents, count = await client.list_documents(ORG, search_query="invoice")
    # count is the server-reported total (7), not len(documents) (1) —
    # pinning the documentsCount contract against a len() fallback mutation.
    assert documents == [DOC] and count == 7
    assert seen["path"] == "/api/organizations/org_123/documents"
    # Pin the full pagination contract: dropping the params dict entirely
    # (or any of the five keys) must fail the suite.
    assert seen["params"] == {
        "pageIndex": "0",
        "pageSize": "100",
        "sortField": "createdAt",
        "sortOrder": "desc",
        "searchQuery": "invoice",
    }


async def test_list_documents_plumbs_non_default_pagination():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["params"] = dict(request.url.params)
        return httpx.Response(200, json={"documents": [DOC], "documentsCount": 7})

    async with make_client(handler) as client:
        await client.list_documents(
            ORG,
            page_index=2,
            page_size=10,
            sort_field="name",
            sort_order="asc",
            search_query="x",
        )
    # All-default pagination elsewhere would pass even if list_documents
    # hardcoded the defaults and ignored its arguments — pin that non-default
    # arguments are actually plumbed through to the query params.
    assert seen["params"] == {
        "pageIndex": "2",
        "pageSize": "10",
        "sortField": "name",
        "sortOrder": "asc",
        "searchQuery": "x",
    }


async def test_list_documents_reports_no_total_when_the_server_declares_none():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"documents": [DOC]})

    async with make_client(handler) as client:
        documents, count = await client.list_documents(ORG)
    # Deliberately inverted from the round that pinned `len(documents)` here as the documented
    # fallback. That substitution was not a convenience, it was the hole: the delete pass
    # compares the rows it walked against the endpoint's own total, and a total fabricated from
    # the page length satisfies that comparison by construction, so any change to Papra's
    # listing shape would have silenced the strongest guard in the trust predicate while the
    # pass kept reporting success. The absence now travels to the caller, which refuses to prune
    # on it. A caller that wants a row count has `len(documents)` in front of it.
    assert documents == [DOC] and count is None


async def test_download_file_returns_bytes():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["path"] = request.url.path
        return httpx.Response(200, content=b"%PDF-1.4 fake")

    async with make_client(handler) as client:
        content = await client.download_file(ORG, "doc_1")
    assert content == b"%PDF-1.4 fake"
    assert seen["path"] == "/api/organizations/org_123/documents/doc_1/file"


async def test_add_tag_posts_tag_id():
    bodies = []
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(request.read())
        seen["method"] = request.method
        seen["path"] = request.url.path
        return httpx.Response(204)

    async with make_client(handler) as client:
        await client.add_tag(ORG, "doc_1", "tag_9")
    import json

    assert json.loads(bodies[0]) == {"tagId": "tag_9"}
    assert seen["method"] == "POST"
    assert seen["path"] == "/api/organizations/org_123/documents/doc_1/tags"


async def test_create_document_sends_multipart_file():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["content_type"] = request.headers.get("Content-Type", "")
        seen["body"] = request.read()
        seen["method"] = request.method
        seen["path"] = request.url.path
        return httpx.Response(200, json={"document": DOC})

    async with make_client(handler) as client:
        document = await client.create_document(ORG, "bill.pdf", b"%PDF-1.4 fake")

    assert document == DOC
    assert seen["method"] == "POST"
    assert seen["path"] == "/api/organizations/org_123/documents"
    assert seen["content_type"].startswith("multipart/form-data")
    body = seen["body"]
    assert b'name="file"' in body  # part must be named "file"
    assert b'filename="bill.pdf"' in body
    assert b"%PDF-1.4 fake" in body


async def test_list_tags():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["path"] = request.url.path
        seen["method"] = request.method
        return httpx.Response(200, json={"tags": [{"id": "tag_1", "name": "invoice"}]})

    async with make_client(handler) as client:
        tags = await client.list_tags(ORG)

    assert seen["path"] == "/api/organizations/org_123/tags"
    assert seen["method"] == "GET"
    assert tags == [{"id": "tag_1", "name": "invoice"}]


async def test_whoami_returns_api_key():
    api_key = {"id": "ak_1", "permissions": []}
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["path"] = request.url.path
        return httpx.Response(200, json={"apiKey": api_key})

    async with make_client(handler) as client:
        assert await client.whoami() == api_key
    # Pin the whoami endpoint path against a mutated URL.
    assert seen["path"] == "/api/api-keys/current"


async def test_transport_error_backoff_sleeps():
    # Pins the asyncio.sleep in the TransportError branch: deleting it (only
    # the 5xx sleep is pinned elsewhere) would turn transport failures into
    # a busy retry loop.
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            raise httpx.ConnectError("connection refused")
        return httpx.Response(200, json={"document": DOC})

    client = PapraClient(
        "http://papra.test", "ppapi_test", backoff_base_s=0.05,
        transport=httpx.MockTransport(handler),
    )
    start = time.monotonic()
    async with client:
        await client.get_document(ORG, "doc_1")
    elapsed = time.monotonic() - start
    assert calls["n"] == 3
    assert elapsed >= 0.24  # two sleeps: 0.05 + 0.20 = 0.25s total


async def test_transport_exhaustion_does_not_sleep_after_final_attempt():
    # Pins the `if attempt == MAX_ATTEMPTS - 1: break` in the TransportError
    # branch: deleting it would sleep an extra backoff_base_s * 4**2 after
    # the final attempt before raising the identical error (dead backoff).
    # With backoff_base_s=0.5 the two between-attempt sleeps are
    # 0.5 + 2.0 = 2.5s; the mutant would add 8s more (10.5s).
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    client = PapraClient(
        "http://papra.test", "ppapi_test", backoff_base_s=0.5,
        transport=httpx.MockTransport(handler),
    )
    start = time.monotonic()
    with pytest.raises(PapraError):
        async with client:
            await client.get_document(ORG, "doc_1")
    elapsed = time.monotonic() - start
    # Lower bound: the two real sleeps (0.5 + 2.0) must happen.
    # Upper bound: 1.5s of headroom vs the mutant's +8s dead sleep.
    assert 2.0 <= elapsed < 4.0


async def test_aclose_closes_underlying_client():
    # __aexit__ must actually close the wrapped httpx.AsyncClient — a no-op
    # aclose would leak connections while every test keeps passing.
    async with make_client(
        lambda request: httpx.Response(200, json={"document": DOC})
    ) as client:
        pass
    assert client._client.is_closed is True


class DownloadStream(httpx.AsyncByteStream):
    def __init__(self, chunks, error=None):
        self.chunks = chunks
        self.error = error
        self.reads = 0
        self.closed = False

    async def __aiter__(self):
        for chunk in self.chunks:
            self.reads += 1
            yield chunk
        if self.error is not None:
            raise self.error

    async def aclose(self):
        self.closed = True


@pytest.mark.parametrize("headers", [{}, {"Content-Length": "4"},
                                     {"Transfer-Encoding": "chunked"}])
async def test_download_exact_cap_and_identity_request(headers):
    stream = DownloadStream([b"ab", b"cd"])

    def handler(request):
        assert request.method == "GET"
        assert request.headers["Accept-Encoding"] == "identity"
        return httpx.Response(200, headers=headers, stream=stream)

    async with make_client(handler) as client:
        assert await client.download_file(ORG, "doc_1", max_bytes=4) == b"abcd"
    assert stream.closed


@pytest.mark.parametrize("status", [200, 500])
async def test_download_declared_oversize_refused_before_body_without_retry(status):
    stream = DownloadStream([b"never read"])
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(status, headers={"Content-Length": "5"}, stream=stream)

    async with make_client(handler) as client:
        with pytest.raises(PapraError, match="exceeds max_bytes=4") as exc:
            await client.download_file(ORG, "doc_1", max_bytes=4)
    assert exc.value.status == status
    assert len(calls) == 1
    assert stream.reads == 0
    assert stream.closed


@pytest.mark.parametrize("headers", [{}, {"Content-Length": "1"},
                                     {"Transfer-Encoding": "chunked"}])
async def test_download_actual_oversize_refused_without_retry(headers):
    stream = DownloadStream([b"abcd", b"e", b"unread"])
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, headers=headers, stream=stream)

    async with make_client(handler) as client:
        with pytest.raises(PapraError, match="exceeds max_bytes=4"):
            await client.download_file(ORG, "doc_1", max_bytes=4)
    assert len(calls) == 1
    assert stream.reads == 2
    assert stream.closed


async def test_download_interrupted_read_retries_with_fresh_buffer(monkeypatch):
    streams = [DownloadStream([b"old"], httpx.ReadError("interrupted")),
               DownloadStream([b"new"], httpx.ReadError("interrupted")),
               DownloadStream([b"done"])]
    sleeps = []

    async def sleep(delay):
        assert streams[len(sleeps)].closed
        sleeps.append(delay)

    monkeypatch.setattr("papra_suite.papra_client.asyncio.sleep", sleep)
    pending = iter(streams)
    async with make_client(lambda request: httpx.Response(200, stream=next(pending))) as client:
        client._backoff_base_s = 0.5
        assert await client.download_file(ORG, "doc_1", max_bytes=4) == b"done"
    assert sleeps == [0.5, 2.0]
    assert all(stream.closed for stream in streams)


@pytest.mark.parametrize("status, attempts", [(500, 3), (429, 3), (404, 1)])
async def test_download_error_preview_is_bounded_and_status_preserved(status, attempts):
    streams = []

    def handler(request):
        stream = DownloadStream([b"x" * 200, b"unread" * 1000])
        streams.append(stream)
        return httpx.Response(status, stream=stream)

    async with make_client(handler) as client:
        with pytest.raises(PapraError) as exc:
            await client.download_file(ORG, "doc_1", max_bytes=300)
    assert exc.value.status == status
    assert str(exc.value).endswith(f"{status} " + "x" * 200)
    assert len(streams) == attempts
    assert all(stream.closed and stream.reads == 1 for stream in streams)


@pytest.mark.parametrize("limit", [None, 0, -1, True, 1.5, "4"])
async def test_download_invalid_limit_refused_before_request(limit):
    def handler(request):
        pytest.fail("invalid limit must not make a request")

    async with make_client(handler) as client:
        with pytest.raises(ValueError, match="positive integer"):
            await client.download_file(ORG, "doc_1", max_bytes=limit)


async def test_download_rejects_encoded_body_before_read():
    stream = DownloadStream([b"not decoded"])
    async with make_client(lambda request: httpx.Response(
        200, headers={"Content-Encoding": "gzip"}, stream=stream,
    )) as client:
        with pytest.raises(PapraError, match="Content-Encoding"):
            await client.download_file(ORG, "doc_1")
    assert stream.closed and stream.reads == 0


async def test_download_cancellation_closes_stream():
    import asyncio

    stream = DownloadStream([b"part"], asyncio.CancelledError())
    async with make_client(lambda request: httpx.Response(200, stream=stream)) as client:
        with pytest.raises(asyncio.CancelledError):
            await client.download_file(ORG, "doc_1", max_bytes=4)
    assert stream.closed


async def test_download_transport_exhaustion_is_retried_three_times():
    streams = []

    def handler(request):
        stream = DownloadStream([b"part"], httpx.ReadError("interrupted"))
        streams.append(stream)
        return httpx.Response(200, stream=stream)

    async with make_client(handler) as client:
        with pytest.raises(PapraError, match="after 3 attempts: interrupted"):
            await client.download_file(ORG, "doc_1", max_bytes=4)
    assert len(streams) == 3
    assert all(stream.closed for stream in streams)


async def test_download_transport_diagnostic_is_bounded_after_three_attempts():
    calls = []
    diagnostic = "illegal status line: " + "x" * 4000

    def handler(request):
        calls.append(request)
        raise httpx.RemoteProtocolError(diagnostic)

    async with make_client(handler) as client:
        with pytest.raises(PapraError) as exc:
            await client.download_file(ORG, "doc_1")
    assert len(calls) == 3
    prefix = f"GET /api/organizations/{ORG}/documents/doc_1/file failed after 3 attempts: "
    assert str(exc.value) == prefix + diagnostic[:200]
    assert len(str(exc.value)) == len(prefix) + 200
    assert exc.value.status is None


async def test_download_default_cap_is_100_mib():
    stream = DownloadStream([b"unread"])
    async with make_client(lambda request: httpx.Response(
        200, headers={"Content-Length": str(100 * 1024 * 1024 + 1)}, stream=stream,
    )) as client:
        with pytest.raises(PapraError, match="exceeds max_bytes=104857600"):
            await client.download_file(ORG, "doc_1")
    assert stream.closed and stream.reads == 0


async def test_download_error_body_also_obeys_actual_cap():
    streams = []

    def handler(request):
        stream = DownloadStream([b"12345", b"unread"])
        streams.append(stream)
        return httpx.Response(500, stream=stream)

    async with make_client(handler) as client:
        with pytest.raises(PapraError, match="exceeds max_bytes=4") as exc:
            await client.download_file(ORG, "doc_1", max_bytes=4)
    assert exc.value.status == 500
    assert len(streams) == 1
    assert streams[0].closed and streams[0].reads == 1


async def test_download_status_retry_closes_before_exponential_backoff(monkeypatch):
    streams = [DownloadStream([b"busy"]), DownloadStream([b"busy"]),
               DownloadStream([b"done"])]
    statuses = iter([429, 503, 200])
    pending = iter(streams)
    sleeps = []

    async def sleep(delay):
        assert streams[len(sleeps)].closed
        sleeps.append(delay)

    monkeypatch.setattr("papra_suite.papra_client.asyncio.sleep", sleep)
    async with make_client(lambda request: httpx.Response(
        next(statuses), stream=next(pending),
    )) as client:
        client._backoff_base_s = 0.5
        assert await client.download_file(ORG, "doc_1", max_bytes=4) == b"done"
    assert sleeps == [0.5, 2.0]
    assert all(stream.closed for stream in streams)


@pytest.mark.parametrize("charset", ["base64_codec", "idna"])
@pytest.mark.parametrize("status", [429, 503])
async def test_download_malformed_error_charset_does_not_bypass_retry(charset, status):
    streams = [DownloadStream([b"\xff" * 200, b"unread"]), DownloadStream([b"done"])]
    responses = iter([
        httpx.Response(status, headers={"Content-Type": f"text/plain;charset={charset}"},
                       stream=streams[0]),
        httpx.Response(200, stream=streams[1]),
    ])
    calls = []

    def handler(request):
        calls.append(request)
        return next(responses)

    async with make_client(handler) as client:
        assert await client.download_file(ORG, "doc_1", max_bytes=300) == b"done"
    assert len(calls) == 2
    assert all(stream.closed and stream.reads == 1 for stream in streams)


@pytest.mark.parametrize("charset", ["base64_codec", "idna"])
async def test_download_malformed_error_charset_preserves_terminal_status(charset):
    stream = DownloadStream([b"\xff" * 200, b"unread"])
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(404, headers={"Content-Type": f"text/plain;charset={charset}"},
                              stream=stream)

    async with make_client(handler) as client:
        with pytest.raises(PapraError) as exc:
            await client.download_file(ORG, "doc_1", max_bytes=300)
    assert exc.value.status == 404
    assert str(exc.value).endswith("404 " + "\ufffd" * 200)
    assert len(calls) == 1
    assert stream.closed and stream.reads == 1


async def test_download_encoding_refusal_message_is_bounded():
    stream = DownloadStream([b"unread"])
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(503, headers={"Content-Encoding": "x" * 60000}, stream=stream)

    async with make_client(handler) as client:
        with pytest.raises(PapraError, match="Content-Encoding") as exc:
            await client.download_file(ORG, "doc_1")
    assert exc.value.status == 503
    assert len(str(exc.value)) < 300
    assert len(calls) == 1
    assert stream.closed and stream.reads == 0


@pytest.mark.parametrize("headers,size", [({"Content-Length": "9"}, 9), ({}, 5),
                                         ({"Content-Length": "1"}, 5)])
async def test_download_oversize_has_typed_size_evidence(headers, size):
    import papra_suite.papra_client as module

    stream = DownloadStream([b"abcd", b"e", b"unread"])
    async with make_client(lambda request: httpx.Response(
            200, headers=headers, stream=stream)) as client:
        with pytest.raises(PapraError) as exc:
            await client.download_file(ORG, "doc", max_bytes=4)
    assert type(exc.value) is module.DocumentTooLarge
    assert (exc.value.limit, exc.value.size) == (4, size)
    assert stream.closed


@pytest.mark.parametrize("headers", [{}, {"Content-Length": "9"}])
async def test_oversized_error_response_is_not_original_size_evidence(headers):
    import papra_suite.papra_client as module

    async with make_client(lambda request: httpx.Response(
            500, headers=headers, stream=DownloadStream([b"12345"]))) as client:
        with pytest.raises(PapraError) as exc:
            await client.download_file(ORG, "doc", max_bytes=4)
    assert exc.value.status == 500
    assert not isinstance(exc.value, module.DocumentTooLarge)
