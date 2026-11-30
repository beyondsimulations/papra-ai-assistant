import asyncio
import hashlib
import json
import logging
import sqlite3
from datetime import UTC, datetime, timedelta

import httpx
import pytest

import papra_suite.pipeline as pipeline_mod
from papra_suite.config import load_config
from papra_suite.papra_client import PapraError
from papra_suite.pipeline import (
    MAX_SWEEP_PAGES,
    OCR_MAX_DOCUMENT_BYTES,
    SWEEP_PAGE_SIZE,
    SweepResult,
    on_job_done,
    run_ocr_job,
    run_title_job,
    sweep_once,
    worker_loop,
)
from papra_suite.store import Store

BASE_ENV = {
    "PAPRA_ALLOWED_SENDERS": "sender@x.com",
    "PAPRA_BASE_URL": "http://papra:1221", "PAPRA_API_KEY": "k",
    "LLM_BASE_URL": "https://omlx.snowy-byzantine.ts.net", "LLM_API_KEY": "k",
    "TITLE_MODEL": "t", "OCR_MODEL": "o", "ADMIN_PASSWORD": "p",
}


class StubPapra:
    """Records write-backs; serves a canned PDF for downloads."""

    def __init__(self, pdf: bytes = b"%PDF-1.4 fake-with-pages"):
        self.pdf = pdf
        self.content_updates: list[tuple[str, str | None, str | None]] = []
        self.documents = {  # org -> {doc_id: {"name": ..., "mimeType": ...}}
            "org_1": {
                "doc_1": {"id": "doc_1", "name": "rechnung.pdf", "mimeType": "application/pdf"},
                "doc_2": {"id": "doc_2", "name": "notes.txt", "mimeType": "text/plain"},
            }
        }

    async def download_file(self, org_id, document_id, *, max_bytes=100 * 1024 * 1024):
        return self.pdf

    async def get_document(self, org_id, document_id):
        return self.documents[org_id][document_id]

    async def update_document(self, org_id, document_id, *, name=None, content=None):
        self.content_updates.append((document_id, name, content))
        doc = self.documents[org_id][document_id]
        if name:
            doc["name"] = name
        if content is not None:
            doc["content"] = content

    async def list_documents(self, org_id, *, page_index=0, page_size=100,
                             search_query=None, sort_field="createdAt",
                             sort_order="desc"):
        docs = list(self.documents[org_id].values())
        page = docs[page_index * page_size:(page_index + 1) * page_size]
        return page, len(docs)


def make_llm(responses: list[str], finish_reasons: list[str] | None = None):
    """finish_reasons optionally sets choice.finish_reason per response index;
    when omitted the fake sends no finish_reason at all (as many servers do)."""
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.read())
        assert body["messages"][0]["role"] == "system"
        index = min(calls["n"], len(responses) - 1)
        choice: dict = {"message": {"content": responses[index]}}
        if finish_reasons is not None:
            choice["finish_reason"] = finish_reasons[min(index, len(finish_reasons) - 1)]
        calls["n"] += 1
        return httpx.Response(200, json={"choices": [choice]})

    from papra_suite.llm_client import LLMClient

    return LLMClient("https://omlx.snowy-byzantine.ts.net", "k", "m", backoff_base_s=0.0,
                     transport=httpx.MockTransport(handler)), calls


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    # sweep_once iterates the store's orgs; give it the StubPapra org
    store.create_org(papra_org_id="org_1", name="Org 1")
    yield store
    store.close()


@pytest.fixture
def config():
    return load_config({**BASE_ENV, "DATA_DIR": "/tmp/x"})


def make_job(store, kind="ocr", doc="doc_1", content_hash="h1",
             payload=None):
    job_id = store.enqueue_job(kind=kind, papra_org_id="org_1", document_id=doc,
                               content_hash=content_hash,
                               payload=payload if payload is not None
                               else {"file_hash": content_hash, "name": "rechnung.pdf"})
    return store.get_job(job_id)


async def test_run_ocr_job_writes_back_assembled_markdown(store, config):
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    pdf.new_page()
    pdf_bytes = pdf.tobytes()
    pdf.close()
    papra = StubPapra(pdf_bytes)
    llm, calls = make_llm(["# Seite eins", "# Seite zwei"])

    markdown = await run_ocr_job(papra, llm, make_job(store), config=config, store=store)

    assert markdown == "# Seite eins\n\n# Seite zwei"
    assert calls["n"] == 2  # one request per page
    assert papra.content_updates == [("doc_1", None, "# Seite eins\n\n# Seite zwei")]


async def test_run_ocr_job_raises_on_zero_page_pdf(store, config):
    # a zero-page PDF must fail visibly, not write empty content back
    # (handcrafted: this PyMuPDF cannot save a zero-page document)
    data = (
        b"%PDF-1.4\n"
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n"
        b"2 0 obj\n<< /Type /Pages /Kids [] /Count 0 >>\nendobj\n"
        b"trailer\n<< /Root 1 0 R /Size 3 >>\n"
    )
    papra = StubPapra(data)
    llm, calls = make_llm(["# md"])

    with pytest.raises(ValueError, match="no pages to transcribe"):
        await run_ocr_job(papra, llm, make_job(store), config=config, store=store)

    assert calls["n"] == 0  # no LLM calls for a pageless document
    assert papra.content_updates == []  # nothing written back


async def test_a_negative_ocr_max_pages_refuses_rather_than_emptying_the_document(store, config):
    """A minus sign in the environment must not become an empty `content` in the archive.

    Reproduced before this fix: with `ocr_max_pages=-3` on a two-page PDF, `min(2, -3)` is `-3`, the
    `limit == 0` guard missed it, `range(-3)` transcribed nothing, and `update_document(content='')`
    emptied the document while the job was marked done. `0` raised, which is why nobody expected the
    neighbouring value to be the destructive one.
    """
    from dataclasses import replace

    import fitz

    pdf = fitz.open()
    pdf.new_page()
    pdf.new_page()
    pdf_bytes = pdf.tobytes()
    pdf.close()
    papra = StubPapra(pdf_bytes)
    llm, calls = make_llm(["# Seite eins"])

    with pytest.raises(ValueError, match="no pages to transcribe"):
        await run_ocr_job(papra, llm, make_job(store),
                          config=replace(config, ocr_max_pages=-3), store=store)

    assert calls["n"] == 0
    assert papra.content_updates == []      # the assertion that matters: no empty write


async def test_the_ocr_job_is_skipped_while_the_index_bridge_owns_the_text(store, config):
    """The handover has to hold at the writer, not only where the worker loop was built.

    `serve` refuses to start both writers, but that decision is read once, per process, from that
    process's own configuration — while the column they both write lives in a shared `state.db`. A
    second process, or a settings row edited beside a running `serve`, therefore leaves this loop
    running and ungated. `run_title_job` has refused its claim since the metadata handover landed;
    this is the same refusal on the content side, and it is the reason the flag is passed in at all.

    Nothing is asked of the model either: a job nobody may act on should not cost a vision request
    per page.
    """
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    pdf_bytes = pdf.tobytes()
    pdf.close()
    papra = StubPapra(pdf_bytes)
    llm, calls = make_llm(["# Seite eins"])
    store.set_setting("index_content_delivery", "true")

    result = await run_ocr_job(papra, llm, make_job(store), config=config, store=store)

    assert result is None                      # None, not "": see the title-job test below
    assert calls["n"] == 0                      # no model spend on a job we may not act on
    assert papra.content_updates == []          # and no write into the archive


async def test_a_handover_that_lands_mid_ocr_stops_the_write(store, config):
    """The claim-time check alone is not enough, because OCR is long.

    A job claimed before the handover finishes minutes later, after one request per page, and the
    PATCH would then land after the flag went on. The setting is therefore read again after the last
    await and immediately before the write — the same shape as the generation fence in
    `deliver_content`, for the same reason: the window is the awaits, not the arithmetic.
    """
    import fitz

    from papra_suite.llm_client import LLMClient

    pdf = fitz.open()
    pdf.new_page()
    pdf.new_page()
    pdf_bytes = pdf.tobytes()
    pdf.close()
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            # the operator flips the flag and recreates, while this job is mid-flight
            store.set_setting("index_content_delivery", "true")
        return httpx.Response(200, json={"choices": [{"message": {"content": "# Seite"}}]})

    llm = LLMClient("https://omlx.snowy-byzantine.ts.net", "k", "m", backoff_base_s=0.0,
                    transport=httpx.MockTransport(handler))
    papra = StubPapra(pdf_bytes)

    result = await run_ocr_job(papra, llm, make_job(store), config=config, store=store)

    assert calls["n"] == 2                       # the transcription really ran
    assert result is None
    assert papra.content_updates == []           # and still never reached Papra


async def test_an_empty_transcription_is_refused_rather_than_written(store, config):
    """A vision endpoint that answers `200 content:""` must not empty the archive.

    `assemble_markdown` is `"\n\n".join(pages)`, so pages that came back blank produce `"\n\n"` —
    truthy, and it used to reach `update_document(content=...)` with the job marked `done`. This is
    the same act as the `limit <= 0` wipe fixed next door, arriving from the other direction: the
    document had pages, the model just said nothing about them.
    """
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    pdf.new_page()
    pdf_bytes = pdf.tobytes()
    pdf.close()
    papra = StubPapra(pdf_bytes)
    llm, calls = make_llm(["  \n "])

    with pytest.raises(ValueError, match="came back empty"):
        await run_ocr_job(papra, llm, make_job(store), config=config, store=store)

    assert calls["n"] == 2                        # both pages were asked
    assert papra.content_updates == []            # nothing was written back


async def test_a_blank_vision_endpoint_spends_the_ceiling_and_then_stops(store, config):
    """The refusal is a retry, and it ends in a row an operator can see.

    Two directions a later edit could get wrong, and the row answers them differently. If this
    `ValueError` were ever classified permanent the way a 4xx is, a vision endpoint that blanks
    one response under load would retire the document's OCR on the first attempt; and if the
    ceiling went unenforced for it, a permanently blank endpoint would re-run forever and
    `papra-suite jobs --status` would never show the breakage. So: three attempts at the default
    ceiling, then `failed`, with the refusal text in `error` and Papra's text untouched throughout.

    Measured here rather than inferred from the store: the loop is driven with the real
    `run_ocr_job` against a `200 content:"   "` endpoint, with the backoff aged between rounds the
    way the ceiling tests above do it. The ceiling is the store's default three, which is what
    this kind gets — `serve` starts the ocr loop without `max_attempts`, unlike the index loop,
    so `PAPRA_INDEX_MAX_ATTEMPTS` is not the number below.

    What a `failed` row does NOT mean is that something will ask again on its own. It no longer
    absorbs a fresh ask for the same key — `test_a_terminal_row_does_not_block_a_fresh_enqueue`
    pins that half — but the document was recorded seen at enqueue time and the sweep skips seen
    documents, so the only automatic re-ask is Papra reporting different bytes for the document.
    The recovery for these exact bytes is naming the row, which
    `test_reset_job_revives_failed_job` pins: `papra-suite jobs --reset JOB_ID`.
    """
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    pdf_bytes = pdf.tobytes()
    pdf.close()
    papra = StubPapra(pdf_bytes)
    llm, calls = make_llm(["   "])
    job = make_job(store)

    async def handler(job):
        return await run_ocr_job(papra, llm, job, config=config, store=store)

    await _run_the_loop_until_it_gives_up(store, job.id, "ocr", handler, 6)

    row = store.get_job(job.id)
    assert row.attempts == 3 and row.status == "failed"
    assert calls["n"] == 3, "one vision call per attempt, and the loop stopped at the ceiling"
    assert "came back empty" in row.error
    assert papra.content_updates == []


async def test_a_skipped_ocr_job_leaves_no_title_job_behind(store, config):
    """Why the refusal returns `None` and not `""`.

    `worker_loop` treats any `str` result as a finished extraction and runs `on_job_done`, which
    enqueues the title job. An empty string would therefore be a successful transcription of nothing
    and would send a title model off to name the document after text that was never read. `None` is
    the value that means "nothing happened here".
    """
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    pdf_bytes = pdf.tobytes()
    pdf.close()
    papra = StubPapra(pdf_bytes)
    llm, calls = make_llm(["# Seite eins"])
    store.set_setting("index_content_delivery", "true")
    make_job(store)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        # the loop never returns on its own, so stop it the way the other loop tests do
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0,
                          handler=lambda j: run_ocr_job(papra, llm, j, config=config, store=store))

    jobs = store.list_jobs()
    assert calls["n"] == 0
    # drained, so the handover's "prove the queue empty" step can reach zero…
    assert [j.kind for j in jobs if j.status == "done"] == ["ocr"]
    # …with no title job invented for a document that was never read
    assert [j.kind for j in jobs if j.status == "pending"] == []


async def test_run_ocr_job_renders_pages_lazily(store, config, monkeypatch):
    """Pin the lazy path: run_ocr_job must call render_page once per page
    index (off the loop via asyncio.to_thread), not render_pages upfront."""
    import fitz

    pdf = fitz.open()
    for _ in range(3):
        pdf.new_page()
    papra = StubPapra(pdf.tobytes())
    pdf.close()
    llm, calls = make_llm(["# a", "# b", "# c"])

    rendered: list[int] = []

    def spy_render_page(pdf_bytes, index, *, dpi, pixel_budget):
        rendered.append(index)
        return b"fake-png"

    monkeypatch.setattr(pipeline_mod, "render_page", spy_render_page)

    markdown = await run_ocr_job(papra, llm, make_job(store), config=config, store=store)

    assert rendered == [0, 1, 2]  # one render call per page index
    assert calls["n"] == 3
    assert markdown == "# a\n\n# b\n\n# c"


async def test_run_ocr_job_caps_pages_at_ocr_max_pages(store, monkeypatch, caplog):
    """OCR_MAX_PAGES cap on the LIVE path: kills `limit = min(total,
    config.ocr_max_pages)` -> `limit = total` (one document then costs a vision
    call per page of the whole PDF, the cost/time blow-up the knob exists to
    prevent) and kills `if total > config.ocr_max_pages:` -> never warning.
    The render_pages cap test cannot cover this: production counts pages and
    renders them lazily, it never calls render_pages."""
    import fitz

    pdf = fitz.open()
    for _ in range(3):
        pdf.new_page()
    papra = StubPapra(pdf.tobytes())
    pdf.close()
    llm, calls = make_llm(["# a", "# b", "# c"])
    capped = load_config({**BASE_ENV, "DATA_DIR": "/tmp/x", "OCR_MAX_PAGES": "2"})

    rendered: list[int] = []

    def spy_render_page(pdf_bytes, index, *, dpi, pixel_budget):
        rendered.append(index)
        return b"fake-png"

    monkeypatch.setattr(pipeline_mod, "render_page", spy_render_page)

    with caplog.at_level(logging.WARNING):
        markdown = await run_ocr_job(papra, llm, make_job(store), config=capped, store=store)

    assert rendered == [0, 1]  # page 3 is never rendered (the memory bound)
    assert calls["n"] == 2  # page 3 never reaches the vision model (the cost bound)
    assert "skipped 1 additional pages" in caplog.text  # and the skip is visible
    assert markdown == "# a\n\n# b"


async def test_run_ocr_job_forwards_configured_dpi_and_pixel_budget(store, monkeypatch):
    """Config -> render argument flow: kills `dpi=config.ocr_dpi` -> `dpi=72`
    (every page then reaches the vision model at 72 dpi no matter what OCR_DPI
    says, silently degrading dense pages) and
    `pixel_budget=config.ocr_page_pixel_budget` -> a huge constant (which
    re-opens the memory bound the per-page lazy rendering exists to provide).
    The other run_ocr_job spies take **kwargs and assert page indices only, so
    this flow was otherwise unobserved."""
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    papra = StubPapra(pdf.tobytes())
    pdf.close()
    llm, _ = make_llm(["# a"])
    # Deliberately NOT the shipped defaults (150 / 2_000_000): with those a
    # mutant that hardcodes the defaults instead of reading the config would
    # look like correct wiring.
    custom = load_config({**BASE_ENV, "DATA_DIR": "/tmp/x", "OCR_DPI": "177",
                          "OCR_PAGE_PIXEL_BUDGET": "123456"})

    seen: list[tuple[int, int]] = []

    def spy_render_page(pdf_bytes, index, *, dpi, pixel_budget):
        seen.append((dpi, pixel_budget))
        return b"fake-png"

    monkeypatch.setattr(pipeline_mod, "render_page", spy_render_page)

    await run_ocr_job(papra, llm, make_job(store), config=custom, store=store)

    assert custom.ocr_dpi != 150 and custom.ocr_page_pixel_budget != 2_000_000
    assert seen == [(custom.ocr_dpi, custom.ocr_page_pixel_budget)]


async def test_run_ocr_job_rejects_oversized_document(store, config):
    """A document over OCR_MAX_DOCUMENT_BYTES must fail visibly instead of
    being pulled into memory and rendered."""
    papra = StubPapra(b"x" * (OCR_MAX_DOCUMENT_BYTES + 1))
    llm, calls = make_llm(["# md"])

    with pytest.raises(ValueError, match="too large"):
        await run_ocr_job(papra, llm, make_job(store), config=config, store=store)

    assert calls["n"] == 0
    assert papra.content_updates == []


async def test_run_ocr_job_refuses_at_the_configured_ceiling_not_the_constant(store):
    """`PAPRA_MAX_DOCUMENT_BYTES` is what the OCR worker obeys, not the import-time constant.

    A real (small) PDF and a ceiling of eight bytes, because the mutation this pins is "keep using
    `OCR_MAX_DOCUMENT_BYTES`": at the shipped 100 MiB default that mutation is indistinguishable
    from correct wiring unless a test asks with a different number.
    """
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    pdf_bytes = pdf.tobytes()
    pdf.close()
    papra = StubPapra(pdf_bytes)
    llm, calls = make_llm(["# md"])
    tight = load_config({**BASE_ENV, "DATA_DIR": "/tmp/x", "PAPRA_MAX_DOCUMENT_BYTES": "8"})

    with pytest.raises(ValueError, match="too large"):
        await run_ocr_job(papra, llm, make_job(store), config=tight, store=store)

    assert calls["n"] == 0
    assert papra.content_updates == []
    assert len(pdf_bytes) > 8, "the fixture has to be over the ceiling"


def test_on_job_done_enqueues_title_job(store):
    job = make_job(store)
    on_job_done(store, job, ocr_result="# Rechnung\n\nInhalt")
    title_jobs = store.list_jobs()
    assert len(title_jobs) == 2
    title_job = [j for j in title_jobs if j.kind == "title"][0]
    assert title_job.document_id == "doc_1"
    assert title_job.content_hash == hashlib.sha256(b"# Rechnung\n\nInhalt").hexdigest()
    assert title_job.payload["name"] == "rechnung.pdf"
    assert title_job.payload["excerpt"] == "# Rechnung\n\nInhalt"


def test_on_job_done_name_defaults_to_document_pdf(store):
    job = make_job(store, payload={"file_hash": "h1"})  # no name in payload
    on_job_done(store, job, ocr_result="Inhalt")
    title_job = [j for j in store.list_jobs() if j.kind == "title"][0]
    assert title_job.payload["name"] == "document.pdf"  # matches run_title_job's default


def test_on_job_done_ignores_title_kind(store):
    job = make_job(store, kind="title", content_hash="th",
                   payload={"name": "n", "excerpt": "e"})
    on_job_done(store, job, ocr_result="unused")
    assert len(store.list_jobs()) == 1


async def test_run_title_job_writes_generated_name(store):
    papra = StubPapra()
    # the title job's hash must match the document's CURRENT content
    # (the stale-content guard compares them before generating)
    current = "Rechnung Nr. 42 – aktuell archivierter Inhalt"
    papra.documents["org_1"]["doc_1"]["content"] = current
    content_hash = hashlib.sha256(current.encode()).hexdigest()
    llm, _ = make_llm(["Rechnung 42 – Möbel"])
    job = make_job(store, kind="title", content_hash=content_hash,
                   payload={"name": "rechnung.pdf", "excerpt": "Rechnung Nr. 42"})

    await run_title_job(papra, llm, job, store=store)

    assert papra.content_updates == [("doc_1", "Rechnung 42 – Möbel", None)]


async def test_stale_title_job_skipped(store):
    """A title job whose content_hash no longer matches the document must
    NOT overwrite a newer title (decisions §2: consumers take the latest)."""
    papra = StubPapra()
    papra.documents["org_1"]["doc_1"]["content"] = "neuer Inhalt v2"
    stale_hash = hashlib.sha256(b"alter Inhalt v1").hexdigest()
    llm, calls = make_llm(["Titel aus v1 – sollte nie geschrieben werden"])
    job = make_job(store, kind="title", content_hash=stale_hash,
                   payload={"name": "rechnung.pdf", "excerpt": "alter Inhalt v1"})

    await run_title_job(papra, llm, job, store=store)

    assert papra.content_updates == []  # nothing overwritten
    assert calls["n"] == 0  # no LLM call either


async def test_run_title_job_missing_content_is_treated_as_empty(store):
    """`document.get("content") or ""` pin: kills dropping the `or ""`. A
    get_document response with no content key (or an explicit null) then raises
    AttributeError inside run_title_job — 3 attempts and a permanently failed
    title job — instead of the designed "content differs => skip quietly".
    Every other title test pre-seeds documents[...]["content"], so that arm was
    never exercised."""
    papra = StubPapra()  # documents["org_1"]["doc_1"] carries NO "content" key
    llm, calls = make_llm(["Titel"])
    job = make_job(store, kind="title", content_hash="hash-of-real-content",
                   payload={"name": "rechnung.pdf", "excerpt": "x"})

    await run_title_job(papra, llm, job, store=store)  # must not raise AttributeError

    assert papra.content_updates == []  # empty current content != the job's hash
    assert calls["n"] == 0  # skipped quietly, exactly like a stale job


async def test_worker_loop_processes_and_transitions(store, config):
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    papra = StubPapra(pdf.tobytes())
    pdf.close()
    llm, _ = make_llm(["# md"])
    make_job(store)  # enqueue one ocr job (doc_1)

    # run the loop until the queue drains, then stop it via a failing claim
    # patch (BaseException: the claim guard must not swallow the stop seam)
    original_claim = store.claim_next_job
    state = {"claims": 0}

    class _StopLoop(BaseException):
        pass

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise _StopLoop()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(_StopLoop):
        await worker_loop(store, kind="ocr",
                          handler=lambda job: run_ocr_job(papra, llm, job, config=config,
                                                          store=store))

    jobs = store.list_jobs()
    assert [j.kind for j in jobs if j.status == "done"] == ["ocr"]
    assert [j.kind for j in jobs if j.status == "pending"] == ["title"]


async def test_worker_loop_transitions_before_marking_done(store, config):
    """Order pin: on_job_done runs BEFORE mark_job_done.

    A crash at mark_job_done must leave the title job already enqueued
    (and the OCR job not done) — the crash-safe ordering the startup
    recovery relies on to re-run the OCR job without losing the title.
    """
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    papra = StubPapra(pdf.tobytes())
    pdf.close()
    llm, _ = make_llm(["# md"])
    make_job(store)

    class _Crash(BaseException):
        pass

    def mark_job_done(job_id):
        raise _Crash()  # simulate a crash between transition and done-marking

    store.mark_job_done = mark_job_done
    with pytest.raises(_Crash):
        await worker_loop(store, kind="ocr",
                          handler=lambda job: run_ocr_job(papra, llm, job, config=config,
                                                          store=store))

    jobs = store.list_jobs()
    title_jobs = [j for j in jobs if j.kind == "title"]
    assert [j.status for j in title_jobs] == ["pending"]  # transition ran first
    ocr_job = [j for j in jobs if j.kind == "ocr"][0]
    assert ocr_job.status != "done"  # crash before done-marking


async def test_worker_loop_survives_claim_failure(store, config):
    """A claim that raises is logged and the loop continues — not dies."""
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    papra = StubPapra(pdf.tobytes())
    pdf.close()
    llm, _ = make_llm(["# md"])
    make_job(store)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] == 1:
            raise RuntimeError("sqlite: database disk image is malformed")
        if state["claims"] > 2:
            raise KeyboardInterrupt()  # stop seam after the job was processed
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0,
                          handler=lambda job: run_ocr_job(papra, llm, job, config=config,
                                                          store=store))

    jobs = store.list_jobs()
    # the job was processed despite the failed claim
    assert [j.kind for j in jobs if j.status == "done"] == ["ocr"]
    assert [j.kind for j in jobs if j.status == "pending"] == ["title"]


async def test_worker_loop_survives_empty_queue(store):
    """Idle-exit pin: an empty claim (None) must IDLE the loop, not exit it.

    A `if job is None: break` regression silently kills every worker as soon
    as the queue drains once. Claim sequence [job1, None, job2, stop]: BOTH
    jobs must be processed and the stop exception must surface — a
    break-on-None would return before job2 and never raise the stop seam.
    """
    make_job(store, doc="doc_1")
    make_job(store, doc="doc_2")
    processed = []

    async def handler(job):
        processed.append(job.document_id)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    class _StopLoop(BaseException):
        pass

    def claim(kind):
        state["claims"] += 1
        if state["claims"] == 2:
            return None  # empty queue: the loop must idle, not exit
        if state["claims"] > 3:
            raise _StopLoop()  # stop seam AFTER the second job was claimed
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(_StopLoop):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    assert processed == ["doc_1", "doc_2"]  # job2 ran AFTER the empty claim
    assert [j.status for j in store.list_jobs() if j.kind == "ocr"] == ["done", "done"]


async def test_worker_loop_marks_failures(store, config):
    llm, _ = make_llm(["# md"])
    make_job(store)

    async def handler(job):
        raise RuntimeError("boom")

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", handler=handler)

    job = store.list_jobs()[0]
    assert job.status == "pending" and job.attempts == 1 and "boom" in job.error


def _age_the_backoff(store, job_id: str) -> None:
    """Pull `next_attempt_at` into the past so the next pass can claim the job again.

    The schedule itself is `test_store`'s subject; these two tests count the runs a
    job is allowed, and 30 s of backoff per run is not what they measure.
    """
    with store._lock, store._conn:
        store._conn.execute(
            "UPDATE jobs SET next_attempt_at = ? WHERE id = ?",
            ((datetime.now(UTC) - timedelta(seconds=1)).isoformat(), job_id),
        )


async def _run_the_loop_until_it_gives_up(store, job_id, kind, handler, seam_claims,
                                         **loop_kwargs) -> int:
    """Drive `worker_loop` over one job until it stops reclaiming it.

    Returns how many times the loop looked for work. The claim seam is also the stop
    seam, so a ceiling that never arrives fails an assertion in the test rather than
    spinning forever.
    """
    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > seam_claims:
            raise KeyboardInterrupt()
        _age_the_backoff(store, job_id)
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind=kind, handler=handler, idle_sleep_s=0,
                          **loop_kwargs)
    return state["claims"]


async def test_worker_loop_gives_a_job_the_attempt_ceiling_it_is_given(store):
    """The ceiling that ends a job has to be the one the caller names.

    `PAPRA_INDEX_MAX_ATTEMPTS` was passed to the handler, which used it for its own
    row re-runs, while the call that actually decided permanence used `mark_job_failed`'s
    default of 3 — so an operator who configured 5 got three runs and one who
    configured 1 still got three. A configured ceiling that changes nothing is worse
    than no knob, because it reads as though it were honoured.
    """
    job = make_job(store, kind="index", doc="doc_1")

    async def handler(job):
        raise RuntimeError("kreuzakt is not listening")

    await _run_the_loop_until_it_gives_up(store, job.id, "index", handler, 8,
                                          max_attempts=5)

    row = store.get_job(job.id)
    assert row.attempts == 5 and row.status == "failed"


async def test_worker_loop_keeps_the_default_ceiling_for_a_kind_that_sets_none(store):
    """The parameter is opt-in per kind: the legacy workers keep the store's default.

    Without this, the test above could be satisfied by raising every kind's ceiling,
    which would quietly give the OCR and title workers five futile runs each.
    """
    job = make_job(store, kind="ocr", doc="doc_1")

    async def handler(job):
        raise RuntimeError("the llm is not listening")

    await _run_the_loop_until_it_gives_up(store, job.id, "ocr", handler, 6)

    row = store.get_job(job.id)
    assert row.attempts == 3 and row.status == "failed"


async def test_worker_loop_survives_mark_job_failed_error(store, caplog):
    """A sqlite error while RECORDING a failure must not kill the worker
    task (the job would wedge 'running' until restart)."""
    make_job(store)

    async def handler(job):
        raise RuntimeError("boom")

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 2:
            raise KeyboardInterrupt()  # stop seam: the loop SURVIVED claim 2
        return original_claim(kind)

    def mark_job_failed(job_id, error, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    store.claim_next_job = claim
    store.mark_job_failed = mark_job_failed
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    assert state["claims"] == 3  # loop kept going after the failed mark
    assert any("vanished" in record.getMessage() for record in caplog.records)
    # the job stays 'running' (the failure could not be recorded) — recovery
    # at startup is the backstop, but the WORKER loop itself survived
    assert store.list_jobs()[0].status == "running"


async def test_worker_loop_survives_vanished_job_on_failure_record(store, caplog):
    """The vanished-job guard must also hold for ValueError specifically
    (mark_job_failed raises it when the job row disappeared mid-run): the
    loop survives and logs, instead of dying on the recording failure."""
    make_job(store)

    async def handler(job):
        raise RuntimeError("boom")

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 2:
            raise KeyboardInterrupt()  # stop seam: the loop SURVIVED claim 2
        return original_claim(kind)

    def mark_job_failed(job_id, error, **kwargs):
        raise ValueError(f"unknown job: {job_id}")  # job vanished mid-run

    store.claim_next_job = claim
    store.mark_job_failed = mark_job_failed
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    assert state["claims"] == 3  # loop kept going after the vanished job
    assert any("vanished" in record.getMessage() for record in caplog.records)


async def test_worker_loop_fails_papra_4xx_immediately(store):
    """Papra 4xx (except 429) never auto-retries (decisions §6): a 404 must
    fail the job permanently on the first attempt, no backoff."""
    make_job(store)

    async def handler(job):
        raise PapraError("GET file failed: 404 not found", 404)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    job = store.list_jobs()[0]
    assert job.status == "failed"  # permanent — no 3-attempt backoff
    assert job.attempts == 1
    assert "404" in job.error


async def test_worker_loop_backs_off_papra_5xx(store):
    """Papra 5xx keeps the normal retry policy: pending with backoff."""
    make_job(store)

    async def handler(job):
        raise PapraError("GET file failed: 503", 503)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    job = store.list_jobs()[0]
    assert job.status == "pending" and job.attempts == 0
    assert datetime.fromisoformat(job.next_attempt_at) > datetime.now(UTC)


async def test_worker_loop_fails_llm_4xx_immediately(store):
    """4xx permanence must apply to ANY client error carrying .status, not
    just PapraError: an LLM 404 (model typo) must fail the job on the first
    attempt instead of re-downloading + re-rendering 3 times per job."""
    from papra_suite.llm_client import LLMError

    make_job(store)

    async def handler(job):
        raise LLMError("model not found", 404)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    job = store.list_jobs()[0]
    assert job.status == "failed"  # permanent — no 3-attempt backoff
    assert job.attempts == 1
    assert "model not found" in job.error


async def test_worker_loop_backs_off_llm_429(store):
    """429-exclusion pin: rate limiting (429) is a TRANSIENT condition — the
    job stays pending with backoff, NOT permanent, even though 429 sits in
    the 4xx range. Dropping the `!= 429` exclusion from the 4xx permanence
    check fails this test."""
    from papra_suite.llm_client import LLMError

    make_job(store)

    async def handler(job):
        raise LLMError("rate limited", 429)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    job = store.list_jobs()[0]
    assert job.status == "pending" and job.attempts == 0
    assert datetime.fromisoformat(job.next_attempt_at) > datetime.now(UTC)
    assert job.error == "llm_unavailable"


async def test_worker_loop_fails_status_400_immediately(store):
    """Range-boundary pin (lower edge): status 400 is a permanent client
    error — first-attempt failure, no backoff. Mutating the range to
    `401 <= status` fails this test."""
    from papra_suite.llm_client import LLMError

    make_job(store)

    async def handler(job):
        raise LLMError("bad request", 400)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    job = store.list_jobs()[0]
    assert job.status == "failed" and job.attempts == 1  # permanent


async def test_worker_loop_backs_off_status_500(store):
    """Range-boundary pin (upper edge): status 500 is a server error — backoff,
    not permanent. Mutating the range to `status <= 500` fails this test."""
    from papra_suite.llm_client import LLMError

    make_job(store)

    async def handler(job):
        raise LLMError("internal error", 500)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    job = store.list_jobs()[0]
    assert job.status == "pending" and job.attempts == 0
    assert datetime.fromisoformat(job.next_attempt_at) > datetime.now(UTC)


async def test_worker_loop_backs_off_llm_5xx(store):
    """LLM 5xx keeps the normal retry policy: pending with backoff."""
    from papra_suite.llm_client import LLMError

    make_job(store)

    async def handler(job):
        raise LLMError("overloaded", 503)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with pytest.raises(KeyboardInterrupt):
        await worker_loop(store, kind="ocr", idle_sleep_s=0, handler=handler)

    job = store.list_jobs()[0]
    assert job.status == "pending" and job.attempts == 0
    assert datetime.fromisoformat(job.next_attempt_at) > datetime.now(UTC)


async def test_worker_loop_fails_ocr_when_a_page_is_truncated(store, config, caplog):
    """The real symptom of an output-capped server: page 1 comes back clean,
    page 2 is a half page with finish_reason="length" on an HTTP 200. The job
    must fail PERMANENTLY (attempts 1), write NO partial document back, and
    enqueue NO title job — otherwise a truncated excerpt gets titled and the
    job closes as done with nothing in the logs."""
    import fitz

    pdf = fitz.open()
    pdf.new_page()
    pdf.new_page()
    papra = StubPapra(pdf.tobytes())
    pdf.close()
    llm, calls = make_llm(["# Seite eins", "# Seite zwei (abge"],
                          finish_reasons=["stop", "length"])
    make_job(store)

    original_claim = store.claim_next_job
    state = {"claims": 0}

    def claim(kind):
        state["claims"] += 1
        if state["claims"] > 1:
            raise KeyboardInterrupt()
        return original_claim(kind)

    store.claim_next_job = claim
    with caplog.at_level(logging.INFO):
        with pytest.raises(KeyboardInterrupt):
            await worker_loop(store, kind="ocr", idle_sleep_s=0,
                              handler=lambda job: run_ocr_job(papra, llm, job, config=config,
                                                              store=store))

    jobs = store.list_jobs()
    ocr_jobs = [entry for entry in jobs if entry.kind == "ocr"]
    assert len(ocr_jobs) == 1
    assert ocr_jobs[0].status == "failed" and ocr_jobs[0].attempts == 1
    assert "length" in ocr_jobs[0].error
    # no title job — a truncated excerpt must not become the document's title
    assert [entry.kind for entry in jobs if entry.kind == "title"] == []
    assert papra.content_updates == []  # never a partial document
    assert calls["n"] == 2  # page 2 was attempted once, not retried
    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 1  # the failure is visible exactly once


async def test_run_ocr_job_renders_off_the_event_loop(store, config, monkeypatch):
    """to_thread(render_page) pin: rendering is CPU-bound and must run OFF the
    event loop. A 5ms ticker runs concurrently with run_ocr_job; a render
    that sleeps 0.3s (simulated CPU work) must not stall the ticker. A
    direct (non-to_thread) call blocks the loop for ~0.3s and fails here."""
    import time

    import fitz

    pdf = fitz.open()
    pdf.new_page()
    papra = StubPapra(pdf.tobytes())
    pdf.close()
    llm, _ = make_llm(["# md"])

    def slow_render_page(pdf_bytes, index, *, dpi, pixel_budget):
        time.sleep(0.3)  # simulated CPU-bound render
        return b"fake-png"

    monkeypatch.setattr(pipeline_mod, "render_page", slow_render_page)

    gaps: list[float] = []
    stop_ticker = asyncio.Event()

    async def ticker():
        last = time.monotonic()
        while not stop_ticker.is_set():
            await asyncio.sleep(0.005)
            now = time.monotonic()
            gaps.append(now - last)
            last = now

    ticker_task = asyncio.get_running_loop().create_task(ticker())
    try:
        await run_ocr_job(papra, llm, make_job(store), config=config, store=store)
    finally:
        stop_ticker.set()
        await ticker_task

    assert gaps  # the ticker actually ran during the render
    assert max(gaps) < 0.1  # loop stayed responsive (~5ms cadence)


async def test_sweep_once_enqueues_for_unseen_pdfs_only(store):
    papra = StubPapra()
    result = await sweep_once(store, papra)

    assert isinstance(result, SweepResult)
    assert result.documents_checked == 2
    assert result.documents_enqueued == 1  # doc_1 (pdf), not doc_2 (txt)
    assert result.non_pdf_skipped == 1
    assert store.document_seen("org_1", "doc_1")
    assert store.document_seen("org_1", "doc_2")
    job = store.claim_next_job("ocr")
    assert job.document_id == "doc_1"
    assert job.content_hash == hashlib.sha256(papra.pdf).hexdigest()
    assert job.payload.get("name") == "rechnung.pdf"


async def test_sweep_is_pdf_falls_back_to_pdf_name(store):
    """Extension-fallback pin: a listing entry with NO mimeType at all must
    be classified by its name — scan.pdf enqueued, notes.txt skipped. A
    mime-only _is_pdf mutant fails here."""

    class NoMimePapra(StubPapra):
        def __init__(self):
            super().__init__()
            self.documents = {"org_1": {
                "doc_scan": {"id": "doc_scan", "name": "scan.pdf"},
                "doc_notes": {"id": "doc_notes", "name": "notes.txt"},
            }}

    papra = NoMimePapra()

    result = await sweep_once(store, papra)

    assert result.documents_enqueued == 1  # scan.pdf made it in via the .pdf name
    assert result.non_pdf_skipped == 1  # notes.txt skipped
    job = store.claim_next_job("ocr")
    assert job is not None and job.document_id == "doc_scan"
    assert store.document_seen("org_1", "doc_notes")  # skip is permanent


async def test_sweep_matches_uppercase_pdf_extension(store):
    """Case-insensitivity pin on the extension fallback: kills dropping
    `.lower()` from `_is_pdf`. A listing entry named `Scan.PDF` with no mimeType
    is then classified NON-pdf, recorded as seen (a permanent skip, never
    retried by a later sweep) and never OCR'd — it only shows up as a count in
    non_pdf_skipped. The existing fallback test uses lower-case names only."""

    class UpperPdfPapra(StubPapra):
        def __init__(self):
            super().__init__()
            self.documents = {"org_1": {
                "doc_scan": {"id": "doc_scan", "name": "Scan.PDF"},  # no mimeType
            }}

    result = await sweep_once(store, UpperPdfPapra())

    assert result.documents_enqueued == 1  # `Scan.PDF` is a document to transcribe
    assert result.non_pdf_skipped == 0  # not silently skipped-and-forgotten
    job = store.claim_next_job("ocr")
    assert job is not None and job.document_id == "doc_scan"


async def test_sweep_continues_past_download_failure(store):
    class FlakyDownloadPapra(StubPapra):
        """download_file fails for doc_1, succeeds for doc_2 (both PDFs)."""

        def __init__(self):
            super().__init__()
            self.documents = {
                "org_1": {
                    "doc_1": {"id": "doc_1", "name": "broken.pdf", "mimeType": "application/pdf"},
                    "doc_2": {"id": "doc_2", "name": "fine.pdf", "mimeType": "application/pdf"},
                },
            }

        async def download_file(self, org_id, document_id, *, max_bytes=100 * 1024 * 1024):
            if document_id == "doc_1":
                raise RuntimeError("404 not found")
            return self.pdf

    papra = FlakyDownloadPapra()

    first = await sweep_once(store, papra)

    assert first.errors == 1
    assert first.documents_enqueued == 1  # doc_2 enrolled despite doc_1 failing
    assert not store.document_seen("org_1", "doc_1")  # failed doc stays unseen
    assert store.document_seen("org_1", "doc_2")

    # a second sweep retries doc_1 (and fails again) but does not re-enqueue doc_2
    second = await sweep_once(store, papra)
    assert second.errors == 1
    assert second.documents_enqueued == 0
    assert not store.document_seen("org_1", "doc_1")


async def test_sweep_continues_past_org_listing_failure(store):
    store.create_org(papra_org_id="org_2", name="Org 2")

    class OrgListingFailsPapra(StubPapra):
        """list_documents raises for org_1; org_2 still gets processed."""

        def __init__(self):
            super().__init__()
            self.documents = {
                "org_1": {},
                "org_2": {
                    "doc_3": {"id": "doc_3", "name": "report.pdf", "mimeType": "application/pdf"},
                },
            }

        async def list_documents(self, org_id, *, page_index=0, page_size=100,
                                 search_query=None, sort_field="createdAt",
                                 sort_order="desc"):
            if org_id == "org_1":
                raise RuntimeError("500 internal error")
            docs = list(self.documents[org_id].values())
            page = docs[page_index * page_size:(page_index + 1) * page_size]
            return page, len(docs)

    result = await sweep_once(store, OrgListingFailsPapra())

    assert result.errors == 1
    assert result.documents_enqueued == 1  # org_2's PDF enrolled despite org_1 failing
    job = store.claim_next_job("ocr")
    assert job.papra_org_id == "org_2" and job.document_id == "doc_3"


class ManyDocsPapra(StubPapra):
    """N PDFs in org_1; records which page indexes the sweep requested."""

    def __init__(self, count: int):
        super().__init__()
        self.documents = {"org_1": {
            f"doc_{i}": {"id": f"doc_{i}", "name": f"doc_{i}.pdf",
                         "mimeType": "application/pdf"}
            for i in range(count)
        }}
        self.pages_requested: list[int] = []

    async def list_documents(self, org_id, *, page_index=0, page_size=100,
                             search_query=None, sort_field="createdAt",
                             sort_order="desc"):
        self.pages_requested.append(page_index)
        return await super().list_documents(
            org_id, page_index=page_index, page_size=page_size,
            sort_field=sort_field, sort_order=sort_order)


async def test_sweep_once_paginates_past_first_page(store):
    papra = ManyDocsPapra(75)  # 50 + 25: needs both pages

    result = await sweep_once(store, papra)

    assert result.documents_checked == 75
    assert result.documents_enqueued == 75  # every PDF across BOTH pages
    assert papra.pages_requested == [0, 1]  # stopped at the short page


async def test_sweep_once_stops_at_page_boundary(store):
    papra = ManyDocsPapra(SWEEP_PAGE_SIZE)  # exactly one full page

    result = await sweep_once(store, papra)

    assert result.documents_checked == SWEEP_PAGE_SIZE
    assert result.documents_enqueued == SWEEP_PAGE_SIZE
    # page 0 is full -> one confirming fetch of page 1 (empty) -> stop
    assert papra.pages_requested == [0, 1]


class NeverShortPagePapra(StubPapra):
    """A listing endpoint that ignores page_index: every page comes back full."""

    def __init__(self):
        super().__init__()
        self.pages_requested = 0
        self.documents = {"org_1": {
            f"doc_{i}": {"id": f"doc_{i}", "name": f"doc_{i}.txt",
                         "mimeType": "text/plain"}
            for i in range(SWEEP_PAGE_SIZE)
        }}

    async def list_documents(self, org_id, *, page_index=0, page_size=100,
                             search_query=None, sort_field="createdAt",
                             sort_order="desc"):
        self.pages_requested += 1  # page_index deliberately ignored
        return list(self.documents[org_id].values()), len(self.documents[org_id])


async def test_sweep_once_terminates_on_never_short_listing(store, caplog):
    papra = NeverShortPagePapra()

    with caplog.at_level(logging.WARNING):
        result = await sweep_once(store, papra)

    # the hard cap ends pagination instead of looping forever
    assert papra.pages_requested == MAX_SWEEP_PAGES
    assert result.documents_checked == MAX_SWEEP_PAGES * SWEEP_PAGE_SIZE
    assert any(record.levelno == logging.WARNING and "org_1" in record.getMessage()
               for record in caplog.records)


async def test_sweep_covers_large_orgs_across_passes(store, caplog):
    """Sweep-offset pin: an org larger than MAX_SWEEP_PAGES * SWEEP_PAGE_SIZE
    documents must EVENTUALLY have every document swept. Pass 1 exhausts the
    cap (5000 docs) and persists the page offset; pass 2 resumes and reaches
    the short page (offset reset); pass 3 finds nothing left. A restart-at-
    page-0 mutant never sweeps docs 5000-5999 and fails here."""
    papra = ManyDocsPapra(6000)  # 120 full pages of 50

    with caplog.at_level(logging.WARNING):
        first = await sweep_once(store, papra)

    assert first.documents_enqueued == MAX_SWEEP_PAGES * SWEEP_PAGE_SIZE  # 5000
    assert store.get_setting("sweep_offset:org_1") == "100"  # resume point saved
    assert any(record.levelno == logging.WARNING and "org_1" in record.getMessage()
               and "1000" in record.getMessage()  # remaining estimate
               for record in caplog.records)

    second = await sweep_once(store, papra)
    assert second.documents_enqueued == 1000  # docs 5000-5999, resumed at page 100
    assert store.get_setting("sweep_offset:org_1") == "0"  # short page -> reset

    third = await sweep_once(store, papra)
    assert third.documents_enqueued == 0  # fully caught up; nothing left to enqueue
    # pass 3 re-walked the seen prefix from page 0 and hit the cap again
    # (bounded per-pass work; the seen-table gate skips processed docs)
    assert store.get_setting("sweep_offset:org_1") == "100"

    fourth = await sweep_once(store, papra)
    assert fourth.documents_enqueued == 0
    assert fourth.documents_checked == 1000  # resumed at 100, short page at 120
    assert store.get_setting("sweep_offset:org_1") == "0"  # reset on the short page
    # every one of the 6000 documents made it into the seen table eventually
    assert all(store.document_seen("org_1", f"doc_{i}") for i in range(6000))


async def test_sweep_uses_listing_hash_without_download(store):
    """Listing-hash pin: a document whose listing entry carries
    originalSha256Hash must be enqueued with THAT hash and NEVER downloaded —
    the download+hash leg doubled the transfer and pulled the full document
    into RAM solely to recompute a value the listing already had. Reverting
    to download-always fails the zero-download spy."""

    class HashListingPapra(StubPapra):
        def __init__(self):
            super().__init__()
            self.download_calls = 0
            self.documents = {"org_1": {
                "doc_h": {"id": "doc_h", "name": "rechnung.pdf",
                          "mimeType": "application/pdf",
                          "originalSha256Hash": "listing-hash-abc123"},
            }}

        async def download_file(self, org_id, document_id, *, max_bytes=100 * 1024 * 1024):
            self.download_calls += 1
            return self.pdf

    papra = HashListingPapra()

    result = await sweep_once(store, papra)

    assert result.documents_enqueued == 1
    job = store.claim_next_job("ocr")
    assert job is not None and job.document_id == "doc_h"
    # the LISTING's hash, not a recompute of the downloaded body
    assert job.content_hash == "listing-hash-abc123"
    assert papra.download_calls == 0  # ZERO downloads: hash came from the listing


async def test_sweep_falls_back_to_download_hash_when_listing_hash_absent(store, caplog):
    """Fallback pin: a listing entry WITHOUT originalSha256Hash (older or
    non-compliant server) still gets enqueued via the download+hash path,
    with the fallback logged."""

    class NoHashListingPapra(StubPapra):
        def __init__(self):
            super().__init__()
            self.download_calls = 0
            self.documents = {"org_1": {
                "doc_f": {"id": "doc_f", "name": "rechnung.pdf",
                          "mimeType": "application/pdf"},
            }}

        async def download_file(self, org_id, document_id, *, max_bytes=100 * 1024 * 1024):
            self.download_calls += 1
            return self.pdf

    papra = NoHashListingPapra()

    with caplog.at_level(logging.INFO):
        result = await sweep_once(store, papra)

    assert result.documents_enqueued == 1
    assert papra.download_calls == 1  # fallback path did download
    job = store.claim_next_job("ocr")
    assert job.content_hash == hashlib.sha256(papra.pdf).hexdigest()
    assert any("originalSha256Hash" in record.getMessage()
               and "doc_f" in record.getMessage()
               for record in caplog.records)  # the fallback is visible in logs


async def test_sweep_self_heals_corrupt_offset(store):
    """Corrupt-offset pin: a settings row sweep_offset:<org> holding garbage
    (hand-edited or legacy data) must self-heal to offset 0 — the sweep
    completes and enqueues normally. Mutating the guard to raise fails this
    test with the propagated ValueError."""
    store.set_setting("sweep_offset:org_1", "garbage")

    result = await sweep_once(store, StubPapra())

    assert result.errors == 0
    assert result.documents_enqueued == 1  # swept from healed offset 0
    assert store.document_seen("org_1", "doc_1")
    # healed and then reset to 0 by the short page
    assert store.get_setting("sweep_offset:org_1") == "0"


async def test_sweep_once_is_idempotent(store):
    papra = StubPapra()
    first = await sweep_once(store, papra)
    second = await sweep_once(store, papra)
    assert first.documents_enqueued == 1 and second.documents_enqueued == 0
    assert second.documents_checked == 2


async def test_sweep_skips_oversized_document(store, caplog):
    """A listing entry whose originalSize exceeds the cap is skipped via
    metadata — recorded seen, no job, and NEVER downloaded."""

    class OversizedPapra(StubPapra):
        def __init__(self):
            super().__init__()
            self.download_calls = 0
            self.documents = {"org_1": {
                "doc_big": {
                    "id": "doc_big", "name": "huge.pdf",
                    "mimeType": "application/pdf",
                    "originalSize": 200 * 1024 * 1024,
                },
            }}

        async def download_file(self, org_id, document_id, *, max_bytes=100 * 1024 * 1024):
            self.download_calls += 1
            return self.pdf

    papra = OversizedPapra()

    with caplog.at_level(logging.WARNING):
        result = await sweep_once(store, papra)

    assert result.oversized_skipped == 1
    assert result.documents_enqueued == 0
    assert store.document_seen("org_1", "doc_big")  # skip is permanent
    assert papra.download_calls == 0  # never downloaded the huge body
    assert any("oversized" in record.getMessage() and "doc_big" in record.getMessage()
               for record in caplog.records)


class SizedPdfPapra(StubPapra):
    """A listing that declares `originalSize` for every pdf, so a ceiling has something to read.

    `StubPapra`'s rows carry no size at all, which is a shape a compliant Papra does serve — and a
    test that passed a ceiling to a listing without sizes would prove nothing about the ceiling.
    """

    def __init__(self, **sizes):
        super().__init__()
        self.download_calls = 0
        self.documents = {"org_1": {
            doc_id: {"id": doc_id, "name": f"{doc_id}.pdf", "mimeType": "application/pdf",
                     "originalSize": size, "originalSha256Hash": "ab" * 32}
            for doc_id, size in sizes.items()
        }}

    async def download_file(self, org_id, document_id, *, max_bytes=100 * 1024 * 1024):
        self.download_calls += 1
        return self.pdf


async def test_the_sweep_records_the_refusal_it_made(store):
    """The sweep sees an oversized document ONCE and never again, so it has to write it down.

    It marks the document seen precisely so it stops looking, so after this pass the skip exists
    nowhere except in the record: no ledger row, no job, no sighting that means anything, and a log
    line that ages out of the ring buffer. `papra-suite check` and `index_status` can print the
    reason only if the pass recorded it at the moment it decided.
    """
    from papra_suite.oversized import oversized_seen

    papra = SizedPdfPapra(doc_big=150, doc_small=10)

    result = await sweep_once(store, papra, max_document_bytes=100)

    assert result.oversized_skipped == 1 and result.errors == 0
    record = oversized_seen(store)
    assert record.count == 1
    assert [(d.org_id, d.document_id, d.size) for d in record.documents] == [
        ("org_1", "doc_big", 150)]
    assert record.limit == 100 and record.largest == 150
    # The one that fit went in as usual; the big one is enrolled by nothing, and never downloaded.
    assert result.documents_enqueued == 1
    assert store.ledger_get("org_1", "doc_big") is None
    assert papra.download_calls == 0


async def test_the_sweep_obeys_the_configured_ceiling_not_the_imported_constant(store):
    """A 200-byte document under a 10-byte ceiling is oversized.

    At the shipped default the constant and the knob agree, so only a test that passes a different
    number can tell "read the config" from "read the module attribute".
    """
    from papra_suite.oversized import oversized_seen

    result = await sweep_once(store, SizedPdfPapra(doc_big=200), max_document_bytes=10)

    assert result.oversized_skipped == 1 and result.documents_enqueued == 0
    assert oversized_seen(store).limit == 10
    # ...and the default ceiling admits the same document.
    assert (await sweep_once(store, SizedPdfPapra(doc_big=200))).oversized_skipped == 0


@pytest.mark.parametrize("failure", [
    PapraError("file exceeds max_bytes=8"),
    PapraError("GET file failed after 3 attempts: interrupted original"),
])
async def test_ocr_download_uses_configured_boundary(store, monkeypatch, failure):
    config = load_config({**BASE_ENV, "PAPRA_MAX_DOCUMENT_BYTES": "8"})
    papra = StubPapra()

    async def bounded_download(org_id, document_id, *, max_bytes=None):
        assert max_bytes == 8
        raise failure

    monkeypatch.setattr(papra, "download_file", bounded_download)
    job = make_job(store)
    with pytest.raises(type(failure), match=str(failure)):
        await run_ocr_job(papra, None, job, config=config, store=store)
    assert papra.content_updates == []
    assert store.get_job(job.id).status == "pending"


@pytest.mark.parametrize("failure", [
    PapraError("file exceeds max_bytes=8"),
    PapraError("GET file failed after 3 attempts: interrupted original"),
])
async def test_sweep_hash_download_uses_configured_boundary(store, monkeypatch, failure):
    papra = StubPapra()
    limits = []

    async def bounded_download(org_id, document_id, *, max_bytes=None):
        limits.append(max_bytes)
        raise failure

    monkeypatch.setattr(papra, "download_file", bounded_download)
    result = await sweep_once(store, papra, max_document_bytes=8)
    assert limits == [8]
    assert result.errors == 1 and result.documents_enqueued == 0
    assert not store.document_seen("org_1", "doc_1")
    assert store.list_jobs() == []
