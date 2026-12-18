"""Mock ML service: OCR, indexing, summarization, chat and delete.

Behaves like the real service in the ways the orchestrator must cope with:
  * At most ML_MAX_CONCURRENCY (10) requests in flight across /ocr, /index, /summarize
    and DELETE /documents/{id}. Excess requests get 429 with Retry-After. /chat is exempt.
  * Every call takes time (configurable latency), so concurrency is real.
  * Faults can be injected per endpoint for tests.

Admin API (for tests; never called by the orchestrator)
  GET  /admin/stats    in-flight, peak in-flight, per-endpoint counts, 429 count
  POST /admin/reset    clear stats, faults and stored data
  POST /admin/faults   {endpoint, kind, count, status, delay_s, message}
                       kind: "error"        -> respond `status` (default 500) after delay_s
                             "delay"        -> sleep delay_s, then succeed (use for timeouts)
                             "stream_error" -> /chat only: send some tokens, then an error event
  POST /admin/config   {latency: {ocr: 0.5, index: 1.0, ...}, token_delay_s: 0.02}
"""
import asyncio
import io
import json
import os
import uuid
from collections import Counter
from typing import Literal

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field
from pypdf import PdfReader

MAX_CONCURRENCY = int(os.getenv("ML_MAX_CONCURRENCY", "10"))

app = FastAPI(title="Mock ML Service", version="1.0")


# ---------------------------------------------------------------- state
# Single process, single event loop: plain Python state is safe without locks.

class State:
    def __init__(self) -> None:
        self.latency = {
            "ocr": float(os.getenv("MOCK_LATENCY_OCR_S", "0.5")),
            "index": float(os.getenv("MOCK_LATENCY_INDEX_S", "1.0")),
            "summarize": float(os.getenv("MOCK_LATENCY_SUMMARIZE_S", "1.0")),
            "delete": float(os.getenv("MOCK_LATENCY_DELETE_S", "0.1")),
        }
        self.token_delay_s = float(os.getenv("MOCK_TOKEN_DELAY_S", "0.02"))
        self.reset()

    def reset(self) -> None:
        self.in_flight = 0
        self.peak_in_flight = 0
        self.requests: Counter = Counter()   # accepted requests per endpoint
        self.rejected: Counter = Counter()   # 429s per endpoint
        self.faults: list[dict] = []
        self.indexes: dict[str, dict] = {}   # document_id -> {index_id, text, chunks}


state = State()

LIMITED = {"ocr", "index", "summarize", "delete"}


def endpoint_of(request: Request) -> str | None:
    path, method = request.url.path, request.method
    if method == "POST" and path in ("/ocr", "/index", "/summarize"):
        return path[1:]
    if method == "DELETE" and path.startswith("/documents/"):
        return "delete"
    return None


@app.middleware("http")
async def concurrency_limit(request: Request, call_next):
    endpoint = endpoint_of(request)
    if endpoint not in LIMITED:
        return await call_next(request)
    if state.in_flight >= MAX_CONCURRENCY:
        state.rejected[endpoint] += 1
        return JSONResponse(
            {"error": "too_many_requests", "detail": f"at most {MAX_CONCURRENCY} concurrent requests"},
            status_code=429,
            headers={"Retry-After": "1"},
        )
    state.in_flight += 1
    state.peak_in_flight = max(state.peak_in_flight, state.in_flight)
    state.requests[endpoint] += 1
    try:
        return await call_next(request)
    finally:
        state.in_flight -= 1


# ---------------------------------------------------------------- faults

class Fault(BaseModel):
    endpoint: Literal["ocr", "index", "summarize", "delete", "chat"]
    kind: Literal["error", "delay", "stream_error"] = "error"
    count: int = Field(1, ge=1)             # how many matching requests it affects
    status: int = 500
    delay_s: float = 0.0
    message: str = "injected failure"


def take_fault(endpoint: str) -> dict | None:
    for f in state.faults:
        if f["endpoint"] == endpoint:
            f["count"] -= 1
            if f["count"] <= 0:
                state.faults.remove(f)
            return f
    return None


async def run_op(endpoint: str) -> dict | None:
    """Simulate work for one call, applying any injected fault. Returns a stream_error fault, if any."""
    fault = take_fault(endpoint)
    if fault and fault["kind"] in ("error", "delay"):
        await asyncio.sleep(fault["delay_s"])
        if fault["kind"] == "error":
            raise HTTPException(status_code=fault["status"], detail=fault["message"])
    if endpoint != "chat":
        await asyncio.sleep(state.latency[endpoint])
    return fault


# ---------------------------------------------------------------- ML endpoints

def extract_text(data: bytes) -> tuple[str, int]:
    try:
        reader = PdfReader(io.BytesIO(data))
        pages = [(p.extract_text() or "").strip() for p in reader.pages]
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"unreadable PDF: {exc}")
    text = "\n\n".join(
        f"[Page {i}] " + (t or "This agreement is made between the parties. Either party may "
                                "terminate on thirty days written notice. Governing law: India.")
        for i, t in enumerate(pages, 1)
    )
    return text, len(pages)


@app.post("/ocr")
async def ocr(file: UploadFile = File(...), document_id: str | None = Form(None)):
    data = await file.read()
    await run_op("ocr")
    text, pages = extract_text(data)
    return {"document_id": document_id, "text": text, "pages": pages}


class IndexRequest(BaseModel):
    document_id: str
    text: str


@app.post("/index")
async def index(req: IndexRequest):
    await run_op("index")
    chunks = max(1, len(req.text) // 1000 + 1)
    # Upsert keyed by document_id: re-indexing the same document is idempotent.
    existing = state.indexes.get(req.document_id)
    index_id = existing["index_id"] if existing else f"idx_{uuid.uuid4().hex[:12]}"
    state.indexes[req.document_id] = {"index_id": index_id, "text": req.text, "chunks": chunks}
    return {"document_id": req.document_id, "index_id": index_id, "chunks": chunks}


class SummarizeRequest(BaseModel):
    document_id: str


@app.post("/summarize")
async def summarize(req: SummarizeRequest):
    await run_op("summarize")
    idx = state.indexes.get(req.document_id)
    if not idx:
        raise HTTPException(status_code=404, detail="document is not indexed")
    preview = " ".join(idx["text"].split()[:40])
    return {
        "document_id": req.document_id,
        "summary": f"Summary ({idx['chunks']} chunks): {preview}...",
    }


@app.delete("/documents/{document_id}")
async def delete(document_id: str):
    await run_op("delete")
    existed = state.indexes.pop(document_id, None) is not None
    # Idempotent: deleting an unknown document succeeds too.
    return {"document_id": document_id, "deleted": existed}


class ChatTurn(BaseModel):
    role: Literal["user", "assistant"]
    content: str


class ChatRequest(BaseModel):
    document_id: str
    question: str
    history: list[ChatTurn] = []


def sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


@app.post("/chat")
async def chat(req: ChatRequest):
    fault = await run_op("chat")
    idx = state.indexes.get(req.document_id)
    if not idx:
        raise HTTPException(status_code=404, detail="document is not indexed")
    snippet = " ".join(idx["text"].split()[:25])
    answer = (
        f'Regarding "{req.question}": based on the document, {snippet}. '
        f"(This answer considered {len(req.history)} earlier messages.)"
    )
    words = answer.split(" ")

    async def stream():
        for i, word in enumerate(words):
            if fault and fault["kind"] == "stream_error" and i == len(words) // 2:
                yield sse("error", {"message": fault["message"]})
                return
            yield sse("token", {"text": word if i == 0 else " " + word})
            await asyncio.sleep(state.token_delay_s)
        yield sse("done", {})

    return StreamingResponse(stream(), media_type="text/event-stream")


# ---------------------------------------------------------------- admin

@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/admin/stats")
async def stats():
    return {
        "max_concurrency": MAX_CONCURRENCY,
        "in_flight": state.in_flight,
        "peak_in_flight": state.peak_in_flight,
        "requests": dict(state.requests),
        "rejected_429": dict(state.rejected),
        "indexed_documents": len(state.indexes),
    }


@app.post("/admin/reset")
async def reset():
    state.reset()
    return {"status": "reset"}


@app.post("/admin/faults")
async def add_fault(fault: Fault):
    state.faults.append(fault.model_dump())
    return {"status": "added", "pending": len(state.faults)}


class ConfigRequest(BaseModel):
    latency: dict[Literal["ocr", "index", "summarize", "delete"], float] = {}
    token_delay_s: float | None = None


@app.post("/admin/config")
async def config(req: ConfigRequest):
    state.latency.update(req.latency)
    if req.token_delay_s is not None:
        state.token_delay_s = req.token_delay_s
    return {"latency": state.latency, "token_delay_s": state.token_delay_s}
