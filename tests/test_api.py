"""Endpoint behaviour the integration test doesn't cover: input validation (§3.4),
404s, list pagination, and chat on a document that isn't COMPLETED (§3.3)."""
import uuid

import httpx
import psycopg
import pytest

from core import config
from tests.conftest import API, ML_BASE_URL, make_pdf, wait_idle


@pytest.fixture
def api():
    with httpx.Client(base_url=API, timeout=60) as c:
        yield c


@pytest.fixture
def ml():
    wait_idle()
    with httpx.Client(base_url=ML_BASE_URL, timeout=30) as c:
        c.post("/admin/reset")
        c.post("/admin/config", json={"latency": {"ocr": 0.2, "index": 0.2, "summarize": 0.2}})
        yield c
        wait_idle()
        c.post("/admin/reset")


def upload(api, pdf=None, name="contract.pdf"):
    return api.post("/documents/ocr", files={"file": (name, make_pdf(2) if pdf is None else pdf, "application/pdf")})


def test_validation_rejects_bad_uploads_without_calling_ml(api, ml):
    assert api.post("/documents/ocr").status_code == 400                         # missing file
    assert upload(api, pdf=b"hello, not a pdf", name="fake.pdf").status_code == 400
    big = b"%PDF-1.4\n" + b"0" * (config.MAX_UPLOAD_BYTES + 10)
    assert upload(api, pdf=big).status_code == 413
    assert upload(api, pdf=make_pdf(101)).status_code == 422
    assert ml.get("/admin/stats").json()["requests"] == {}


def test_unknown_ids_are_404(api, ml):
    assert api.get(f"/documents/{uuid.uuid4()}").status_code == 404
    assert api.delete(f"/documents/{uuid.uuid4()}").status_code == 404
    assert api.post("/sessions", json={"document_id": str(uuid.uuid4())}).status_code == 404
    assert api.get(f"/sessions/{uuid.uuid4()}/messages").status_code == 404


def test_list_is_newest_first_with_cursor(api, ml):
    ids = [upload(api).json()["id"] for _ in range(3)]
    page1 = api.get("/documents", params={"limit": 2}).json()
    assert [d["id"] for d in page1["items"]] == [ids[2], ids[1]]
    page2 = api.get("/documents", params={"limit": 2, "cursor": page1["next_cursor"]}).json()
    assert page2["items"][0]["id"] == ids[0]
    assert api.get("/documents", params={"cursor": "garbage"}).status_code == 400


def test_chat_needs_a_completed_document(api, ml):
    doc_id, session_id = uuid.uuid4(), uuid.uuid4()
    with psycopg.connect(config.DATABASE_URL, autocommit=True) as conn:
        conn.execute("INSERT INTO documents (id, filename, content_type, size_bytes, status, error)"
                     " VALUES (%s, 'x.pdf', 'application/pdf', 1, 'INDEXING_FAILED', 'boom')", (doc_id,))
        conn.execute("INSERT INTO sessions (id, document_id) VALUES (%s, %s)", (session_id, doc_id))
    r = api.post(f"/sessions/{session_id}/messages", json={"content": "hello?"})
    assert r.status_code == 422
    assert api.get(f"/sessions/{session_id}/messages").json()["items"] == []   # nothing stored
