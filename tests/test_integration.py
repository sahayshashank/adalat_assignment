"""THE integration test (assignment §6): the full pipeline against the mock ML service,
including an ML error with recovery and 429s with recovery.

Phases:
  1. Load: 25 uploads at once (more than the ML service's 10 slots). All succeed, all reach
     COMPLETED, and the ML service never saw more than 10 concurrent requests or sent a 429:
     our shared limiter queued the excess instead.
  2. ML error + recovery:
     a. indexing fails more times than one call retries -> the job queue retries -> COMPLETED.
     b. OCR fails for good -> 502, document OCR_FAILED with its error, still queryable;
        uploading again succeeds.
  3. 429 + recovery: another client fills the ML service; our OCR call gets 429s, backs off,
     retries and succeeds; the document completes.
  4. Chat on a completed document (SSE), stored history, then delete with ML-side cleanup.
"""
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

from core import config
from tests.conftest import API, ML_BASE_URL, make_pdf, wait_idle
FAILED = {"UPLOAD_FAILED", "OCR_FAILED", "INDEXING_FAILED", "SUMMARY_FAILED"}


def upload(api: httpx.Client, pages: int = 2) -> httpx.Response:
    return api.post("/documents/ocr", files={"file": ("case.pdf", make_pdf(pages), "application/pdf")})


def wait_done(api: httpx.Client, doc_id: str, timeout_s: float = 60) -> dict:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        doc = api.get(f"/documents/{doc_id}").json()
        if doc["status"] == "COMPLETED" or doc["status"] in FAILED:
            return doc
        time.sleep(0.25)
    raise AssertionError(f"{doc_id} still {doc['status']} after {timeout_s}s")


def test_full_pipeline_with_failures_and_recovery():
    wait_idle()
    with httpx.Client(base_url=API, timeout=90) as api, httpx.Client(base_url=ML_BASE_URL, timeout=30) as ml:
        ml.post("/admin/reset")
        ml.post("/admin/config", json={"latency": {"ocr": 0.5, "index": 0.5, "summarize": 0.5, "delete": 0.05},
                                       "token_delay_s": 0.01})
        stats = lambda: ml.get("/admin/stats").json()

        # ---------------------------------------------------------------- 1. load
        with ThreadPoolExecutor(max_workers=25) as pool:
            responses = list(pool.map(lambda _: upload(api), range(25)))
        assert [r.status_code for r in responses] == [201] * 25
        docs = [wait_done(api, r.json()["id"]) for r in responses]
        assert {d["status"] for d in docs} == {"COMPLETED"}
        assert all(d["summary"] and d["index"] for d in docs)
        s = stats()
        assert s["requests"] == {"ocr": 25, "index": 25, "summarize": 25}
        assert s["peak_in_flight"] <= config.ML_MAX_CONCURRENCY
        assert s["rejected_429"] == {}, "our service must never overload the ML service"

        # ---------------------------------------------------------------- 2a. transient ML error
        ml.post("/admin/faults", json={"endpoint": "index", "count": config.ML_MAX_ATTEMPTS + 1,
                                       "status": 503, "message": "index shard unavailable"})
        doc = wait_done(api, upload(api).json()["id"])
        assert doc["status"] == "COMPLETED" and doc["error"] is None

        # ---------------------------------------------------------------- 2b. hard OCR failure
        ml.post("/admin/faults", json={"endpoint": "ocr", "count": config.ML_MAX_ATTEMPTS,
                                       "status": 500, "message": "OCR engine crashed"})
        r = upload(api)
        assert r.status_code == 502
        failed = api.get(f"/documents/{r.json()['document']['id']}").json()
        assert failed["status"] == "OCR_FAILED" and "OCR engine crashed" in failed["error"]
        retry = upload(api)                                    # the user tries again
        assert retry.status_code == 201
        assert wait_done(api, retry.json()["id"])["status"] == "COMPLETED"

        # ---------------------------------------------------------------- 3. 429 and recovery
        wait_idle()
        ml.post("/admin/config", json={"latency": {"summarize": 2.0}})
        def other_tenant():                                    # bypasses our limiter entirely
            with httpx.Client(base_url=ML_BASE_URL, timeout=30) as c:
                with ThreadPoolExecutor(max_workers=10) as p:
                    list(p.map(lambda i: c.post("/summarize", json={"document_id": f"other-{i}"}), range(10)))
        hog = threading.Thread(target=other_tenant)
        hog.start()
        time.sleep(0.3)                                        # the ML service is now full
        before = stats()["rejected_429"].get("ocr", 0)
        r = upload(api)
        hog.join()
        assert r.status_code == 201
        assert stats()["rejected_429"].get("ocr", 0) > before, "expected the ML service to push back"
        ml.post("/admin/config", json={"latency": {"summarize": 0.5}})
        chat_doc = wait_done(api, r.json()["id"])
        assert chat_doc["status"] == "COMPLETED"

        # ---------------------------------------------------------------- 4. chat, history, delete
        session = api.post("/sessions", json={"document_id": chat_doc["id"]}).json()
        with api.stream("POST", f"/sessions/{session['id']}/messages",
                        json={"content": "What are the termination clauses?"}) as resp:
            assert resp.status_code == 200
            assert resp.headers["content-type"].startswith("text/event-stream")
            events = [line[7:] for line in resp.iter_lines() if line.startswith("event: ")]
        assert events[0] == "start" and events[-1] == "done" and "token" in events
        history = api.get(f"/sessions/{session['id']}/messages").json()["items"]
        assert [(m["role"], m["status"]) for m in history] == [("user", "complete"), ("assistant", "complete")]
        assert history[1]["content"]

        assert api.delete(f"/documents/{chat_doc['id']}").status_code == 202
        assert api.get(f"/documents/{chat_doc['id']}").status_code == 404
        assert api.get(f"/sessions/{session['id']}/messages").status_code == 404
        indexed_before = stats()["indexed_documents"]
        wait_idle()
        assert stats()["indexed_documents"] == indexed_before - 1   # removed on the ML side too
