"""Shared helpers. Tests run against the real API, Postgres and mock ML service from
docker-compose (inside the `tests` container, or locally against the published ports)."""
import io
import os
import time

import psycopg
from pypdf import PdfWriter

from core import config

API = os.getenv("API_BASE_URL", "http://localhost:8000") + "/api/v1"
ML_BASE_URL = os.getenv("ML_BASE_URL", config.ML_BASE_URL)


def wait_idle(timeout_s: float = 60) -> None:
    """Wait until no job is queued or running, so background work from an earlier test
    can't hit the mock ML service while a later test counts its calls."""
    deadline = time.monotonic() + timeout_s
    with psycopg.connect(config.DATABASE_URL, autocommit=True) as conn:
        while time.monotonic() < deadline:
            busy = conn.execute("SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')").fetchone()[0]
            if busy == 0:
                return
            time.sleep(0.2)
    raise TimeoutError("background jobs did not finish")


def make_pdf(pages: int = 2) -> bytes:
    w = PdfWriter()
    for _ in range(pages):
        w.add_blank_page(612, 792)
    buf = io.BytesIO()
    w.write(buf)
    return buf.getvalue()
