"""Document state changes and job enqueueing, shared by the API and the worker.

Every status change is a compare-and-set: UPDATE ... WHERE id = ? AND status = <expected>.
If another process already moved the document (or deleted it), the update touches no row
and the caller backs off instead of overwriting.
"""
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from core.status import DocStatus, can_transition

_WRITABLE = {"error", "ocr_text", "index_metadata", "summary", "page_count"}


async def get(conn: AsyncConnection, doc_id: UUID) -> dict | None:
    cur = await conn.execute("SELECT * FROM documents WHERE id = %s", (doc_id,))
    return await cur.fetchone()


async def transition(conn: AsyncConnection, doc_id: UUID, src: DocStatus, dst: DocStatus,
                     **fields: Any) -> dict | None:
    """Move doc_id from src to dst, writing `fields` too. Returns the updated row, or None if
    the document is no longer in `src` (or no longer exists)."""
    if not can_transition(src, dst):
        raise ValueError(f"illegal transition {src} -> {dst}")
    unknown = set(fields) - _WRITABLE
    if unknown:
        raise ValueError(f"cannot write {unknown}")
    params = {k: Jsonb(v) if k == "index_metadata" and v is not None else v for k, v in fields.items()}
    sets = "".join(f", {k} = %({k})s" for k in params)
    cur = await conn.execute(
        f"UPDATE documents SET status = %(dst)s, updated_at = now(){sets}"
        " WHERE id = %(id)s AND status = %(src)s RETURNING *",
        {**params, "id": doc_id, "src": src, "dst": dst},
    )
    return await cur.fetchone()


MAX_ATTEMPTS = {"index": 5, "summarize": 5, "ml_delete": 10}


async def enqueue_job(conn: AsyncConnection, doc_id: UUID, kind: str) -> None:
    """Queue a job unless an identical one is already queued or running."""
    cur = await conn.execute(
        "INSERT INTO jobs (document_id, kind, max_attempts) VALUES (%s, %s, %s)"
        " ON CONFLICT (document_id, kind) WHERE status IN ('queued', 'running') DO NOTHING",
        (doc_id, kind, MAX_ATTEMPTS[kind]),
    )
    if cur.rowcount:
        await conn.execute("SELECT pg_notify('jobs', %s)", (kind,))  # wake idle workers
