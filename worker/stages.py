"""Pipeline stage handlers. Each is idempotent: it may run again after a crash or a retry,
so it first checks where the document actually is and does only what's still missing."""
import logging
from uuid import UUID

from psycopg_pool import AsyncConnectionPool

from core import documents
from core.ml_client import MLClient
from core.status import DocStatus as S

log = logging.getLogger(__name__)

# kind -> (status while running, status on final failure, label for error messages)
STAGE_STATUS = {
    "index": (S.INDEXING_IN_PROGRESS, S.INDEXING_FAILED, "Indexing"),
    "summarize": (S.SUMMARIZING, S.SUMMARY_FAILED, "Summarization"),
}


async def _start(pool: AsyncConnectionPool, doc_id: UUID, ready: set[S], running: S) -> dict | None:
    """Move the document into `running` if it's in one of the `ready` states.
    Returns the document if this stage should run, None if there's nothing to do."""
    async with pool.connection() as conn:
        doc = await documents.get(conn, doc_id)
        if doc is None:
            return None                                   # deleted; DELETE queued the ML cleanup
        status = S(doc["status"])
        if status == running:
            return doc                                    # retry, or a crashed worker's job
        if status in ready:
            return await documents.transition(conn, doc_id, status, running, error=None)
        log.info("document %s is %s; nothing to do", doc_id, status)
        return None


async def _finish(pool: AsyncConnectionPool, doc_id: UUID, running: S, done: S, next_job: str | None,
                  **fields) -> None:
    """Store the stage's result and queue the next stage atomically."""
    async with pool.connection() as conn, conn.transaction():
        row = await documents.transition(conn, doc_id, running, done, **fields)
        if row is None:
            if await documents.get(conn, doc_id) is None:
                # Deleted while the ML call ran: the ML side may now hold data that the delete
                # job already cleared (or will race with). Queue another cleanup.
                await documents.enqueue_job(conn, doc_id, "ml_delete")
            return
        if next_job:
            await documents.enqueue_job(conn, doc_id, next_job)


async def index(pool: AsyncConnectionPool, ml: MLClient, doc_id: UUID) -> None:
    doc = await _start(pool, doc_id, {S.OCR_COMPLETED, S.INDEXING_FAILED}, S.INDEXING_IN_PROGRESS)
    if doc is None:
        return
    result = await ml.index(str(doc_id), doc["ocr_text"])
    await _finish(pool, doc_id, S.INDEXING_IN_PROGRESS, S.INDEXING_COMPLETED, "summarize",
                  index_metadata={"index_id": result["index_id"], "chunks": result["chunks"]})


async def summarize(pool: AsyncConnectionPool, ml: MLClient, doc_id: UUID) -> None:
    doc = await _start(pool, doc_id, {S.INDEXING_COMPLETED, S.SUMMARY_FAILED}, S.SUMMARIZING)
    if doc is None:
        return
    result = await ml.summarize(str(doc_id))
    await _finish(pool, doc_id, S.SUMMARIZING, S.COMPLETED, None, summary=result["summary"])


async def ml_delete(pool: AsyncConnectionPool, ml: MLClient, doc_id: UUID) -> None:
    await ml.delete(str(doc_id))


HANDLERS = {"index": index, "summarize": summarize, "ml_delete": ml_delete}


async def mark_failed(conn, doc_id: UUID, kind: str, error: str) -> None:
    """Put the document into the stage's failed state (no-op for ml_delete or if it moved on)."""
    if kind not in STAGE_STATUS:
        return
    running, failed, _ = STAGE_STATUS[kind]
    await documents.transition(conn, doc_id, running, failed, error=error)
