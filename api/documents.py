"""Document endpoints: upload + synchronous OCR, get, list, delete."""
import logging
import uuid
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, File, HTTPException, Query, UploadFile
from fastapi.responses import JSONResponse
from psycopg_pool import AsyncConnectionPool

from api import pagination
from api.deps import get_ml, get_pool
from api.schemas import Document, DocumentList
from api.validation import read_pdf
from core import config, documents
from core.ml_client import MLClient, MLError, MLTimeout
from core.status import DocStatus as S

log = logging.getLogger(__name__)
router = APIRouter(tags=["documents"])

Pool = Annotated[AsyncConnectionPool, Depends(get_pool)]
ML = Annotated[MLClient, Depends(get_ml)]


@router.post("/documents/ocr", status_code=201, response_model=Document,
             responses={400: {}, 409: {}, 413: {}, 422: {}, 502: {}, 504: {}})
async def upload_document(pool: Pool, ml: ML, file: UploadFile | None = File(None)):
    """Upload one PDF. Blocks until OCR finishes; indexing and summarization then run in the
    background. Poll GET /documents/{id} for progress."""
    data, pages = await read_pdf(file)
    filename = file.filename
    doc_id = uuid.uuid4()
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO documents (id, filename, content_type, size_bytes, page_count, status)"
            " VALUES (%s, %s, 'application/pdf', %s, %s, %s)",
            (doc_id, filename, len(data), pages, S.UPLOADING))
        # The bytes are already in memory (we discard the file after OCR), so upload is done.
        await documents.transition(conn, doc_id, S.UPLOADING, S.OCR_IN_PROGRESS)

    try:
        result = await ml.ocr(str(doc_id), filename, data, timeout_s=config.OCR_TIMEOUT_S)
    except MLError as exc:
        status = 504 if isinstance(exc, MLTimeout) else 502
        log.warning("OCR failed for %s: %s", doc_id, exc)
        async with pool.connection() as conn:
            row = await documents.transition(conn, doc_id, S.OCR_IN_PROGRESS, S.OCR_FAILED, error=str(exc))
        body = {"detail": f"OCR failed: {exc}"}
        if row:
            body["document"] = Document.from_row(row).model_dump(mode="json")
        return JSONResponse(body, status_code=status)

    async with pool.connection() as conn, conn.transaction():
        # Store the result and queue indexing atomically: OCR_COMPLETED always leads to indexing.
        row = await documents.transition(conn, doc_id, S.OCR_IN_PROGRESS, S.OCR_COMPLETED,
                                         ocr_text=result["text"], page_count=result["pages"])
        if row is None:
            raise HTTPException(409, "document was deleted while OCR was running")
        await documents.enqueue_job(conn, doc_id, "index")
    return Document.from_row(row)


@router.get("/documents/{doc_id}", response_model=Document, responses={404: {}})
async def get_document(doc_id: UUID, pool: Pool, include_text: bool = False):
    """The document's status, file metadata, summary, index metadata and error (if a stage
    failed). `include_text=true` adds the OCR text."""
    async with pool.connection() as conn:
        row = await documents.get(conn, doc_id)
    if row is None:
        raise HTTPException(404, "document not found")
    return Document.from_row(row, include_text)


@router.get("/documents", response_model=DocumentList)
async def list_documents(pool: Pool, limit: int = Query(20, ge=1, le=100), cursor: str | None = None):
    """Documents, newest first. Pass the returned `next_cursor` to get the next page."""
    params: dict = {"limit": limit + 1}
    where = ""
    if cursor:
        params["ts"], params["id"] = pagination.decode(cursor)
        where = "WHERE (created_at, id) < (%(ts)s, %(id)s)"
    async with pool.connection() as conn:
        rows = await (await conn.execute(
            f"SELECT * FROM documents {where} ORDER BY created_at DESC, id DESC LIMIT %(limit)s",
            params)).fetchall()
    next_cursor = None
    if len(rows) > limit:
        rows = rows[:limit]
        next_cursor = pagination.encode(rows[-1]["created_at"], rows[-1]["id"])
    return DocumentList(items=[Document.from_row(r) for r in rows], next_cursor=next_cursor)


@router.delete("/documents/{doc_id}", status_code=202, responses={404: {}})
async def delete_document(doc_id: UUID, pool: Pool):
    """Delete the document, its sessions and messages now; its ML-side data is deleted by a
    background job (retried until it succeeds)."""
    async with pool.connection() as conn, conn.transaction():
        cur = await conn.execute("DELETE FROM documents WHERE id = %s RETURNING id", (doc_id,))
        if cur.rowcount == 0:
            raise HTTPException(404, "document not found")
        # Sessions and messages go by ON DELETE CASCADE. Drop its pipeline jobs: a worker
        # still running one will find the document gone and stop (its CAS update fails).
        await conn.execute(
            "DELETE FROM jobs WHERE document_id = %s AND kind IN ('index', 'summarize')", (doc_id,))
        await documents.enqueue_job(conn, doc_id, "ml_delete")
    return {"id": doc_id, "deleted": True, "ml_cleanup": "queued"}
