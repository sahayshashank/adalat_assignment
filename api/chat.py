"""POST /sessions/{id}/messages: ask a question, stream the answer over SSE.

SSE events:
  start  {"user_message_id", "assistant_message_id"}
  token  {"text"}                                    (repeated)
  done   {"message_id"}                              (stream finished; answer stored)
  error  {"message", "message_id"}                   (stream failed; partial answer stored)
"""
import asyncio
import json
import logging
import time
import uuid
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

from api.deps import get_ml, get_pool
from core import config
from core.ml_client import MLClient, MLError
from core.status import DocStatus

log = logging.getLogger(__name__)
router = APIRouter(tags=["sessions"])
Pool = Annotated[AsyncConnectionPool, Depends(get_pool)]
ML = Annotated[MLClient, Depends(get_ml)]
SSE_HEADERS = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}


class AskQuestion(BaseModel):
    content: str = Field(min_length=1, max_length=4000)


def sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


@router.post("/sessions/{session_id}/messages",
             responses={200: {"content": {"text/event-stream": {}}}, 404: {}, 422: {}})
async def send_message(session_id: UUID, body: AskQuestion, request: Request, pool: Pool, ml: ML):
    """Store the question, then stream the answer (text/event-stream). The session's document
    must be COMPLETED, otherwise 422."""
    async with pool.connection() as conn:
        row = await (await conn.execute(
            "SELECT s.document_id, d.status FROM sessions s JOIN documents d ON d.id = s.document_id"
            " WHERE s.id = %s", (session_id,))).fetchone()
    if row is None:
        raise HTTPException(404, "session not found")
    if row["status"] != DocStatus.COMPLETED:
        raise HTTPException(422, f"document is {row['status']}; chat needs it to be COMPLETED")
    document_id = row["document_id"]

    user_id, assistant_id = uuid.uuid4(), uuid.uuid4()
    async with pool.connection() as conn, conn.transaction():
        history = await (await conn.execute(
            "SELECT role, content FROM (SELECT role, content, created_at, id FROM messages"
            "  WHERE session_id = %s AND content <> '' AND status IN ('complete', 'incomplete')"
            "  ORDER BY created_at DESC, id DESC LIMIT %s) h ORDER BY created_at, id",
            (session_id, config.CHAT_HISTORY_MESSAGES))).fetchall()
        await conn.execute(
            "INSERT INTO messages (id, session_id, role, content) VALUES (%s, %s, 'user', %s)",
            (user_id, session_id, body.content))
        await conn.execute(
            "INSERT INTO messages (id, session_id, role, status) VALUES (%s, %s, 'assistant', 'streaming')",
            (assistant_id, session_id))

    events: asyncio.Queue = asyncio.Queue()
    events.put_nowait(sse("start", {"user_message_id": user_id, "assistant_message_id": assistant_id}))
    task = asyncio.create_task(_produce(pool, ml, events, document_id, body.content, history, assistant_id))
    request.app.state.chat_tasks.add(task)
    task.add_done_callback(request.app.state.chat_tasks.discard)

    async def stream():
        while True:
            chunk = await events.get()
            if chunk is None:
                return
            yield chunk

    return StreamingResponse(stream(), media_type="text/event-stream", headers=SSE_HEADERS)


async def _produce(pool, ml: MLClient, events: asyncio.Queue, document_id: UUID, question: str,
                   history: list[dict], assistant_id: UUID) -> None:
    """Consume the ML stream, forward it to the client queue, and persist the answer."""
    parts: list[str] = []
    last_flush = time.monotonic()
    status, error = "failed", "answer generation was interrupted"
    try:
        async for event, data in ml.chat_stream(str(document_id), question, history):
            if event == "token":
                parts.append(data["text"])
                events.put_nowait(sse("token", {"text": data["text"]}))
                if time.monotonic() - last_flush >= config.CHAT_FLUSH_INTERVAL_S:
                    await _save(pool, assistant_id, "".join(parts), "streaming", None)
                    last_flush = time.monotonic()
            elif event == "done":
                status, error = "complete", None
                break
            elif event == "error":
                error = f"answer generation failed: {data.get('message', 'unknown error')}"
                break
    except MLError as exc:
        error = f"answer generation failed: {exc}"
    except asyncio.CancelledError:          # API shutting down
        status = "incomplete"
        raise
    except Exception as exc:
        log.exception("chat stream for %s failed", assistant_id)
        error = f"answer generation failed: {exc}"
    finally:
        try:
            await asyncio.shield(_save(pool, assistant_id, "".join(parts), status, error))
        except Exception:
            log.exception("could not store assistant message %s", assistant_id)
        if status == "complete":
            events.put_nowait(sse("done", {"message_id": assistant_id}))
        else:
            events.put_nowait(sse("error", {"message": error, "message_id": assistant_id}))
        events.put_nowait(None)


async def _save(pool, message_id: UUID, content: str, status: str, error: str | None) -> None:
    async with pool.connection() as conn:
        await conn.execute("UPDATE messages SET content = %s, status = %s, error = %s WHERE id = %s",
                           (content, status, error, message_id))

