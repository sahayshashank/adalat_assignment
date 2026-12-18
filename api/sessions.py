"""Chat session endpoints. Sending a message (SSE) is in api/chat.py."""
import uuid
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from psycopg_pool import AsyncConnectionPool

from api import pagination
from api.deps import get_pool
from api.schemas import CreateSession, Message, MessageList, Session

router = APIRouter(tags=["sessions"])
Pool = Annotated[AsyncConnectionPool, Depends(get_pool)]


@router.post("/sessions", status_code=201, response_model=Session, responses={404: {}})
async def create_session(body: CreateSession, pool: Pool):
    """Create a chat session for one document (in any status; chatting needs COMPLETED)."""
    async with pool.connection() as conn:
        row = await (await conn.execute(
            "INSERT INTO sessions (id, document_id)"
            " SELECT %s, id FROM documents WHERE id = %s RETURNING *",
            (uuid.uuid4(), body.document_id))).fetchone()
    if row is None:
        raise HTTPException(404, "document not found")
    return Session(**row)


@router.get("/sessions/{session_id}/messages", response_model=MessageList, responses={404: {}})
async def get_messages(session_id: UUID, pool: Pool,
                       limit: int = Query(50, ge=1, le=200), cursor: str | None = None):
    """The session's chat history, oldest first. Pass `next_cursor` to get the next page."""
    params: dict = {"sid": session_id, "limit": limit + 1}
    after = ""
    if cursor:
        params["ts"], params["id"] = pagination.decode(cursor)
        after = "AND (created_at, id) > (%(ts)s, %(id)s)"
    async with pool.connection() as conn:
        exists = await (await conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,))).fetchone()
        if not exists:
            raise HTTPException(404, "session not found")
        rows = await (await conn.execute(
            f"SELECT * FROM messages WHERE session_id = %(sid)s {after}"
            " ORDER BY created_at, id LIMIT %(limit)s", params)).fetchall()
    next_cursor = None
    if len(rows) > limit:
        rows = rows[:limit]
        next_cursor = pagination.encode(rows[-1]["created_at"], rows[-1]["id"])
    return MessageList(items=[Message(**r) for r in rows], next_cursor=next_cursor)
