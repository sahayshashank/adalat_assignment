"""Response shapes."""
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from core.status import DocStatus


class Document(BaseModel):
    id: UUID
    filename: str
    content_type: str
    size_bytes: int
    page_count: int | None
    status: DocStatus
    error: str | None
    summary: str | None
    index: dict[str, Any] | None
    ocr_text: str | None = None     # only with ?include_text=true
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_row(cls, row: dict, include_text: bool = False) -> "Document":
        return cls(**{**row, "index": row["index_metadata"],
                      "ocr_text": row["ocr_text"] if include_text else None})


class DocumentList(BaseModel):
    items: list[Document]
    next_cursor: str | None


class CreateSession(BaseModel):
    document_id: UUID


class Session(BaseModel):
    id: UUID
    document_id: UUID
    created_at: datetime


class Message(BaseModel):
    id: UUID
    role: str
    content: str
    status: str
    error: str | None
    created_at: datetime


class MessageList(BaseModel):
    items: list[Message]
    next_cursor: str | None
