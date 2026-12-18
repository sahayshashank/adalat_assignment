import base64
import json
from datetime import datetime
from uuid import UUID

from fastapi import HTTPException


def encode(created_at: datetime, row_id: UUID) -> str:
    raw = json.dumps([created_at.isoformat(), str(row_id)]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode(cursor: str) -> tuple[datetime, UUID]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        ts, row_id = json.loads(raw)
        return datetime.fromisoformat(ts), UUID(row_id)
    except Exception:
        raise HTTPException(status_code=400, detail="invalid cursor")
