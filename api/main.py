"""Orchestrator API."""
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI

from api import chat, documents, sessions
from api.validation import BodySizeLimit
from core import config, db
from core.ml_client import MLClient
from core.slots import SlotLimiter

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = db.make_pool(max_size=20)
    await pool.open()
    app.state.pool = pool
    app.state.ml = MLClient(SlotLimiter(pool))
    app.state.chat_tasks = set()   # answers still being generated (they outlive their request)
    yield
    for task in list(app.state.chat_tasks):
        task.cancel()               # each stores its partial answer as 'incomplete'
    await asyncio.gather(*app.state.chat_tasks, return_exceptions=True)
    await app.state.ml.aclose()
    await pool.close()


app = FastAPI(title="Adalat Orchestrator API", version="1.0", lifespan=lifespan)
# Allow for multipart overhead; the exact 20 MB file check happens in validation.read_pdf.
app.add_middleware(BodySizeLimit, max_bytes=config.MAX_UPLOAD_BYTES + 1024 * 1024)

v1 = APIRouter(prefix="/api/v1")
v1.include_router(documents.router)
v1.include_router(sessions.router)
v1.include_router(chat.router)
app.include_router(v1)


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}
