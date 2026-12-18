"""Upload validation (assignment 3.4). Runs before any ML call."""
import io

from fastapi import HTTPException, UploadFile
from pypdf import PdfReader

from core import config


async def read_pdf(file: UploadFile | None) -> tuple[bytes, int]:
    """Return (bytes, page_count) or raise 400 / 413 / 422."""
    if file is None or not file.filename:
        raise HTTPException(400, "a PDF file is required in the 'file' form field")
    data = await file.read(config.MAX_UPLOAD_BYTES + 1)
    if len(data) > config.MAX_UPLOAD_BYTES:
        raise HTTPException(413, f"file exceeds {config.MAX_UPLOAD_BYTES // (1024 * 1024)} MB")
    if not data.startswith(b"%PDF-"):  # trust the bytes, not the filename or content type
        raise HTTPException(400, "file is not a PDF")
    try:
        pages = len(PdfReader(io.BytesIO(data)).pages)
    except Exception:
        raise HTTPException(400, "file is not a readable PDF")
    if pages > config.MAX_PAGES:
        raise HTTPException(422, f"PDF has {pages} pages; the maximum is {config.MAX_PAGES}")
    return data, pages


class BodySizeLimit:
    """ASGI middleware: reject a request whose declared Content-Length is over the limit with 413,
    before the body is read. (The exact file-size check is in read_pdf.)"""

    def __init__(self, app, max_bytes: int):
        self.app, self.max_bytes = app, max_bytes

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            length = dict(scope["headers"]).get(b"content-length")
            if length and length.isdigit() and int(length) > self.max_bytes:
                body = b'{"detail":"request body too large"}'
                await send({"type": "http.response.start", "status": 413,
                            "headers": [(b"content-type", b"application/json"),
                                        (b"content-length", str(len(body)).encode())]})
                await send({"type": "http.response.body", "body": body})
                return
        await self.app(scope, receive, send)
