"""Client for the ML service. Every limited call goes through a shared slot (core.slots).

Errors raised to callers:
  MLTimeout      the deadline passed (waiting for a slot, or the call itself)  -> API: 504
  MLUnavailable  retryable failures (429, 5xx, connection) persisted           -> API: 502, jobs: retry later
  MLRejected     the ML service refused the input (4xx other than 429)         -> permanent failure
Chat is not limited (assignment §2) and does not use a slot.
"""
import asyncio
import json
import logging
import random
import time
from collections.abc import AsyncIterator
from typing import Any

import httpx

from core import config
from core.slots import Priority, SlotLimiter, SlotTimeout

log = logging.getLogger(__name__)


class MLError(Exception):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class MLTimeout(MLError):
    pass


class MLUnavailable(MLError):
    pass


class MLRejected(MLError):
    pass


def _detail(resp: httpx.Response) -> str:
    try:
        return str(resp.json().get("detail") or resp.text)
    except Exception:
        return resp.text or resp.reason_phrase


def _backoff(attempt: int, retry_after: str | None) -> float:
    if retry_after:
        try:
            return float(retry_after) * random.uniform(1.0, 1.5)
        except ValueError:
            pass
    return min(0.25 * 2 ** attempt, 5.0) * random.uniform(0.5, 1.5)


class MLClient:
    def __init__(self, limiter: SlotLimiter, http: httpx.AsyncClient | None = None,
                 max_attempts: int = config.ML_MAX_ATTEMPTS):
        self.limiter = limiter
        self.http = http or httpx.AsyncClient(base_url=config.ML_BASE_URL)
        self.max_attempts = max_attempts

    async def aclose(self) -> None:
        await self.http.aclose()

    # ------------------------------------------------------------ limited calls

    async def _call(self, method: str, path: str, *, purpose: str, priority: Priority,
                    timeout_s: float, **kwargs: Any) -> dict:
        """One logical call: hold a slot per attempt, retry 429/5xx/connection errors with backoff.

        The slot is released while backing off, so a failing call doesn't hog capacity.
        `timeout_s` bounds the whole thing, slot waits and retries included.
        """
        deadline = time.monotonic() + timeout_s
        last: MLError | None = None
        for attempt in range(self.max_attempts):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            retry_after = None
            try:
                async with self.limiter.hold(purpose, priority, deadline):
                    remaining = deadline - time.monotonic()
                    resp = await self.http.request(method, path, timeout=max(remaining, 0.1), **kwargs)
            except SlotTimeout as exc:
                raise MLTimeout(f"timed out waiting for ML capacity ({purpose})") from exc
            except httpx.TimeoutException as exc:
                raise MLTimeout(f"ML service timed out ({purpose})") from exc
            except httpx.TransportError as exc:
                last = MLUnavailable(f"ML service unreachable ({purpose}): {exc!r}")
            else:
                if resp.is_success:
                    return resp.json()
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = resp.headers.get("Retry-After")
                    last = MLUnavailable(f"ML service error {resp.status_code} ({purpose}): {_detail(resp)}",
                                         resp.status_code)
                else:
                    raise MLRejected(f"ML service rejected {purpose}: {_detail(resp)}", resp.status_code)
            if attempt + 1 < self.max_attempts:
                wait = _backoff(attempt, retry_after)
                if time.monotonic() + wait >= deadline:
                    break
                log.info("retrying %s in %.2fs after: %s", purpose, wait, last)
                await asyncio.sleep(wait)
        if last is None:
            raise MLTimeout(f"timed out ({purpose})")
        raise last

    async def ocr(self, document_id: str, filename: str, data: bytes, timeout_s: float) -> dict:
        return await self._call(
            "POST", "/ocr", purpose=f"ocr:{document_id}", priority=Priority.SYNC, timeout_s=timeout_s,
            files={"file": (filename, data, "application/pdf")}, data={"document_id": document_id},
        )

    async def index(self, document_id: str, text: str) -> dict:
        return await self._call(
            "POST", "/index", purpose=f"index:{document_id}", priority=Priority.BACKGROUND,
            timeout_s=config.ML_CALL_TIMEOUT_S, json={"document_id": document_id, "text": text},
        )

    async def summarize(self, document_id: str) -> dict:
        return await self._call(
            "POST", "/summarize", purpose=f"summarize:{document_id}", priority=Priority.BACKGROUND,
            timeout_s=config.ML_CALL_TIMEOUT_S, json={"document_id": document_id},
        )

    async def delete(self, document_id: str) -> dict:
        return await self._call(
            "DELETE", f"/documents/{document_id}", purpose=f"delete:{document_id}",
            priority=Priority.BACKGROUND, timeout_s=config.ML_CALL_TIMEOUT_S,
        )

    # ------------------------------------------------------------ chat (not limited)

    async def chat_stream(self, document_id: str, question: str,
                          history: list[dict]) -> AsyncIterator[tuple[str, dict]]:
        """Yield (event, data) pairs from the ML chat stream: ("token", {"text"}), then ("done", {})
        or ("error", {"message"}). Raises MLError if the stream can't be opened."""
        body = {"document_id": document_id, "question": question, "history": history}
        timeout = httpx.Timeout(config.ML_CALL_TIMEOUT_S, connect=5.0)
        try:
            async with self.http.stream("POST", "/chat", json=body, timeout=timeout) as resp:
                if not resp.is_success:
                    await resp.aread()
                    cls = MLRejected if 400 <= resp.status_code < 500 and resp.status_code != 429 else MLUnavailable
                    raise cls(f"ML chat failed {resp.status_code}: {_detail(resp)}", resp.status_code)
                event, data_lines = "message", []
                async for line in resp.aiter_lines():
                    if line.startswith("event:"):
                        event = line[6:].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].strip())
                    elif line == "" and data_lines:
                        yield event, json.loads("\n".join(data_lines))
                        event, data_lines = "message", []
        except httpx.TimeoutException as exc:
            raise MLTimeout("ML chat timed out") from exc
        except httpx.TransportError as exc:
            raise MLUnavailable(f"ML chat connection failed: {exc!r}") from exc
