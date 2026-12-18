"""Background worker: runs index, summarize and ml_delete jobs from the jobs table."""
import asyncio
import logging
import os
import signal
import socket
import uuid

from psycopg import AsyncConnection

from core import config, db
from core.ml_client import MLClient, MLRejected
from core.slots import SlotLimiter
from worker import queue, stages

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("worker")


class Worker:
    def __init__(self, pool, ml: MLClient):
        self.pool, self.ml = pool, ml
        self.id = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.wake = asyncio.Event()

    # ------------------------------------------------------------ job loops

    async def loop(self) -> None:
        while True:
            try:
                async with self.pool.connection() as conn:
                    job = await queue.claim(conn, self.id)
            except Exception:
                log.exception("claim failed")
                await asyncio.sleep(config.JOB_POLL_S)
                continue
            if job:
                await self.execute(job)
                continue
            self.wake.clear()
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=config.JOB_POLL_S)
            except TimeoutError:
                pass

    async def execute(self, job: dict) -> None:
        kind, doc_id = job["kind"], job["document_id"]
        log.info("job %s %s doc=%s attempt %d/%d", job["id"], kind, doc_id, job["attempts"], job["max_attempts"])
        heartbeat = asyncio.create_task(self._heartbeat(job["id"]))
        try:
            await stages.HANDLERS[kind](self.pool, self.ml, doc_id)
        except asyncio.CancelledError:
            async with self.pool.connection() as conn:
                await queue.give_back(conn, job["id"], self.id)
            raise
        except Exception as exc:
            await self._failed(job, exc)
        else:
            async with self.pool.connection() as conn:
                await queue.succeed(conn, job["id"], self.id)
            log.info("job %s %s doc=%s done", job["id"], kind, doc_id)
        finally:
            heartbeat.cancel()

    async def _failed(self, job: dict, exc: Exception) -> None:
        kind, doc_id = job["kind"], job["document_id"]
        permanent = isinstance(exc, MLRejected)
        if not permanent and job["attempts"] < job["max_attempts"]:
            log.warning("job %s %s doc=%s failed, will retry: %s", job["id"], kind, doc_id, exc)
            async with self.pool.connection() as conn:
                await queue.retry_later(conn, job, self.id, str(exc))
            return
        label = stages.STAGE_STATUS.get(kind, (None, None, kind))[2]
        error = (f"{label} failed: {exc}" if permanent
                 else f"{label} failed after {job['attempts']} attempts: {exc}")
        log.error("job %s %s doc=%s gave up: %s", job["id"], kind, doc_id, error)
        async with self.pool.connection() as conn, conn.transaction():
            if await queue.fail(conn, job["id"], self.id, error):
                await stages.mark_failed(conn, doc_id, kind, error)

    async def _heartbeat(self, job_id: int) -> None:
        while True:
            await asyncio.sleep(config.JOB_LEASE_S / 3)
            try:
                async with self.pool.connection() as conn:
                    if not await queue.renew(conn, job_id, self.id):
                        log.warning("lost lease on job %s", job_id)
                        return
            except Exception:
                log.exception("failed to renew job %s", job_id)

    # ------------------------------------------------------------ NOTIFY listener

    async def listen(self) -> None:
        while True:
            try:
                async with await AsyncConnection.connect(config.DATABASE_URL, autocommit=True) as conn:
                    await conn.execute("LISTEN jobs")
                    async for _ in conn.notifies():
                        self.wake.set()
            except Exception:
                log.exception("LISTEN connection lost; reconnecting")
                await asyncio.sleep(1)

    # ------------------------------------------------------------ sweeper

    async def sweep(self) -> None:
        stale_ocr = config.OCR_TIMEOUT_S + 30
        while True:
            try:
                async with self.pool.connection() as conn:
                    await self._sweep_once(conn, stale_ocr)
            except Exception:
                log.exception("sweep failed")
            await asyncio.sleep(config.SWEEP_INTERVAL_S)

    async def _sweep_once(self, conn, stale_ocr: float) -> None:
        # 1. Uploads whose API request died mid-way (OCR is synchronous, so nobody else will).
        cur = await conn.execute(
            "UPDATE documents SET status = CASE status WHEN 'UPLOADING' THEN 'UPLOAD_FAILED' ELSE 'OCR_FAILED' END,"
            " error = 'The upload request ended before OCR finished (server restart or timeout). Please upload again.',"
            " updated_at = now()"
            " WHERE status IN ('UPLOADING', 'OCR_IN_PROGRESS') AND updated_at < now() - make_interval(secs => %s)",
            (stale_ocr,))
        if cur.rowcount:
            log.warning("marked %d interrupted uploads as failed", cur.rowcount)
        # 2. Safety net: a document mid-pipeline with no live job gets its job back.
        cur = await conn.execute("""
            INSERT INTO jobs (document_id, kind, max_attempts)
            SELECT d.id, k.kind, 5
              FROM documents d
              JOIN (VALUES ('OCR_COMPLETED', 'index'), ('INDEXING_IN_PROGRESS', 'index'),
                           ('INDEXING_COMPLETED', 'summarize'), ('SUMMARIZING', 'summarize')) AS k(status, kind)
                ON d.status = k.status
             WHERE d.updated_at < now() - interval '1 minute'
               AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.document_id = d.id AND j.kind = k.kind
                                AND j.status IN ('queued', 'running'))
            ON CONFLICT (document_id, kind) WHERE status IN ('queued', 'running') DO NOTHING""")
        if cur.rowcount:
            log.warning("re-queued %d orphaned pipeline jobs", cur.rowcount)
        # 3. Answers whose API process died mid-stream: keep the partial text, mark it incomplete.
        cur = await conn.execute(
            "UPDATE messages SET status = 'incomplete', error = 'answer generation was interrupted'"
            " WHERE status = 'streaming' AND created_at < now() - make_interval(secs => %s)",
            (config.ML_CALL_TIMEOUT_S + 60,))
        if cur.rowcount:
            log.warning("marked %d interrupted chat answers as incomplete", cur.rowcount)
        # 4. Housekeeping.
        await conn.execute("DELETE FROM jobs WHERE status = 'succeeded' AND updated_at < now() - interval '7 days'")

    # ------------------------------------------------------------ run

    async def run(self, stop: asyncio.Event) -> None:
        tasks = [asyncio.create_task(self.loop()) for _ in range(config.WORKER_CONCURRENCY)]
        tasks += [asyncio.create_task(self.listen()), asyncio.create_task(self.sweep())]
        log.info("worker %s running %d job loops", self.id, config.WORKER_CONCURRENCY)
        await stop.wait()
        log.info("shutting down; returning running jobs to the queue")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    pool = db.make_pool(max_size=config.WORKER_CONCURRENCY * 2 + 4)
    await pool.open()
    ml = MLClient(SlotLimiter(pool))
    try:
        await Worker(pool, ml).run(stop)
    finally:
        await ml.aclose()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
