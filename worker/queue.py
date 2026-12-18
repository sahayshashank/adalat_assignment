"""Job queue operations on the jobs table."""
import random

from psycopg import AsyncConnection

from core import config

_CLAIM_SQL = """
UPDATE jobs
   SET status = 'running', attempts = attempts + 1, locked_by = %(worker)s,
       locked_until = now() + make_interval(secs => %(lease)s), updated_at = now()
 WHERE id = (
        SELECT id FROM jobs
         WHERE (status = 'queued' AND run_after <= now())
            OR (status = 'running' AND locked_until < now())
         ORDER BY run_after
         LIMIT 1
           FOR UPDATE SKIP LOCKED)
RETURNING *
"""


async def claim(conn: AsyncConnection, worker_id: str) -> dict | None:
    return await (await conn.execute(_CLAIM_SQL, {"worker": worker_id, "lease": config.JOB_LEASE_S})).fetchone()


async def renew(conn: AsyncConnection, job_id: int, worker_id: str) -> bool:
    cur = await conn.execute(
        "UPDATE jobs SET locked_until = now() + make_interval(secs => %s)"
        " WHERE id = %s AND locked_by = %s AND status = 'running'",
        (config.JOB_LEASE_S, job_id, worker_id))
    return cur.rowcount == 1


async def succeed(conn: AsyncConnection, job_id: int, worker_id: str) -> None:
    await conn.execute(
        "UPDATE jobs SET status = 'succeeded', locked_by = NULL, locked_until = NULL, last_error = NULL,"
        " updated_at = now() WHERE id = %s AND locked_by = %s", (job_id, worker_id))


def backoff_s(attempts: int) -> float:
    return min(config.JOB_RETRY_BASE_S * 2 ** (attempts - 1), config.JOB_RETRY_MAX_S) * random.uniform(0.8, 1.2)


async def retry_later(conn: AsyncConnection, job: dict, worker_id: str, error: str) -> None:
    await conn.execute(
        "UPDATE jobs SET status = 'queued', locked_by = NULL, locked_until = NULL, last_error = %s,"
        " run_after = now() + make_interval(secs => %s), updated_at = now()"
        " WHERE id = %s AND locked_by = %s",
        (error, backoff_s(job["attempts"]), job["id"], worker_id))


async def fail(conn: AsyncConnection, job_id: int, worker_id: str, error: str) -> bool:
    cur = await conn.execute(
        "UPDATE jobs SET status = 'failed', locked_by = NULL, locked_until = NULL, last_error = %s,"
        " updated_at = now() WHERE id = %s AND locked_by = %s", (error, job_id, worker_id))
    return cur.rowcount == 1


async def give_back(conn: AsyncConnection, job_id: int, worker_id: str) -> None:
    """Worker shutting down mid-job: requeue it now, without counting the attempt."""
    await conn.execute(
        "UPDATE jobs SET status = 'queued', locked_by = NULL, locked_until = NULL,"
        " attempts = greatest(attempts - 1, 0), updated_at = now() WHERE id = %s AND locked_by = %s",
        (job_id, worker_id))
