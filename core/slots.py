"""Global ML concurrency limiter, shared by every API and worker instance via Postgres.

The ml_slots table has one row per ML concurrency slot (10). Holding a slot = writing a
lease on its row. Acquisition takes a free row with FOR UPDATE SKIP LOCKED, so instances
never block each other. While held, a heartbeat extends the lease; if the holder crashes,
the lease expires and the slot is free again.

Priority: background work may take only slots 1..(max - reserved); the synchronous OCR
path may take any slot, so `reserved` slots are always available to users who are waiting.
"""
import asyncio
import logging
import random
import time
import uuid
from contextlib import asynccontextmanager
from enum import StrEnum

from psycopg_pool import AsyncConnectionPool

from core import config

log = logging.getLogger(__name__)


class Priority(StrEnum):
    SYNC = "sync"              # a user is waiting (OCR upload)
    BACKGROUND = "background"  # indexing, summarization, ML-side delete


class SlotTimeout(Exception):
    """No ML slot became free before the deadline."""


def _max_slot(priority: Priority) -> int:
    if priority is Priority.SYNC:
        return config.ML_MAX_CONCURRENCY
    return max(1, config.ML_MAX_CONCURRENCY - config.ML_RESERVED_SYNC_SLOTS)


_ACQUIRE_SQL = """
UPDATE ml_slots
   SET holder = %(holder)s, purpose = %(purpose)s,
       lease_until = now() + make_interval(secs => %(lease)s)
 WHERE slot = (
        SELECT slot FROM ml_slots
         WHERE (holder IS NULL OR lease_until < now()) AND slot <= %(max_slot)s
         ORDER BY slot DESC        -- sync callers use the reserved slots first
         LIMIT 1
           FOR UPDATE SKIP LOCKED)
RETURNING slot
"""
_RENEW_SQL = """
UPDATE ml_slots SET lease_until = now() + make_interval(secs => %(lease)s)
 WHERE slot = %(slot)s AND holder = %(holder)s
"""
_RELEASE_SQL = """
UPDATE ml_slots SET holder = NULL, purpose = NULL, lease_until = NULL
 WHERE slot = %(slot)s AND holder = %(holder)s
"""


class SlotLimiter:
    def __init__(self, pool: AsyncConnectionPool, lease_s: float = config.ML_SLOT_LEASE_S):
        self.pool = pool
        self.lease_s = lease_s

    async def try_acquire(self, holder: str, purpose: str, priority: Priority) -> int | None:
        async with self.pool.connection() as conn:
            row = await (await conn.execute(_ACQUIRE_SQL, {
                "holder": holder, "purpose": purpose, "lease": self.lease_s,
                "max_slot": _max_slot(priority),
            })).fetchone()
        return row["slot"] if row else None

    async def release(self, slot: int, holder: str) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(_RELEASE_SQL, {"slot": slot, "holder": holder})

    async def _heartbeat(self, slot: int, holder: str) -> None:
        while True:
            await asyncio.sleep(self.lease_s / 3)
            try:
                async with self.pool.connection() as conn:
                    cur = await conn.execute(_RENEW_SQL, {"slot": slot, "holder": holder, "lease": self.lease_s})
                if cur.rowcount == 0:
                    log.warning("lost lease on ML slot %s (holder %s)", slot, holder)
                    return
            except Exception:  # keep trying; the lease has slack
                log.exception("failed to renew ML slot %s", slot)

    @asynccontextmanager
    async def hold(self, purpose: str, priority: Priority, deadline: float | None = None):
        """Wait for a free slot (until `deadline`, a time.monotonic() value), hold it for the block.

        Raises SlotTimeout if none frees up in time.
        """
        holder = f"{uuid.uuid4().hex}"
        delay = 0.05
        while (slot := await self.try_acquire(holder, purpose, priority)) is None:
            if deadline is not None and time.monotonic() + delay > deadline:
                raise SlotTimeout(f"no ML slot free for {purpose}")
            await asyncio.sleep(delay * random.uniform(0.5, 1.5))
            delay = min(delay * 2, 0.5)
        heartbeat = asyncio.create_task(self._heartbeat(slot, holder))
        try:
            yield slot
        finally:
            heartbeat.cancel()
            try:
                await self.release(slot, holder)
            except Exception:  # the lease expiry frees it anyway
                log.exception("failed to release ML slot %s", slot)
