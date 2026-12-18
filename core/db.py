"""Postgres connection pool. The schema is in schema.sql, applied by Postgres on first start."""
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from core import config


def make_pool(min_size: int = 1, max_size: int = 10) -> AsyncConnectionPool:
    """Create an async pool; the caller opens it (`await pool.open()`) and closes it."""
    return AsyncConnectionPool(
        config.DATABASE_URL,
        min_size=min_size,
        max_size=max_size,
        kwargs={"row_factory": dict_row},
        open=False,
    )
