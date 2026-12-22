import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from metrics import busy

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
_pools = {}


class DatabaseUnavailable(ConnectionError):
    pass


@asynccontextmanager
async def lifespan(app):
    loop = asyncio.get_running_loop()
    async with asyncpg.create_pool(
        os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
        min_size=0,
        max_size=10,
        command_timeout=3,
    ) as pool:
        _pools[loop] = pool
        try:
            yield
        finally:
            del _pools[loop]


@asynccontextmanager
async def get_pg_connection() -> AsyncIterator[asyncpg.Connection]:
    pool = _pools.get(asyncio.get_running_loop())
    try:
        if pool is None:  # standalone scripts and jobs without ASGI lifespan
            connection = await asyncpg.connect(
                os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL), timeout=1
            )
        else:
            connection = await pool.acquire(timeout=0.5)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        raise DatabaseUnavailable("PostgreSQL unavailable") from exc
    try:
        with busy.track_inprogress():
            yield connection
    finally:
        if pool is None:
            await connection.close()
        else:
            await pool.release(connection, timeout=2)
