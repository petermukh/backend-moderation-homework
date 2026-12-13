import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg


DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


@asynccontextmanager
async def get_pg_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(
        os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL), timeout=5
    )
    try:
        yield connection
    finally:
        await connection.close()
