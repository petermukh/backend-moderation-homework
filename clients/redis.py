import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, nullcontext

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

DEFAULT_REDIS_URL = "redis://127.0.0.1:6379/0"
DEFAULT_CACHE_PREFIX = "moderation:predictions"
# Predictions change rarely. Five minutes covers repeated reads and bounds the
# lifetime of unused entries. Closing an item deletes its keys immediately.
PREDICTION_TTL_SECONDS = 300


class RedisPredictionStorage:
    def __init__(
        self,
        redis: Redis,
        prefix: str = DEFAULT_CACHE_PREFIX,
        ttl_seconds: int = PREDICTION_TTL_SECONDS,
    ) -> None:
        self.redis = redis
        self.prefix = prefix
        self.ttl_seconds = ttl_seconds

    def key(self, key: str) -> str:
        return f"{self.prefix}:{key}"

    async def get(self, key: str) -> str | None:
        return await self.redis.get(self.key(key))

    async def set(self, key: str, value: str) -> None:
        await self.redis.set(self.key(key), value, ex=self.ttl_seconds)

    async def delete(self, *keys: str) -> None:
        await self.redis.delete(*(self.key(key) for key in keys))


_clients = {}


def create_client() -> Redis:
    return Redis.from_url(
        os.environ.get("REDIS_URL", DEFAULT_REDIS_URL),
        decode_responses=True,
        socket_connect_timeout=0.15,
        socket_timeout=0.15,
        retry=Retry(NoBackoff(), 0),
    )


@asynccontextmanager
async def cache_lifespan():
    loop = asyncio.get_running_loop()
    async with create_client() as client:
        _clients[loop] = client
        try:
            yield
        finally:
            del _clients[loop]


@asynccontextmanager
async def get_prediction_storage() -> AsyncIterator[RedisPredictionStorage]:
    client = _clients.get(asyncio.get_running_loop())
    # Standalone scripts own a short-lived client. API requests share a pool.
    async with nullcontext(client) if client is not None else create_client() as redis:
        yield RedisPredictionStorage(
            redis, prefix=os.environ.get("REDIS_CACHE_PREFIX", DEFAULT_CACHE_PREFIX)
        )
