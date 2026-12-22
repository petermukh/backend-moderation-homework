import json
import logging
from collections.abc import AsyncIterator

from pydantic import ValidationError
from redis.exceptions import RedisError

import metrics
from clients.postgres import get_pg_connection
from clients.redis import RedisPredictionStorage, get_prediction_storage
from repositories.catalog import ItemRepository
from repositories.moderation import ModerationTaskRepository
from schemas import ModerationResult
from services.model import PredictionService, run_model

logger = logging.getLogger(__name__)


def item_key(item_id: int) -> str:
    return f"item:{item_id}"


def task_key(task_id: int) -> str:
    return f"task:{task_id}"


class PredictionServiceFacade:
    def __init__(self, cache: RedisPredictionStorage) -> None:
        self.cache = cache

    async def _read_cache(self, key: str) -> str | None:
        try:
            value = await self.cache.get(key)
            metrics.cache.labels("miss" if value is None else "hit").inc()
            return value
        except (RedisError, OSError):
            metrics.cache.labels("error").inc()
            logger.warning("Prediction cache unavailable for read: %s", key)
            return None

    async def _write_cache(self, key: str, value: str) -> None:
        try:
            await self.cache.set(key, value)
        except (RedisError, OSError):
            metrics.cache.labels("error").inc()
            logger.warning("Prediction cache unavailable for write: %s", key)

    async def get_item_result(
        self, item_id: int, service: PredictionService
    ) -> bool | None:
        key = item_key(item_id)
        cached = await self._read_cache(key)
        if cached in ("true", "false"):
            return cached == "true"

        async with get_pg_connection() as connection:
            items = ItemRepository(connection)
            async with connection.transaction():
                item = await items.lock_prediction(item_id)
                if item is None:
                    return None
                result = item["prediction_result"]
                if result is not None:
                    await self._write_cache(key, json.dumps(result))
                    return result
                advertisement = await items.get_for_prediction(item_id)
                if advertisement is None:
                    return None

        result = await run_model(service, advertisement)
        async with get_pg_connection() as connection:
            items = ItemRepository(connection)
            async with connection.transaction():
                item = await items.lock_prediction(item_id)
                if item is None:
                    return None
                if item["prediction_result"] is None:
                    await items.save_prediction(item_id, result)

            # Fill Redis only from the committed value and reacquire the lock
            # so a concurrent close cannot be followed by a late cache fill.
            async with connection.transaction():
                item = await items.lock_prediction(item_id)
                if item is None:
                    return None
                result = item["prediction_result"]
                await self._write_cache(key, json.dumps(result))
                return result

    async def get_task_result(self, task_id: int) -> ModerationResult | None:
        key = task_key(task_id)
        cached = await self._read_cache(key)
        if cached is not None:
            try:
                return ModerationResult.model_validate_json(cached)
            except ValidationError:
                logger.warning("Ignoring invalid cached moderation result: %s", key)

        async with get_pg_connection() as connection, connection.transaction():
            result = await ModerationTaskRepository(connection).get_result(task_id)
            if result is not None and result.status != "pending":
                await self._write_cache(key, result.model_dump_json())
            return result

    async def close_item(self, item_id: int) -> bool:
        async with get_pg_connection() as connection, connection.transaction():
            if not await ItemRepository(connection).close(item_id):
                return False
            task_ids = await ModerationTaskRepository(connection).delete_for_item(
                item_id
            )
            # Keep the SQL locks until Redis acknowledges deletion. Failed
            # invalidation rolls back closure so callers can safely retry.
            await self.cache.delete(
                item_key(item_id), *(task_key(task_id) for task_id in task_ids)
            )
            return True


async def get_predictions() -> AsyncIterator[PredictionServiceFacade]:
    async with get_prediction_storage() as storage:
        yield PredictionServiceFacade(storage)
