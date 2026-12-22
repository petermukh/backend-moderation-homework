import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest
from redis.exceptions import ConnectionError

from clients.redis import RedisPredictionStorage
from schemas import ModerationResult
from services import model as services
from services import predictions as repository


@pytest.fixture
def cache():
    return AsyncMock(spec=RedisPredictionStorage)


@pytest.fixture
def database(monkeypatch):
    connection = Mock()
    connect = Mock()

    @asynccontextmanager
    async def open_connection():
        connect()
        yield connection

    @asynccontextmanager
    async def transaction():
        yield

    connection.transaction.side_effect = transaction
    monkeypatch.setattr(repository, "get_pg_connection", open_connection)
    return connect


@pytest.mark.parametrize(("cached", "result"), [("true", True), ("false", False)])
def test_item_cache_hit_avoids_database_and_model(cache, database, cached, result):
    cache.get.return_value = cached
    service = Mock()

    assert (
        asyncio.run(
            repository.PredictionServiceFacade(cache).get_item_result(7, service)
        )
        is result
    )

    cache.get.assert_awaited_once_with("item:7")
    cache.set.assert_not_awaited()
    database.assert_not_called()
    service.predict.assert_not_called()


def test_item_cache_miss_loads_saved_false_and_populates_redis(
    cache, database, monkeypatch
):
    cache.get.return_value = None
    items = AsyncMock(spec=repository.ItemRepository)
    items.lock_prediction.return_value = {"prediction_result": False}
    monkeypatch.setattr(repository, "ItemRepository", Mock(return_value=items))
    service = Mock()

    assert (
        asyncio.run(
            repository.PredictionServiceFacade(cache).get_item_result(7, service)
        )
        is False
    )

    database.assert_called_once()
    items.lock_prediction.assert_awaited_once_with(7)
    cache.set.assert_awaited_once_with("item:7", "false")
    service.predict.assert_not_called()


def test_task_cache_miss_falls_back_to_database_when_redis_unavailable(
    cache, database, monkeypatch
):
    cache.get.side_effect = ConnectionError("offline")
    cache.set.side_effect = ConnectionError("offline")
    tasks = AsyncMock(spec=repository.ModerationTaskRepository)
    expected = ModerationResult(
        task_id=9, status="completed", is_violation=False, error_message=None
    )
    tasks.get_result.return_value = expected
    monkeypatch.setattr(
        repository, "ModerationTaskRepository", Mock(return_value=tasks)
    )

    assert (
        asyncio.run(repository.PredictionServiceFacade(cache).get_task_result(9))
        == expected
    )

    cache.get.assert_awaited_once_with("task:9")
    database.assert_called_once()
    tasks.get_result.assert_awaited_once_with(9)
    cache.set.assert_awaited_once_with("task:9", expected.model_dump_json())


def test_task_cache_hit_avoids_database(cache, database):
    expected = ModerationResult(
        task_id=9, status="completed", is_violation=False, error_message=None
    )
    cache.get.return_value = expected.model_dump_json()

    assert (
        asyncio.run(repository.PredictionServiceFacade(cache).get_task_result(9))
        == expected
    )

    cache.get.assert_awaited_once_with("task:9")
    cache.set.assert_not_awaited()
    database.assert_not_called()


def test_close_invalidates_item_and_deleted_task_keys(cache, database, monkeypatch):
    items = AsyncMock(spec=repository.ItemRepository)
    items.close.return_value = True
    tasks = AsyncMock(spec=repository.ModerationTaskRepository)
    tasks.delete_for_item.return_value = [9, 10]
    monkeypatch.setattr(repository, "ItemRepository", Mock(return_value=items))
    monkeypatch.setattr(
        repository, "ModerationTaskRepository", Mock(return_value=tasks)
    )

    assert asyncio.run(repository.PredictionServiceFacade(cache).close_item(7)) is True

    database.assert_called_once()
    items.close.assert_awaited_once_with(7)
    tasks.delete_for_item.assert_awaited_once_with(7)
    cache.delete.assert_awaited_once_with("item:7", "task:9", "task:10")


@pytest.mark.parametrize("status", ["pending", None])
def test_pending_or_missing_task_is_not_cached(cache, database, monkeypatch, status):
    cache.get.return_value = None
    tasks = AsyncMock(spec=repository.ModerationTaskRepository)
    expected = (
        ModerationResult(
            task_id=9, status=status, is_violation=None, error_message=None
        )
        if status is not None
        else None
    )
    tasks.get_result.return_value = expected
    monkeypatch.setattr(
        repository, "ModerationTaskRepository", Mock(return_value=tasks)
    )

    assert (
        asyncio.run(repository.PredictionServiceFacade(cache).get_task_result(9))
        == expected
    )

    tasks.get_result.assert_awaited_once_with(9)
    cache.set.assert_not_awaited()


def test_model_uses_random_delay_between_100_ms_and_6_seconds(monkeypatch):
    pick_delay = Mock(return_value=1.5)
    sleep = AsyncMock()
    monkeypatch.setattr(services.settings, "MODEL_DELAY_MIN_S", 0.1)
    monkeypatch.setattr(services.settings, "MODEL_DELAY_MAX_S", 6)
    monkeypatch.setattr(services, "uniform", pick_delay)
    monkeypatch.setattr(services, "sleep", sleep)
    advertisement = Mock(is_verified_seller=False, images_qty=0)

    assert (
        asyncio.run(
            services.run_model(services.get_prediction_service(), advertisement)
        )
        is True
    )

    pick_delay.assert_called_once_with(0.1, 6.0)
    sleep.assert_called_once_with(1.5)
