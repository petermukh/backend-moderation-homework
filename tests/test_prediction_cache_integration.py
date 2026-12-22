import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError

from clients.postgres import get_pg_connection
from clients.redis import get_prediction_storage
from main import app
from repositories.catalog import ItemRepository, UserRepository
from services import predictions as prediction_repository
from services.model import get_prediction_service
from services.predictions import PredictionServiceFacade
from workers import moderation_worker

pytestmark = pytest.mark.integration


def query(sql, *args):
    async def fetch():
        async with get_pg_connection() as connection:
            return await connection.fetch(sql, *args)

    return asyncio.run(fetch())


def cached(key):
    async def read():
        async with get_prediction_storage() as storage:
            return await storage.get(key)

    return asyncio.run(read())


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def item_id(isolated_db, isolated_cache):
    async def insert():
        async with get_pg_connection() as connection, connection.transaction():
            seller_id = await UserRepository(connection).create("Анна", "Иванова")
            return await ItemRepository(connection).create(
                seller_id, "Книга", "Описание", 1, 1
            )

    return asyncio.run(insert())


def submit(client, item_id):
    response = client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 202
    return response.json()["task_id"]


def complete_task(task_id):
    query(
        """UPDATE moderation_results SET status = 'completed', is_violation = false,
           processed_at = now() WHERE id = $1""",
        task_id,
    )


def test_redis_storage_read_write_ttl_and_delete(isolated_cache):
    async def check():
        async with get_prediction_storage() as storage:
            assert await storage.get("item:1") is None
            await storage.set("item:1", "false")
            await storage.set("task:2", "true")
            assert await storage.get("item:1") == "false"
            assert (
                0
                < await storage.redis.ttl(storage.key("item:1"))
                <= storage.ttl_seconds
            )
            await storage.delete("item:1", "task:2")
            assert await storage.get("item:1") is None
            assert await storage.get("task:2") is None

    asyncio.run(check())


def test_cache_hits_for_item_and_completed_task_bypass_postgres(
    client, item_id, monkeypatch
):
    task = submit(client, item_id)
    assert client.get(f"/moderation_result/{task}").json()["status"] == "pending"
    assert cached(f"task:{task}") is None
    complete_task(task)
    assert client.get(f"/moderation_result/{task}").json()["status"] == "completed"
    assert client.post("/simple_predict", params={"item_id": item_id}).json() is False
    assert (
        query("SELECT prediction_result FROM advertisements WHERE id = $1", item_id)[0][
            0
        ]
        is False
    )

    unavailable_db = Mock(side_effect=AssertionError("cache hit reached PostgreSQL"))
    monkeypatch.setattr(prediction_repository, "get_pg_connection", unavailable_db)

    assert client.get(f"/moderation_result/{task}").json()["is_violation"] is False
    assert client.post("/simple_predict", params={"item_id": item_id}).json() is False
    unavailable_db.assert_not_called()


def test_close_deletes_predictions_and_ignores_queued_event(client, item_id):
    completed = submit(client, item_id)
    pending = submit(client, item_id)
    complete_task(completed)
    assert client.get(f"/moderation_result/{completed}").status_code == 200
    assert (
        client.post("/simple_predict", params={"item_id": item_id}).status_code == 200
    )
    assert cached(f"item:{item_id}") == "false"
    assert cached(f"task:{completed}") is not None

    params = {"item_id": item_id}
    response = client.post("/close", params=params)

    assert response.status_code == 204 and response.content == b""
    assert client.post("/close", params=params).status_code == 204
    assert client.post("/simple_predict", params=params).status_code == 404
    assert client.post("/async_predict", json=params).status_code == 404
    assert client.get(f"/moderation_result/{completed}").status_code == 404
    assert client.get(f"/moderation_result/{pending}").status_code == 404
    assert tuple(
        query(
            "SELECT is_closed, prediction_result FROM advertisements WHERE id = $1",
            item_id,
        )[0]
    ) == (True, None)
    assert query("SELECT id FROM moderation_results") == []
    assert cached(f"item:{item_id}") is None
    assert cached(f"task:{completed}") is None

    queued = query("SELECT * FROM outbox ORDER BY id DESC LIMIT 1")[0]
    message = Mock(
        headers=[],
        topic=queued["topic"],
        key=queued["key"].encode(),
        value=queued["payload"].encode(),
        partition=0,
        offset=0,
    )
    service = Mock()
    producer = Mock(send_and_wait=AsyncMock())
    asyncio.run(moderation_worker.process_message(producer, message, service))
    service.predict.assert_not_called()
    producer.send_and_wait.assert_not_awaited()
    assert query("SELECT id FROM moderation_results") == []


def test_close_404_and_validation(client, item_id):
    assert client.post("/close", params={"item_id": item_id + 1}).status_code == 404
    assert client.post("/close").status_code == 400
    assert client.post("/close", params={"item_id": "1.0"}).status_code == 400


def test_close_rolls_back_if_redis_invalidation_fails(client, item_id, monkeypatch):
    task = submit(client, item_id)
    complete_task(task)
    assert client.get(f"/moderation_result/{task}").status_code == 200
    assert (
        client.post("/simple_predict", params={"item_id": item_id}).status_code == 200
    )
    monkeypatch.setattr(
        prediction_repository.RedisPredictionStorage,
        "delete",
        AsyncMock(side_effect=ConnectionError("offline")),
    )

    assert client.post("/close", params={"item_id": item_id}).status_code == 503
    assert tuple(
        query(
            "SELECT is_closed, prediction_result FROM advertisements WHERE id = $1",
            item_id,
        )[0]
    ) == (False, False)
    assert query("SELECT id FROM moderation_results WHERE id = $1", task)
    assert cached(f"item:{item_id}") == "false"
    assert cached(f"task:{task}") is not None


def test_concurrent_close_cannot_leave_late_cache_entry(item_id, monkeypatch):
    original_close = ItemRepository.close

    async def verify():
        async with get_prediction_storage() as storage:
            read_retains_lock = asyncio.Event()
            close_entered = asyncio.Event()
            release_read = asyncio.Event()
            set_value = storage.set

            async def delay_write(key, value):
                read_retains_lock.set()
                await release_read.wait()
                await set_value(key, value)

            async def observed_close(items, item_id):
                close_entered.set()
                return await original_close(items, item_id)

            monkeypatch.setattr(storage, "set", delay_write)
            monkeypatch.setattr(ItemRepository, "close", observed_close)
            repo = PredictionServiceFacade(storage)
            lookup = asyncio.create_task(
                repo.get_item_result(item_id, get_prediction_service())
            )
            await asyncio.wait_for(read_retains_lock.wait(), timeout=3)
            closing = asyncio.create_task(repo.close_item(item_id))
            await asyncio.wait_for(close_entered.wait(), timeout=3)
            release_read.set()
            assert await asyncio.wait_for(lookup, timeout=3) is False
            assert await asyncio.wait_for(closing, timeout=3) is True
            assert await storage.get(f"item:{item_id}") is None
            assert await repo.get_item_result(item_id, get_prediction_service()) is None

    asyncio.run(verify())


def test_redis_outage_and_model_timeout(client, item_id, monkeypatch):
    from prometheus_client import REGISTRY

    import settings
    from clients.redis import RedisPredictionStorage

    url = f"/simple_predict?item_id={item_id}"
    with monkeypatch.context() as model:
        model.setattr(settings, "MODEL_DELAY_MIN_S", 0.03)
        model.setattr(settings, "MODEL_DELAY_MAX_S", 0.03)
        model.setattr(settings, "MODEL_TIMEOUT_S", 0.001)
        before = REGISTRY.get_sample_value(
            "model_predictions_total", {"result": "timeout"}
        )
        assert client.post(url).status_code == 503
        assert (
            REGISTRY.get_sample_value("model_predictions_total", {"result": "timeout"})
            - before
            == 1
        )
    with monkeypatch.context() as redis:
        for method in ("get", "set"):
            redis.setattr(
                RedisPredictionStorage, method, AsyncMock(side_effect=ConnectionError())
            )
        before = REGISTRY.get_sample_value("cache_requests_total", {"result": "error"})
        assert client.post(url).status_code == 200
        assert (
            REGISTRY.get_sample_value("cache_requests_total", {"result": "error"})
            - before
            == 2
        )
    assert client.post(url).status_code == 200
    assert cached(f"item:{item_id}") is not None


def test_close_while_model_runs(item_id, monkeypatch):
    async def close_during_prediction(service, advertisement):
        # If prediction still owns the item lock, closing it here will block.
        assert await repo.close_item(advertisement.item_id)
        return True

    async def run():
        nonlocal repo
        async with get_prediction_storage() as storage:
            repo = PredictionServiceFacade(storage)
            monkeypatch.setattr(
                prediction_repository, "run_model", close_during_prediction
            )
            async with asyncio.timeout(2):
                assert (
                    await repo.get_item_result(item_id, get_prediction_service())
                    is None
                )
            assert await storage.get(f"item:{item_id}") is None

    repo = None
    asyncio.run(run())
