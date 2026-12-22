import asyncio
import json
import logging
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

import settings
from clients.postgres import get_pg_connection
from jobs.cleanup import LOCK_ID, cleanup
from main import app
from services import model
from tracing import JsonFormatter, kafka_headers, trace, trace_id
from workers import moderation_worker as worker

AD = dict(
    item_id=1,
    seller_id=2,
    is_verified_seller=False,
    name="Test",
    description="Book",
    images_qty=0,
    category=1,
)


def test_overload_503_and_retry_after(monkeypatch):
    monkeypatch.setattr(model, "slots", asyncio.Semaphore(0))
    monkeypatch.setattr(settings, "MODEL_QUEUE_TIMEOUT_S", 0.001)
    before = REGISTRY.get_sample_value("model_rejected_total")
    with TestClient(app) as client:
        response = client.post("/predict", json=AD)
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "1"
    assert REGISTRY.get_sample_value("model_rejected_total") == before + 1
    assert REGISTRY.get_sample_value("model_in_flight") == 0


def test_cancellation_releases_slot(monkeypatch):
    async def verify():
        started = asyncio.Event()

        async def hold(*args):
            started.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(model, "_infer", hold)
        monkeypatch.setattr(model, "slots", asyncio.Semaphore(1))
        monkeypatch.setattr(settings, "MODEL_QUEUE_TIMEOUT_S", 0.005)
        task = asyncio.create_task(model.run_model(Mock(), Mock()))
        await asyncio.wait_for(started.wait(), 1)
        assert REGISTRY.get_sample_value("model_in_flight") == 1
        with pytest.raises(model.ModelBusy):
            await model.run_model(Mock(), Mock())
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not model.slots.locked()
        assert REGISTRY.get_sample_value("model_in_flight") == 0

    asyncio.run(verify())


def test_trace_context_isolated_and_json():
    async def request(value):
        with trace(value):
            await asyncio.sleep(0)
            assert kafka_headers() == [("trace_id", value.encode())]
            record = logging.LogRecord(
                "api", logging.INFO, "", 1, "Task %d", (4,), None
            )
            data = json.loads(JsonFormatter("api").format(record))
            assert data["trace_id"] == value and data["message"] == "Task 4"
        assert trace_id.get() is None

    async def verify():
        await asyncio.gather(request("first"), request("second"))

    asyncio.run(verify())


def test_invalid_trace_is_replaced():
    with TestClient(app) as client:
        response = client.get("/health/live", headers={"X-Trace-ID": "bad id"})
        assert len(response.headers["X-Trace-ID"]) == 32
        assert (
            client.get("/health/live").headers["X-Trace-ID"]
            != response.headers["X-Trace-ID"]
        )


def test_shutdown_finishes_only_current_message(monkeypatch):
    stop = asyncio.Event()
    consumer = AsyncMock()
    consumer.__aiter__.return_value = [
        Mock(topic="requests", partition=1, offset=3),
        Mock(),
    ]

    async def process(*args):
        stop.set()
        await asyncio.sleep(0)
        consumer.commit.assert_not_awaited()

    handler = AsyncMock(side_effect=process)
    monkeypatch.setattr(worker, "process_message", handler)
    asyncio.run(worker.consume(consumer, Mock(), Mock(), stop))
    handler.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({worker.TopicPartition("requests", 1): 4})


def test_dlq_keeps_trace():
    producer = AsyncMock()
    msg = Mock(
        topic="requests",
        value=b"!",
        key=b"x",
        offset=4,
        partition=0,
        headers=[("trace_id", b"trace-test")],
    )
    asyncio.run(worker.process_message(producer, msg, Mock()))
    assert producer.send_and_wait.await_args.kwargs["headers"] == msg.headers
    assert trace_id.get() is None


@pytest.mark.integration
def test_cleanup_lock_and_retention(isolated_db):
    async def verify():
        ids = [uuid4() for _ in range(3)]
        async with get_pg_connection() as db:
            await db.execute(
                """
                INSERT INTO outbox (event_id,topic,key,payload,trace_id,published_at)
                VALUES ($1,'topic','a','{}','a', now() - interval '100 days'),
                       ($2,'topic','b','{}','b', now()),
                       ($3,'topic','c','{}','c', NULL)
            """,
                *ids,
            )
            await db.execute(
                """
                INSERT INTO processed_events (event_id,processed_at)
                VALUES ($1, now() - interval '100 days'), ($2,now()), ($3,now() - interval '100 days')
            """,
                *ids,
            )
            async with db.transaction():
                await db.execute("SELECT pg_advisory_xact_lock($1)", LOCK_ID)
                assert await cleanup() is None
            assert await cleanup() == (1, 1)
            assert await cleanup() == (0, 0)
            for table in ("outbox", "processed_events"):
                assert {
                    r[0] for r in await db.fetch(f"SELECT event_id FROM {table}")
                } == set(ids[1:])

    asyncio.run(verify())
