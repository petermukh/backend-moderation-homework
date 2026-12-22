import asyncio
import fcntl
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

import audit
from clients.postgres import get_pg_connection
from jobs import moderation_monitor
from main import app
from repositories.catalog import ItemRepository, UserRepository
from repositories.moderation import OutboxRepository
from services.model import get_prediction_service
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC
from workers import moderation_worker, outbox_relay


@pytest.fixture
def client(monkeypatch, tmp_path):
    monkeypatch.setattr(audit, "LOGS_DIR", tmp_path)
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def item_id(isolated_db):
    async def insert():
        async with get_pg_connection() as connection, connection.transaction():
            seller_id = await UserRepository(connection).create("Анна", "Иванова")
            return await ItemRepository(connection).create(
                seller_id, "Книга", "Описание", 1, 0
            )

    return asyncio.run(insert())


@pytest.fixture
def queued(client, item_id, isolated_cache):
    response = client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 202
    return response.json()["task_id"]


def query(sql, *parameters):
    async def fetch():
        async with get_pg_connection() as connection:
            return await connection.fetch(sql, *parameters)

    return asyncio.run(fetch())


@pytest.fixture
def message(queued):
    (event,) = query("SELECT topic, key, payload FROM outbox")
    return Mock(
        headers=[],
        topic=event["topic"],
        partition=2,
        offset=8,
        key=event["key"].encode(),
        value=event["payload"].encode(),
    )


@pytest.fixture
def producer():
    return Mock(send_and_wait=AsyncMock())


@pytest.fixture
def no_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(moderation_worker, "sleep", sleep)
    return sleep


@pytest.mark.integration
def test_async_predict_saves_pending_task_and_outbox_event(queued, item_id):
    (task,) = query("SELECT * FROM moderation_results")
    (event,) = query("SELECT * FROM outbox")
    payload = json.loads(event["payload"])

    assert task["id"] == queued
    assert task["item_id"] == item_id
    assert task["status"] == "pending"
    assert task["is_violation"] is task["error_message"] is task["processed_at"] is None
    assert event["topic"] == MODERATION_TOPIC
    assert event["key"] == str(item_id)
    assert event["published_at"] is None
    assert payload == {
        "event_id": str(event["event_id"]),
        "task_id": queued,
        "item_id": item_id,
        "created_at": task["created_at"].isoformat().replace("+00:00", "Z"),
    }


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": "1"},
        {"item_id": 1.0},
        {"item_id": True},
        {"item_id": 2_147_483_648},
    ],
)
def test_async_predict_rejects_invalid_item_ids(client, body):
    assert client.post("/async_predict", json=body).status_code == 400


@pytest.mark.integration
def test_async_predict_returns_404_for_missing_advertisement(client, isolated_db):
    assert client.post("/async_predict", json={"item_id": 1}).status_code == 404
    assert query("SELECT id FROM moderation_results") == []
    assert query("SELECT id FROM outbox") == []


@pytest.mark.integration
def test_async_predict_rolls_back_task_when_outbox_insert_fails(
    client, item_id, monkeypatch
):
    async def break_insert(self, event):
        await self.connection.execute("SELECT 1 / 0")

    monkeypatch.setattr(OutboxRepository, "enqueue", break_insert)

    assert client.post("/async_predict", json={"item_id": item_id}).status_code == 500
    assert query("SELECT id FROM moderation_results") == []
    assert query("SELECT id FROM outbox") == []


@pytest.mark.integration
@pytest.mark.parametrize(
    ("status", "is_violation", "error_message"),
    [
        ("pending", None, None),
        ("completed", False, None),
        ("failed", None, "Missing item"),
    ],
)
def test_moderation_result(client, queued, status, is_violation, error_message):
    if status != "pending":
        query(
            """UPDATE moderation_results
               SET status = $2, is_violation = $3, error_message = $4, processed_at = now()
               WHERE id = $1""",
            queued,
            status,
            is_violation,
            error_message,
        )

    response = client.get(f"/moderation_result/{queued}")

    assert response.status_code == 200
    assert response.json() == {
        "task_id": queued,
        "status": status,
        "is_violation": is_violation,
        "error_message": error_message,
    }


@pytest.mark.parametrize("task_id", ["0", "-1", "1.0", "x", "2147483648"])
def test_moderation_result_rejects_invalid_task_ids(client, task_id):
    assert client.get(f"/moderation_result/{task_id}").status_code == 400


@pytest.mark.integration
def test_moderation_result_returns_404_for_missing_task(
    client, isolated_db, isolated_cache
):
    assert client.get("/moderation_result/1").status_code == 404


@pytest.mark.integration
def test_relay_publishes_only_unpublished_events(client, queued, item_id, producer):
    query("UPDATE outbox SET published_at = now()")
    another = client.post("/async_predict", json={"item_id": item_id}).json()["task_id"]
    (sent_before, _) = query("SELECT published_at FROM outbox ORDER BY id")

    assert asyncio.run(outbox_relay.publish_batch(producer)) == 1
    assert asyncio.run(outbox_relay.publish_batch(producer)) == 0

    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    assert args == (MODERATION_TOPIC,)
    assert kwargs["key"] == str(item_id).encode()
    assert json.loads(kwargs["value"])["task_id"] == another
    first, second = query("SELECT published_at FROM outbox ORDER BY id")
    assert first == sent_before
    assert second["published_at"] is not None


@pytest.mark.integration
def test_relay_keeps_outbox_pending_on_kafka_failure(queued, producer):
    producer.send_and_wait.side_effect = KafkaConnectionError("broker unavailable")

    with pytest.raises(KafkaConnectionError):
        asyncio.run(outbox_relay.publish_batch(producer))

    assert query("SELECT published_at FROM outbox")[0]["published_at"] is None
    producer.send_and_wait.side_effect = None
    assert asyncio.run(outbox_relay.publish_batch(producer)) == 1


@pytest.mark.integration
def test_relay_skips_rows_locked_by_another_relay(client, queued, item_id, producer):
    second_task_id = client.post("/async_predict", json={"item_id": item_id}).json()[
        "task_id"
    ]

    async def publish_with_first_row_locked():
        async with get_pg_connection() as connection, connection.transaction():
            (locked,) = await OutboxRepository(connection).lock_unpublished(1)
            assert json.loads(locked["payload"])["task_id"] == queued
            return await asyncio.wait_for(
                outbox_relay.publish_batch(producer), timeout=3
            )

    assert asyncio.run(publish_with_first_row_locked()) == 1
    assert (
        json.loads(producer.send_and_wait.await_args.kwargs["value"])["task_id"]
        == second_task_id
    )
    first, second = query("SELECT published_at FROM outbox ORDER BY id")
    assert first["published_at"] is None and second["published_at"] is not None


@pytest.mark.integration
def test_worker_deduplicates_an_event(message, producer, client, queued):
    service = Mock(wraps=get_prediction_service())

    asyncio.run(moderation_worker.process_message(producer, message, service))
    asyncio.run(moderation_worker.process_message(producer, message, service))

    service.predict.assert_called_once()
    producer.send_and_wait.assert_not_awaited()
    assert len(query("SELECT event_id FROM processed_events")) == 1
    assert client.get(f"/moderation_result/{queued}").json() == {
        "task_id": queued,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }


@pytest.mark.integration
def test_worker_completes_after_two_temporary_failures(
    message, producer, queued, no_sleep
):
    service = Mock()
    service.predict.side_effect = [
        TimeoutError("model timed out"),
        TimeoutError("model timed out"),
        False,
    ]

    asyncio.run(moderation_worker.process_message(producer, message, service))

    assert service.predict.call_count == 3
    assert no_sleep.await_count == 2
    assert len(query("SELECT event_id FROM processed_events")) == 1
    assert tuple(
        query(
            "SELECT status, is_violation FROM moderation_results WHERE id = $1", queued
        )[0]
    ) == (
        "completed",
        False,
    )
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
@pytest.mark.parametrize("temporary", [False, True])
def test_worker_moves_failed_event_to_dlq(
    message, producer, queued, no_sleep, temporary
):
    service = Mock()
    error_class = (
        moderation_worker.TemporaryModerationError
        if temporary
        else moderation_worker.PermanentModerationError
    )
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    service.predict.side_effect = error_class("prediction error")

    asyncio.run(moderation_worker.process_message(producer, message, service))
    asyncio.run(moderation_worker.process_message(producer, message, service))

    expected_attempts = 3 if temporary else 1
    assert (
        REGISTRY.get_sample_value("moderation_retries_total") - retries
        == expected_attempts - 1
    )
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == 1
    assert service.predict.call_count == expected_attempts
    assert no_sleep.await_count == expected_attempts - 1
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    payload = json.loads(kwargs["value"])
    assert args == (MODERATION_DLQ_TOPIC,)
    assert kwargs["key"] == message.key
    assert payload["message"] == json.loads(message.value)
    assert payload["error_type"] == error_class.__name__
    assert payload["error_message"] == "prediction error"
    assert payload["attempts"] == expected_attempts
    assert (payload["topic"], payload["partition"], payload["offset"]) == (
        message.topic,
        2,
        8,
    )
    assert payload["timestamp"].endswith("+00:00")
    assert tuple(
        query(
            "SELECT status, error_message FROM moderation_results WHERE id = $1", queued
        )[0]
    ) == (
        "failed",
        "prediction error",
    )


@pytest.mark.integration
def test_worker_marks_task_failed_if_item_was_deleted(
    message, item_id, producer, no_sleep
):
    query("DELETE FROM advertisements WHERE id = $1", item_id)
    service = Mock()

    asyncio.run(moderation_worker.process_message(producer, message, service))

    service.predict.assert_not_called()
    no_sleep.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    (task,) = query("SELECT status, error_message FROM moderation_results")
    assert task["status"] == "failed"
    assert "no longer exists" in task["error_message"]


@pytest.mark.integration
def test_worker_recovers_task_id_from_outbox_for_invalid_message(
    message, producer, no_sleep
):
    payload = json.loads(message.value)
    del payload["task_id"]
    message.value = json.dumps(payload).encode()
    service = Mock()

    asyncio.run(moderation_worker.process_message(producer, message, service))

    service.predict.assert_not_called()
    no_sleep.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    assert query("SELECT status FROM moderation_results")[0]["status"] == "failed"


def test_worker_sends_raw_invalid_message_to_dlq(producer, no_sleep):
    message = Mock(
        headers=[],
        topic=MODERATION_TOPIC,
        partition=0,
        offset=0,
        key=None,
        value=b"\xff",
    )

    asyncio.run(moderation_worker.process_message(producer, message, Mock()))

    record = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert record["message"] == {"raw_base64": "/w=="}
    assert record["error_type"] == "PermanentModerationError"
    assert record["attempts"] == 1
    no_sleep.assert_not_awaited()


@pytest.mark.integration
def test_consumer_commits_offset_after_database_commit(message, producer, queued):
    consumer = AsyncMock()
    consumer.__aiter__.return_value = [message]

    async def verify_committed_result(offsets):
        async with get_pg_connection() as connection:
            result = await connection.fetchval(
                "SELECT status FROM moderation_results WHERE id = $1", queued
            )
        assert result == "completed"
        assert offsets == {
            TopicPartition(message.topic, message.partition): message.offset + 1
        }

    consumer.commit.side_effect = verify_committed_result
    asyncio.run(moderation_worker.consume(consumer, producer, get_prediction_service()))

    consumer.commit.assert_awaited_once()


@pytest.mark.integration
def test_consumer_leaves_offset_pending_if_dlq_fails(message, producer):
    consumer = AsyncMock()
    consumer.__aiter__.return_value = [message]
    producer.send_and_wait.side_effect = KafkaConnectionError("DLQ unavailable")
    service = Mock()
    service.predict.side_effect = moderation_worker.PermanentModerationError(
        "failed prediction"
    )

    with pytest.raises(KafkaConnectionError):
        asyncio.run(moderation_worker.consume(consumer, producer, service))

    consumer.commit.assert_not_awaited()
    assert query("SELECT status FROM moderation_results")[0]["status"] == "pending"
    assert query("SELECT event_id FROM processed_events") == []


@pytest.mark.integration
def test_worker_retries_finalization_after_database_outage(
    message, producer, no_sleep, monkeypatch
):
    service = Mock()
    service.predict.side_effect = moderation_worker.TemporaryModerationError(
        "prediction timed out"
    )
    finalize = moderation_worker.finalize_failure
    attempts = 0

    async def finalize_when_available(*args):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionError("database is unavailable")
        await finalize(*args)

    monkeypatch.setattr(moderation_worker, "finalize_failure", finalize_when_available)

    asyncio.run(moderation_worker.process_message(producer, message, service))

    assert attempts == 2
    assert service.predict.call_count == 3
    assert no_sleep.await_count == 3
    assert query("SELECT status FROM moderation_results")[0]["status"] == "failed"
    producer.send_and_wait.assert_awaited_once()


@pytest.mark.parametrize(
    ("attempt", "base_delay"), [(0, 0.5), (1, 1.0), (2, 2.0), (5, 10.0), (9, 10.0)]
)
@pytest.mark.parametrize("jitter", [0, moderation_worker.BACKOFF_JITTER])
def test_backoff_delay_is_exponential_capped_and_jittered(
    monkeypatch, attempt, base_delay, jitter
):
    uniform = Mock(return_value=jitter)
    monkeypatch.setattr(moderation_worker.random, "uniform", uniform)

    assert moderation_worker.backoff_delay(attempt) == base_delay + jitter
    uniform.assert_called_once_with(0, moderation_worker.BACKOFF_JITTER)


@pytest.mark.integration
def test_simple_predict_writes_audit_log(client, item_id, tmp_path, isolated_cache):
    assert client.post("/simple_predict", params={"item_id": item_id}).json() is True

    (line,) = (tmp_path / "predictions.jsonl").read_text(encoding="utf-8").splitlines()
    entry = json.loads(line)
    assert entry["item_id"] == item_id
    assert entry["endpoint"] == "/simple_predict"
    assert entry["is_violation"] is True
    assert entry["timestamp"].endswith("+00:00")


@pytest.mark.integration
def test_prediction_audit_failure_does_not_change_api_response(
    client, item_id, tmp_path, monkeypatch, isolated_cache
):
    file = tmp_path / "file-instead-of-log-directory"
    file.touch()
    monkeypatch.setattr(audit, "LOGS_DIR", file)

    response = client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 200 and response.json() is True


@pytest.mark.integration
def test_monitor_logs_queue_age_and_failure_count(
    monkeypatch, tmp_path, queued, client, item_id
):
    monkeypatch.setattr(moderation_monitor, "LOGS_DIR", tmp_path)
    failed_id = client.post("/async_predict", json={"item_id": item_id}).json()[
        "task_id"
    ]
    query(
        "UPDATE moderation_results SET created_at = now() - interval '11 minutes' WHERE id = $1",
        queued,
    )
    query(
        "UPDATE moderation_results SET status = 'failed', error_message = 'failure', processed_at = now() WHERE id = $1",
        failed_id,
    )
    query("UPDATE outbox SET created_at = now() - interval '12 minutes'")

    moderation_monitor.main()

    record = json.loads(
        (tmp_path / "moderation_monitor.log").read_text(encoding="utf-8")
    )
    assert record["ok"] and record["alert"]
    assert record["pending_count"] == 1 and record["oldest_pending_age_seconds"] >= 660
    assert (
        record["outbox_unpublished_count"] == 2
        and record["oldest_unpublished_age_seconds"] >= 720
    )
    assert record["failed_last_hour"] == 1


def test_monitor_logs_unavailable_database(monkeypatch, tmp_path):
    @asynccontextmanager
    async def offline_database():
        raise ConnectionError("test database unavailable")
        yield

    monkeypatch.setattr(moderation_monitor, "LOGS_DIR", tmp_path)
    monkeypatch.setattr(moderation_monitor, "get_pg_connection", offline_database)

    moderation_monitor.main()

    record = json.loads(
        (tmp_path / "moderation_monitor.log").read_text(encoding="utf-8")
    )
    assert record["ok"] is False
    assert record["error"] == "test database unavailable"


def test_monitor_skips_overlapping_execution(monkeypatch, tmp_path):
    monkeypatch.setattr(moderation_monitor, "LOGS_DIR", tmp_path)
    collect = AsyncMock()
    monkeypatch.setattr(moderation_monitor, "collect_metrics", collect)
    with (tmp_path / "moderation_monitor.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        moderation_monitor.main()

    collect.assert_not_awaited()
    assert not (tmp_path / "moderation_monitor.log").exists()


@pytest.mark.integration
def test_worker_deadline_retries_then_dlq(message, producer, no_sleep, monkeypatch):
    import settings

    monkeypatch.setattr(settings, "MODEL_DELAY_MIN_S", 0.02)
    monkeypatch.setattr(settings, "MODEL_DELAY_MAX_S", 0.02)
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.001)
    names = ["moderation_retries_total", "moderation_dlq_total"]
    before = [REGISTRY.get_sample_value(name) for name in names]
    asyncio.run(
        moderation_worker.process_message(producer, message, get_prediction_service())
    )
    assert [
        REGISTRY.get_sample_value(name) - start for name, start in zip(names, before)
    ] == [2, 1]
    assert no_sleep.await_count == 2
    assert (
        json.loads(producer.send_and_wait.await_args.kwargs["value"])["error_type"]
        == "TemporaryModerationError"
    )


@pytest.mark.integration
def test_trace_from_http_to_worker(client, item_id, producer, caplog):
    import logging

    from tracing import JsonFormatter

    caplog.set_level(logging.INFO)
    caplog.handler.setFormatter(JsonFormatter("test"))
    trace = "course-test-42"
    response = client.post(
        "/async_predict", json={"item_id": item_id}, headers={"X-Trace-ID": trace}
    )
    assert response.headers["X-Trace-ID"] == trace
    assert query("SELECT trace_id FROM outbox")[0][0] == trace
    assert asyncio.run(outbox_relay.publish_batch(producer)) == 1
    sent = producer.send_and_wait.await_args.kwargs
    assert sent["headers"] == [("trace_id", trace.encode())]
    message = Mock(topic=MODERATION_TOPIC, partition=1, offset=9, **sent)
    asyncio.run(
        moderation_worker.process_message(producer, message, get_prediction_service())
    )
    lines = [json.loads(line) for line in caplog.text.splitlines()]
    for prefix in ("Queued", "Published", "Received", "Completed"):
        assert any(
            line["trace_id"] == trace and line["message"].startswith(prefix)
            for line in lines
        )
