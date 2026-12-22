import asyncio
import base64
import json
import logging
import random
import signal
from asyncio import sleep
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server
from pydantic import ValidationError

import metrics
from clients.kafka import get_kafka_producer, get_moderation_consumer
from clients.postgres import get_pg_connection
from repositories.catalog import ItemRepository
from repositories.moderation import ModerationTaskRepository, OutboxRepository
from schemas import ModerationEvent
from services.model import (
    ModelError,
    PredictionService,
    get_prediction_service,
    run_model,
)
from settings import MODERATION_DLQ_TOPIC, WORKER_METRICS_PORT
from tracing import configure_logging, from_headers, kafka_headers, trace

MAX_ATTEMPTS = 3
BACKOFF_BASE = 0.5
BACKOFF_CAP = 10.0
BACKOFF_JITTER = 0.5
RECONNECT_DELAY = 5.0
TEMPORARY_ERRORS = (
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.AdminShutdownError,
    asyncpg.CrashShutdownError,
    asyncpg.TransactionRollbackError,
    asyncpg.InterfaceError,
    OSError,
)
logger = logging.getLogger(__name__)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


@dataclass(frozen=True)
class ModerationFailure:
    error: Exception
    attempts: int


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE * 2**attempt, BACKOFF_CAP) + random.uniform(
        0, BACKOFF_JITTER
    )


async def handle_event(event: ModerationEvent, service: PredictionService) -> None:
    try:
        async with get_pg_connection() as connection, connection.transaction():
            tasks = ModerationTaskRepository(connection)
            if await connection.fetchval(
                "SELECT 1 FROM processed_events WHERE event_id=$1", event.event_id
            ):
                metrics.messages.labels("duplicate").inc()
                return
            items = ItemRepository(connection)
            if await items.lock_is_closed(event.item_id):
                await tasks.claim_event(event.event_id)
                return
            status = await tasks.lock_task(event)
            if status is None:
                raise PermanentModerationError(
                    f"Task {event.task_id} does not match item {event.item_id}"
                )
            if status != "pending":
                metrics.messages.labels("duplicate").inc()
                return
            advertisement = await items.get_for_prediction(event.item_id)
            if advertisement is None:
                raise PermanentModerationError(
                    f"Advertisement {event.item_id} no longer exists"
                )

        try:
            result = await run_model(service, advertisement)
        except (TimeoutError, ModelError) as error:
            raise TemporaryModerationError(str(error) or "Model timed out") from error
        except (TemporaryModerationError, PermanentModerationError):
            raise
        except Exception as error:
            raise PermanentModerationError(f"Prediction failed: {error}") from error

        # A concurrent delivery or closure can win while inference is running.
        async with get_pg_connection() as connection, connection.transaction():
            tasks = ModerationTaskRepository(connection)
            if not await tasks.claim_event(event.event_id):
                metrics.messages.labels("duplicate").inc()
                return
            if await ItemRepository(connection).lock_is_closed(event.item_id):
                return
            if await tasks.lock_task(event) != "pending":
                metrics.messages.labels("duplicate").inc()
                return
            await tasks.complete(event.task_id, result)
        logger.info(
            "Completed task_id=%s event_id=%s is_violation=%s",
            event.task_id,
            event.event_id,
            result,
        )
        metrics.messages.labels("completed").inc()
        metrics.e2e.observe(
            (datetime.now(timezone.utc) - event.created_at).total_seconds()
        )
    except TEMPORARY_ERRORS as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error
    except ValidationError as error:
        raise PermanentModerationError("Invalid advertisement data") from error


async def handle_with_retry(
    event: ModerationEvent, service: PredictionService
) -> ModerationFailure | None:
    for attempt in range(MAX_ATTEMPTS):
        try:
            await handle_event(event, service)
            return None
        except PermanentModerationError as error:
            return ModerationFailure(error, attempt + 1)
        except TemporaryModerationError as error:
            if attempt + 1 == MAX_ATTEMPTS:
                return ModerationFailure(error, attempt + 1)
            delay = backoff_delay(attempt)
            logger.warning(
                "Task %s attempt %s failed: %s. Retry in %.2fs",
                event.task_id,
                attempt + 1,
                error,
                delay,
            )
            await sleep(delay)
            metrics.retries.inc()


def original_message(value: bytes | None) -> object:
    if value is None:
        return None
    try:
        original = json.loads(value)
        json.dumps(original, allow_nan=False)
        return original
    except (ValueError, RecursionError):
        return {"raw_base64": base64.b64encode(value).decode("ascii")}


def recover_event_id(original: object) -> UUID | None:
    if isinstance(original, dict) and isinstance(original.get("event_id"), str):
        try:
            return UUID(original["event_id"])
        except ValueError:
            pass
    return None


async def send_to_dlq(
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    original: object,
    failure: ModerationFailure,
) -> None:
    record = {
        "message": original,
        "error_type": type(failure.error).__name__,
        "error_message": str(failure.error),
        "attempts": failure.attempts,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
    }
    await producer.send_and_wait(
        MODERATION_DLQ_TOPIC,
        value=json.dumps(record).encode(),
        key=message.key,
        headers=kafka_headers(),
    )
    metrics.dlq.inc()
    metrics.messages.labels("failed").inc()


async def finalize_failure(
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    event: ModerationEvent | None,
    failure: ModerationFailure,
) -> None:
    original = original_message(message.value)
    event_id = event.event_id if event is not None else recover_event_id(original)
    if event_id is None:
        await send_to_dlq(producer, message, original, failure)
        return

    async with get_pg_connection() as connection, connection.transaction():
        tasks = ModerationTaskRepository(connection)
        if not await tasks.claim_event(event_id):
            metrics.messages.labels("duplicate").inc()
            logger.info("Duplicate failed moderation event %s skipped", event_id)
            return
        if event is None:
            event = await OutboxRepository(connection).get_event(event_id)
        if event is not None:
            if await ItemRepository(connection).lock_is_closed(event.item_id):
                logger.info(
                    "Moderation skipped for closed advertisement %s", event.item_id
                )
                return
            await tasks.fail(event, str(failure.error))
        await send_to_dlq(producer, message, original, failure)


async def process_message(
    producer: AIOKafkaProducer, message: ConsumerRecord, service: PredictionService
) -> None:
    with trace(from_headers(message.headers)):
        logger.info(
            "Received topic=%s partition=%s offset=%s",
            message.topic,
            message.partition,
            message.offset,
        )
        await _process(producer, message, service)


async def _process(producer, message, service):
    try:
        event = ModerationEvent.model_validate_json(message.value or b"null")
    except ValidationError as error:
        details = ", ".join(
            ".".join(map(str, issue["loc"])) or "body" for issue in error.errors()
        )
        event = None
        failure = ModerationFailure(
            PermanentModerationError(f"Invalid moderation message: {details}"), 1
        )
    else:
        failure = await handle_with_retry(event, service)

    if failure is not None:
        for attempt in range(MAX_ATTEMPTS):
            try:
                await finalize_failure(producer, message, event, failure)
                logger.warning(
                    "Moderation failed at %s/%s/%s: %s",
                    message.topic,
                    message.partition,
                    message.offset,
                    failure.error,
                )
                return
            except TEMPORARY_ERRORS as error:
                if attempt + 1 == MAX_ATTEMPTS:
                    raise  # reconnect without committing this offset
                logger.warning("Cannot finalize failed moderation yet: %s", error)
                await sleep(RECONNECT_DELAY)


async def consume(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    service: PredictionService,
    stop: asyncio.Event | None = None,
) -> None:
    stop = stop or asyncio.Event()
    iterator = aiter(consumer)
    while not stop.is_set():
        # Bound idle polling only. An in-progress delivery must finish before shutdown.
        try:
            async with asyncio.timeout(0.5):
                message = await anext(iterator)
        except TimeoutError:
            continue
        except StopAsyncIteration:
            break
        if stop.is_set():
            break
        await process_message(producer, message, service)
        partition = TopicPartition(message.topic, message.partition)
        await consumer.commit({partition: message.offset + 1})


async def main() -> None:
    start_http_server(WORKER_METRICS_PORT)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    service = get_prediction_service()
    while not stop.is_set():
        try:
            async with (
                get_kafka_producer() as producer,
                get_moderation_consumer() as consumer,
            ):
                logger.info("Moderation worker started")
                await consume(consumer, producer, service, stop)
        except (
            KafkaError,
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            OSError,
        ) as error:
            logger.warning("Worker reconnect in %ss: %s", RECONNECT_DELAY, error)
            try:
                await asyncio.wait_for(stop.wait(), RECONNECT_DELAY)
            except TimeoutError:
                pass
    logger.info("Worker stopped")


if __name__ == "__main__":
    configure_logging("worker")
    asyncio.run(main())
