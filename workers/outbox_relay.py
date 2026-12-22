import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server

import metrics
from clients.kafka import get_kafka_producer
from clients.postgres import get_pg_connection
from repositories.moderation import OutboxRepository
from settings import RELAY_METRICS_PORT
from tracing import configure_logging, kafka_headers, trace

BATCH_SIZE = 100
POLL_INTERVAL = 1.0
RECONNECT_DELAY = 5.0
logger = logging.getLogger(__name__)


async def publish_batch(producer: AIOKafkaProducer, limit: int = BATCH_SIZE) -> int:
    async with get_pg_connection() as connection, connection.transaction():
        outbox = OutboxRepository(connection)
        rows = await outbox.lock_unpublished(limit)
        for row in rows:
            with trace(row["trace_id"]):
                ack = await producer.send_and_wait(
                    row["topic"],
                    value=row["payload"].encode(),
                    key=row["key"].encode(),
                    headers=kafka_headers(),
                )
                logger.info(
                    "Published outbox_id=%s topic=%s partition=%s offset=%s",
                    row["id"],
                    row["topic"],
                    ack.partition,
                    ack.offset,
                )
        if rows:
            await outbox.mark_published([row["id"] for row in rows])
    metrics.published.inc(len(rows))
    return len(rows)


async def monitor_outbox():
    # Keep reporting backlog even when the Kafka producer cannot connect.
    while True:
        try:
            async with get_pg_connection() as connection:
                count, age = await connection.fetchrow("""
                    SELECT count(*), coalesce(extract(epoch FROM now()-min(created_at)),0)
                    FROM outbox WHERE published_at IS NULL
                """)
                metrics.backlog.set(count)
                metrics.oldest.set(float(age))
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
            logger.exception("Cannot sample outbox")
        await asyncio.sleep(2)


async def main() -> None:
    start_http_server(RELAY_METRICS_PORT)
    async with asyncio.TaskGroup() as group:
        group.create_task(monitor_outbox())
        group.create_task(relay())


async def relay() -> None:
    while True:
        try:
            async with get_kafka_producer() as producer:
                logger.info("Outbox relay started")
                while True:
                    count = await publish_batch(producer)
                    if not count:
                        await asyncio.sleep(POLL_INTERVAL)
        except (
            KafkaError,
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            OSError,
        ) as error:
            logger.warning(
                "Outbox relay retry in %s seconds: %s", RECONNECT_DELAY, error
            )
            await asyncio.sleep(RECONNECT_DELAY)


if __name__ == "__main__":
    configure_logging("relay")
    asyncio.run(main())
