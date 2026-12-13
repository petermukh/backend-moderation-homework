import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from database import get_pg_connection
from kafka import get_kafka_producer
from moderation_repository import OutboxRepository


BATCH_SIZE = 100
POLL_INTERVAL = 1.0
RECONNECT_DELAY = 5.0
logger = logging.getLogger(__name__)


async def publish_batch(producer: AIOKafkaProducer, limit: int = BATCH_SIZE) -> int:
    async with get_pg_connection() as connection, connection.transaction():
        outbox = OutboxRepository(connection)
        rows = await outbox.lock_unpublished(limit)
        for row in rows:
            await producer.send_and_wait(
                row["topic"], value=row["payload"].encode(), key=row["key"].encode()
            )
        if rows:
            await outbox.mark_published([row["id"] for row in rows])
        return len(rows)


async def main() -> None:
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
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
