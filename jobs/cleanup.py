"""Run once per schedule. PostgreSQL releases the lock on commit or rollback."""

import asyncio
import logging

from clients.postgres import get_pg_connection
from settings import EVENT_RETENTION_DAYS
from tracing import configure_logging, trace

LOCK_ID = 7430912026


async def cleanup() -> tuple[int, int] | None:
    async with get_pg_connection() as db, db.transaction():
        if not await db.fetchval("SELECT pg_try_advisory_xact_lock($1)", LOCK_ID):
            return None
        return tuple(
            await db.fetchrow(
                """
            WITH expired AS (
                DELETE FROM outbox
                WHERE published_at < now() - make_interval(days => $1)
                RETURNING 1
            ), forgotten AS (
                DELETE FROM processed_events p
                WHERE processed_at < now() - make_interval(days => $1)
                  AND NOT EXISTS (
                      SELECT 1 FROM outbox o WHERE o.event_id = p.event_id
                      AND (o.published_at IS NULL OR o.published_at >= now() - make_interval(days => $1))
                  )
                RETURNING 1
            )
            SELECT (SELECT count(*) FROM expired), (SELECT count(*) FROM forgotten)
        """,
                EVENT_RETENTION_DAYS,
            )
        )


if __name__ == "__main__":
    configure_logging("cleanup")
    with trace():
        result = asyncio.run(cleanup())
        if result is None:
            logging.info("Skipped: another cleanup is running")
        else:
            logging.info("Removed outbox=%d processed_events=%d", *result)
