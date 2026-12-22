import asyncio
import fcntl
import json
from datetime import datetime, timezone

import asyncpg

from clients.postgres import get_pg_connection
from settings import LOGS_DIR
from tracing import trace

ALERT_AGE_SECONDS = 600


async def collect_metrics() -> dict:
    async with get_pg_connection() as connection:
        row = await connection.fetchrow(
            """
            WITH task_metrics AS (
                SELECT count(*) FILTER (WHERE status = 'pending') AS pending_count,
                       extract(epoch FROM now() - min(created_at)
                           FILTER (WHERE status = 'pending'))::float8 AS oldest_pending_age_seconds,
                       count(*) FILTER (WHERE status = 'failed'
                           AND processed_at >= now() - interval '1 hour') AS failed_last_hour
                FROM moderation_results
            ), outbox_metrics AS (
                SELECT count(*) AS outbox_unpublished_count,
                       extract(epoch FROM now() - min(created_at))::float8 AS oldest_unpublished_age_seconds
                FROM outbox WHERE published_at IS NULL
            )
            SELECT * FROM task_metrics CROSS JOIN outbox_metrics
            """
        )
    metrics = dict(row)
    age = metrics["oldest_pending_age_seconds"]
    return {**metrics, "alert": age is not None and age > ALERT_AGE_SECONDS}


def main() -> None:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    with (LOGS_DIR / "moderation_monitor.lock").open("a") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        with trace() as current:
            record = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "component": "monitor",
                "trace_id": current,
            }
        try:
            record.update(ok=True, **asyncio.run(collect_metrics()))
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as error:
            record.update(ok=False, error=str(error))

        with (LOGS_DIR / "moderation_monitor.log").open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")


if __name__ == "__main__":
    main()
