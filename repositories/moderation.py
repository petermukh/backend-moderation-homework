from collections.abc import Sequence
from uuid import UUID

import asyncpg

from schemas import ModerationEvent, ModerationResult
from settings import MODERATION_TOPIC
from tracing import trace_id


class ModerationTaskRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create_pending(self, item_id: int) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            """
            INSERT INTO moderation_results (item_id)
            SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE
            RETURNING id, created_at
            """,
            item_id,
        )

    async def get_result(self, task_id: int) -> ModerationResult | None:
        row = await self.connection.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1 FOR SHARE
            """,
            task_id,
        )
        return ModerationResult.model_validate(dict(row)) if row is not None else None

    async def delete_for_item(self, item_id: int) -> list[int]:
        rows = await self.connection.fetch(
            "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
        )
        return [row["id"] for row in rows]

    async def claim_event(self, event_id: UUID) -> bool:
        return (
            await self.connection.fetchval(
                """
            INSERT INTO processed_events (event_id) VALUES ($1)
            ON CONFLICT DO NOTHING RETURNING event_id
            """,
                event_id,
            )
            is not None
        )

    async def lock_task(self, event: ModerationEvent) -> str | None:
        return await self.connection.fetchval(
            "SELECT status FROM moderation_results WHERE id = $1 AND item_id = $2 FOR UPDATE",
            event.task_id,
            event.item_id,
        )

    async def complete(self, task_id: int, is_violation: bool) -> None:
        await self.connection.execute(
            """
            UPDATE moderation_results
            SET status = 'completed', is_violation = $2, processed_at = now()
            WHERE id = $1 AND status = 'pending'
            """,
            task_id,
            is_violation,
        )

    async def fail(self, event: ModerationEvent, error_message: str) -> None:
        await self.connection.execute(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $3, processed_at = now()
            WHERE id = $1 AND item_id = $2 AND status = 'pending'
            """,
            event.task_id,
            event.item_id,
            error_message,
        )


class OutboxRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def enqueue(self, event: ModerationEvent) -> None:
        await self.connection.execute(
            "INSERT INTO outbox (event_id, topic, key, payload, trace_id) VALUES ($1, $2, $3, $4::jsonb, $5)",
            event.event_id,
            MODERATION_TOPIC,
            str(event.item_id),
            event.model_dump_json(),
            trace_id.get() or str(event.event_id),
        )

    async def get_event(self, event_id: UUID) -> ModerationEvent | None:
        payload = await self.connection.fetchval(
            "SELECT payload FROM outbox WHERE event_id = $1 AND topic = $2",
            event_id,
            MODERATION_TOPIC,
        )
        return (
            ModerationEvent.model_validate_json(payload)
            if payload is not None
            else None
        )

    async def lock_unpublished(self, limit: int) -> list[asyncpg.Record]:
        return await self.connection.fetch(
            """
            SELECT id, topic, key, payload, trace_id FROM outbox
            WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED
            """,
            limit,
        )

    async def mark_published(self, ids: Sequence[int]) -> None:
        await self.connection.execute(
            "UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])", ids
        )
