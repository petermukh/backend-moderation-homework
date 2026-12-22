import logging
from uuid import uuid4

from clients.postgres import get_pg_connection
from repositories.moderation import ModerationTaskRepository, OutboxRepository
from schemas import ModerationAccepted, ModerationEvent

logger = logging.getLogger(__name__)


async def submit(item_id: int) -> ModerationAccepted | None:
    async with get_pg_connection() as connection, connection.transaction():
        task = await ModerationTaskRepository(connection).create_pending(item_id)
        if task is None:
            return None
        event = ModerationEvent(
            event_id=uuid4(),
            task_id=task["id"],
            item_id=item_id,
            created_at=task["created_at"],
        )
        await OutboxRepository(connection).enqueue(event)
    logger.info("Queued task_id=%s event_id=%s", event.task_id, event.event_id)
    return ModerationAccepted(task_id=event.task_id)
