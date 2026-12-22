import asyncpg

from schemas import PredictionRequest


class ModerationRepository:
    """Read the current moderation policy. This version stores it in memory."""

    def minimum_images_for_unverified_seller(self) -> int:
        return 1


class UserRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create(
        self,
        first_name: str,
        last_name: str,
        is_verified: bool = False,
        violations_qty: int = 0,
    ) -> int:
        return await self.connection.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name,
            last_name,
            is_verified,
            violations_qty,
        )


class ItemRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        return await self.connection.fetchval(
            """
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get_for_prediction(self, item_id: int) -> PredictionRequest | None:
        row = await self.connection.fetchrow(
            """
            SELECT item.id AS item_id, item.seller_id, seller.is_verified AS is_verified_seller,
                   item.name, item.description, item.category, item.images_qty
            FROM advertisements AS item
            JOIN users AS seller ON seller.id = item.seller_id
            WHERE item.id = $1 AND NOT item.is_closed
            """,
            item_id,
        )
        return PredictionRequest.model_validate(dict(row)) if row is not None else None

    async def lock_prediction(self, item_id: int) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            "SELECT prediction_result FROM advertisements WHERE id = $1 AND NOT is_closed FOR UPDATE",
            item_id,
        )

    async def save_prediction(self, item_id: int, result: bool) -> None:
        await self.connection.execute(
            "UPDATE advertisements SET prediction_result = $2 WHERE id = $1",
            item_id,
            result,
        )

    async def lock_is_closed(self, item_id: int) -> bool | None:
        return await self.connection.fetchval(
            "SELECT is_closed FROM advertisements WHERE id = $1 FOR SHARE", item_id
        )

    async def close(self, item_id: int) -> bool:
        closed_id = await self.connection.fetchval(
            "UPDATE advertisements SET is_closed = true, prediction_result = NULL WHERE id = $1 RETURNING id",
            item_id,
        )
        return closed_id is not None
