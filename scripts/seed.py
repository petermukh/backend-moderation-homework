"""Generate a fresh sample and export only its IDs for k6."""

import asyncio
import json
import sys
from pathlib import Path

from clients.postgres import get_pg_connection


async def seed(count: int):
    if count < 1:
        raise ValueError("Expected a positive sample size")
    async with get_pg_connection() as db, db.transaction():
        seller = await db.fetchval(
            "INSERT INTO users(first_name,last_name) VALUES ('Test','Load') RETURNING id"
        )
        rows = await db.fetch(
            """
            INSERT INTO advertisements(seller_id,name,description,category,images_qty)
            SELECT $1,'Test item ' || i,'Load test advertisement',1,i%5
            FROM generate_series(1,$2::int) i RETURNING id
        """,
            seller,
            count,
        )
    target = Path(__file__).resolve().parents[1] / "load/items.json"
    target.write_text(json.dumps([row["id"] for row in rows]))


if __name__ == "__main__":
    asyncio.run(seed(int(sys.argv[1]) if len(sys.argv) > 1 else 1000))
