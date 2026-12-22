import asyncio
import os
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit
from uuid import uuid4

import pytest


@pytest.fixture(autouse=True)
def skip_model_delay(monkeypatch, request):
    if request.path.parent == Path(__file__).parent:
        import settings

        monkeypatch.setattr(settings, "MODEL_DELAY_MIN_S", 0)
        monkeypatch.setattr(settings, "MODEL_DELAY_MAX_S", 0)
        monkeypatch.setattr(settings, "MODEL_FAILURE_RATE", 0)


@pytest.fixture
def isolated_cache(monkeypatch):
    from clients.redis import get_prediction_storage

    prefix = f"test_moderation:{uuid4().hex}"
    monkeypatch.setenv("REDIS_CACHE_PREFIX", prefix)

    async def clean():
        async with get_prediction_storage() as storage:
            async for key in storage.redis.scan_iter(match=f"{prefix}:*"):
                await storage.redis.delete(key)

    yield prefix
    asyncio.run(clean())


@pytest.fixture
def isolated_db(monkeypatch):
    from clients.postgres import DEFAULT_DATABASE_URL, get_pg_connection

    schema = f"test_moderation_{uuid4().hex}"
    database_url = urlsplit(os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL))
    options = dict(parse_qsl(database_url.query))
    options["search_path"] = schema

    async def create():
        migrations = Path(__file__).resolve().parents[1] / "db" / "migrations"
        async with get_pg_connection() as connection, connection.transaction():
            await connection.execute(f"CREATE SCHEMA {schema}")
            await connection.execute(f"SET LOCAL search_path TO {schema}")
            for migration in sorted(migrations.glob("V*.sql")):
                await connection.execute(migration.read_text(encoding="utf-8"))

    async def drop():
        async with get_pg_connection() as connection:
            await connection.execute(f"DROP SCHEMA {schema} CASCADE")

    asyncio.run(create())
    try:
        with monkeypatch.context() as environment:
            environment.setenv(
                "DATABASE_URL", database_url._replace(query=urlencode(options)).geturl()
            )
            yield
    finally:
        asyncio.run(drop())


@pytest.fixture(autouse=True)
def configure_schema_before_pool(request):
    if "isolated_db" in request.fixturenames:
        request.getfixturevalue("isolated_db")
