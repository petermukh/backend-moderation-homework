import asyncio
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

from database import DatabaseUnavailable, get_pg_connection
from database import lifespan as pg_lifespan
from metrics import measure
from prediction_cache import cache_lifespan, get_prediction_storage
from routers import router as predict_router


@asynccontextmanager
async def lifespan(app):
    async with pg_lifespan(app), cache_lifespan():
        yield


app = FastAPI(lifespan=lifespan, title="Advertisement moderation")
app.include_router(predict_router)
app.middleware("http")(measure)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    return JSONResponse(
        status_code=400,
        content={
            "detail": "Invalid request",
            "errors": [
                {"loc": error["loc"], "msg": error["msg"]} for error in exc.errors()
            ],
        },
    )


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.exception_handler(DatabaseUnavailable)
async def unavailable(request: Request, exc: DatabaseUnavailable):
    return JSONResponse({"detail": "PostgreSQL unavailable"}, status_code=503)


@app.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready():
    try:
        async with asyncio.timeout(1), get_pg_connection() as connection:
            await connection.fetchval("SELECT 1", timeout=0.4)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
        return JSONResponse(
            {"status": "unavailable", "dependency": "postgresql"}, status_code=503
        )
    try:
        async with asyncio.timeout(0.4), get_prediction_storage() as storage:
            await storage.redis.ping()
    except (RedisError, OSError):
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}
