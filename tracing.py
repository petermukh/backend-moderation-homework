"""One correlation ID per HTTP request, outbox event or scheduled job."""

import json
import logging
import re
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from uuid import uuid4

trace_id: ContextVar[str | None] = ContextVar("trace_id", default=None)
logger = logging.getLogger("api")


@contextmanager
def trace(value: str | None = None):
    if not value or not re.fullmatch(r"[a-zA-Z0-9._-]{1,64}", value):
        value = uuid4().hex
    token = trace_id.set(value)
    try:
        yield value
    finally:
        trace_id.reset(token)


def kafka_headers():
    value = trace_id.get()
    return [("trace_id", value.encode("ascii"))] if value else []


def from_headers(headers):
    for name, value in reversed(headers or []):
        if name == "trace_id" and isinstance(value, bytes):
            return value.decode("ascii", errors="replace")
    return None


class JsonFormatter(logging.Formatter):
    def __init__(self, component: str):
        super().__init__()
        self.component = component

    def format(self, record):
        data = {
            "timestamp": datetime.fromtimestamp(
                record.created, timezone.utc
            ).isoformat(),
            "component": self.component,
            "level": record.levelname,
            "trace_id": trace_id.get(),
            "message": record.getMessage(),
        }
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False)


def configure_logging(component):
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(component))
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        log = logging.getLogger(name)
        log.handlers.clear()
        log.propagate = True
    logging.getLogger("uvicorn.access").disabled = True


async def trace_request(request, call_next):
    with trace(request.headers.get("X-Trace-ID")) as current:
        try:
            response = await call_next(request)
        except Exception:
            logger.exception("%s %s failed", request.method, request.url.path)
            raise
        response.headers["X-Trace-ID"] = current
        if request.url.path != "/metrics":
            logger.info(
                "%s %s %d", request.method, request.url.path, response.status_code
            )
        return response
