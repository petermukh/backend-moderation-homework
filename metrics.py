from time import perf_counter, process_time

from prometheus_client import Counter, Gauge, Histogram

# Millisecond buckets separate cache hits, 0.3–0.5s covers the load profile,
# 3s captures the deadline and 6–10s covers slow calls with a raised timeout.
BUCKETS = (
    0.001,
    0.002,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.2,
    0.3,
    0.4,
    0.5,
    0.75,
    1,
    2,
    3,
    4,
    5,
    6,
    10,
)
requests = Counter(
    "http_requests_total", "HTTP responses", ["method", "path", "status"]
)
duration = Histogram(
    "http_request_duration_seconds", "HTTP latency", ["method", "path"], buckets=BUCKETS
)
in_flight = Gauge("http_in_flight_requests", "Active requests")
predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
model_time = Histogram(
    "model_prediction_duration_seconds", "Model latency", buckets=BUCKETS
)
cache = Counter(
    "cache_requests_total", "Cache lookups and operation failures", ["result"]
)
messages = Counter("moderation_messages_total", "Worker outcomes", ["status"])
retries = Counter("moderation_retries_total", "Additional moderation attempts")
dlq = Counter("moderation_dlq_total", "Confirmed DLQ sends")
e2e = Histogram(
    "moderation_task_e2e_seconds",
    "Creation to result",
    buckets=BUCKETS + (15, 30, 60, 120, 300),
)
backlog = Gauge("outbox_unpublished", "Unsent events")
oldest = Gauge("outbox_oldest_unpublished_age_seconds", "Oldest unsent event age")
busy = Gauge("pg_connections_busy", "Checked out connections")
Gauge("moderation_cpu_seconds", "Process CPU time across platforms").set_function(
    process_time
)

for result in ("hit", "miss", "error"):
    cache.labels(result)
for result in ("ok", "violation", "error", "timeout"):
    predictions.labels(result)
for status in ("completed", "duplicate", "failed"):
    messages.labels(status)


async def measure(request, call_next):
    if request.url.path in {"/metrics", "/health/live", "/health/ready"}:
        return await call_next(request)
    start = perf_counter()
    code = 500
    in_flight.inc()
    try:
        response = await call_next(request)
        code = response.status_code
        return response
    finally:
        in_flight.dec()
        path = getattr(request.scope.get("route"), "path", "unmatched")
        requests.labels(request.method, path, str(code)).inc()
        duration.labels(request.method, path).observe(perf_counter() - start)


model_in_flight = Gauge("model_in_flight", "Model calls using a slot")
model_rejected = Counter("model_rejected_total", "Timed out waiting for a model slot")
published = Counter(
    "outbox_published_total", "Outbox events acknowledged and marked published"
)
