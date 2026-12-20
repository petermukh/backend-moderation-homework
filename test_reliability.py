from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

import main
import settings
from prediction_repository import get_prediction_repository


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


@pytest.fixture
def client():
    with TestClient(main.app, raise_server_exceptions=False) as client:
        yield client
    main.app.dependency_overrides.clear()


def test_templates_and_unknown_routes(client):
    repo = AsyncMock()
    repo.get_task_result.return_value = None
    main.app.dependency_overrides[get_prediction_repository] = lambda: repo
    for template, urls in [
        (
            "/moderation_result/{task_id}",
            ["/moderation_result/1", "/moderation_result/2"],
        ),
        ("unmatched", ["/unknown/123"]),
    ]:
        labels = dict(method="GET", path=template, status="404")
        before = sample("http_requests_total", **labels)
        for url in urls:
            assert client.get(url).status_code == 404
        assert sample("http_requests_total", **labels) - before == len(urls)


def test_uncaught_error(client):
    def broken():
        raise RuntimeError("broken dependency")

    main.app.dependency_overrides[get_prediction_repository] = broken
    labels = dict(method="GET", path="/moderation_result/{task_id}", status="500")
    before = sample("http_requests_total", **labels)
    active = sample("http_in_flight_requests")
    assert client.get("/moderation_result/3").status_code == 500
    assert sample("http_requests_total", **labels) - before == 1
    assert sample("http_in_flight_requests") == active


@pytest.mark.parametrize(
    "pg,redis,code,status",
    [
        (True, True, 200, "ok"),
        (False, True, 503, "unavailable"),
        (True, False, 200, "degraded"),
    ],
)
def test_health(client, monkeypatch, pg, redis, code, status):
    db = Mock(return_value=AsyncMock())
    storage = Mock(return_value=AsyncMock())
    if not pg:
        db.return_value.__aenter__.side_effect = TimeoutError()
    if not redis:
        storage.return_value.__aenter__.return_value.redis.ping.side_effect = (
            ConnectionError()
        )
    monkeypatch.setattr(main, "get_pg_connection", db)
    monkeypatch.setattr(main, "get_prediction_storage", storage)
    paths = ("/health/live", "/health/ready", "/metrics")

    def counts():
        return [
            sample("http_request_duration_seconds_count", method="GET", path=p)
            for p in paths
        ]

    before = counts()
    assert client.get(paths[0]).status_code == 200
    db.assert_not_called()
    storage.assert_not_called()
    response = client.get(paths[1])
    assert response.status_code == code
    assert response.json()["status"] == status
    if not redis:
        assert response.json()["dependency"] == "redis"
    assert "http_in_flight_requests" in client.get(paths[2]).text
    assert counts() == before


def test_exhausted_pool(client, monkeypatch):
    import asyncpg

    acquire = AsyncMock(side_effect=TimeoutError())
    monkeypatch.setattr(asyncpg.Pool, "acquire", acquire)
    assert client.post("/async_predict", json={"item_id": 1}).status_code == 503
    acquire.assert_awaited_once_with(timeout=0.5)


@pytest.mark.parametrize(
    "failure,code,result", [(0, 503, "timeout"), (1, 500, "error")]
)
def test_model_failures(client, monkeypatch, failure, code, result):
    monkeypatch.setattr(settings, "MODEL_FAILURE_RATE", failure)
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.001 if not failure else 0.2)
    monkeypatch.setattr(settings, "MODEL_DELAY_MIN_S", 0.02)
    monkeypatch.setattr(settings, "MODEL_DELAY_MAX_S", 0.02)
    before = sample("model_predictions_total", result=result)
    response = client.post(
        "/predict",
        json=dict(
            item_id=1,
            seller_id=2,
            is_verified_seller=False,
            name="Test",
            description="Book",
            images_qty=1,
            category=1,
        ),
    )
    assert response.status_code == code
    assert sample("model_predictions_total", result=result) - before == 1
