import asyncio

import pytest
from fastapi.testclient import TestClient

from clients.postgres import get_pg_connection
from main import app
from repositories.catalog import ItemRepository, UserRepository


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def stored_item(request, isolated_cache, isolated_db):
    is_verified, images_qty = getattr(request, "param", (False, 0))

    async def create():
        async with get_pg_connection() as connection, connection.transaction():
            seller_id = await UserRepository(connection).create(
                first_name="Анна",
                last_name="Иванова",
                is_verified=is_verified,
                violations_qty=2,
            )
            item_id = await ItemRepository(connection).create(
                seller_id=seller_id,
                name="Книга",
                description="Книга в хорошем состоянии",
                category=3,
                images_qty=images_qty,
            )
            return seller_id, item_id

    async def delete(seller_id: int, item_id: int):
        async with get_pg_connection() as connection, connection.transaction():
            await connection.execute(
                "DELETE FROM advertisements WHERE id = $1", item_id
            )
            await connection.execute("DELETE FROM users WHERE id = $1", seller_id)

    seller_id, item_id = asyncio.run(create())
    try:
        yield seller_id, item_id
    finally:
        asyncio.run(delete(seller_id, item_id))


@pytest.mark.integration
@pytest.mark.parametrize(
    ("stored_item", "has_violation"),
    [((False, 0), True), ((True, 0), False), ((False, 1), False)],
    indirect=["stored_item"],
)
def test_simple_predict(client, stored_item, has_violation):
    _, item_id = stored_item

    response = client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 200
    assert response.json() is has_violation


@pytest.mark.integration
def test_simple_predict_returns_404_for_missing_item(client, stored_item):
    _, item_id = stored_item

    async def delete_item():
        async with get_pg_connection() as connection:
            await connection.execute(
                "DELETE FROM advertisements WHERE id = $1", item_id
            )

    asyncio.run(delete_item())

    response = client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}


@pytest.mark.parametrize(
    "invalid_id", [None, "", "0", "-1", "1.5", "1.0", "abc", "true", "2147483648"]
)
def test_simple_predict_returns_400_for_invalid_id(client, invalid_id):
    params = {} if invalid_id is None else {"item_id": invalid_id}

    response = client.post("/simple_predict", params=params)

    assert response.status_code == 400
    assert any(
        error["loc"] == ["query", "item_id"] for error in response.json()["errors"]
    )


@pytest.mark.integration
def test_repositories_create_linked_records(stored_item):
    seller_id, item_id = stored_item

    async def read():
        async with get_pg_connection() as connection:
            seller = await connection.fetchrow(
                "SELECT * FROM users WHERE id = $1", seller_id
            )
            item = await ItemRepository(connection).get_for_prediction(item_id)
            return seller, item

    seller, item = asyncio.run(read())

    assert dict(seller) == {
        "id": seller_id,
        "first_name": "Анна",
        "last_name": "Иванова",
        "is_verified": False,
        "violations_qty": 2,
    }
    assert item is not None
    assert item.model_dump() == {
        "item_id": item_id,
        "seller_id": seller_id,
        "is_verified_seller": False,
        "name": "Книга",
        "description": "Книга в хорошем состоянии",
        "category": 3,
        "images_qty": 0,
    }
