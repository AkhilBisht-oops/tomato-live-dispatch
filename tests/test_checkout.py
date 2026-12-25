import asyncio
from uuid import uuid4

import pytest

from app.auth import token
from app.db import initialize, one
from app.main import app
from scripts.client import auth, payment
from tests.test_api import HOOK, path, place, seed, step

pytestmark = pytest.mark.asyncio


async def test_money_normalization_and_basket_validation(client):
    buyers, shop, _ = await seed(client)
    buyer = buyers[0]
    amounts = [100, 100.0, "100.00"]
    results = await asyncio.gather(*(place(client, buyer, shop, "same", a) for a in amounts))
    assert len({r.raise_for_status().json()["id"] for r in results}) == 1
    headers = auth(buyer) | {"Idempotency-Key": "basket"}

    async def basket(items, **fields):
        return await client.post(
            "/api/orders",
            headers=headers,
            json={"restaurant_id": shop["id"], "items": items, **fields},
        )

    for items in [[{"price": 100}, {"name": "extra"}], [{"name": "extra"}], [{"price": 100}]]:
        assert (await basket(items, total=1)).status_code == 422
    results = [await basket([{"unit_price": a, "qty": 2}]) for a in amounts]
    assert len({r.raise_for_status().json()["id"] for r in results}) == 1
    assert results[0].json()["total"] == 200
    assert (await basket([{"price": 200}])).status_code == 409


async def test_trusted_menu_and_database_isolation(client, monkeypatch):
    buyers, shop, _ = await seed(client)
    customer = buyers[0]
    monkeypatch.setenv("ENABLE_EVAL", "false")
    with pytest.raises(RuntimeError, match="separate databases"):
        await initialize(app.state.pool)
    assert (await place(client, customer, shop)).status_code == 422
    url = f"/api/restaurants/{shop['id']}/menu/dosa"
    assert (await client.put(url, headers=auth(customer), json={"price": 90})).status_code == 403

    async def order(price, key="lunch"):
        return await client.post(
            "/api/orders",
            headers=auth(customer) | {"Idempotency-Key": key},
            json={"restaurant_id": shop["id"], "items": [{"item_id": "dosa", "price": price}]},
        )

    assert (await order(90)).status_code == 409
    (await client.put(url, headers=auth(shop), json={"price": 90})).raise_for_status()
    assert (await order(1)).status_code == 409
    original = (await order(90)).raise_for_status().json()
    (await client.put(url, headers=auth(shop), json={"price": 100})).raise_for_status()
    assert (await order(90.0)).json()["id"] == original["id"]
    assert (await order(90, "other")).status_code == 409
    async with app.state.pool.connection() as conn:
        assert (await one(conn, "SELECT count(*) FROM orders"))["count"] == 1


async def test_refund_queue_confirmation_replay_and_permissions(client):
    buyers, shop, _ = await seed(client)
    c = client
    buyer = buyers[0]
    admin = {"token": token(uuid4(), "admin")}
    queue = "/api/admin/refunds"
    assert (await c.get(queue, headers=auth(buyer))).status_code == 403

    async def confirm(o, ref="provider-1", actor=admin):
        return await c.post(path(o) + "/refund", headers=auth(actor), json={"reference": ref})

    unpaid = (await place(c, buyer, shop)).json()
    assert (await step(c, unpaid, buyer, "CANCELLED")).json()["refund_status"] == "NONE"
    assert (await confirm(unpaid)).status_code == 409
    order = (await place(c, buyer, shop)).json()
    event = payment(order)
    (await c.post(HOOK, **event)).raise_for_status()
    assert (await confirm(order)).status_code == 409
    assert (await step(c, order, buyer, "CANCELLED")).json()["refund_status"] == "PENDING"
    assert (await c.post(HOOK, **event)).json()["duplicate"]
    pending = (await c.get(queue, headers=auth(admin))).json()
    assert len(pending) == 1 and pending[0]["order_id"] == order["id"]
    assert (await confirm(order, actor=buyer)).status_code == 403

    async def ask(who):
        return await c.post(
            "/api/support/ask",
            headers=auth(who),
            json={"order_id": order["id"], "question": "Where is my refund?"},
        )

    assert (await ask(buyers[1])).status_code == 403
    assert "pending" in (await ask(buyer)).json()["answer"]
    batch = await asyncio.gather(*(confirm(order) for _ in range(4)))
    assert len({r.raise_for_status().json()["refunded_at"] for r in batch}) == 1
    assert (await confirm(order, "different")).status_code == 409
    assert (await c.get(queue, headers=auth(admin))).json() == []
    assert "confirmed" in (await ask(buyer)).json()["answer"]
    assert (await c.get(path(order), headers=auth(buyer))).json()["refund_status"] == "REFUNDED"
    other = (await place(c, buyer, shop)).json()
    (await c.post(HOOK, **payment(other))).raise_for_status()
    (await step(c, other, shop, "CANCELLED")).raise_for_status()
    assert (await confirm(other)).status_code == 409


async def test_upgrade_preserves_existing_basket_retry(client):
    from psycopg.types.json import Jsonb

    from app.models import NewOrder
    from app.orders import fingerprint

    buyers, shop, _ = await seed(client)
    headers = auth(buyers[0]) | {"Idempotency-Key": "old-basket"}
    body = {"restaurant_id": shop["id"], "items": [{"name": "Dosa", "price": 90}]}
    order = (await client.post("/api/orders", headers=headers, json=body)).raise_for_status().json()
    legacy = NewOrder.model_validate(body).model_dump(mode="json")
    async with app.state.pool.connection() as conn:
        await conn.execute(
            "UPDATE orders SET fingerprint=%s,items=%s WHERE id=%s",
            (fingerprint(legacy), Jsonb(legacy["items"]), order["id"]),
        )
    body["items"][0]["price"] = "90.00"
    same = await client.post("/api/orders", headers=headers, json=body)
    assert same.raise_for_status().json()["id"] == order["id"]
    body["items"][0]["name"] = "Tea"
    assert (await client.post("/api/orders", headers=headers, json=body)).status_code == 409
    body["items"][0]["name"] = "Dosa"
    body["delivery_location"] = {"lat": 14.0, "lng": 78.0}
    assert (await client.post("/api/orders", headers=headers, json=body)).status_code == 409
