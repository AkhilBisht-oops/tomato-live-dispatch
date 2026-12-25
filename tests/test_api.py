import asyncio
import time
from collections import Counter
from uuid import uuid4

import pytest

from app.auth import token
from app.db import one
from app.dispatch import dispatch_one
from app.main import app
from scripts.client import auth, payment

pytestmark = pytest.mark.asyncio
ORIGIN = {"lat": 12.97, "lng": 77.59}
HOOK = "/api/payments/webhook"


async def seed(c, n=2, capacity=2):
    response = await c.post(
        "/api/eval/actors",
        json={
            "riders": n,
            "rider_capacity": capacity,
            "restaurants": 1,
            "customers": 2,
            "near": ORIGIN,
        },
    )
    group = response.raise_for_status().json()
    return group["customers"], group["restaurants"][0], group["riders"]


def path(o):
    return "/api/orders/" + o["id"]


def rp(r):
    return "/api/riders/" + r["id"]


async def place(c, buyer, shop, key=None, total=123.45):
    return await c.post(
        "/api/orders",
        json={"restaurant_id": shop["id"], "total": total},
        headers=auth(buyer) | {"Idempotency-Key": key or str(uuid4())},
    )


async def step(c, o, actor, status):
    return await c.post(path(o) + "/status", headers=auth(actor), json={"status": status})


async def ready(c, buyer, shop):
    o = (await place(c, buyer, shop)).raise_for_status().json()
    (await c.post(HOOK, **payment(o))).raise_for_status()
    for status in ("ACCEPTED", "READY"):
        (await step(c, o, shop, status)).raise_for_status()
    return o


async def ping(c, rider, lat):
    (
        await c.post(rp(rider) + "/location", headers=auth(rider), json=ORIGIN | {"lat": lat})
    ).raise_for_status()


async def offers(c, r):
    return (await c.get(rp(r) + "/offers", headers=auth(r))).raise_for_status().json()["offers"]


async def take(c, r, offer):
    return await c.post(rp(r) + "/offers/" + offer["offer_id"] + "/accept", headers=auth(r))


async def race(n):
    return await asyncio.gather(*(dispatch_one(app.state.pool) for _ in range(n)))


async def test_contract_and_permissions(client, monkeypatch):
    c = client
    assert (await c.get("/docs")).status_code == 200
    assert len((await c.get("/openapi.json")).json()["paths"]) >= 11
    customers, shop, riders = await seed(c)
    o = (await place(c, customers[0], shop)).json()
    assert (await c.get(path(o))).status_code == 401
    assert (await c.get(path(o), headers=auth(customers[1]))).status_code == 403
    assert (await c.get(path(o) + "/track", headers=auth(customers[1]))).status_code == 403
    assert (await c.get(rp(riders[1]) + "/offers", headers=auth(riders[0]))).status_code == 403
    bad = await c.post(
        rp(riders[0]) + "/location", json={"lat": 99, "lng": 0}, headers=auth(riders[0])
    )
    assert bad.status_code == 422 and bad.json()["error"]["code"] == 422
    assert (await step(c, o, customers[0], "ACCEPTED")).status_code == 403
    assert (await step(c, o, shop, "READY")).status_code == 409
    assert (await step(c, o, customers[0], "CANCELLED")).status_code == 200
    assert (await c.post(HOOK, **payment(o))).status_code == 409
    monkeypatch.setenv("ENABLE_EVAL", "false")
    assert (await c.post("/api/eval/actors", json={"near": ORIGIN})).status_code == 404


async def test_idempotency_and_signed_webhook(client):
    c = client
    buyers, shop, _ = await seed(c)
    batch = await asyncio.gather(*(place(c, buyers[0], shop, "same") for _ in range(12)))
    assert len({result.raise_for_status().json()["id"] for result in batch}) == 1
    o = batch[0].json()
    assert o["status"] == "PLACED" and o["total"] == 123.45
    assert (await place(c, buyers[0], shop, "same", 5)).status_code == 409
    other = (await place(c, buyers[1], shop, "same")).json()
    assert o["id"] != other["id"]
    assert (await step(c, o, shop, "ACCEPTED")).status_code == 409
    bad = payment(o)
    bad["content"] += b" "
    assert (await c.post(HOOK, **bad)).status_code == 401
    assert (await c.post(HOOK, **payment(o, timestamp=int(time.time()) - 301))).status_code == 401
    assert (await c.post(HOOK, **payment(o, amount=1))).status_code == 409
    event = payment(o, "fixed")
    results = await asyncio.gather(*(c.post(HOOK, **event) for _ in range(8)))
    assert Counter(res.status_code for res in results) == {200: 1, 409: 7}
    assert (await c.post(HOOK, **payment(o, "another-event"))).status_code == 409
    async with app.state.pool.connection() as conn:
        assert (await one(conn, "SELECT count(*) AS n FROM payments"))["n"] == 1
    assert (await c.post(HOOK, **payment(other, "fixed"))).status_code == 409
    assert (await step(c, o, shop, "ACCEPTED")).status_code == 200
    assert (await step(c, o, buyers[0], "CANCELLED")).status_code == 409


async def test_parallel_workers_and_acceptance(client):
    c = client
    buyers, shop, riders = await seed(c, n=3, capacity=2)
    for i, rider in enumerate(riders):
        await ping(c, rider, 12.970 + i / 1000)
    orders = await asyncio.gather(*(ready(c, buyers[0], shop) for _ in range(10)))
    assert not any([await offers(c, r) for r in riders])  # No dispatch from the HTTP handler.
    await race(24)
    pairs = [(r, offer) for r in riders for offer in await offers(c, r)]
    assert len(pairs) == len({o["order_id"] for _, o in pairs}) == 6
    assert max(Counter(r["id"] for r, _ in pairs).values()) == 2
    results = await asyncio.gather(*(take(c, r, offer) for r, offer in pairs for _ in range(4)))
    assert Counter(res.status_code for res in results) == {200: 6, 409: 18}
    assert len({r.json()["id"] for r in results if r.status_code == 200}) == 6
    r, offer = pairs[0]
    o = next(x for x in orders if x["id"] == offer["order_id"])
    assert (await step(c, o, r, "DELIVERED")).status_code == 409
    assert (await step(c, o, r, "PICKED_UP")).status_code == 200
    assert (await step(c, o, shop, "CANCELLED")).status_code == 409
    assert (await step(c, o, r, "DELIVERED")).status_code == 200
    async with app.state.pool.connection() as conn:
        await conn.execute("UPDATE jobs SET due_at=now()")
    await race(10)
    assert len(await offers(c, r)) == 1


async def test_distance_offline_expiry_and_takeover(client):
    c = client
    buyers, shop, riders = await seed(c, n=4)
    for rider, lat in zip(riders, [12.970, 12.971, 12.972, 13.5], strict=True):
        await ping(c, rider, lat)
    async with app.state.pool.connection() as conn:
        await conn.execute(
            "UPDATE positions SET seen_at=now()-interval '60 seconds' WHERE rider_id=%s",
            (riders[0]["id"],),
        )
    o = await ready(c, buyers[0], shop)
    await race(6)
    (old,) = await offers(c, riders[1])
    assert not await offers(c, riders[0]) and not await offers(c, riders[3])
    async with app.state.pool.connection() as conn:
        window = await one(conn, "SELECT expires_at-created_at AS duration FROM offers")
        assert abs(window["duration"].total_seconds() - 30) < 0.1
        await conn.execute("UPDATE offers SET expires_at=now()-interval '1 second'")
        await conn.execute("UPDATE jobs SET due_at=now()")
    assert (await take(c, riders[1], old)).status_code == 409
    await race(8)
    (new,) = await offers(c, riders[2])
    assert (await take(c, riders[1], old)).status_code == 409
    assert (await take(c, riders[2], new)).status_code == 200
    assert (await step(c, o, shop, "CANCELLED")).status_code == 200
    async with app.state.pool.connection() as conn:
        assert not await one(conn, "SELECT 1 FROM offers WHERE state IN ('OPEN','ASSIGNED')")


async def test_support_and_admin(client):
    c = client
    buyers, shop, riders = await seed(c)
    await ping(c, riders[0], 13.5)  # outside 5 km
    o = await ready(c, buyers[0], shop)
    await race(2)

    async def ask(b, question):
        return await c.post(
            "/api/support/ask", headers=auth(b), json={"question": question, "order_id": o["id"]}
        )

    assert (await ask(buyers[1], "where is my order?")).status_code == 403
    track = (await ask(buyers[0], "where is my order?")).json()
    assert track["tracking"]["status"] == "READY" and track["tracking"]["eta_minutes"] is None
    delay = (await ask(buyers[0], "why is it late?")).json()
    assert delay["delay_reason"] == "NO_RIDER_AVAILABLE" and len(delay["tool_calls"]) == 2
    assert (await c.get("/api/admin/delays", headers=auth(buyers[0]))).status_code == 403
    admin = {"token": token(uuid4(), "admin")}
    assert (await c.get("/api/admin/delays", headers=auth(admin))).json() == {
        "counts": {"NO_RIDER_AVAILABLE": 1}
    }
