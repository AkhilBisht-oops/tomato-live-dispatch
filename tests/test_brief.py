"""Contract and load-sensitive regressions for the hackathon evaluation."""

import asyncio
import hmac
import json
import os
import time
from collections import Counter
from uuid import uuid4

import pytest

from app.db import one
from app.dispatch import dispatch_wave
from app.main import app
from scripts.client import auth, payment
from tests.test_api import (
    HOOK,
    ORIGIN,
    offers,
    path,
    ping,
    place,
    race,
    ready,
    rp,
    seed,
    step,
    take,
)

pytestmark = pytest.mark.asyncio


async def test_exact_hooks_and_signature(client):
    c = client
    group = (
        (
            await c.post(
                "/api/eval/actors",
                json={
                    "riders": 1,
                    "restaurants": 1,
                    "customers": 1,
                    "near": ORIGIN,
                    "rider_capacity": 2,
                },
            )
        )
        .raise_for_status()
        .json()
    )
    assert set(group) == {"riders", "restaurants", "customers"}
    rider, shop, buyer = [group[k][0] for k in ("riders", "restaurants", "customers")]
    assert set(rider) == {"id", "token", "capacity"} and rider["capacity"] == 2
    assert set(shop) == set(buyer) == {"id", "token"}
    order = (await place(c, buyer, shop)).raise_for_status().json()
    assert {"id", "status", "total"} <= order.keys()
    assert (await offers(c, rider)) == []
    raw = json.dumps(
        {
            "id": "payment-42",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"]},
        },
        indent=2,
    ).encode()
    ts = str(int(time.time()))
    digest = hmac.digest(
        os.environ["WEBHOOK_SECRET"].encode(), ts.encode() + b"." + raw, "sha256"
    ).hex()
    signature = f"t={ts},v1={digest}"

    async def submit(value):
        headers = {"Content-Type": "application/json"}
        if value:
            headers["X-Signature"] = value
        return await c.post(HOOK, headers=headers, content=raw)

    for bad in (None, "malformed", signature + ",v1=" + digest, f"t={ts},v1={'0' * 64}"):
        rejected = await submit(bad)
        assert rejected.status_code == rejected.json()["error"]["code"] == 401
    assert (await step(c, order, shop, "ACCEPTED")).status_code == 409
    assert (await submit(signature)).status_code == 200
    assert (await submit(signature)).status_code == 409
    await ping(c, rider, 12.97)
    for target in ["ACCEPTED", "READY"]:
        (await step(c, order, shop, target)).raise_for_status()
    assert not await offers(c, rider)
    await dispatch_wave(app.state.pool)
    result = (await c.get(rp(rider) + "/offers", headers=auth(rider))).raise_for_status().json()
    assert set(result) == {"offers"} and set(result["offers"][0]) == {"order_id", "offer_id"}


async def test_support_throttle_is_atomic_and_scoped(client):
    buyers, shop, _ = await seed(client)
    orders = [(await place(client, b, shop)).json() for b in buyers]

    async def ask(i=0):
        return await client.post(
            "/api/support/ask",
            headers=auth(buyers[i]),
            json={"order_id": orders[i]["id"], "question": "where is my order?"},
        )

    results = await asyncio.gather(*(ask() for _ in range(35)))
    assert Counter(r.status_code for r in results) == {200: 30, 429: 5}
    for r in results:
        if r.status_code == 429:
            assert r.json()["error"]["code"] == 429 and 1 <= int(r.headers["Retry-After"]) <= 60
    assert (await ask(1)).status_code == 200
    async with app.state.pool.connection() as conn:
        await conn.execute("UPDATE support_usage SET reset_at=now()-interval '1 second'")
    assert (await ask()).status_code == 200


@pytest.mark.parametrize("pool_name,width", [("pool", 4), ("dispatch_pool", 3)])
async def test_dispatch_wave_scales_with_queue(client, pool_name, width):
    buyers, shop, riders = await seed(client, 3, 2)
    for r in riders:
        await ping(client, r, 12.97)
    pool = getattr(app.state, pool_name)
    assert await dispatch_wave(pool) == 0
    for _ in range(5):
        await ready(client, buyers[0], shop)
    assert await dispatch_wave(pool) == width
    assert await dispatch_wave(pool) == 5 - width
    assert await dispatch_wave(pool) == 0
    inboxes = [await offers(client, r) for r in riders]
    assert len({o["order_id"] for inbox in inboxes for o in inbox}) == 5
    assert max(map(len, inboxes)) <= 2


async def test_atomic_batch_route_eta_and_privacy(client):
    c = client
    buyers, shop, (rider, other) = await seed(c, 2, 2)
    await ping(c, rider, 12.97)
    orders = []
    for b, lat in zip(buyers, (12.976, 12.968), strict=True):
        o = (
            await c.post(
                "/api/orders",
                headers=auth(b) | {"Idempotency-Key": str(uuid4())},
                json={
                    "restaurant_id": shop["id"],
                    "total": 100,
                    "delivery_location": ORIGIN | {"lat": lat},
                },
            )
        ).json()
        (await c.post(HOOK, **payment(o))).raise_for_status()
        for target in ["ACCEPTED", "READY"]:
            (await step(c, o, shop, target)).raise_for_status()
        orders.append(o)
    await race(4)
    for offer in await offers(c, rider):
        (await take(c, rider, offer)).raise_for_status()
    ids = [o["id"] for o in orders]

    async def batch(who, pair):
        return await c.post(rp(who) + "/batch-pickup", headers=auth(who), json={"order_ids": pair})

    assert (await batch(other, ids)).status_code == 403
    assert (await batch(rider, [ids[0]] * 2)).status_code == 422
    results = await asyncio.gather(batch(rider, ids), batch(rider, ids[::-1]))
    assert sorted(r.status_code for r in results) == [200, 409]
    route = next(r.json() for r in results if r.status_code == 200)
    assert [s["order_id"] for s in route["stops"]] == ids[::-1]

    async def track():
        response = await c.post(
            "/api/support/ask",
            headers=auth(buyers[0]),
            json={"question": "Where is my order?", "order_id": ids[0]},
        )
        assert ids[1] not in response.text
        return response.raise_for_status().json()["tracking"]

    before = await track()
    assert before["distance_m"] == route["distance_m"]
    assert before["status"] == "PICKED_UP"
    async with app.state.pool.connection() as conn:
        assert not await one(conn, "SELECT 1 FROM jobs")
        assert (await one(conn, "SELECT count(*) AS n FROM offers WHERE state='ASSIGNED'"))[
            "n"
        ] == 2
    (await step(c, orders[1], rider, "DELIVERED")).raise_for_status()
    after = await track()
    assert after["eta_minutes"] < before["eta_minutes"]
    (await step(c, orders[0], rider, "DELIVERED")).raise_for_status()
    assert (await c.get(path(orders[0]), headers=auth(buyers[0]))).json()["status"] == "DELIVERED"


async def test_stream_expires_and_removes_subscriptions(client, monkeypatch):
    from types import SimpleNamespace
    from uuid import UUID

    from app import tracking
    from app.auth import Principal

    buyers, shop, _ = await seed(client)
    order = (await place(client, buyers[0], shop)).json()
    oid = UUID(order["id"])
    user = Principal(UUID(buyers[0]["id"]), "customer", expires_at=101)
    first = await tracking.snapshot(app.state.pool, oid, user)
    clock = SimpleNamespace(time=lambda: 100)
    monkeypatch.setattr(tracking, "time", clock)
    stream = tracking.stream(SimpleNamespace(app=app), oid, user, first)
    assert (await anext(stream)).startswith("data: ")
    assert str(oid) in app.state.updates.waiters
    clock.time = lambda: 102
    with pytest.raises(StopAsyncIteration):
        await anext(stream)
    assert str(oid) not in app.state.updates.waiters


async def test_batch_rejects_different_restaurants_without_partial_pickup(client):
    buyers, shop, (rider,) = await seed(client, 1, 2)
    _, other, _ = await seed(client, 0)
    await ping(client, rider, 12.97)
    ids = [
        (await ready(client, b, restaurant))["id"]
        for b, restaurant in zip(buyers, (shop, other), strict=True)
    ]
    await race(3)
    for offer in await offers(client, rider):
        (await take(client, rider, offer)).raise_for_status()
    response = await client.post(
        rp(rider) + "/batch-pickup", headers=auth(rider), json={"order_ids": ids}
    )
    assert response.status_code == 409
    for oid in ids:
        row = (
            (await client.get("/api/orders/" + oid, headers=auth(rider))).raise_for_status().json()
        )
        assert row["status"] == "READY"


async def test_wave_ranks_first_offers_by_age_and_distance_in_one_restaurant(client):
    buyers, shop, (near, far) = await seed(client, 2, 1)
    _, other, _ = await seed(client, 0)
    await ping(client, far, 12.98)
    await ping(client, near, 12.97)
    first = await ready(client, buyers[0], shop)
    separate = await ready(client, buyers[1], other)
    second = await ready(client, buyers[1], shop)
    waiting = await ready(client, buyers[0], shop)
    pool = app.state.dispatch_pool
    assert await dispatch_wave(pool) == 3
    assert [o["order_id"] for o in await offers(client, near)] == [first["id"]]
    assert [o["order_id"] for o in await offers(client, far)] == [second["id"]]
    async with pool.connection() as conn:
        sql = "SELECT last_result FROM jobs WHERE order_id=%s"
        assert (await one(conn, sql, (waiting["id"],)))["last_result"] == "NO_RIDER_AVAILABLE"
        assert (await one(conn, sql, (separate["id"],)))["last_result"] is None
    (await step(client, first, shop, "CANCELLED")).raise_for_status()
    assert await dispatch_wave(pool) >= 1
    assert [o["order_id"] for o in await offers(client, near)] == [separate["id"]]


async def test_concurrent_waves_cannot_duplicate_slots_or_assignments(client):
    buyers, shop, riders = await seed(client, 4, 2)
    for rider in riders:
        await ping(client, rider, 12.97)
    orders = [await ready(client, buyers[0], shop) for _ in range(12)]
    pool = app.state.dispatch_pool
    await asyncio.gather(*(dispatch_wave(pool) for _ in range(10)))
    # Contended slots may be skipped during a concurrent scan. Retry the
    # unoffered jobs only, then verify both uniqueness constraints at capacity.
    async with pool.connection() as conn:
        await conn.execute("UPDATE jobs SET due_at=now() WHERE last_result='NO_RIDER_AVAILABLE'")
    for _ in range(4):
        await dispatch_wave(pool)
    inboxes = [await offers(client, rider) for rider in riders]
    assert all(len(rows) == 2 for rows in inboxes)
    ids = {row["order_id"] for rows in inboxes for row in rows}
    assert len(ids) == 8 and ids <= {order["id"] for order in orders}


async def test_wave_keeps_per_order_history_when_retrying_expired_offer(client):
    buyers, shop, (near, far) = await seed(client, 2, 2)
    await ping(client, near, 12.97)
    await ping(client, far, 12.98)
    old = await ready(client, buyers[0], shop)
    pool = app.state.dispatch_pool
    assert await dispatch_wave(pool) == 1
    (expired,) = await offers(client, near)
    async with pool.connection() as conn:
        await conn.execute("UPDATE offers SET expires_at=clock_timestamp()")
        await conn.execute("UPDATE jobs SET due_at=clock_timestamp()")
    fresh = await ready(client, buyers[1], shop)
    assert await dispatch_wave(pool) == 1
    assert (await take(client, near, expired)).status_code == 409
    assert [o["order_id"] for o in await offers(client, far)] == [old["id"]]
    assert await dispatch_wave(pool) == 1
    assert [o["order_id"] for o in await offers(client, near)] == [fresh["id"]]
