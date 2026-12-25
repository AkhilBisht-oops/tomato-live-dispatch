"""Regression checks for the high-frequency request paths and worker wake-up."""

import asyncio
from contextlib import AsyncExitStack
from datetime import datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app import auth as identity
from app import riders as rider_api
from app.db import make_pool, one, single_statement
from app.main import app
from scripts.client import auth, payment
from tests.test_api import HOOK, offers, path, ping, place, race, ready, rp, seed, step, take

pytestmark = pytest.mark.asyncio


async def test_token_cache_respects_expiry_rotation_and_owner(client, monkeypatch):
    _, _, riders = await seed(client)
    first, second = riders
    url = rp(first) + "/offers"
    assert (await client.get(url, headers=auth(first))).status_code == 200
    assert (await client.get(url, headers=auth(first))).status_code == 200
    assert (await client.get(rp(second) + "/offers", headers=auth(first))).status_code == 403
    cache = app.state.verified_tokens
    assert len(cache) == 1
    with monkeypatch.context() as patch:
        patch.setenv("JWT_SECRET", uuid4().hex)
        assert (await client.get(url, headers=auth(first))).status_code == 401
    expires_at = next(iter(cache.values())).expires_at
    monkeypatch.setattr(identity, "time", SimpleNamespace(time=lambda: expires_at))
    assert (await client.get(url, headers=auth(first))).status_code == 401
    assert not cache


async def test_single_statement_restores_transaction_mode(client):
    # Exercise reuse of the very same connection, including an exception on exit.
    async with make_pool() as pool:
        await pool.wait()
        with pytest.raises(ValueError):
            async with single_statement(pool) as conn:
                assert conn.autocommit
                await conn.execute("SELECT 1")
                raise ValueError("exit")
        async with pool.connection() as reused:
            assert reused is conn
            assert not reused.autocommit


async def test_duplicate_ready_queues_once_under_contention(client):
    buyers, shop, (rider,) = await seed(client, 1)
    order = (await place(client, buyers[0], shop)).raise_for_status().json()
    (await client.post(HOOK, **payment(order))).raise_for_status()
    (await step(client, order, shop, "ACCEPTED")).raise_for_status()
    assert (await step(client, order, rider, "READY")).status_code == 403
    replies = await asyncio.gather(*(step(client, order, shop, "READY") for _ in range(12)))
    assert sorted(r.status_code for r in replies) == [200] + [409] * 11
    async with app.state.pool.connection() as conn:
        assert (await one(conn, "SELECT count(*) AS n FROM jobs"))["n"] == 1


async def test_claim_progresses_with_all_feed_connections_busy(client):
    buyers, shop, (rider,) = await seed(client, 1)
    await ping(client, rider, 12.97)
    order = await ready(client, buyers[0], shop)
    await race(1)
    (offer,) = await offers(client, rider)
    async with AsyncExitStack() as stack:
        feeds = app.state.feeds
        for _ in range(feeds.max_size):
            conn = await stack.enter_async_context(feeds.connection())
            assert conn.autocommit
        response = await asyncio.wait_for(take(client, rider, offer), 2)
        assert response.raise_for_status().json()["id"] == order["id"]


async def test_missing_job_rolls_back_the_entire_claim(client):
    buyers, shop, (rider,) = await seed(client, 1)
    await ping(client, rider, 12.97)
    order = await ready(client, buyers[0], shop)
    await race(1)
    (offer,) = await offers(client, rider)
    async with app.state.pool.connection() as conn:
        await conn.execute("DELETE FROM jobs WHERE order_id=%s", (order["id"],))
    assert (await take(client, rider, offer)).status_code == 409
    assert await offers(client, rider) == [offer]
    current = (await client.get(path(order), headers=auth(buyers[0]))).raise_for_status().json()
    assert current["assigned_at"] is None and current["rider_id"] is None


async def test_regular_and_parameterized_inboxes_enforce_same_auth(client):
    _, _, (rider, other) = await seed(client)
    for query in ("", "?wait_seconds=0"):
        url = rp(rider) + "/offers" + query
        assert (await client.get(url)).status_code == 401
        assert (await client.get(url, headers=auth(other))).status_code == 403
        assert (await client.get(url, headers=auth(rider))).json() == {"offers": []}
        url = rp(rider) + "/location" + query
        assert (
            await client.post(url, json={"lat": 1, "lng": 2}, headers=auth(other))
        ).status_code == 403
        invalid = await client.post(url, json={"lat": "1", "lng": 2}, headers=auth(rider))
        assert invalid.status_code == 422 and invalid.json()["error"]["code"] == 422
        result = await client.post(url, json={"lat": 1, "lng": 2}, headers=auth(rider))
        assert result.raise_for_status().json()["rider_id"] == rider["id"]


async def test_commit_wakes_worker_and_leaves_a_durable_job(client):
    buyers, shop, _ = await seed(client)
    buyer = buyers[0]
    order = (await place(client, buyer, shop)).raise_for_status().json()
    (await client.post(HOOK, **payment(order))).raise_for_status()
    (await step(client, order, shop, "ACCEPTED")).raise_for_status()
    updates = app.state.updates
    # Confirm the listener is registered before testing the notification.
    flag = asyncio.Event()
    updates.waiters[order["id"]].add(flag)
    try:
        async with asyncio.timeout(5):
            while not flag.is_set():
                async with app.state.pool.connection() as conn:
                    await conn.execute("SELECT pg_notify('tomato_changes',%s)", (order["id"],))
                await asyncio.sleep(0.03)
    finally:
        updates.unsubscribe(order["id"], flag)
    updates.dispatch_ready.clear()
    (await step(client, order, shop, "READY")).raise_for_status()
    await asyncio.wait_for(updates.dispatch_ready.wait(), 2)
    async with app.state.pool.connection() as conn:
        assert await one(conn, "SELECT 1 FROM jobs WHERE order_id=%s", (order["id"],))
        assert not await one(conn, "SELECT 1 FROM offers")
    assert (await client.get(path(order), headers=auth(buyer))).json()["status"] == "READY"


def watch_inbox_read(monkeypatch):
    read = asyncio.Event()
    original = rider_api.open_offers

    async def observed(pool, rider_id):
        result = await original(pool, rider_id)
        read.set()
        return result

    monkeypatch.setattr(rider_api, "open_offers", observed)
    return read


async def test_wait_for_offer_and_measure_real_assignment(client, monkeypatch):
    buyers, shop, (rider, other) = await seed(client)
    await ping(client, rider, 12.97)
    url = rp(rider) + "/offers?wait_seconds=8"
    assert (await client.get(url, headers=auth(other))).status_code == 403
    assert (await client.get(url + "0", headers=auth(rider))).status_code == 422
    assert await offers(client, rider) == []
    order = await ready(client, buyers[0], shop)
    await asyncio.wait_for(app.state.updates.listening.wait(), 3)
    read = watch_inbox_read(monkeypatch)
    pending = asyncio.create_task(client.get(url, headers=auth(rider)))
    key = "offers:" + rider["id"]
    try:
        await asyncio.wait_for(read.wait(), 3)
        assert not pending.done()
        assert await race(1) == [True]
        response = await asyncio.wait_for(pending, 2)
        assert response.raise_for_status().json()["offers"] == await offers(client, rider)
        (offer,) = response.json()["offers"]
        assert offer["order_id"] == order["id"]
        accepted = (await take(client, rider, offer)).raise_for_status().json()
        assert datetime.fromisoformat(accepted["ready_at"]) <= datetime.fromisoformat(
            accepted["assigned_at"]
        )
    finally:
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
    assert key not in app.state.updates.waiters


async def test_empty_long_poll_timeout_and_cancellation_clean_up(client, monkeypatch):
    _, _, (rider,) = await seed(client, 1)
    prefix = rp(rider) + "/offers?wait_seconds="
    key = "offers:" + rider["id"]
    read = watch_inbox_read(monkeypatch)
    waiting = asyncio.create_task(client.get(prefix + "8", headers=auth(rider)))
    try:
        await asyncio.wait_for(read.wait(), 3)
        assert key in app.state.updates.waiters
    finally:
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
    assert key not in app.state.updates.waiters
    result = await client.get(prefix + "1", headers=auth(rider))
    assert result.raise_for_status().json() == {"offers": []}
    assert key not in app.state.updates.waiters


@pytest.mark.parametrize("release", ["CANCELLED", "DELIVERED"])
async def test_slot_release_requeues_oldest_without_inline_dispatch(client, release):
    buyers, shop, (rider,) = await seed(client, 1, 1)
    await ping(client, rider, 12.97)
    first = await ready(client, buyers[0], shop)
    await race(1)
    (offer,) = await offers(client, rider)
    if release == "DELIVERED":
        (await take(client, rider, offer)).raise_for_status()
        (await step(client, first, rider, "PICKED_UP")).raise_for_status()
    oldest = await ready(client, buyers[1], shop)
    await ready(client, buyers[1], shop)
    await race(2)
    async with app.state.pool.connection() as conn:
        await conn.execute("UPDATE jobs SET due_at=now()+interval '1 minute'")
    actor = rider if release == "DELIVERED" else shop
    (await step(client, first, actor, release)).raise_for_status()
    assert await offers(client, rider) == []
    assert await race(1) == [True]
    assert (await offers(client, rider))[0]["order_id"] == oldest["id"]
    assert await race(1) == [False]
