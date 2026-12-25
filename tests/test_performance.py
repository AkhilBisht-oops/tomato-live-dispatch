"""Regression checks for the high-frequency request paths and worker wake-up."""

import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app import auth as identity
from app.db import make_pool, one, single_statement
from app.main import app
from scripts.client import auth, payment
from tests.test_api import HOOK, path, place, rp, seed, step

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
