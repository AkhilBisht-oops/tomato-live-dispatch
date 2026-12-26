"""Assignment recovery uses the same order lock as pickup and cancellation."""

import asyncio
from uuid import uuid4

import pytest

from app.auth import token
from app.db import initialize, one
from app.main import app
from scripts.client import auth
from tests.test_api import offers, path, ping, race, ready, seed, step, take

pytestmark = pytest.mark.asyncio


async def assigned(c):
    buyers, shop, riders = await seed(c, 2, 1)
    for rider, lat in zip(riders, (12.97, 12.971), strict=True):
        await ping(c, rider, lat)
    order = await ready(c, buyers[0], shop)
    await race(1)
    (first,) = await offers(c, riders[0])
    (await take(c, riders[0], first)).raise_for_status()
    return order, buyers[0], shop, riders


async def advance(rider, seconds=180):
    async with app.state.pool.connection() as conn:
        await conn.execute(
            "UPDATE positions SET seen_at=now()-%s * interval '1 second' WHERE rider_id=%s",
            (seconds, rider["id"]),
        )
        await conn.execute("UPDATE orders SET assigned_at=now()-interval '4 minutes'")
        await conn.execute("UPDATE jobs SET due_at=now()")


async def test_accept_checks_latest_radius_and_freshness(client, monkeypatch):
    buyers, shop, (rider,) = await seed(client, 1, 1)
    await ping(client, rider, 12.97)
    await ready(client, buyers[0], shop)
    await race(1)
    (offer,) = await offers(client, rider)
    await ping(client, rider, 13.97)
    assert (await take(client, rider, offer)).status_code == 409
    monkeypatch.setenv("RADIUS_METERS", "100")
    await ping(client, rider, 12.972)
    assert (await take(client, rider, offer)).status_code == 409
    await ping(client, rider, 12.97)
    async with app.state.pool.connection() as conn:
        await conn.execute("UPDATE positions SET seen_at=now()-interval '61 seconds'")
    assert (await take(client, rider, offer)).status_code == 409
    await ping(client, rider, 12.97)
    assert (await take(client, rider, offer)).status_code == 200


async def test_abandoned_pickup_reassigned_once(client):
    order, buyer, _, (old, new) = await assigned(client)
    admin = auth({"token": token(uuid4(), "admin")})
    url = "/api/admin/dispatch"
    assert (await client.get(url, headers=auth(buyer))).status_code == 403
    assert (await client.get(url, headers=admin)).json()["awaiting_pickup"] == 1
    # A brief GPS outage hides tracking but leaves pickup rights intact.
    await advance(old, 75)
    await race(3)
    assert not await offers(client, new)
    async with app.state.pool.connection() as conn:
        assert await one(conn, "SELECT 1 FROM jobs WHERE due_at>now()")
    await advance(old)
    await race(8)
    (replacement,) = await offers(client, new)
    assert replacement["order_id"] == order["id"]
    metrics = (await client.get(url, headers=admin)).json()
    assert metrics["abandoned_pickups"] == metrics["pending_orders"] == 1
    assert (await client.get(path(order), headers=auth(old))).status_code == 403
    assert (await step(client, order, old, "PICKED_UP")).status_code == 403
    assert (await take(client, new, replacement)).status_code == 200
    assert (await step(client, order, new, "PICKED_UP")).status_code == 200
    await advance(new)
    assert not any(await race(2))
    assert (await step(client, order, new, "DELIVERED")).status_code == 200
    async with app.state.pool.connection() as conn:
        assert not await one(conn, "SELECT 1 FROM offers WHERE state IN ('ASSIGNED','OPEN')")


async def test_restart_backfills_old_assignment_without_losing_fresh_rider(client):
    _, _, _, (old, new) = await assigned(client)
    await advance(old)
    async with app.state.pool.connection() as conn:
        await conn.execute("DELETE FROM jobs")
    await initialize(app.state.pool)
    await ping(client, old, 12.97)
    assert await race(1) == [True]
    assert not await offers(client, new)
    async with app.state.pool.connection() as conn:
        assert await one(conn, "SELECT 1 FROM jobs WHERE due_at>now()")
    await advance(old)
    await race(1)
    assert len(await offers(client, new)) == 1


@pytest.mark.parametrize("target", ["PICKED_UP", "CANCELLED"])
async def test_recovery_races_order_transition(client, target):
    order, buyer, shop, (old, new) = await assigned(client)
    await advance(old)
    actor = shop if target == "CANCELLED" else old
    result, _ = await asyncio.gather(step(client, order, actor, target), race(4))
    current = (await client.get(path(order), headers=auth(buyer))).json()
    if result.status_code == 200:
        assert current["status"] == target
        assert not await offers(client, new)
        async with app.state.pool.connection() as conn:
            assert not await one(conn, "SELECT 1 FROM jobs")
    else:
        assert target == "PICKED_UP" and result.status_code == 403
        assert current["status"] == "READY" and current["rider_id"] is None
        assert len(await offers(client, new)) == 1


async def test_recovery_without_backup_keeps_job_and_releases_slot(client):
    order, buyer, _, (old, new) = await assigned(client)
    await advance(old)
    await advance(new)
    await race(2)
    admin = auth({"token": token(uuid4(), "admin")})
    metrics = (await client.get("/api/admin/dispatch", headers=admin)).json()
    assert metrics["no_rider"] == metrics["pending_orders"] == 1
    assert (await client.get(path(order), headers=auth(buyer))).json()["rider_id"] is None
    async with app.state.pool.connection() as conn:
        assert not await one(conn, "SELECT 1 FROM offers WHERE state IN ('OPEN','ASSIGNED')")
        await conn.execute("UPDATE jobs SET due_at=now()")
    await ping(client, new, 12.971)
    await race(2)
    assert (await offers(client, new))[0]["order_id"] == order["id"]


async def test_slot_conflict_retries_before_releasing_order(client, monkeypatch):
    """Simulate a stale first candidate from a search overlapping a slot commit."""
    from app import dispatch

    buyers, shop, riders = await seed(client, 2, 1)
    for rider, lat in zip(riders, (12.97, 12.971), strict=True):
        await ping(client, rider, lat)
    await ready(client, buyers[0], shop)
    await race(1)
    (first,) = await offers(client, riders[0])
    second = await ready(client, buyers[1], shop)
    real_one = dispatch.one
    stale = True

    async def stale_search(conn, query, params=()):
        nonlocal stale
        if query == dispatch.RESERVE and stale:
            stale = False
            # Override only the candidate, so the real unique constraint and
            # retry logic still handle the lost claim in PostgreSQL.
            query = query.replace(dispatch.NEAREST, "SELECT %s::uuid AS rider_id,1 AS slot")
            params = (riders[0]["id"], *params[3:])
        return await real_one(conn, query, params)

    monkeypatch.setattr(dispatch, "one", stale_search)
    await race(1)
    assert not stale
    assert await offers(client, riders[0]) == [first]
    (replacement,) = await offers(client, riders[1])
    assert replacement["order_id"] == second["id"]
