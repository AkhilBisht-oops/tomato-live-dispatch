"""Cross-check interleavings that affect both orders and dispatch."""

import asyncio
from uuid import UUID

import pytest

from app.auth import Principal
from app.db import one
from app.main import app
from app.tracking import snapshot
from tests.test_api import offers, ping, race, ready, seed, step, take


@pytest.mark.asyncio
async def test_cancel_while_accepting_frees_the_slot(client):
    buyers, shop, riders = await seed(client, 1, 1)
    rider = riders[0]
    await ping(client, rider, 12.971)
    order = await ready(client, buyers[0], shop)
    await race(4)
    (offer,) = await offers(client, rider)
    cancellation, acceptance = await asyncio.gather(
        step(client, order, shop, "CANCELLED"), take(client, rider, offer)
    )
    # Acceptance can commit first, but cancellation is still valid until pickup.
    assert cancellation.status_code == 200
    assert acceptance.status_code in (200, 409)
    async with app.state.pool.connection() as conn:
        assert not await one(conn, "SELECT 1 FROM jobs")
        assert not await one(conn, "SELECT 1 FROM offers WHERE state IN ('OPEN','ASSIGNED')")
    replacement = await ready(client, buyers[0], shop)
    await race(3)
    (fresh,) = await offers(client, rider)
    assert fresh["order_id"] == replacement["id"]


@pytest.mark.asyncio
async def test_tracking_hides_stale_positions_and_closed_orders(client):
    buyers, shop, riders = await seed(client, 1, 1)
    rider = riders[0]
    user = Principal(UUID(buyers[0]["id"]), "customer")
    await ping(client, rider, 12.971)
    order = await ready(client, buyers[0], shop)
    oid = UUID(order["id"])
    await race(1)
    (offer,) = await offers(client, rider)
    (await take(client, rider, offer)).raise_for_status()
    pool = app.state.pool
    assert (await snapshot(pool, oid, user))["rider_location"]["lat"] == 12.971
    async with pool.connection() as conn:
        await conn.execute("UPDATE positions SET seen_at=now()-interval '61 seconds'")
    stale = await snapshot(pool, oid, user)
    assert stale["rider_location"] is None and stale["eta_minutes"] is None
    await ping(client, rider, 12.972)
    assert (await snapshot(pool, oid, user))["rider_location"]["lat"] == 12.972
    (await step(client, order, shop, "CANCELLED")).raise_for_status()
    final = await snapshot(pool, oid, user)
    assert final["status"] == "CANCELLED" and final["rider_location"] is None
