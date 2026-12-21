"""Verify that OPEN deadlines survive restarting the worker and SSE sees committed data."""

import asyncio
from uuid import UUID

import pytest

from app.auth import Principal
from app.dispatch import consume
from app.main import app
from app.tracking import snapshot
from tests.test_api import offers, ping, ready, seed, step, take


@pytest.mark.asyncio
async def test_live_expiry_after_worker_restart(client):
    c = client
    buyers, shop, riders = await seed(c, 2, 1)
    for rider, lat in zip(riders, [12.971, 12.972], strict=True):
        await ping(c, rider, lat)
    order = await ready(c, buyers[0], shop)

    async def wait_for_offer(rider, seconds):
        worker = asyncio.create_task(consume(app.state.pool))
        try:
            async with asyncio.timeout(seconds):
                while not (available := await offers(c, rider)):  # noqa: ASYNC110 - test rider polling
                    await asyncio.sleep(0.15)
                return available[0]
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    first = await wait_for_offer(riders[0], 5)
    # No timestamp edits. Start a new worker and let PostgreSQL's clock expire the offer.
    second = await wait_for_offer(riders[1], 37)
    assert second["order_id"] == first["order_id"] == order["id"]
    assert (await take(c, riders[0], first)).status_code == 409
    assert (await take(c, riders[1], second)).status_code == 200

    buyer = Principal(UUID(buyers[0]["id"]), "customer")
    await step(c, order, riders[1], "PICKED_UP")
    flag = asyncio.Event()
    app.state.updates.waiters[riders[1]["id"]].add(flag)
    try:
        await ping(c, riders[1], 12.977)
        await asyncio.wait_for(flag.wait(), 5)
        tracking = await snapshot(app.state.pool, UUID(order["id"]), buyer)
        assert tracking["status"] == "PICKED_UP"
        assert tracking["rider_location"]["lat"] == 12.977
        assert tracking["eta_minutes"] > 0
    finally:
        app.state.updates.waiters.pop(riders[1]["id"])
