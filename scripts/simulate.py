"""Exercise the public API with 200 paid orders and 100 moving riders."""

import asyncio
import math
import os
import random
import statistics
import time
from collections import Counter
from uuid import uuid4

import httpx

from .client import auth, payment

N = 100
ORIGIN = {"lat": 18.5204, "lng": 73.8567}
DROP = {"lat": 18.5384, "lng": 73.8667}


async def simulate(c):
    # Use a separate location on every run to avoid previously active synthetic riders.
    origin = ORIGIN | {"lat": ORIGIN["lat"] + random.uniform(-0.4, 0.4)}
    drop = DROP | {"lat": origin["lat"] + 0.018}
    group = (
        (
            await c.post(
                "/api/eval/actors",
                json={
                    "customers": 2 * N,
                    "restaurants": 1,
                    "riders": N,
                    "rider_capacity": 2,
                    "near": origin,
                },
            )
        )
        .raise_for_status()
        .json()
    )
    shop = group["restaurants"][0]
    riders = group["riders"]
    buyers = group["customers"]
    ready_at, assigned = {}, {}
    latencies = []
    loads = Counter()
    limiter = asyncio.Semaphore(16)
    ticks = 0

    async def request(method, path, **kwargs):
        async with limiter:
            response = await c.request(method, path, **kwargs)
            response.raise_for_status()
            return response.json()

    async def status(oid, actor, state):
        return await request(
            "POST", f"/api/orders/{oid}/status", headers=auth(actor), json={"status": state}
        )

    async def ping(i, rider, progress):
        angle = i * 2 * math.pi / N
        coords = {
            "lat": origin["lat"] + 0.003 * math.cos(angle) * (1 - progress) + 0.018 * progress,
            "lng": origin["lng"] + 0.003 * math.sin(angle) * (1 - progress) + 0.010 * progress,
        }
        await request(
            "POST", f"/api/riders/{rider['id']}/location", headers=auth(rider), json=coords
        )

    async def move():
        nonlocal ticks
        start = time.monotonic()
        while True:
            progress = min(1.0, ticks / 12)
            await asyncio.gather(*(ping(i, r, progress) for i, r in enumerate(riders)))
            ticks += 1
            await asyncio.sleep(max(0, start + 5 * ticks - time.monotonic()))

    async def create(b):
        order = await request(
            "POST",
            "/api/orders",
            headers=auth(b) | {"Idempotency-Key": str(uuid4())},
            json={"restaurant_id": shop["id"], "total": 250, "delivery_location": drop},
        )
        oid = order["id"]
        await request("POST", "/api/payments/webhook", **payment(order))
        await status(oid, shop, "ACCEPTED")
        ready_at[oid] = time.monotonic()
        await status(oid, shop, "READY")

    async def poll(rider):
        prefix = f"/api/riders/{rider['id']}/offers"
        while loads[rider["id"]] < 2:
            result = await request("GET", prefix, headers=auth(rider))
            for offer in result["offers"]:
                oid = offer["order_id"]
                if oid not in ready_at:
                    continue
                accepted = await request(
                    "POST", prefix + "/" + offer["offer_id"] + "/accept", headers=auth(rider)
                )
                assert accepted["id"] == oid and accepted["rider_id"] == rider["id"]
                assert oid not in assigned, "Double assignment"
                assigned[oid] = rider
                loads[rider["id"]] += 1
                assert loads[rider["id"]] <= rider["capacity"]
                latencies.append(time.monotonic() - ready_at[oid])
            await asyncio.sleep(0.5)

    started = time.monotonic()
    moving = asyncio.create_task(move())
    try:
        async with asyncio.timeout(180):
            while not ticks:
                if moving.done():
                    moving.result()
                await asyncio.sleep(0.1)
            polling = [asyncio.create_task(poll(rider)) for rider in riders]
            try:
                # A burst in groups keeps the client queue from starving pings and accepts.
                for offset in range(0, len(buyers), 10):
                    await asyncio.gather(*(create(b) for b in buyers[offset : offset + 10]))
                await asyncio.gather(*polling)
            finally:
                for task in polling:
                    task.cancel()
                await asyncio.gather(*polling, return_exceptions=True)
            assert len(assigned) == len(ready_at) == 2 * N and len(loads) == N
            print(
                f"{len(assigned)} unique assignments, max load {max(loads.values())}, "
                f"READY request to acceptance p50 {statistics.median(latencies):.2f}s, "
                f"p95 {sorted(latencies)[math.ceil(len(latencies) * 0.95) - 1]:.2f}s",
                flush=True,
            )
            await asyncio.gather(*(status(o, r, "PICKED_UP") for o, r in assigned.items()))
            while ticks < 2:
                if moving.done():
                    moving.result()
                await asyncio.sleep(0.1)
    finally:
        moving.cancel()
        try:
            await moving
        except asyncio.CancelledError:
            pass
    await asyncio.gather(*(ping(i, r, 1) for i, r in enumerate(riders)))
    done = await asyncio.gather(*(status(o, r, "DELIVERED") for o, r in assigned.items()))
    assert all(o["status"] == "DELIVERED" for o in done)
    print(
        f"{len(done)} delivered, {ticks + 1} location rounds for each of {N} riders, "
        f"{time.monotonic() - started:.1f}s elapsed"
    )


async def main():
    async with httpx.AsyncClient(
        base_url=os.getenv("BASE_URL", "http://127.0.0.1:8000"), timeout=60, trust_env=False
    ) as client:
        await simulate(client)


if __name__ == "__main__":
    asyncio.run(main())
