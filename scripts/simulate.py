"""Exercise the public API with 200 or 300 paid orders and 100 moving riders."""

import argparse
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


async def simulate(c, order_count=200):
    # Use a separate location on every run to avoid previously active synthetic riders.
    origin = ORIGIN | {"lat": ORIGIN["lat"] + random.uniform(-0.4, 0.4)}
    if order_count == 300:
        # Keep the two CI scenarios outside each other's dispatch radius.
        origin["lng"] += 1
    drop = {"lat": origin["lat"] + 0.018, "lng": origin["lng"] + 0.010}
    group = (
        (
            await c.post(
                "/api/eval/actors",
                json={
                    "customers": order_count,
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
    delivered = set()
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

    async def deliver(oid, rider):
        result = await status(oid, rider, "DELIVERED")
        assert result["status"] == "DELIVERED" and result["rider_id"] == rider["id"]
        assert oid not in delivered
        delivered.add(oid)
        loads[rider["id"]] -= 1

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
        assert len(assigned) == 2 * N and len(loads) == N
        assert len(ready_at) == order_count
        # All 200 slots must be filled before a single delivery frees capacity.
        if order_count == 300:
            first = {}
            for oid, rider in assigned.items():
                first.setdefault(rider["id"], (oid, rider))
            await asyncio.gather(*(status(o, r, "PICKED_UP") for o, r in first.values()))
            await asyncio.gather(*(deliver(o, r) for o, r in first.values()))
            assert all(load == 1 for load in loads.values())
            await asyncio.gather(*(poll(rider) for rider in riders))
        assert set(assigned) == set(ready_at) and all(load == 2 for load in loads.values())
        print(
            f"{len(assigned)} unique assignments, max load {max(loads.values())}, "
            f"READY request to acceptance p50 {statistics.median(latencies):.2f}s, "
            f"p95 {sorted(latencies)[math.ceil(len(latencies) * 0.95) - 1]:.2f}s",
            flush=True,
        )
        remaining = [(o, r) for o, r in assigned.items() if o not in delivered]
        if order_count == 300:
            pairs = {r["id"]: [] for r in riders}
            for oid, rider in remaining:
                pairs[rider["id"]].append(oid)

            async def collect_pair(rider):
                ids = pairs[rider["id"]]
                route = await request(
                    "POST",
                    f"/api/riders/{rider['id']}/batch-pickup",
                    headers=auth(rider),
                    json={"order_ids": ids},
                )
                assert len(ids) == 2 and {s["order_id"] for s in route["stops"]} == set(ids)
                return route["stops"]

            routes = await asyncio.gather(*(collect_pair(r) for r in riders))
            print(f"{len(routes)} verified two-order pickups", flush=True)
        else:
            await asyncio.gather(*(status(o, r, "PICKED_UP") for o, r in remaining))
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
    await asyncio.gather(*(deliver(o, r) for o, r in remaining))
    assert delivered == set(ready_at) and not any(loads.values())
    print(
        f"{len(delivered)} delivered, {ticks + 1} location rounds for each of {N} riders, "
        f"{time.monotonic() - started:.1f}s elapsed"
    )


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, choices=[200, 300], default=200)
    args = parser.parse_args()
    async with httpx.AsyncClient(
        base_url=os.getenv("BASE_URL", "http://127.0.0.1:8000"), timeout=60, trust_env=False
    ) as client:
        async with asyncio.timeout(120):
            await simulate(client, args.orders)


if __name__ == "__main__":
    asyncio.run(main())
