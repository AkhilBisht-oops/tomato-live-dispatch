"""Pace 300 synthetic orders across 100 riders. Leaves the synthetic history in place."""

import argparse
import asyncio
import json
import math
import os
import statistics
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime
from uuid import uuid4

import httpx

from .client import auth, payment

ORIGIN = {"lat": 19.073, "lng": 72.878}
DROP = {"lat": 19.082, "lng": 72.884}
RIDERS = 100
ORDERS = 300


def stats(values):
    ordered = sorted(values)
    return {
        "p50": round(statistics.median(ordered), 4),
        "p95": round(ordered[math.ceil(0.95 * len(ordered)) - 1], 4),
        "max": round(ordered[-1], 4),
    }


def assignment_time(order):
    assigned = datetime.fromisoformat(order["assigned_at"])
    ready = datetime.fromisoformat(order["ready_at"])
    return (assigned - ready).total_seconds()


async def benchmark(api, inbox, poll, steady=False):
    # The immediate-poll control shares the original 48-request budget with writes.
    # Long polls use a separate connection per rider to avoid starving accepts and GPS.
    limit = asyncio.Semaphore(48)
    waiting = asyncio.Semaphore(RIDERS)
    run = uuid4().hex
    ready = {}
    owners = {}
    assigned = {}
    delivered = set()
    loads = Counter()
    peak_load = 0
    pings = Counter()
    status_codes = Counter()
    timings = defaultdict(list)
    latencies = {}
    server_times = {}
    accepted_at = {}
    full = asyncio.Event()
    all_assigned = asyncio.Event()
    started = time.monotonic()
    utc = datetime.now(UTC).isoformat()
    print("Starting", "polling" if poll else "long polling", utc, flush=True)

    def elapsed():
        return time.monotonic() - started

    async def at(t):
        await asyncio.sleep(max(0, t - elapsed()))

    async def request(name, method, path, **kwargs):
        long_poll = name == "inbox" and not poll
        async with waiting if long_poll else limit:
            begin = elapsed()
            result = await (inbox if long_poll else api).request(method, path, **kwargs)
            timings[name].append(elapsed() - begin)
            status_codes[result.status_code] += 1
            return result.raise_for_status().json()

    async def status(oid, actor, target):
        order = await request(
            target,
            "POST",
            f"/api/orders/{oid}/status",
            headers=auth(actor),
            json={"status": target},
        )
        assert order["id"] == oid and order["status"] == target
        return order

    async def create(i, buyer):
        await at(3 + i / 3)
        order = await request(
            "create",
            "POST",
            "/api/orders",
            headers=auth(buyer) | {"Idempotency-Key": f"{run}-{i}"},
            json={"restaurant_id": shop["id"], "total": 250, "delivery_location": DROP},
        )
        oid = order["id"]
        assert oid not in owners
        owners[oid] = buyer
        await request("payment", "POST", "/api/payments/webhook", **payment(order))
        await status(oid, shop, "ACCEPTED")
        ready[oid] = elapsed()
        await status(oid, shop, "READY")

    async def move(i, rider):
        phase = i * 2 * math.pi / RIDERS
        offset = i * (5 / RIDERS if steady else 0.02)
        tick = 0
        while True:
            await at(offset + tick * 5)
            t = elapsed()
            radius = 0.0005 + 0.003 * (1 + math.sin(t / 15 + phase)) / 2
            await request(
                "location",
                "POST",
                f"/api/riders/{rider['id']}/location",
                headers=auth(rider),
                json={
                    "lat": ORIGIN["lat"] + radius * math.cos(phase + t / 24),
                    "lng": ORIGIN["lng"] + radius * math.sin(phase + t / 24),
                },
            )
            pings[i] += 1
            tick = max(tick + 1, int((elapsed() - offset) // 5) + 1)

    async def accept_offers(i, rider):
        rid = rider["id"]
        path = f"/api/riders/{rid}/offers"
        headers = auth(rider)

        async def accept(offer):
            nonlocal peak_load
            oid = offer["order_id"]
            assert oid in ready and oid not in assigned
            result = await request(
                "accept", "POST", f"{path}/{offer['offer_id']}/accept", headers=headers
            )
            accepted_at[oid] = elapsed()
            assert result["id"] == oid and result["rider_id"] == rid and oid not in assigned
            assigned[oid] = rid
            latencies[oid] = accepted_at[oid] - ready[oid]
            server_times[oid] = assignment_time(result)
            loads[rid] += 1
            peak_load = max(peak_load, loads[rid])
            assert loads[rid] <= rider["capacity"]
            if len(assigned) == 200:
                full.set()
            if len(assigned) == ORDERS:
                all_assigned.set()

        await at(3 + 2 * i / RIDERS if steady else 4 + 2.5 * i / RIDERS)
        while not all_assigned.is_set():
            if loads[rid] >= rider["capacity"]:
                await asyncio.sleep(0.12)
                continue
            t = elapsed()
            url = path if poll else path + "?wait_seconds=8"
            response = await request("inbox", "GET", url, headers=headers)
            if steady and len(response["offers"]) > 1:
                async with asyncio.TaskGroup() as claims:
                    for offer in response["offers"]:
                        claims.create_task(accept(offer))
            else:
                for offer in response["offers"]:
                    await accept(offer)
            if poll:
                await at(t + (2.0 if steady else 2.5))

    async def deliver(oid, rider):
        result = await status(oid, rider, "DELIVERED")
        assert result["rider_id"] == assigned[oid] == rider["id"] and oid not in delivered
        delivered.add(oid)
        loads[rider["id"]] -= 1

    async def release(i, rider):
        await asyncio.sleep(i * 0.08)
        oid = next(o for o, rid in assigned.items() if rid == rider["id"])
        await status(oid, rider, "PICKED_UP")
        await deliver(oid, rider)

    async def finish(i, rider):
        await asyncio.sleep(i * 0.045)
        ids = [o for o, rid in assigned.items() if rid == rider["id"] and o not in delivered]
        assert len(ids) == 2
        route = await request(
            "batch",
            "POST",
            f"/api/riders/{rider['id']}/batch-pickup",
            json={"order_ids": ids},
            headers=auth(rider),
        )
        assert {s["order_id"] for s in route["stops"]} == set(ids)
        for stop in route["stops"]:
            await deliver(stop["order_id"], rider)

    async def audit(oid):
        order = await request("audit", "GET", f"/api/orders/{oid}", headers=auth(owners[oid]))
        assert order["id"] == oid and order["paid"] and order["status"] == "DELIVERED"
        assert order["rider_id"] == assigned[oid] and assignment_time(order) == server_times[oid]

    async def progress():
        while True:
            await asyncio.sleep(15)
            print(
                f"{elapsed():.1f}s ready={len(ready)} assigned={len(assigned)} "
                f"delivered={len(delivered)} pings={sum(pings.values())}",
                flush=True,
            )

    async with asyncio.timeout_at(asyncio.get_running_loop().time() + 120 - elapsed()):
        group = await request(
            "actors",
            "POST",
            "/api/eval/actors",
            json={
                "riders": RIDERS,
                "restaurants": 1,
                "customers": ORDERS,
                "near": ORIGIN,
                "rider_capacity": 2,
            },
        )
        riders = group["riders"]
        shop = group["restaurants"][0]
        assert len(riders) == len({r["id"] for r in riders}) == RIDERS
        assert all(r["capacity"] == 2 for r in riders) and len(group["customers"]) == ORDERS
        try:
            async with asyncio.TaskGroup() as tasks:
                background = [tasks.create_task(progress())]
                for i, rider in enumerate(riders):
                    background.append(tasks.create_task(move(i, rider)))
                    tasks.create_task(accept_offers(i, rider))
                for i, buyer in enumerate(group["customers"]):
                    tasks.create_task(create(i, buyer))
                await full.wait()
                assert len(loads) == RIDERS and all(n == 2 for n in loads.values())
                print(f"{elapsed():.2f}s all 200 slots occupied", flush=True)
                await asyncio.gather(*(release(i, r) for i, r in enumerate(riders)))
                await all_assigned.wait()
                print(f"{elapsed():.2f}s all assigned", stats(latencies.values()), flush=True)
                await asyncio.gather(*(finish(i, r) for i, r in enumerate(riders)))
                for task in background:
                    task.cancel()
        except BaseException:
            # Leave no retrying jobs from an interrupted run. The API refuses
            # restaurant cancellation after pickup or delivery.
            async def cancel(oid):
                async with limit:
                    response = await api.post(
                        f"/api/orders/{oid}/status",
                        headers=auth(shop),
                        json={"status": "CANCELLED"},
                        timeout=5,
                    )
                    return response.status_code

            pending = set(owners) - delivered
            results = await asyncio.gather(
                *(cancel(oid) for oid in pending), return_exceptions=True
            )
            print(
                f"Cancelled {results.count(200)} of {len(pending)} unfinished orders.", flush=True
            )
            raise
    duration = elapsed()
    end = datetime.now(UTC).isoformat()
    assert delivered == set(assigned) == set(owners) and len(delivered) == ORDERS
    assert not any(loads.values()) and len(pings) == RIDERS
    requests = sum(status_codes.values())
    ids = list(owners)
    for i in range(0, ORDERS, 10):
        await asyncio.gather(*(audit(oid) for oid in ids[i : i + 10]))
    return {
        "mode": "steady_2s" if steady else ("poll_2.5s" if poll else "long_poll_8s"),
        "utc": utc,
        "end": end,
        "seconds": round(duration, 3),
        "riders": len(pings),
        "pings": sum(pings.values()),
        "maximum_load": peak_load,
        "assigned": len(assigned),
        "delivered": len(delivered),
        "verified": len(timings["audit"]),
        "timed_requests": requests,
        "status_codes_including_audit": status_codes,
        "last_assigned": round(max(accepted_at.values()), 4),
        "ready_request_to_accepted_response": stats(latencies.values()),
        "database_ready_to_assigned": stats(server_times.values()),
        "client_within_5s": sum(t <= 5 for t in latencies.values()),
        "database_within_5s": sum(0 <= t <= 5 for t in server_times.values()),
        "requests": {k: stats(v) | {"count": len(v)} for k, v in timings.items()},
        "orders": [
            {
                "ready_request": round(ready[oid], 4),
                "client_seconds": round(latencies[oid], 4),
                "database_seconds": round(server_times[oid], 4),
            }
            for oid in sorted(ready, key=ready.get)
        ],
    }


async def main():
    if not __debug__:
        raise SystemExit("Run without Python optimization so the consistency checks are enabled.")
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--poll", action="store_true", help="Poll every 2.5 seconds (default)")
    mode.add_argument("--long-poll", action="store_true", help="Compare waiting inbox requests")
    mode.add_argument(
        "--steady", action="store_true", help="Stagger GPS and poll every two seconds"
    )
    args = parser.parse_args()
    base = os.getenv("BASE_URL", "http://127.0.0.1:8000")
    async with (
        httpx.AsyncClient(
            base_url=base,
            timeout=12,
            trust_env=False,
            limits=httpx.Limits(
                max_connections=48, max_keepalive_connections=48, keepalive_expiry=10
            ),
        ) as api,
        httpx.AsyncClient(
            base_url=base,
            timeout=15,
            trust_env=False,
            limits=httpx.Limits(
                max_connections=RIDERS, max_keepalive_connections=RIDERS, keepalive_expiry=12
            ),
        ) as inbox,
    ):
        result = await benchmark(api, inbox, not args.long_poll, args.steady)
    print(json.dumps(result))
    if result["client_within_5s"] != ORDERS or result["database_within_5s"] != ORDERS:
        raise SystemExit("The five-second target was missed. See the measurements above.")


if __name__ == "__main__":
    asyncio.run(main())
