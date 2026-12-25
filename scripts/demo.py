"""One real order from placement to delivery with a live SSE consumer."""

import asyncio
import json
import os
import random
from uuid import uuid4

import httpx

from .client import auth, payment

ORIGIN = {"lat": 17.385, "lng": round(78.4867 + random.uniform(-0.02, 0.02), 7)}


async def demo(client):
    group = (
        (
            await client.post(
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
    rider, shop, buyer = [group[k][0] for k in ("riders", "restaurants", "customers")]
    rp = "/api/riders/" + rider["id"]
    headers = auth(buyer) | {"Idempotency-Key": str(uuid4())}
    request = {
        "restaurant_id": shop["id"],
        "items": [{"name": "Dosa", "qty": 2, "price": 90}],
        "delivery_location": ORIGIN | {"lat": 17.403},
    }
    order = (
        (await client.post("/api/orders", headers=headers, json=request)).raise_for_status().json()
    )
    again = (await client.post("/api/orders", headers=headers, json=request)).raise_for_status()
    assert again.json()["id"] == order["id"]
    path = "/api/orders/" + order["id"]
    print("1. Placed once, even with a retry", order["id"], "total", order["total"])
    blocked = await client.post(path + "/status", headers=auth(shop), json={"status": "ACCEPTED"})
    assert blocked.status_code == 409
    signed = payment(order)
    hook = "/api/payments/webhook"
    edited = signed | {"content": signed["content"] + b" "}
    assert (await client.post(hook, **edited)).status_code == 401
    (await client.post(hook, **signed)).raise_for_status()
    assert (await client.post(hook, **signed)).status_code == 409
    print("2. Unpaid acceptance, edited signature payload and payment replay rejected.")

    async def step(actor, status):
        (
            await client.post(path + "/status", headers=auth(actor), json={"status": status})
        ).raise_for_status()

    async def ping(lat):
        (
            await client.post(rp + "/location", headers=auth(rider), json=ORIGIN | {"lat": lat})
        ).raise_for_status()

    await step(shop, "ACCEPTED")
    await ping(ORIGIN["lat"])
    await step(shop, "READY")
    for _ in range(50):
        offers = (
            (await client.get(rp + "/offers", headers=auth(rider)))
            .raise_for_status()
            .json()["offers"]
        )
        match = next((o for o in offers if o["order_id"] == order["id"]), None)
        if match:
            break
        await asyncio.sleep(0.2)
    else:
        raise RuntimeError("No offer after 10s. Check worker health and other active demo riders.")
    (
        await client.post(rp + "/offers/" + match["offer_id"] + "/accept", headers=auth(rider))
    ).raise_for_status()
    print("3. Worker offered the order. Rider accepted.")

    async with client.stream("GET", path + "/track", headers=auth(buyer)) as response:
        response.raise_for_status()
        lines = response.aiter_lines()

        async def receive(status, lat=None):
            async for line in lines:
                if not line.startswith("data:"):
                    continue
                event = json.loads(line[5:])
                if event["status"] == status and (
                    lat is None or event["rider_location"]["lat"] == lat
                ):
                    print(
                        "   SSE",
                        event["status"],
                        "distance",
                        event["distance_m"],
                        "m, ETA",
                        event["eta_minutes"],
                        "min",
                    )
                    return event
            raise AssertionError("Tracking ended early")

        await asyncio.wait_for(receive("READY"), 10)
        await step(rider, "PICKED_UP")
        first = await asyncio.wait_for(receive("PICKED_UP"), 10)
        await ping(17.400)
        moved = await asyncio.wait_for(receive("PICKED_UP", 17.400), 10)
        assert moved["eta_minutes"] < first["eta_minutes"]
        for question in ("Where is my order?", "Why is it late?"):
            answer = (
                (
                    await client.post(
                        "/api/support/ask",
                        headers=auth(buyer),
                        json={"order_id": order["id"], "question": question},
                    )
                )
                .raise_for_status()
                .json()
            )
            assert answer["tracking"]["status"] == "PICKED_UP"
            assert answer["tracking"]["distance_m"] == moved["distance_m"]
            assert "get_order_tracking" in answer["tool_calls"]
            if "late" in question:
                assert "classify_delay" in answer["tool_calls"]
            print("4.", question, answer["answer"], answer["tool_calls"])
        await step(rider, "DELIVERED")
        await asyncio.wait_for(receive("DELIVERED"), 10)
    print("5. Delivered. The reserved capacity is available again.")


async def main():
    async with httpx.AsyncClient(
        base_url=os.getenv("BASE_URL", "http://127.0.0.1:8000"), timeout=30, trust_env=False
    ) as client:
        await demo(client)


if __name__ == "__main__":
    asyncio.run(main())
