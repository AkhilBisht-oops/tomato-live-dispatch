"""Order-scoped SSE. No database connection is held per open stream."""

import asyncio
import json
import logging
import math
import os
import time
from collections import OrderedDict, defaultdict
from uuid import UUID

import psycopg
from fastapi import APIRouter, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse

from .auth import User
from .db import one, single_statement

router = APIRouter()
TERMINAL = {"DELIVERED", "CANCELLED"}


class Updates:
    """One LISTEN connection per process. Notifications carry IDs, never GPS data."""

    def __init__(self):
        self.waiters = defaultdict(set)
        self.dispatch_ready = asyncio.Event()
        self.listening = asyncio.Event()
        self.released = OrderedDict()

    def slot_released(self, rider):
        # A delivery woke a capacity waiter. Its rider may poll before the
        # worker commits the next offer. Keep only a short-lived hint.
        self.released[rider] = time.monotonic() + 1
        self.released.move_to_end(rider)
        if len(self.released) > 512:
            self.released.popitem(last=False)
        self.dispatch_ready.set()

    def replacement_wait(self, rider):
        remaining = self.released.pop(rider, 0) - time.monotonic()
        return min(0.45, max(0, remaining))

    def unsubscribe(self, key, flag):
        listeners = self.waiters[key]
        listeners.discard(flag)
        if not listeners:
            del self.waiters[key]

    async def listen(self):
        while True:
            try:
                async with await psycopg.AsyncConnection.connect(
                    os.environ["DATABASE_URL"], autocommit=True
                ) as channel:
                    await channel.execute("LISTEN tomato_changes")
                    await channel.execute("LISTEN tomato_dispatch")
                    await channel.execute("LISTEN tomato_offers")
                    self.listening.set()
                    async for notice in channel.notifies():
                        if notice.channel == "tomato_dispatch":
                            self.dispatch_ready.set()
                            continue
                        key = notice.payload
                        if notice.channel == "tomato_offers":
                            key = "offers:" + key
                        for flag in self.waiters.get(key, ()):
                            flag.set()
            except (psycopg.Error, OSError):
                self.listening.clear()
                # Long polls re-read their inbox while the channel reconnects.
                for listeners in self.waiters.values():
                    for flag in listeners:
                        flag.set()
                logging.getLogger(__name__).exception("Reconnecting to notification channel")
                await asyncio.sleep(2)


async def snapshot(pool, oid, user):
    async with single_statement(pool) as conn:
        return await read_tracking(conn, oid, user)


async def read_tracking(conn, oid, user):
    row = await one(
        conn,
        """
            SELECT o.id AS order_id,o.status,o.customer_id,o.rider_id,p.seen_at,
                   ST_Y(r.home::geometry) AS shop_lat, ST_X(r.home::geometry) AS shop_lng,
                   ST_Y(o.destination::geometry) AS dest_lat, ST_X(o.destination::geometry) AS dest_lng,
                   p.seen_at > statement_timestamp()-interval '60 seconds' AS online,
                   ST_Y(p.point::geometry) AS lat, ST_X(p.point::geometry) AS lng,
                   prior.id IS NOT NULL AS another_stop,
                   CASE WHEN prior.id IS NOT NULL THEN ST_Distance(p.point,prior.destination)
                            +ST_Distance(prior.destination,o.destination)
                        WHEN o.status='PICKED_UP' THEN ST_Distance(p.point,o.destination)
                        ELSE ST_Distance(p.point,r.home)+ST_Distance(r.home,o.destination)
                   END AS meters
            FROM orders o JOIN actors r ON r.id=o.restaurant_id
            LEFT JOIN orders prior ON prior.id=o.prior_stop_id AND prior.status='PICKED_UP'
            LEFT JOIN positions p ON p.rider_id=o.rider_id
            WHERE o.id=%s
            """,
        (oid,),
    )
    if not row:
        raise HTTPException(404, "Order not found")
    if user.role != "admin":
        user.require("customer", row["customer_id"])
    active = bool(row["online"]) and row["status"] not in TERMINAL
    return {
        "order_id": row["order_id"],
        "status": row["status"],
        "rider_id": row["rider_id"],
        "restaurant_location": {"lat": row["shop_lat"], "lng": row["shop_lng"]},
        "delivery_location": {"lat": row["dest_lat"], "lng": row["dest_lng"]},
        "rider_location": {"lat": row["lat"], "lng": row["lng"], "seen_at": row["seen_at"]}
        if active
        else None,
        "distance_m": round(row["meters"]) if active else None,
        # Estimate using 20 km/h, plus two minutes to collect food when still READY.
        "eta_minutes": max(1, math.ceil(row["meters"] * 60 / 20000))
        + (2 if row["status"] == "READY" else 0)
        + (1 if row["another_stop"] else 0)
        if active
        else None,
    }


async def stream(request, oid, user, first):
    state = request.app.state
    flag = asyncio.Event()
    keys = set()
    previous = None
    current = first
    try:
        while True:
            remaining = user.expires_at - time.time() if user.expires_at is not None else 5
            if remaining <= 0:
                break
            # After reassignment only the new rider's pings should wake this stream.
            wanted = {str(oid)}
            if current["rider_id"]:
                wanted.add(str(current["rider_id"]))
            for key in keys - wanted:
                state.updates.unsubscribe(key, flag)
            added = wanted - keys
            for key in added:
                state.updates.waiters[key].add(flag)
            keys = wanted
            if current != previous:
                yield "data: " + json.dumps(jsonable_encoder(current)) + "\n\n"
            else:
                yield ": keep-alive\n\n"
            if current["status"] in TERMINAL:
                break
            # Re-read immediately after registration to close the snapshot/subscribe gap.
            if not added:
                try:
                    await asyncio.wait_for(flag.wait(), timeout=min(remaining, 5))
                except TimeoutError:
                    pass  # Reconcile stale pings and recover if a notification was lost.
            previous = current
            flag.clear()
            current = await snapshot(state.pool, oid, user)
    finally:
        for key in keys:
            state.updates.unsubscribe(key, flag)


@router.get(
    "/api/orders/{id}/track",
    tags=["Tracking"],
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def track(id: UUID, request: Request, user: User):
    """Use a bearer token with curl -N or streaming fetch. Reconnect for a fresh snapshot."""
    first = await snapshot(request.app.state.pool, id, user)
    return StreamingResponse(
        stream(request, id, user, first),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
