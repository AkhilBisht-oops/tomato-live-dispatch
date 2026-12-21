"""Order-scoped SSE. No database connection is held per open stream."""

import asyncio
import json
import logging
import math
import os
from collections import defaultdict
from uuid import UUID

import psycopg
from fastapi import APIRouter, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse

from .auth import User
from .db import one

router = APIRouter()
TERMINAL = {"DELIVERED", "CANCELLED"}


class Updates:
    """One LISTEN connection per process. Notifications carry IDs, never GPS data."""

    def __init__(self):
        self.waiters = defaultdict(set)

    async def listen(self):
        while True:
            try:
                async with await psycopg.AsyncConnection.connect(
                    os.environ["DATABASE_URL"], autocommit=True
                ) as channel:
                    await channel.execute("LISTEN tomato_changes")
                    async for notice in channel.notifies():
                        for flag in self.waiters.get(notice.payload, ()):
                            flag.set()
            except (psycopg.Error, OSError):
                logging.getLogger(__name__).exception("Reconnecting to notification channel")
                await asyncio.sleep(2)


async def snapshot(pool, oid, user):
    async with pool.connection() as conn:
        row = await one(
            conn,
            """
            SELECT o.id AS order_id,o.status,o.customer_id,o.rider_id,p.seen_at,
                   p.seen_at > statement_timestamp()-interval '60 seconds' AS online,
                   ST_Y(p.point::geometry) AS lat, ST_X(p.point::geometry) AS lng,
                   CASE WHEN o.status='PICKED_UP' THEN ST_Distance(p.point,o.destination)
                        ELSE ST_Distance(p.point,r.home)+ST_Distance(r.home,o.destination)
                   END AS meters
            FROM orders o JOIN actors r ON r.id=o.restaurant_id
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
        "rider_location": {"lat": row["lat"], "lng": row["lng"], "seen_at": row["seen_at"]}
        if active
        else None,
        "distance_m": round(row["meters"]) if active else None,
        # Estimate using 20 km/h, plus two minutes to collect food when still READY.
        "eta_minutes": max(1, math.ceil(row["meters"] * 60 / 20000))
        + (2 if row["status"] == "READY" else 0)
        if active
        else None,
    }


async def stream(request, oid, user, first):
    state = request.app.state
    flag = asyncio.Event()
    keys = {str(oid)}
    state.updates.waiters[str(oid)].add(flag)
    previous = None
    current = first
    try:
        while True:
            if current["rider_id"]:
                key = str(current["rider_id"])
                keys.add(key)
                state.updates.waiters[key].add(flag)
            if current != previous:
                yield "data: " + json.dumps(jsonable_encoder(current)) + "\n\n"
            else:
                yield ": keep-alive\n\n"
            if current["status"] in TERMINAL:
                break
            # Re-read immediately after registration to close the snapshot/subscribe gap.
            if previous is not None:
                try:
                    await asyncio.wait_for(flag.wait(), timeout=5)
                except TimeoutError:
                    pass  # Reconcile stale pings and recover if a notification was lost.
            previous = current
            flag.clear()
            current = await snapshot(state.pool, oid, user)
    finally:
        for key in keys:
            listeners = state.updates.waiters[key]
            listeners.discard(flag)
            if not listeners:
                del state.updates.waiters[key]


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
