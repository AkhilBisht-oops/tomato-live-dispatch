import asyncio
import os
import time
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request

from .auth import User
from .db import many, one, single_statement
from .dispatch import PICKUP_GRACE
from .models import BatchPickup, Inbox, LocationAck, OrderView, Point
from .orders import display

router = APIRouter(prefix="/api/riders", tags=["Riders"])


@router.post("/{id}/location", response_model=LocationAck)
async def location(id: UUID, body: Point, request: Request, user: User):
    """The server clock determines freshness. Keep one indexed point per rider."""
    user.require("rider", id)
    async with single_statement(request.app.state.pool) as conn:
        return await one(
            conn,
            """
            INSERT INTO positions(rider_id,point)
            VALUES(%s,ST_SetSRID(ST_MakePoint(%s,%s),4326)::geography)
            ON CONFLICT(rider_id) DO UPDATE SET point=excluded.point, seen_at=clock_timestamp()
            RETURNING rider_id,seen_at
            """,
            (id, body.lng, body.lat),
        )


async def open_offers(pool, rider_id):
    async with single_statement(pool) as conn:
        return await many(
            conn,
            """
            SELECT id AS offer_id,order_id FROM offers
            WHERE rider_id=%s AND state='OPEN' AND expires_at>clock_timestamp()
            ORDER BY created_at
            """,
            (rider_id,),
        )


@router.get("/{id}/offers", response_model=Inbox)
async def offers(
    id: UUID,
    request: Request,
    user: User,
    wait_seconds: Annotated[int, Query(ge=0, le=10)] = 0,
):
    """Return open offers immediately, or wait up to 10 seconds for the first offer."""
    user.require("rider", id)
    state = request.app.state
    if not wait_seconds:
        return {"offers": await open_offers(state.pool, id)}

    # Subscribe before reading so an offer cannot fall between the read and wait.
    # No connection is checked out while the rider waits for a notification.
    deadline = time.monotonic() + wait_seconds
    key = f"offers:{id}"
    flag = asyncio.Event()
    state.updates.waiters[key].add(flag)
    try:
        while True:
            flag.clear()
            listening = state.updates.listening.is_set()
            rows = await open_offers(state.pool, id)
            remaining = deadline - time.monotonic()
            valid_for = user.expires_at - time.time()
            if valid_for <= 0:
                raise HTTPException(401, "Token expired", headers={"WWW-Authenticate": "Bearer"})
            if rows or remaining <= 0:
                return {"offers": rows}
            timeout = min(remaining, valid_for)
            if not listening:
                timeout = min(timeout, 0.5)
            try:
                await asyncio.wait_for(flag.wait(), timeout)
            except TimeoutError:
                pass  # Reconcile with the database on deadline or during reconnect.
    finally:
        state.updates.unsubscribe(key, flag)


@router.post("/{id}/offers/{offerId}/accept", response_model=OrderView)
async def accept(id: UUID, offerId: UUID, request: Request, user: User):
    user.require("rider", id)
    async with request.app.state.pool.connection() as conn:
        # As in dispatch and cancellation, acquire the order lock first.
        order = await one(
            conn,
            """SELECT o.id,o.status,o.rider_id,o.restaurant_id
               FROM offers f JOIN orders o ON o.id=f.order_id
               WHERE f.id=%s AND f.rider_id=%s FOR UPDATE OF o""",
            (offerId, id),
        )
        if not order:
            raise HTTPException(404, "Offer not found")
        if order["status"] != "READY" or order["rider_id"] is not None:
            raise HTTPException(409, "Order no longer available")
        # Lock the latest ping so movement and acceptance have a defined order.
        if not await one(
            conn,
            """
            SELECT 1 FROM positions p JOIN actors shop ON shop.id=%s
            WHERE p.rider_id=%s AND p.seen_at>clock_timestamp()-interval '60 seconds'
              AND ST_DWithin(p.point,shop.home,%s)
            FOR UPDATE OF p
            """,
            (order["restaurant_id"], id, int(os.getenv("RADIUS_METERS", "5000"))),
        ):
            raise HTTPException(409, "Rider offline or outside dispatch radius")
        # Only a successful claim can change the order or its recovery deadline.
        row = await one(
            conn,
            """
            WITH won AS (
                UPDATE offers SET state='ASSIGNED'
                WHERE id=%s AND state='OPEN' AND expires_at>clock_timestamp()
                RETURNING order_id,rider_id
            ), assigned AS (
                UPDATE orders o SET rider_id=w.rider_id,assigned_at=clock_timestamp()
                FROM won w WHERE o.id=w.order_id RETURNING o.*
            ), monitored AS (
                UPDATE jobs j SET due_at=a.assigned_at+%s,last_result='ASSIGNED'
                FROM assigned a WHERE j.order_id=a.id RETURNING j.order_id
            )
            SELECT a.* FROM assigned a JOIN monitored m ON m.order_id=a.id
            """,
            (offerId, PICKUP_GRACE),
        )
        if not row:
            raise HTTPException(409, "Offer expired or withdrawn")
    return display(row)


@router.post("/{id}/batch-pickup")
async def batch_pickup(id: UUID, body: BatchPickup, user: User, request: Request):
    """Pick up two accepted orders together and return the suggested drop-off sequence."""
    user.require("rider", id)
    ids = list(body.order_ids)
    if ids[0] == ids[1]:
        raise HTTPException(422, "Two different orders are required")
    async with request.app.state.pool.connection() as conn:
        # Stable lock order even if two requests list the pair in opposite orders.
        rows = await many(
            conn,
            """
            SELECT id,status,rider_id FROM orders
            WHERE id=ANY(%s) ORDER BY id FOR UPDATE
        """,
            (ids,),
        )
        if len(rows) != 2 or any(r["rider_id"] != id for r in rows):
            raise HTTPException(403, "Both orders must be assigned to this rider")
        if any(r["status"] != "READY" for r in rows):
            raise HTTPException(409, "Both orders must be ready for pickup")
        route = await one(
            conn,
            """
            SELECT a.id AS first_id,b.id AS second_id,
                   ST_Y(a.destination::geometry) AS lat1,ST_X(a.destination::geometry) AS lng1,
                   ST_Y(b.destination::geometry) AS lat2,ST_X(b.destination::geometry) AS lng2,
                   ST_Distance(s.home,a.destination)+ST_Distance(a.destination,b.destination) AS meters
            FROM orders a JOIN orders b ON a.restaurant_id=b.restaurant_id AND a.id<>b.id
            JOIN actors s ON s.id=a.restaurant_id
            WHERE a.id=ANY(%s) AND b.id=ANY(%s) AND ST_DWithin(a.destination,b.destination,1000)
            ORDER BY meters,a.id LIMIT 1
        """,
            (ids, ids),
        )
        if not route:
            raise HTTPException(409, "Use one restaurant and destinations within 1 km")
        await conn.execute(
            """
            UPDATE orders SET status='PICKED_UP',picked_at=statement_timestamp(),
               prior_stop_id=CASE WHEN id=%s THEN %s::uuid END
            WHERE id=ANY(%s)
        """,
            (route["second_id"], route["first_id"], ids),
        )
        await conn.execute("DELETE FROM jobs WHERE order_id=ANY(%s)", (ids,))
    return {
        "distance_m": round(route["meters"]),
        "stops": [
            {"order_id": route["first_id"], "lat": route["lat1"], "lng": route["lng1"]},
            {"order_id": route["second_id"], "lat": route["lat2"], "lng": route["lng2"]},
        ],
    }
