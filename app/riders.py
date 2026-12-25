import os
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request

from .auth import User
from .db import many, one
from .dispatch import PICKUP_GRACE
from .models import Inbox, OrderView, Point
from .orders import display, get_row

router = APIRouter(prefix="/api/riders", tags=["Riders"])


@router.post("/{id}/location")
async def location(id: UUID, body: Point, request: Request, user: User):
    """The server clock determines freshness. Keep one indexed point per rider."""
    user.require("rider", id)
    async with request.app.state.pool.connection() as conn:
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


@router.get("/{id}/offers", response_model=Inbox)
async def offers(id: UUID, request: Request, user: User):
    user.require("rider", id)
    async with request.app.state.pool.connection() as conn:
        rows = await many(
            conn,
            """
            SELECT id AS offer_id,order_id FROM offers
            WHERE rider_id=%s AND state='OPEN' AND expires_at>clock_timestamp()
            ORDER BY created_at
            """,
            (id,),
        )
    return {"offers": rows}


@router.post("/{id}/offers/{offerId}/accept", response_model=OrderView)
async def accept(id: UUID, offerId: UUID, request: Request, user: User):
    user.require("rider", id)
    async with request.app.state.pool.connection() as conn:
        offer = await one(
            conn, "SELECT order_id FROM offers WHERE id=%s AND rider_id=%s", (offerId, id)
        )
        if not offer:
            raise HTTPException(404, "Offer not found")
        oid = offer["order_id"]
        # Worker, acceptance and cancellation always acquire the order lock first.
        order = await get_row(conn, oid, lock=True)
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
        won = await one(
            conn,
            """
            UPDATE offers SET state='ASSIGNED'
            WHERE id=%s AND state='OPEN' AND expires_at>clock_timestamp()
            RETURNING id
            """,
            (offerId,),
        )
        if not won:
            raise HTTPException(409, "Offer expired or withdrawn")
        row = await one(
            conn,
            """
            UPDATE orders SET rider_id=%s,assigned_at=clock_timestamp() WHERE id=%s RETURNING *
            """,
            (id, oid),
        )
        await conn.execute(
            "UPDATE jobs SET due_at=%s,last_result='ASSIGNED' WHERE order_id=%s",
            (row["assigned_at"] + PICKUP_GRACE, oid),
        )
    return display(row)
