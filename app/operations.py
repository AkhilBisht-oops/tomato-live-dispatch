"""Restaurant menu and admin operations. Never return customer locations here."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Path, Request

from .auth import User
from .db import many, one
from .models import MenuPrice

router = APIRouter(tags=["Operations"])


@router.put("/api/restaurants/{id}/menu/{item_id}")
async def set_price(
    id: UUID,
    item_id: Annotated[str, Path(min_length=1, max_length=200)],
    body: MenuPrice,
    user: User,
    request: Request,
):
    user.require("restaurant", id)
    async with request.app.state.pool.connection() as conn:
        return await one(
            conn,
            """INSERT INTO menu_prices(restaurant_id,item_id,price) VALUES(%s,%s,%s)
               ON CONFLICT (restaurant_id,item_id) DO UPDATE SET price=excluded.price
               RETURNING item_id,price""",
            (id, item_id, body.price),
        )


@router.get("/api/admin/refunds")
async def pending_refunds(user: User, request: Request):
    """Oldest 100 pending full refunds. Completed ones drop out automatically."""
    user.require("admin")
    async with request.app.state.pool.connection() as conn:
        return await many(
            conn,
            """SELECT id AS order_id,total AS amount,finished_at AS cancelled_at
               FROM orders WHERE status='CANCELLED' AND paid_at IS NOT NULL
               AND refunded_at IS NULL ORDER BY finished_at,id LIMIT 100""",
        )


@router.get("/api/admin/dispatch")
async def dispatch_metrics(user: User, request: Request):
    user.require("admin")
    async with request.app.state.pool.connection() as conn:
        return await one(
            conn,
            """
            SELECT count(*) FILTER (WHERE o.rider_id IS NULL) AS pending_orders,
                   count(*) FILTER (WHERE o.rider_id IS NOT NULL) AS awaiting_pickup,
                   count(*) FILTER (WHERE j.last_result='NO_RIDER_AVAILABLE') AS no_rider,
                   count(*) FILTER (WHERE j.due_at<=now()) AS due_jobs,
                   greatest(0,extract(epoch FROM now()-min(j.due_at))) AS oldest_overdue_seconds,
                   (SELECT count(*) FROM offers WHERE state='EXPIRED') AS expired_offers,
                   (SELECT count(*) FROM offers WHERE abandoned_at IS NOT NULL) AS abandoned_pickups
            FROM jobs j JOIN orders o ON o.id=j.order_id
            """,
        )
