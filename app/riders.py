import asyncio
import logging
import os
import time
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import Response
from fastapi.routing import APIRoute
from psycopg.errors import NoDataFound, RaiseException

from .auth import User, authenticate, bearer
from .db import many, one, single_statement
from .dispatch import PICKUP_GRACE
from .models import BatchPickup, Inbox, LocationAck, OrderView, Point
from .orders import display


class FeedRoute(APIRoute):
    """Use direct model parsing for frequent JSON pings and inbox reads.

    Both paths call the same authenticator, owner checks and endpoint functions.
    Other requests use FastAPI's normal dependency and validation machinery.
    """

    def get_route_handler(self):
        default = super().get_route_handler()
        model = self.response_model
        if model not in (LocationAck, Inbox) or self.dependencies:
            return default

        async def handle(request: Request):
            if request.scope["query_string"] or request.app.dependency_overrides:
                return await default(request)
            try:
                rider_id = UUID(request.path_params["id"])
                if model is LocationAck:
                    if request.headers.get("content-type") != "application/json":
                        return await default(request)
                    point = Point.model_validate_json(await request.body())
            except ValueError:
                # Preserve FastAPI's normal error messages and status codes.
                return await default(request)
            principal = await authenticate(request, await bearer(request))
            if model is LocationAck:
                result = await self.endpoint(rider_id, point, request, principal)
            else:
                result = await self.endpoint(rider_id, request, principal)
            return Response(
                model.model_validate(result).model_dump_json(), media_type="application/json"
            )

        return handle


router = APIRouter(prefix="/api/riders", tags=["Riders"], route_class=FeedRoute)


@router.post("/{id}/location", response_model=LocationAck)
async def location(id: UUID, body: Point, request: Request, user: User):
    """The server clock determines freshness. Keep one indexed point per rider."""
    user.require("rider", id)
    async with request.app.state.feeds.connection() as conn:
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
    async with pool.connection() as conn:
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
        return {"offers": await open_offers(state.feeds, id)}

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
            rows = await open_offers(state.feeds, id)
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


class AssignmentTimes:
    """Log aggregate timing only. No order IDs, coordinates or credentials."""

    def __init__(self):
        self.samples = []

    def record(self, row, request_start):
        # All three timestamps in each difference come from PostgreSQL.
        dispatch = (row["offered_at"] - row["ready_at"]).total_seconds()
        response = (row["received_at"] - row["offered_at"]).total_seconds()
        claim = (row["assigned_at"] - row["received_at"]).total_seconds()
        handler = time.monotonic() - request_start
        self.samples.append((dispatch, response, claim, handler))
        if len(self.samples) == 100:
            fields = ("ready_to_offer", "offer_to_claim_request", "claim_sql", "accept_handler")
            summaries = []
            for name, values in zip(fields, zip(*self.samples, strict=True), strict=True):
                ms = sorted(round(value * 1000) for value in values)
                summaries.append(f"{name}={ms[49]}/{ms[94]}/{ms[-1]}")
            logging.getLogger("uvicorn.error").info(
                "Dispatch timings n=100 p50/p95/max_ms %s", " ".join(summaries)
            )
            self.samples.clear()


@router.post("/{id}/offers/{offerId}/accept", response_model=OrderView)
async def accept(id: UUID, offerId: UUID, request: Request, user: User):
    user.require("rider", id)
    start = time.monotonic()
    try:
        async with single_statement(request.app.state.pool) as conn:
            row = await one(
                conn,
                """SELECT (accepted).*, offered_at, statement_timestamp() AS received_at
                   FROM tomato_claim(%s,%s,%s,%s)""",
                (offerId, id, int(os.getenv("RADIUS_METERS", "5000")), PICKUP_GRACE),
            )
    except NoDataFound:
        raise HTTPException(404, "Offer not found") from None
    except RaiseException as exc:
        # Only expose the known rejection reasons from tomato_claim.
        reason = exc.diag.message_primary
        if reason not in {
            "Order no longer available",
            "Rider offline or outside dispatch radius",
            "Offer expired or withdrawn",
        }:
            raise
        raise HTTPException(409, reason) from None
    request.app.state.assignment_times.record(row, start)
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
