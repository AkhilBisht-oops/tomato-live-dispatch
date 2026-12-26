"""Each write runs in one database transaction, including the READY job."""

import hashlib
import json
from decimal import Decimal
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request
from psycopg.errors import UniqueViolation
from psycopg.types.json import Jsonb

from .auth import User
from .db import enabled, many, one, single_statement
from .models import NewOrder, OrderView, RefundConfirmation, Transition

router = APIRouter(prefix="/api/orders", tags=["Orders"])


def display(row):
    refund = "NONE"
    if row["status"] == "CANCELLED" and row["paid_at"]:
        refund = "REFUNDED" if row["refunded_at"] else "PENDING"
    return {
        k: row[k]
        for k in ("id", "customer_id", "restaurant_id", "rider_id", "status", "total", "created_at")
    } | {
        "paid": row["paid_at"] is not None,
        "ready_at": row["ready_at"],
        "assigned_at": row["assigned_at"],
        "refund_status": refund,
        "refunded_at": row["refunded_at"],
    }


def fingerprint(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def legacy_retry(row, data):
    """Before normalization, prices retained their original decimal scale in JSONB."""
    if row["total"] != Decimal(data["total"]) or len(row["items"]) != len(data["items"]):
        return False
    for old, new in zip(row["items"], data["items"], strict=True):
        if old["price"] is None or old | {"price": format(Decimal(old["price"]), ".2f")} != new:
            return False
    # Preserve every non-money field, including whether the location was supplied.
    total = data["total"]
    while True:
        if fingerprint(data | {"items": row["items"], "total": total}) == row["fingerprint"]:
            return True
        if "." not in total or not total.endswith("0"):
            return False
        total = total[:-1].rstrip(".")


async def check_menu(conn, body):
    if not body.items or any(item.item_id is None for item in body.items):
        raise HTTPException(422, "Each order requires menu items with item_id")
    rows = await many(
        conn,
        """SELECT item_id,price FROM menu_prices
           WHERE restaurant_id=%s AND item_id=ANY(%s) FOR SHARE""",
        (body.restaurant_id, [str(item.item_id) for item in body.items]),
    )
    prices = {row["item_id"]: row["price"] for row in rows}
    if any(prices.get(str(item.item_id)) != item.price for item in body.items):
        raise HTTPException(409, "Unknown menu item or price has changed")


async def get_row(conn, order_id, *, lock=False):
    sql = "SELECT * FROM orders WHERE id=%s" + (" FOR UPDATE" if lock else "")
    row = await one(conn, sql, (order_id,))
    if not row:
        raise HTTPException(404, "Order not found")
    return row


@router.post("", status_code=201, response_model=OrderView)
async def place(
    body: NewOrder,
    request: Request,
    user: User,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=200, pattern=r"\S")],
):
    user.require("customer")
    data = body.model_dump(mode="json")
    # Normalize every money field before hashing, including computed basket totals.
    data["total"] = format(body.total, ".2f")
    for item, source in zip(data["items"], body.items, strict=True):
        item["price"] = format(source.price, ".2f")
    digest = fingerprint(data)
    point = body.delivery_location
    async with request.app.state.pool.connection() as conn:
        if not await one(
            conn, "SELECT 1 FROM actors WHERE id=%s AND role='restaurant'", (body.restaurant_id,)
        ):
            raise HTTPException(404, "Restaurant not found")
        row = await one(
            conn,
            """
            INSERT INTO orders(customer_id,restaurant_id,idem,fingerprint,total,items,destination)
            SELECT id,%s,%s,%s,%s,%s,COALESCE(
              ST_SetSRID(ST_MakePoint(%s::float8,%s::float8),4326)::geography,home)
            FROM actors WHERE id=%s AND role='customer'
            ON CONFLICT(customer_id,idem) DO NOTHING RETURNING *
            """,
            (
                body.restaurant_id,
                idempotency_key,
                digest,
                body.total,
                Jsonb(data["items"]),
                point.lng if point else None,
                point.lat if point else None,
                user.id,
            ),
        )
        if row and not enabled("ENABLE_EVAL"):
            # An exception rolls back the insert. Replays retain the original menu price.
            await check_menu(conn, body)
        if not row:
            row = await one(
                conn,
                "SELECT * FROM orders WHERE customer_id=%s AND idem=%s",
                (user.id, idempotency_key),
            )
            if not row or (row["fingerprint"] != digest and not legacy_retry(row, data)):
                raise HTTPException(409, "Idempotency key previously used with different data")
    return display(row)


@router.get("/{id}", response_model=OrderView)
async def read_order(id: UUID, user: User, request: Request):
    async with request.app.state.pool.connection() as conn:
        row = await get_row(conn, id)
    if user.role != "admin" and user.id != row.get(user.role + "_id"):
        raise HTTPException(403, "This order belongs to another actor")
    return display(row)


# Target -> previous state, acting role, timeline field. Assignment keeps the order READY.
STEPS = {
    "ACCEPTED": ("PLACED", "restaurant", "accepted_at"),
    "READY": ("ACCEPTED", "restaurant", "ready_at"),
    "PICKED_UP": ("READY", "rider", "picked_at"),
    "DELIVERED": ("PICKED_UP", "rider", "finished_at"),
}


# The release and the wake-up are part of the same transaction. A waiter
# competes by the original READY time, even after several capacity retries.
RELEASE_SLOT = """
    released AS (
        UPDATE offers f SET state=%s FROM changed c
        WHERE f.order_id=c.id AND f.state IN ('OPEN','ASSIGNED') RETURNING f.order_id
    ), woken AS (
        UPDATE jobs SET due_at=clock_timestamp()
        WHERE order_id=(
            SELECT j.order_id FROM jobs j JOIN orders o ON o.id=j.order_id
            JOIN changed c ON o.restaurant_id=c.restaurant_id
            WHERE j.last_result='NO_RIDER_AVAILABLE' AND j.due_at>statement_timestamp()
              AND j.order_id<>c.id
              AND EXISTS (SELECT 1 FROM released)
            ORDER BY o.ready_at,j.order_id LIMIT 1 FOR UPDATE OF j SKIP LOCKED
        )
        RETURNING pg_notify('tomato_dispatch','')
    )
"""


@router.post("/{id}/refund", response_model=OrderView)
async def confirm_refund(id: UUID, body: RefundConfirmation, user: User, request: Request):
    """Record an independently confirmed full refund. Never initiates a transfer."""
    user.require("admin")
    async with request.app.state.pool.connection() as conn:
        row = await get_row(conn, id, lock=True)
        if row["status"] != "CANCELLED" or not row["paid_at"]:
            raise HTTPException(409, "Only paid cancellations can be refunded")
        if row["refund_reference"]:
            if row["refund_reference"] != body.reference:
                raise HTTPException(409, "Refund already confirmed")
            return display(row)
        try:
            row = await one(
                conn,
                """UPDATE orders SET refunded_at=clock_timestamp(), refund_reference=%s
                   WHERE id=%s RETURNING *""",
                (body.reference, id),
            )
        except UniqueViolation:
            raise HTTPException(409, "Refund reference already used") from None
    return display(row)


async def advance(state, oid, target, user):
    """Apply a legal forward step and all its side effects in a single statement."""
    previous, role, field = STEPS[target]
    user.require(role)
    pool = state.dispatch_pool if target == "READY" else state.pool
    # Both identifiers come from the fixed STEPS table, never from client input.
    changed = f"""
        UPDATE orders SET status=%s, {field}=clock_timestamp()
        WHERE id=%s AND {role}_id=%s AND status=%s AND paid_at IS NOT NULL
        RETURNING id,customer_id,restaurant_id,rider_id,status,total,
            created_at,paid_at,refunded_at,ready_at,assigned_at
    """
    args = (target, oid, user.id, previous)
    sql = changed
    if target == "READY":
        sql = f"""
            WITH changed AS ({changed}), queued AS (
                INSERT INTO jobs(order_id) SELECT id FROM changed
                RETURNING pg_notify('tomato_dispatch','')
            ) SELECT * FROM changed
        """
    elif target == "PICKED_UP":
        sql = f"""
            WITH changed AS ({changed}), removed AS (
                DELETE FROM jobs j USING changed c WHERE j.order_id=c.id
            ) SELECT * FROM changed
        """
    elif target == "DELIVERED":
        sql = f"""
            WITH changed AS ({changed}), {RELEASE_SLOT}
            SELECT changed.*, EXISTS (SELECT 1 FROM woken) AS woke_waiter FROM changed
        """
        args += ("DONE",)
    async with single_statement(pool) as conn:
        row = await one(conn, sql, args)
        if row:
            if row.get("woke_waiter"):
                state.updates.slot_released(user.id)
            return display(row)
        # Failed guards must never release capacity, remove jobs or change status.
        order = await get_row(conn, oid)
        if order[role + "_id"] != user.id:
            raise HTTPException(403, "Wrong role or actor for this step")
        if order["status"] == previous and not order["paid_at"]:
            raise HTTPException(409, "Payment required before acceptance")
        raise HTTPException(409, f"Expected {previous} before {target}")


@router.post("/{id}/status", response_model=OrderView)
async def change_status(id: UUID, body: Transition, user: User, request: Request):
    target = body.status
    state = request.app.state
    if target in STEPS:
        return await advance(state, id, target, user)
    if target != "CANCELLED":
        raise HTTPException(409, "Illegal transition")
    async with state.pool.connection() as conn:
        row = await get_row(conn, id, lock=True)
        if user.role != "admin":
            if user.role not in ("customer", "restaurant"):
                raise HTTPException(403, "Only the customer, restaurant or admin may cancel")
            user.require(user.role, row[user.role + "_id"])
        allowed = {"PLACED"} if user.role == "customer" else {"PLACED", "ACCEPTED", "READY"}
        if row["status"] not in allowed:
            raise HTTPException(409, "Cancellation no longer allowed")
        row = await one(
            conn,
            f"""
            WITH changed AS (
                UPDATE orders SET status='CANCELLED',finished_at=clock_timestamp()
                WHERE id=%s RETURNING *
            ), removed AS (
                DELETE FROM jobs j USING changed c WHERE j.order_id=c.id
            ), {RELEASE_SLOT} SELECT * FROM changed
            """,
            (id, "CANCELLED"),
        )
    return display(row)
