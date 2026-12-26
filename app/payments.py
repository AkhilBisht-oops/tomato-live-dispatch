"""Verify exactly the bytes that the mock provider signed."""

import hmac
import os
import re
import time
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Request

from .db import one, single_statement
from .models import Payment

router = APIRouter()


async def verify(request: Request, x_signature: Annotated[str | None, Header()] = None):
    match = re.fullmatch(r"t=([0-9]{1,12}),\s*v1=([0-9a-f]{64})", x_signature or "")
    if not match or len(request.headers.getlist("x-signature")) != 1:
        raise HTTPException(401, "Missing or malformed signature")
    timestamp, signature = match.groups()
    if abs(int(time.time()) - int(timestamp)) > 300:
        raise HTTPException(401, "Expired signature")
    expected = hmac.digest(
        os.environ["WEBHOOK_SECRET"].encode(),
        timestamp.encode() + b"." + await request.body(),
        "sha256",
    ).hex()
    if not hmac.compare_digest(expected, signature):
        raise HTTPException(401, "Invalid signature")


@router.post(
    "/api/payments/webhook",
    tags=["Payments"],
    dependencies=[Depends(verify)],
    responses={
        401: {"description": "Signature rejected"},
        409: {"description": "Duplicate, cancelled order or incorrect amount"},
    },
)
async def webhook(event: Payment, request: Request):
    """Apply one payment per order. Replays return 409 with no further side effects."""
    data = event.data
    # Serialize with cancellation and other payments for this order. Only a
    # newly inserted event can mark it paid. No network pauses between locks.
    async with single_statement(request.app.state.pool) as conn:
        order = await one(
            conn,
            """
            WITH target AS (
                SELECT id,total,status,paid_at FROM orders WHERE id=%s FOR UPDATE
            ), added AS (
                INSERT INTO payments(event_id,order_id,amount)
                SELECT %s,id,total FROM target
                WHERE total=%s AND status<>'CANCELLED' AND paid_at IS NULL
                ON CONFLICT DO NOTHING RETURNING order_id
            ), paid AS (
                UPDATE orders o SET paid_at=clock_timestamp()
                FROM added a WHERE o.id=a.order_id RETURNING o.id
            )
            SELECT t.*, EXISTS (SELECT 1 FROM paid) AS applied FROM target t
            """,
            (data.order_id, event.id, data.amount),
        )
    if not order:
        raise HTTPException(404, "Order not found")
    if order["total"] != data.amount:
        raise HTTPException(409, "Payment amount differs from order total")
    if order["status"] == "CANCELLED":
        raise HTTPException(409, "Order cancelled")
    if order["paid_at"]:
        raise HTTPException(409, "Payment already recorded")
    if not order["applied"]:
        raise HTTPException(409, "Event ID already used")
    return {"received": True, "duplicate": False}
