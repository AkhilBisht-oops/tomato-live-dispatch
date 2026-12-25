"""Verify exactly the bytes that the mock provider signed."""

import hmac
import os
import re
import time
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Request

from .db import one
from .models import Payment
from .orders import get_row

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
    async with request.app.state.pool.connection() as conn:
        order = await get_row(conn, data.order_id, lock=True)
        if order["total"] != data.amount:
            raise HTTPException(409, "Payment amount differs from order total")
        if order["status"] == "CANCELLED":
            raise HTTPException(409, "Order cancelled")
        if order["paid_at"]:
            raise HTTPException(409, "Payment already recorded")
        added = await one(
            conn,
            """
            INSERT INTO payments(event_id,order_id,amount) VALUES(%s,%s,%s)
            ON CONFLICT DO NOTHING RETURNING event_id
            """,
            (event.id, data.order_id, data.amount),
        )
        if not added:
            raise HTTPException(409, "Event ID already used")
        await conn.execute(
            "UPDATE orders SET paid_at=clock_timestamp() WHERE id=%s", (data.order_id,)
        )
    return {"received": True, "duplicate": False}
