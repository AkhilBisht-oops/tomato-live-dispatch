"""Verify exactly the bytes that the provider signed."""

import hmac
import os
import time
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import ValidationError

from .db import one
from .models import Payment
from .orders import get_row

router = APIRouter()


def verify(raw: bytes, signature: str):
    try:
        fields = dict(chunk.strip().split("=", 1) for chunk in signature.split(","))
        t = fields["t"]
        if not t.isascii() or not t.isdecimal() or abs(int(time.time()) - int(t)) > 300:
            raise ValueError
        expected = hmac.digest(
            os.environ["WEBHOOK_SECRET"].encode(), t.encode() + b"." + raw, "sha256"
        ).hex()
        if not hmac.compare_digest(expected, fields["v1"]):
            raise ValueError
    except (KeyError, ValueError, TypeError):
        raise HTTPException(401, "Invalid or expired signature") from None


@router.post(
    "/api/payments/webhook",
    tags=["Payments"],
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "example": {
                        "id": "evt-1",
                        "type": "payment.succeeded",
                        "data": {"order_id": "c11e52f2-0747-4c53-8b24-34d4c81777c7", "amount": 250},
                    }
                }
            },
        }
    },
)
async def webhook(request: Request, x_signature: Annotated[str, Header()]):
    raw = await request.body()
    verify(raw, x_signature)
    try:
        event = Payment.model_validate_json(raw)
    except ValidationError:
        raise HTTPException(422, "Invalid payment event") from None
    data = event.data
    async with request.app.state.pool.connection() as conn:
        order = await get_row(conn, data.order_id, lock=True)
        if order["total"] != data.amount:
            raise HTTPException(409, "Payment amount differs from order total")
        added = await one(
            conn,
            """
            INSERT INTO payments(event_id,order_id,amount) VALUES(%s,%s,%s)
            ON CONFLICT DO NOTHING RETURNING event_id
            """,
            (event.id, data.order_id, data.amount),
        )
        if not added:
            old = await one(conn, "SELECT order_id FROM payments WHERE event_id=%s", (event.id,))
            if old["order_id"] != data.order_id:
                raise HTTPException(409, "Event ID already used for another order")
        elif order["status"] == "CANCELLED":
            raise HTTPException(409, "Order cancelled")
        elif not order["paid_at"]:
            await conn.execute(
                "UPDATE orders SET paid_at=clock_timestamp() WHERE id=%s", (data.order_id,)
            )
    return {"received": True, "duplicate": not bool(added)}
