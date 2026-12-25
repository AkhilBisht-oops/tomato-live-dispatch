"""Local intent inference routes questions to allow-listed, read-only tools."""

import math
import re
from collections import Counter
from datetime import timedelta

from fastapi import APIRouter, HTTPException, Request

from .auth import User
from .db import many, one
from .models import Question
from .orders import display, get_row
from .tracking import read_tracking

router = APIRouter(tags=["Support"])

# A tiny supervised multinomial Naive Bayes router. No customer data is sent out.
EXAMPLES = {
    "track": [
        "where is my order",
        "where is my food",
        "what is my order status",
        "show location of the rider",
        "when will delivery arrive",
        "track my order",
        "estimated time eta how far away",
        "has my food been picked up yet",
        "when is the driver coming",
        "where has my rider reached",
        "how many minutes until delivery",
        "show delivery progress",
        "is the courier on the way",
        "has the restaurant accepted my order",
        "who is picking up my food",
    ],
    "delay": [
        "why is it late",
        "why is my order late",
        "why is my food delayed",
        "explain the delay",
        "what is taking so long",
        "still waiting for my order",
        "why has delivery not arrived",
        "is my delivery running late",
        "what caused the delay",
        "stuck for a long time",
        "why is my courier not moving",
        "what is holding up delivery",
        "how come my food is overdue",
        "why has nobody picked up my food yet",
        "my meal still has not arrived",
    ],
}


def words(text):
    return re.findall("[a-z]+", text.lower())


COUNTS = {name: Counter(words(" ".join(rows))) for name, rows in EXAMPLES.items()}
VOCAB = set().union(*COUNTS.values())


def intent(question):
    tokens = words(question)
    if {"refund", "refunded", "payment", "paid", "charged"}.intersection(
        tokens
    ) or "money back" in question.lower():
        return "payment"
    features = [w for w in tokens if w in VOCAB]
    if not set(features).intersection(
        {
            "where",
            "when",
            "why",
            "late",
            "delay",
            "delayed",
            "eta",
            "location",
            "status",
            "track",
            "arrive",
            "stuck",
            "waiting",
            "long",
            "taking",
            "picked",
            "far",
            "reached",
            "minutes",
            "progress",
            "courier",
            "accepted",
            "picking",
            "moving",
            "holding",
            "overdue",
            "arrived",
        }
    ):
        return "unknown"

    def score(name):
        counts = COUNTS[name]
        return sum(math.log((counts[w] + 1) / (counts.total() + len(VOCAB))) for w in features)

    return max(COUNTS, key=score)


EVIDENCE = """
    SELECT o.id,o.customer_id,o.status,o.accepted_at,o.ready_at,o.assigned_at,o.picked_at,
           j.last_result,statement_timestamp() AS observed_at,
           EXISTS(SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.state='EXPIRED') AS timeout
    FROM orders o LEFT JOIN jobs j ON j.order_id=o.id
"""


def classify(row):
    """Operational thresholds. Do not infer a cause such as bad traffic from a slow GPS trace."""
    now = row["observed_at"]
    if row["status"] == "ACCEPTED" and now - row["accepted_at"] > timedelta(minutes=20):
        return "RESTAURANT_DELAY", "Preparation has exceeded the 20-minute target."
    if row["status"] == "READY":
        if row["assigned_at"]:
            if now - row["assigned_at"] > timedelta(minutes=10):
                return "PICKUP_DELAY", "Pickup is still pending over 10 minutes after assignment."
        elif row["timeout"]:
            return "OFFER_TIMEOUT", "A rider offer expired before acceptance."
        elif row["last_result"] == "NO_RIDER_AVAILABLE":
            return "NO_RIDER_AVAILABLE", "The last search found no free rider in range."
    if row["status"] == "PICKED_UP" and now - row["picked_at"] > timedelta(minutes=30):
        return "DELIVERY_DELAY", "More than 30 minutes have passed since pickup."
    return "UNKNOWN", "There is no confirmed reason for a delay in the order records."


async def delay_tool(conn, order_id, user):
    row = await one(conn, EVIDENCE + " WHERE o.id=%s", (order_id,))
    if not row:
        raise HTTPException(404, "Order not found")
    if user.role != "admin":
        user.require("customer", row["customer_id"])
    return classify(row)


SUPPORT_LIMIT = 30


async def check_limit(conn, actor_id):
    # Row-level conflict handling makes the limit atomic across API replicas.
    result = await one(
        conn,
        """
        INSERT INTO support_usage AS u(actor_id,reset_at,requests)
        VALUES (%s,clock_timestamp()+interval '60 seconds',1)
        ON CONFLICT (actor_id) DO UPDATE SET
          requests=CASE WHEN u.reset_at<=statement_timestamp() THEN 1 ELSE u.requests+1 END,
          reset_at=CASE WHEN u.reset_at<=statement_timestamp() THEN excluded.reset_at ELSE u.reset_at END
        WHERE u.requests<%s OR u.reset_at<=statement_timestamp()
        RETURNING requests
    """,
        (actor_id, SUPPORT_LIMIT),
    )
    if not result:
        row = await one(
            conn,
            """SELECT greatest(1,ceil(extract(epoch FROM reset_at-now()))) AS seconds
                                FROM support_usage WHERE actor_id=%s""",
            (actor_id,),
        )
        raise HTTPException(
            429, "Support request limit reached", headers={"Retry-After": str(int(row["seconds"]))}
        )


@router.post(
    "/api/support/ask", responses={429: {"description": "30 requests per actor per minute"}}
)
async def ask(body: Question, request: Request, user: User):
    """Use the order owner's JWT. Tool outputs provide every factual claim."""
    route = intent(body.question)
    pool = request.app.state.pool
    async with pool.connection() as conn:
        await check_limit(conn, user.id)
        await conn.commit()
        # Tracking and the requested evidence must describe the same moment.
        await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        info = await read_tracking(conn, body.order_id, user)
        if route == "delay":
            delay = await delay_tool(conn, body.order_id, user)
        elif route == "payment":
            order = display(await get_row(conn, body.order_id))
    calls = ["get_order_tracking"]
    reason = None
    answer = f"Order status is {info['status']}."
    if info["eta_minutes"] is not None:
        answer += (
            f" Estimated arrival in {info['eta_minutes']} min ({info['distance_m']} m remaining)."
        )
    if route == "delay":
        reason, detail = delay
        answer += " " + detail
        calls.append("classify_delay")
    elif route == "payment":
        if not order["paid"]:
            answer += " No successful payment has been recorded."
        elif order["refund_status"] == "PENDING":
            answer += " Payment was received. A full refund is pending confirmation."
        elif order["refund_status"] == "REFUNDED":
            answer += " A full refund has been confirmed."
        else:
            answer += " Payment was received. No refund is pending."
        calls.append("get_payment_status")
    elif route == "unknown":
        answer += " I can answer tracking, delay, payment and refund questions."
    return {"answer": answer, "tracking": info, "delay_reason": reason, "tool_calls": calls}


@router.get("/api/admin/delays")
async def delays(request: Request, user: User):
    """Classify active orders for operations."""
    user.require("admin")
    async with request.app.state.pool.connection() as conn:
        rows = await many(conn, EVIDENCE + " WHERE o.status IN ('READY','ACCEPTED','PICKED_UP')")
    return {"counts": Counter(classify(row)[0] for row in rows)}
