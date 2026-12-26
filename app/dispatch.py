"""Durable dispatch. Only the worker searches for riders or creates offers."""

import asyncio
import logging
import os
from datetime import timedelta

from psycopg import Error

from .db import initialize, make_pool, one, single_statement

log = logging.getLogger("tomato.dispatch")
PICKUP_GRACE = timedelta(minutes=2)

# Rediscovery after a full pass favors the least recently tried rider.
# Lock one physical slot instead of serializing all riders in a city.
# A dense area can contain thousands of historical positions. Filter by the
# freshness index first and calculate distance once per rider, not per slot.
NEARBY = """
    fresh AS MATERIALIZED (
        SELECT rider_id,point FROM positions
        WHERE seen_at > statement_timestamp() - interval '60 seconds'
    ), nearby AS MATERIALIZED (
        SELECT p.rider_id, ST_Distance(p.point,shop.home) AS meters
        FROM actors AS shop JOIN fresh p ON ST_DWithin(p.point,shop.home,%s)
        WHERE shop.id={restaurant}
    )
"""
FREE_SLOT = """
    NOT EXISTS (
        SELECT 1 FROM offers AS taken
        WHERE taken.rider_id=s.rider_id AND taken.slot=s.slot
          AND taken.state IN ('OPEN','ASSIGNED'))
"""

NEAREST = f"""
    WITH {NEARBY.format(restaurant="%s")}
    SELECT s.rider_id,s.slot
    FROM nearby AS p
    JOIN rider_slots AS s ON s.rider_id=p.rider_id
    LEFT JOIN (
        SELECT rider_id,max(created_at) AS last_try FROM offers
        WHERE order_id=%s GROUP BY rider_id
    ) AS h ON h.rider_id=s.rider_id
    WHERE (h.last_try IS NULL OR h.last_try < statement_timestamp() - interval '60 seconds')
      AND {FREE_SLOT}
    ORDER BY h.last_try NULLS FIRST, p.meters, s.rider_id,s.slot
    LIMIT 1 FOR UPDATE OF s SKIP LOCKED
"""

# An empty search and a contested slot have different outcomes. Back off only
# for an empty search. A concurrent winner should trigger an immediate retry.
RESERVE = f"""
    WITH candidate AS ({NEAREST}),
    reserved AS (
        INSERT INTO offers(order_id,rider_id,slot)
        SELECT %s,rider_id,slot FROM candidate
        ON CONFLICT DO NOTHING RETURNING rider_id,expires_at
    )
    UPDATE jobs j SET
        due_at=COALESCE(r.expires_at, clock_timestamp()+interval '1 second'),
        last_result=CASE WHEN r.rider_id IS NULL THEN 'NO_RIDER_AVAILABLE' ELSE 'OFFERED' END
    FROM (SELECT 1) AS anchor LEFT JOIN reserved r ON true
    WHERE j.order_id=%s AND (r.rider_id IS NOT NULL OR NOT EXISTS (SELECT 1 FROM candidate))
    RETURNING j.order_id,
        CASE WHEN r.rider_id IS NOT NULL THEN pg_notify('tomato_offers',r.rider_id::text) END
"""


async def check_assignment(conn, job):
    """Keep a READY assignment while the rider is reporting. The order is locked first."""
    position = await one(
        conn, "SELECT seen_at FROM positions WHERE rider_id=%s FOR UPDATE", (job["rider_id"],)
    )
    last_seen = max(job["assigned_at"], position["seen_at"]) if position else job["assigned_at"]
    deadline = last_seen + PICKUP_GRACE
    if await one(
        conn,
        """UPDATE jobs SET due_at=%s WHERE order_id=%s AND %s>clock_timestamp()
           RETURNING order_id""",
        (deadline, job["id"], deadline),
    ):
        return True

    # Release the slot and remove the old rider's pickup rights in the same transaction.
    await conn.execute(
        """UPDATE offers SET state='CANCELLED', abandoned_at=clock_timestamp()
           WHERE order_id=%s AND state='ASSIGNED'""",
        (job["id"],),
    )
    await conn.execute(
        "UPDATE orders SET rider_id=NULL, assigned_at=NULL WHERE id=%s", (job["id"],)
    )
    return False


async def dispatch_one(pool):
    """Handle one due order. On crash PostgreSQL rolls back and unlocks it."""
    async with pool.connection() as conn:
        job = await one(
            conn,
            """
            SELECT o.id,o.restaurant_id,o.rider_id,o.assigned_at,j.last_result
            FROM jobs j JOIN orders o ON o.id=j.order_id
            WHERE j.due_at <= statement_timestamp() AND o.status='READY'
            ORDER BY CASE WHEN j.last_result='NO_RIDER_AVAILABLE'
                          THEN o.ready_at ELSE j.due_at END,
                     j.due_at,j.order_id LIMIT 1 FOR UPDATE OF o,j SKIP LOCKED
            """,
        )
        if not job:
            return False
        oid = job["id"]
        if job["rider_id"] and await check_assignment(conn, job):
            return True
        if job["last_result"] == "OFFERED":
            await conn.execute(
                """
                UPDATE offers SET state='EXPIRED'
                WHERE order_id=%s AND state='OPEN' AND expires_at<=clock_timestamp()
                """,
                (oid,),
            )
        await reserve_offer(conn, oid, job["restaurant_id"])
    return True


async def reserve_offer(conn, oid, restaurant_id):
    # A search can see a free slot, then lock it just after another order commits.
    # Retry with a fresh READ COMMITTED snapshot while we still own this order.
    # Bound the work per transaction. On exhaustion the job remains due.
    radius = int(os.getenv("RADIUS_METERS", "5000"))
    for _ in range(8):
        if await one(conn, RESERVE, (radius, restaurant_id, oid, oid, oid)):
            return


# Only orders with no offer history can share a nearest-slot search. A
# previous rejection, expired offer or assignment needs per-order recovery.
# Lock the oldest due job first so a constant stream of new orders cannot
# starve a due expiry. Other workers skip locked orders and rider slots.
FIRST_OFFERS = f"""
    WITH head AS MATERIALIZED (
        SELECT o.id,o.restaurant_id
        FROM jobs j JOIN orders o ON o.id=j.order_id
        WHERE j.due_at<=statement_timestamp() AND o.status='READY'
        ORDER BY CASE WHEN j.last_result='NO_RIDER_AVAILABLE'
                      THEN o.ready_at ELSE j.due_at END,
                 j.due_at,j.order_id LIMIT 1 FOR UPDATE OF o,j SKIP LOCKED
    ), waiting AS MATERIALIZED (
        SELECT o.id,o.ready_at
        FROM head h JOIN orders o ON o.restaurant_id=h.restaurant_id
        JOIN jobs j ON j.order_id=o.id
        WHERE j.due_at<=statement_timestamp() AND o.status='READY' AND o.rider_id IS NULL
          AND (j.last_result IS NULL OR j.last_result='NO_RIDER_AVAILABLE')
          AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=h.id)
          AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=o.id)
        ORDER BY o.ready_at,o.id LIMIT %s FOR UPDATE OF o,j SKIP LOCKED
    ), {NEARBY.format(restaurant="(SELECT restaurant_id FROM head)")},
    slots AS MATERIALIZED (
        SELECT s.rider_id,s.slot,p.meters
        FROM nearby p JOIN rider_slots s ON s.rider_id=p.rider_id
        WHERE {FREE_SLOT}
        ORDER BY p.meters,s.rider_id,s.slot
        LIMIT (SELECT count(*) FROM waiting) FOR UPDATE OF s SKIP LOCKED
    ), pairs AS MATERIALIZED (
        SELECT w.id,s.rider_id,s.slot FROM
        (SELECT id,row_number() OVER (ORDER BY ready_at,id) AS n FROM waiting) w
        LEFT JOIN
        (SELECT rider_id,slot,row_number() OVER (ORDER BY meters,rider_id,slot) AS n FROM slots) s
        USING(n)
    ), reserved AS (
        INSERT INTO offers(order_id,rider_id,slot)
        SELECT id,rider_id,slot FROM pairs WHERE rider_id IS NOT NULL
        ON CONFLICT DO NOTHING RETURNING order_id,rider_id,expires_at
    ), updated AS (
        UPDATE jobs j SET
            due_at=COALESCE(r.expires_at,clock_timestamp()+interval '1 second'),
            last_result=CASE WHEN r.rider_id IS NULL THEN 'NO_RIDER_AVAILABLE' ELSE 'OFFERED' END
        FROM pairs p LEFT JOIN reserved r ON r.order_id=p.id
        WHERE j.order_id=p.id AND (p.rider_id IS NULL OR r.order_id IS NOT NULL)
        RETURNING CASE WHEN r.rider_id IS NOT NULL
                       THEN pg_notify('tomato_offers',r.rider_id::text) END
    )
    SELECT EXISTS (SELECT 1 FROM head) AS due, (SELECT count(*) FROM updated) AS processed
"""


async def dispatch_wave(pool):
    """Reserve first offers at one restaurant with a single worker round trip."""
    width = min(4, max(1, pool.max_size - 1))
    radius = int(os.getenv("RADIUS_METERS", "5000"))
    async with single_statement(pool) as conn:
        result = await one(conn, FIRST_OFFERS, (width, radius))
    if result["processed"] or not result["due"]:
        return result["processed"]
    # The head needs recovery, or every candidate lost a slot race. Re-read
    # under a fresh snapshot. A partial conflict stays due for the next wave.
    return int(await dispatch_one(pool))


async def consume(pool, wake=None):
    """Wake on a committed READY job, and poll for expirations or missed signals."""
    while True:
        try:
            if wake is not None:
                wake.clear()
            if not await dispatch_wave(pool):
                if wake is None:
                    await asyncio.sleep(0.25)
                else:
                    try:
                        await asyncio.wait_for(wake.wait(), timeout=0.25)
                    except TimeoutError:
                        pass
        except (Error, TimeoutError):
            log.exception("Database unavailable during dispatch, retrying")
            await asyncio.sleep(1)


async def standalone():
    async with make_pool() as pool:
        await initialize(pool)
        await consume(pool)


if __name__ == "__main__":
    asyncio.run(standalone())
