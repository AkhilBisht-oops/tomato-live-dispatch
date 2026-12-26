"""Group concurrent rider requests without delaying a lone rider or caching offers."""

import asyncio

from .db import many


class Feed:
    def __init__(self, pool, query):
        self.pool = pool
        self.query = query
        self.queue = asyncio.Queue(maxsize=512)

    async def submit(self, rider, point=None):
        result = asyncio.get_running_loop().create_future()
        await self.queue.put((rider, point, result))
        return await result

    async def run(self):
        # Drain only arrivals already waiting. Repeated pings for the same
        # rider must go into successive statements, in their arrival order.
        next_item = None
        while True:
            item = next_item or await self.queue.get()
            next_item = None
            batch = {}
            replies = {}
            while True:
                rider, point, reply = item
                if rider in batch:
                    next_item = item
                    break
                if reply.cancelled():
                    self.queue.task_done()
                else:
                    batch[rider] = point
                    replies[rider] = reply
                if len(batch) >= 64 or self.queue.empty():
                    break
                item = self.queue.get_nowait()
            if not batch:
                continue
            try:
                results = await self.query(self.pool, batch)
            except Exception as error:
                for reply in replies.values():
                    if not reply.done():
                        reply.set_exception(error)
            else:
                for rider, reply in replies.items():
                    if not reply.done():
                        reply.set_result(results.get(rider))
            finally:
                for _ in batch:
                    self.queue.task_done()


async def positions(pool, points):
    async with pool.connection() as conn:
        rows = await many(
            conn,
            """
            INSERT INTO positions(rider_id,point)
            SELECT rider, ST_SetSRID(ST_MakePoint(lng,lat),4326)::geography
            FROM unnest(%s::uuid[],%s::float8[],%s::float8[]) AS p(rider,lng,lat)
            JOIN actors a ON a.id=p.rider AND a.role='rider'
            ORDER BY rider
            ON CONFLICT(rider_id) DO UPDATE SET point=excluded.point, seen_at=clock_timestamp()
            RETURNING rider_id,seen_at
            """,
            (list(points), [p.lng for p in points.values()], [p.lat for p in points.values()]),
        )
    return {row["rider_id"]: row for row in rows}


async def inboxes(pool, riders):
    async with pool.connection() as conn:
        rows = await many(
            conn,
            """
            SELECT rider_id,id AS offer_id,order_id FROM offers
            WHERE rider_id=ANY(%s::uuid[]) AND state='OPEN' AND expires_at>clock_timestamp()
            ORDER BY created_at
            """,
            (list(riders),),
        )
    result = {rider: [] for rider in riders}
    for row in rows:
        result[row.pop("rider_id")].append(row)
    return result
