"""Opt-in recovery for a stopped synthetic benchmark before the first pickup."""

import logging
from datetime import datetime

from .db import enabled, many

log = logging.getLogger("tomato.evaluation")


async def cancel_interrupted_benchmark(conn, start):
    """Only match one aged, incomplete scripts.benchmark run in an evaluation DB."""
    if not start or not enabled("ENABLE_EVAL"):
        return
    timestamp = datetime.fromisoformat(start)
    if timestamp.tzinfo is None:
        raise ValueError("Use a timestamp including the UTC offset")
    # Identify the simulator by its restaurant, drop-off, price, key format and
    # two-minute window. Decline ambiguous matches and runs already delivering.
    rows = await many(
        conn,
        """
        SELECT o.id,o.restaurant_id,o.status,split_part(o.idem,'-',1) AS run,
               split_part(o.idem,'-',2)::int AS seq
        FROM orders o JOIN actors a ON a.id=o.restaurant_id
        WHERE o.created_at BETWEEN %s AND %s + interval '120 seconds'
          AND %s < now() - interval '3 minutes'
          AND o.idem ~ '^[0-9a-f]{32}-[0-9]{1,3}$' AND o.total=250 AND o.items='[]'
          AND ST_DWithin(a.home,ST_Point(72.878,19.073,4326)::geography,1)
          AND ST_DWithin(o.destination,ST_Point(72.884,19.082,4326)::geography,1)
        ORDER BY o.id FOR UPDATE OF o
        """,
        (timestamp, timestamp, timestamp),
    )
    sequences = {row["seq"] for row in rows}
    if (
        not 100 <= len(rows) < 300
        or len({(row["restaurant_id"], row["run"]) for row in rows}) != 1
        or not set(range(10)).issubset(sequences)
        or len(sequences) != len(rows)
        or any(row["status"] not in {"PLACED", "ACCEPTED", "READY", "CANCELLED"} for row in rows)
    ):
        log.warning("Benchmark recovery skipped. No unique incomplete run matched.")
        return
    # A stopped client may already have cancelled most of its orders. Use
    # them to identify the run without changing their original audit times.
    ids = [row["id"] for row in rows if row["status"] != "CANCELLED"]
    if not ids:
        log.warning("Benchmark recovery found no remaining unfinished orders.")
        return
    await conn.execute(
        "UPDATE orders SET status='CANCELLED',finished_at=clock_timestamp() WHERE id=ANY(%s)",
        (ids,),
    )
    await conn.execute(
        """UPDATE offers SET state='CANCELLED'
           WHERE order_id=ANY(%s) AND state IN ('OPEN','ASSIGNED')""",
        (ids,),
    )
    jobs = await conn.execute("DELETE FROM jobs WHERE order_id=ANY(%s)", (ids,))
    log.warning(
        "Benchmark recovery cancelled %d synthetic orders and removed %d jobs.",
        len(ids),
        jobs.rowcount,
    )
