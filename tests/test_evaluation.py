from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from app.db import one
from app.evaluation import cancel_interrupted_benchmark
from app.main import app
from scripts.benchmark import ORIGIN


@pytest.mark.asyncio
async def test_recovery_is_limited_to_one_interrupted_benchmark(client, monkeypatch):
    group = (
        (
            await client.post(
                "/api/eval/actors",
                json={"restaurants": 1, "customers": 1, "riders": 1, "near": ORIGIN},
            )
        )
        .raise_for_status()
        .json()
    )
    shop = group["restaurants"][0]["id"]
    buyer = group["customers"][0]["id"]
    rider = group["riders"][0]["id"]
    run = uuid4().hex
    started = datetime.now(UTC) - timedelta(minutes=6)
    async with app.state.pool.connection() as conn:
        await conn.execute(
            """
            WITH sample AS (
                INSERT INTO orders(customer_id,restaurant_id,idem,fingerprint,total,items,
                                   destination,created_at,paid_at,status,ready_at)
                SELECT %s,%s,%s||'-'||i,'test',250,'[]',ST_Point(72.884,19.082,4326)::geography,
                    %s + interval '4 seconds',now(),'READY',now()
                FROM generate_series(0,140) AS i RETURNING id
            ) INSERT INTO jobs(order_id) SELECT id FROM sample
        """,
            (buyer, shop, run, started),
        )
        await conn.execute(
            "INSERT INTO offers(order_id,rider_id,slot) SELECT order_id,%s,1 FROM jobs LIMIT 1",
            (rider,),
        )
        await conn.execute("UPDATE orders SET idem='other-order' WHERE idem=%s", (f"{run}-140",))
        monkeypatch.setenv("ENABLE_EVAL", "false")
        await cancel_interrupted_benchmark(conn, started.isoformat())
        monkeypatch.setenv("ENABLE_EVAL", "true")
        await cancel_interrupted_benchmark(conn, (started + timedelta(minutes=3)).isoformat())
        await conn.execute(
            "UPDATE orders SET idem=%s WHERE idem=%s", (f"{uuid4().hex}-139", f"{run}-139")
        )
        await cancel_interrupted_benchmark(conn, started.isoformat())
        assert (await one(conn, "SELECT count(*) AS n FROM jobs"))["n"] == 141
        await conn.execute("UPDATE orders SET idem=%s WHERE idem LIKE '%%-139'", (f"{run}-139",))
        # Simulate a client that cancelled some requests before losing the connection.
        await conn.execute(
            """
            UPDATE orders SET status='CANCELLED',finished_at=created_at
            WHERE idem=ANY(%s) AND id NOT IN (SELECT order_id FROM offers)
            """,
            ([f"{run}-1", f"{run}-2"],),
        )
        await conn.execute(
            "DELETE FROM jobs WHERE order_id IN (SELECT id FROM orders WHERE status='CANCELLED')"
        )
        await cancel_interrupted_benchmark(conn, started.isoformat())
        await cancel_interrupted_benchmark(conn, started.isoformat())
        assert await one(
            conn, "SELECT 1 FROM orders WHERE status='CANCELLED' AND finished_at=created_at"
        )
        assert (await one(conn, "SELECT count(*) AS n FROM orders WHERE status='CANCELLED'"))[
            "n"
        ] == 140
        assert (await one(conn, "SELECT count(*) AS n FROM jobs"))["n"] == 1
        assert (await one(conn, "SELECT status FROM orders WHERE idem='other-order'"))[
            "status"
        ] == "READY"
        assert (await one(conn, "SELECT state FROM offers"))["state"] == "CANCELLED"
