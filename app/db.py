import asyncio
import os
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

from dotenv import load_dotenv
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

load_dotenv()


def enabled(key: str, default="false") -> bool:
    return os.getenv(key, default).lower() in {"1", "true", "yes"}


def make_pool(*, min_size=1, max_size=12, autocommit=False):
    return AsyncConnectionPool(
        os.environ["DATABASE_URL"],
        open=False,
        min_size=min_size,
        max_size=max_size,
        kwargs={"row_factory": dict_row, "autocommit": autocommit},
    )


@asynccontextmanager
async def single_statement(pool):
    """Skip BEGIN and COMMIT round trips for a single atomic SQL statement."""
    async with pool.connection() as conn:
        await conn.set_autocommit(True)
        try:
            yield conn
        finally:
            await conn.set_autocommit(False)


async def warm_postgis(pool):
    """Load PostGIS and the geography distance routines once per startup connection."""
    await pool.wait()
    async with AsyncExitStack() as stack:
        # Hold each connection so the pool cannot give us the same session twice.
        connections = [
            await stack.enter_async_context(pool.connection()) for _ in range(pool.min_size)
        ]
        sql = """
            WITH points AS (
                SELECT ST_Point(0,0,4326)::geography AS a, ST_Point(0.001,0,4326)::geography AS b
            ) SELECT ST_DWithin(a,b,5000), ST_Distance(a,b) FROM points
        """
        await asyncio.gather(*(conn.execute(sql) for conn in connections))


async def initialize(pool):
    async with pool.connection() as conn:
        await conn.execute("SELECT pg_advisory_xact_lock(9481009)")
        # Bind each schema to one mode, including for a separately deployed worker.
        await conn.execute(
            """CREATE TABLE IF NOT EXISTS deployment_mode (
                singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                evaluation boolean NOT NULL
            )"""
        )
        evaluation = enabled("ENABLE_EVAL")
        await conn.execute(
            "INSERT INTO deployment_mode(evaluation) VALUES(%s) ON CONFLICT DO NOTHING",
            (evaluation,),
        )
        mode = await one(conn, "SELECT evaluation FROM deployment_mode")
        if mode["evaluation"] != evaluation:
            raise RuntimeError("Use separate databases for evaluation and production")
        await conn.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf8"))


async def one(conn, sql, args=()):
    return await (await conn.execute(sql, args)).fetchone()


async def many(conn, sql, args=()):
    return await (await conn.execute(sql, args)).fetchall()
