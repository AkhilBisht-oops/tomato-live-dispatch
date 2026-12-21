import os
from pathlib import Path

from dotenv import load_dotenv
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

load_dotenv()


def enabled(key: str, default="false") -> bool:
    return os.getenv(key, default).lower() in {"1", "true", "yes"}


def make_pool():
    return AsyncConnectionPool(
        os.environ["DATABASE_URL"],
        open=False,
        min_size=1,
        max_size=12,
        kwargs={"row_factory": dict_row, "prepare_threshold": None},
    )


async def initialize(pool):
    async with pool.connection() as conn:
        await conn.execute("SELECT pg_advisory_xact_lock(9481009)")
        await conn.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf8"))


async def one(conn, sql, args=()):
    return await (await conn.execute(sql, args)).fetchone()


async def many(conn, sql, args=()):
    return await (await conn.execute(sql, args)).fetchall()
