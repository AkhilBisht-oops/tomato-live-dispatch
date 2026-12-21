"""Every test has its own PostgreSQL schema, even on a running demo database."""

import asyncio
import os
import sys
from uuid import uuid4

import httpx
import psycopg
import pytest_asyncio
from psycopg import sql
from psycopg.conninfo import make_conninfo

from app.main import app

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


@pytest_asyncio.fixture
async def client(monkeypatch):
    dsn = os.environ["DATABASE_URL"]
    name = "test_" + uuid4().hex
    schema = sql.Identifier(name)
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS postgis")
        await conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            monkeypatch.setenv(
                "DATABASE_URL", make_conninfo(dsn, options=f"-csearch_path={name},public")
            )
            monkeypatch.setenv("ENABLE_EVAL", "true")
            monkeypatch.setenv("RUN_WORKER", "false")
            monkeypatch.setenv("JWT_SECRET", uuid4().hex + uuid4().hex)
            monkeypatch.setenv("WEBHOOK_SECRET", "test-webhook-secret")
            monkeypatch.setenv("RADIUS_METERS", "5000")
            async with (
                app.router.lifespan_context(app),
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as api,
            ):
                yield api
        finally:
            await conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
