"""Cross-platform launcher for the API and the optional standalone worker."""

import argparse
import asyncio
import os
import sys
from uuid import uuid4

import uvicorn

from app.auth import token
from app.db import initialize, make_pool
from app.dispatch import standalone


async def admin():
    async with make_pool() as pool:
        await initialize(pool)
        async with pool.connection() as conn:
            actor = uuid4()
            await conn.execute(
                """
                INSERT INTO actors(id,role,home) VALUES(%s,'admin',ST_Point(0,0,4326)::geography)
                """,
                (actor,),
            )
    print(token(actor, "admin"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", nargs="?", default="api", choices=("api", "worker", "admin"))
    args = parser.parse_args()
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    if args.command == "api":
        config = uvicorn.Config(
            "app.main:app",
            host=os.getenv("HOST", "127.0.0.1"),
            port=int(os.getenv("PORT", "8000")),
            loop="asyncio",
        )
        asyncio.run(uvicorn.Server(config).serve())
    else:
        asyncio.run(standalone() if args.command == "worker" else admin())
