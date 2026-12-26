import asyncio
import logging
import os
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException

from . import auth, dispatch, operations, orders, payments, riders, support, tracking
from .db import enabled, initialize, make_pool, warm_postgis
from .evaluation import cancel_interrupted_benchmark
from .feeds import Feed, inboxes, positions


@asynccontextmanager
async def lifespan(app: FastAPI):
    if len(os.environ.get("JWT_SECRET", "")) < 32:
        raise RuntimeError("Set JWT_SECRET to at least 32 random characters")
    if os.getenv("WEBHOOK_SECRET", "") in ("", "replace-me"):
        raise RuntimeError("Set WEBHOOK_SECRET")
    if int(os.getenv("RADIUS_METERS", "5000")) <= 0:
        raise RuntimeError("RADIUS_METERS must be positive")
    # Pickup and delivery bursts cannot consume the connections used to
    # queue READY orders, reserve slots or accept a time-limited offer.
    # Combined maximum remains 12 connections plus the shared LISTEN socket.
    async with (
        make_pool(min_size=5, max_size=5) as pool,
        make_pool(min_size=4, max_size=4) as dispatch_pool,
        make_pool(min_size=3, max_size=3, autocommit=True) as feeds,
    ):
        await initialize(pool)
        await asyncio.gather(*(warm_postgis(p) for p in (pool, dispatch_pool, feeds)))
        recovery = os.getenv("EVAL_CANCEL_BENCHMARK_AT")
        if recovery and enabled("ENABLE_EVAL"):
            async with pool.connection() as conn:
                await cancel_interrupted_benchmark(conn, recovery)
        app.state.pool = pool
        app.state.dispatch_pool = dispatch_pool
        app.state.feeds = feeds
        app.state.assignment_times = riders.AssignmentTimes()
        app.state.verified_tokens = OrderedDict()
        app.state.updates = tracking.Updates()
        app.state.inboxes = Feed(feeds, inboxes)
        app.state.positions = Feed(feeds, positions)
        tasks = [
            asyncio.create_task(app.state.updates.listen(), name="tracking"),
            asyncio.create_task(app.state.inboxes.run(), name="inboxes"),
            asyncio.create_task(app.state.positions.run(), name="positions"),
        ]
        if enabled("RUN_WORKER", "true"):
            tasks.append(
                asyncio.create_task(
                    dispatch.consume(dispatch_pool, app.state.updates.dispatch_ready),
                    name="dispatch",
                )
            )
        app.state.tasks = tasks
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(
    title="Tomato Live Dispatch",
    version="1.0.0",
    lifespan=lifespan,
    description="Use evaluation actors for demo JWTs. Pay before restaurant acceptance. "
    "Track an order with a streaming HTTP client.",
)
for module in (riders, orders, payments, auth, tracking, support, operations):
    app.include_router(module.router)

app.mount("/track", StaticFiles(directory=Path(__file__).with_name("static"), html=True))


def error(code, message, headers=None):
    return JSONResponse(
        {"error": {"code": code, "message": message}}, status_code=code, headers=headers
    )


@app.exception_handler(RequestValidationError)
async def invalid(request, exc):
    fields = [f"{'.'.join(map(str, e['loc']))} {e['msg']}" for e in exc.errors()]
    return error(422, ", ".join(fields))


@app.exception_handler(HTTPException)
async def http_error(request, exc):
    return error(exc.status_code, exc.detail, exc.headers)


@app.exception_handler(Exception)
async def unexpected(request, exc):
    logging.getLogger(__name__).error("Unexpected API error", exc_info=exc)
    return error(500, "Internal server error")


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/docs")


@app.get("/health", tags=["Operations"])
async def health(request: Request):
    tasks = request.app.state.tasks
    if any(task.done() for task in tasks):
        raise HTTPException(503, "Background task stopped")
    state = request.app.state
    for pool in (state.pool, state.dispatch_pool, state.feeds):
        async with pool.connection() as conn:
            await conn.execute("SELECT 1")
    return {"status": "ok", "tasks": [t.get_name() for t in tasks]}
