import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app import db
from app.api.payments import router as payments_router
from app.broker import build_broker, declare_topology
from app.logging_conf import setup_logging
from app.outbox.relay import relay_loop
from app.settings import get_settings

RELAY_SHUTDOWN_TIMEOUT = 10.0


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    setup_logging()
    broker = build_broker()
    await broker.connect()
    try:
        await declare_topology(broker)
    except BaseException:
        await broker.stop()
        raise

    stop_event = asyncio.Event()
    relay_task = asyncio.create_task(
        relay_loop(db.session_factory, broker, get_settings(), stop_event)
    )
    try:
        yield
    finally:
        stop_event.set()
        try:
            await asyncio.wait_for(relay_task, timeout=RELAY_SHUTDOWN_TIMEOUT)
        except TimeoutError:
            relay_task.cancel()
            await asyncio.gather(relay_task, return_exceptions=True)
        await broker.stop()
        await db.engine.dispose()


app = FastAPI(title="Payment Service", lifespan=lifespan)
app.include_router(payments_router)


@app.get("/health", tags=["infra"])
async def health() -> dict[str, str]:
    return {"status": "ok"}
