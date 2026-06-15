import logging
from collections import defaultdict
from typing import Any

from fastapi import FastAPI, HTTPException, Request

from app.logging_conf import setup_logging

setup_logging()
logger = logging.getLogger("webhook_sink")

app = FastAPI(title="Webhook sink (demo)")

_flaky_calls: dict[str, int] = defaultdict(int)


@app.post("/webhook")
async def receive(request: Request) -> dict[str, str]:
    body: Any = await request.json()
    logger.info("event=webhook_received body=%s", body)
    return {"status": "received"}


@app.post("/webhook/flaky")
async def flaky(request: Request) -> dict[str, str]:
    body: Any = await request.json()
    payment_id = str(body.get("payment_id", "unknown"))
    _flaky_calls[payment_id] += 1
    attempt = _flaky_calls[payment_id]
    if attempt < 3:
        logger.warning("event=flaky_rejected payment_id=%s attempt=%d", payment_id, attempt)
        raise HTTPException(status_code=500, detail="flaky failure (intentional)")
    logger.info("event=flaky_accepted payment_id=%s attempt=%d", payment_id, attempt)
    return {"status": "received"}
