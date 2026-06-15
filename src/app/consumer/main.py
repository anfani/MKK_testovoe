import httpx
from faststream import AckPolicy, FastStream
from faststream.rabbit.annotations import RabbitMessage

from app import db
from app.broker import PAYMENTS_EXCHANGE, PAYMENTS_QUEUE, build_broker, declare_topology
from app.consumer import handlers
from app.consumer.webhooks import WebhookSender
from app.logging_conf import setup_logging
from app.schemas import PaymentCreatedEvent
from app.services.gateway import GatewayEmulator
from app.settings import get_settings

setup_logging()

settings = get_settings()
broker = build_broker()
app = FastStream(broker)

http_client = httpx.AsyncClient(
    timeout=httpx.Timeout(settings.webhook_timeout_seconds, connect=2.0),
    follow_redirects=False,
)
gateway = GatewayEmulator(
    success_rate=settings.gateway_success_rate,
    delay_range=(settings.gateway_min_delay_seconds, settings.gateway_max_delay_seconds),
)
webhook_sender = WebhookSender(http_client)


@app.on_startup
async def startup() -> None:
    await broker.connect()
    await declare_topology(broker)


@app.after_shutdown
async def shutdown() -> None:
    await http_client.aclose()
    await db.engine.dispose()


@broker.subscriber(PAYMENTS_QUEUE, PAYMENTS_EXCHANGE, ack_policy=AckPolicy.REJECT_ON_ERROR)
async def handle_payment_created(event: PaymentCreatedEvent, msg: RabbitMessage) -> None:
    await handlers.handle(
        event=event,
        msg=msg,
        broker=broker,
        session_factory=db.session_factory,
        gateway=gateway,
        webhooks=webhook_sender,
        settings=settings,
    )
