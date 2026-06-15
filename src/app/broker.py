from faststream.rabbit import (
    Channel,
    ExchangeType,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
)

from app.settings import get_settings

ROUTING_KEY = "payments.new"

PAYMENTS_EXCHANGE = RabbitExchange("payments", type=ExchangeType.DIRECT, durable=True)
PAYMENTS_DLX = RabbitExchange("payments.dlx", type=ExchangeType.DIRECT, durable=True)

PAYMENTS_QUEUE = RabbitQueue(
    "payments.new",
    durable=True,
    routing_key=ROUTING_KEY,
    arguments={
        "x-dead-letter-exchange": PAYMENTS_DLX.name,
        "x-dead-letter-routing-key": ROUTING_KEY,
    },
)

PAYMENTS_DLQ = RabbitQueue("payments.new.dlq", durable=True)


def retry_queue_name(retry_number: int) -> str:
    return f"payments.new.retry.{retry_number}"


def retry_queues() -> list[RabbitQueue]:
    return [
        RabbitQueue(
            retry_queue_name(i),
            durable=True,
            arguments={
                "x-message-ttl": delay_seconds * 1000,
                "x-dead-letter-exchange": PAYMENTS_EXCHANGE.name,
                "x-dead-letter-routing-key": ROUTING_KEY,
            },
        )
        for i, delay_seconds in enumerate(get_settings().retry_delays_seconds, start=1)
    ]


def build_broker() -> RabbitBroker:
    return RabbitBroker(
        get_settings().rabbitmq_url,
        graceful_timeout=12.0,
        default_channel=Channel(
            prefetch_count=10,
            publisher_confirms=True,
            on_return_raises=True,
        ),
    )


async def declare_topology(broker: RabbitBroker) -> None:
    exchange = await broker.declare_exchange(PAYMENTS_EXCHANGE)
    dlx = await broker.declare_exchange(PAYMENTS_DLX)

    queue = await broker.declare_queue(PAYMENTS_QUEUE)
    await queue.bind(exchange, routing_key=ROUTING_KEY)

    dlq = await broker.declare_queue(PAYMENTS_DLQ)
    await dlq.bind(dlx, routing_key=ROUTING_KEY)

    for retry_queue in retry_queues():
        await broker.declare_queue(retry_queue)
