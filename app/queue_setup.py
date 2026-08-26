import os
import aio_pika
from dotenv import load_dotenv

load_dotenv()

RABBITMQ_URL = os.getenv("RABBITMQ_URL")

TASKS_EXCHANGE = "tasks_exchange"
TASKS_QUEUE = "tasks_queue"
DLX_EXCHANGE = "dlx_exchange"
DEAD_LETTER_QUEUE = "dead_letter_queue"

ROUTING_KEY_TASK = "task"
ROUTING_KEY_DEAD = "dead"

# One queue per backoff stage, each with a fixed queue-level TTL.
# Because every message in a queue shares the same TTL, they always
# expire in arrival order — no head-of-line blocking.
RETRY_STAGES = [
    {"queue": "retry_queue_5s", "ttl_ms": 5000},
    {"queue": "retry_queue_30s", "ttl_ms": 30000},
    {"queue": "retry_queue_120s", "ttl_ms": 120000},
]


async def get_connection():
    return await aio_pika.connect_robust(RABBITMQ_URL)


async def setup_topology(channel: aio_pika.Channel):
    tasks_exchange = await channel.declare_exchange(TASKS_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)
    dlx_exchange = await channel.declare_exchange(DLX_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)

    tasks_queue = await channel.declare_queue(
        TASKS_QUEUE, durable=True, arguments={"x-max-priority": 10}
    )
    await tasks_queue.bind(tasks_exchange, routing_key=ROUTING_KEY_TASK)

    retry_exchanges = {}
    for stage in RETRY_STAGES:
        retry_exchange = await channel.declare_exchange(
            f"{stage['queue']}_exchange", aio_pika.ExchangeType.DIRECT, durable=True
        )
        retry_queue = await channel.declare_queue(
            stage["queue"],
            durable=True,
            arguments={
                "x-message-ttl": stage["ttl_ms"],           # queue-level TTL, same for every message here
                "x-dead-letter-exchange": TASKS_EXCHANGE,
                "x-dead-letter-routing-key": ROUTING_KEY_TASK,
            },
        )
        await retry_queue.bind(retry_exchange, routing_key="retry")
        retry_exchanges[stage["ttl_ms"]] = retry_exchange

    dead_letter_queue = await channel.declare_queue(DEAD_LETTER_QUEUE, durable=True)
    await dead_letter_queue.bind(dlx_exchange, routing_key=ROUTING_KEY_DEAD)

    return tasks_exchange, retry_exchanges, dlx_exchange