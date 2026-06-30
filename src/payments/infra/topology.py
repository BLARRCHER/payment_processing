"""Топология RabbitMQ: основная очередь, retry-лестница и DLQ — без плагинов.

Идея retry без delayed-message-плагина:
  * retry-очереди объявляются с ``x-message-ttl`` (задержка уровня) и
    ``x-dead-letter-routing-key="payments.new"`` через DEFAULT-exchange (""), куда
    сообщение «возвращается» по истечении TTL → снова попадает в payments.new.
  * consumer при технической ошибке сам публикует копию в нужную retry-очередь
    (или в DLQ) по имени через default-exchange — никаких ручных binding'ов.

Маршрут: payments.new ──(тех. ошибка, attempt<N)──> payments.retry.k ──(TTL)──> payments.new
         payments.new ──(тех. ошибка, attempt>=N)─> payments.dlq
"""

from __future__ import annotations

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from payments.config import Settings

# Имена exchange/очередей
PAYMENTS_EXCHANGE_NAME = "payments"
MAIN_QUEUE_NAME = "payments.new"
MAIN_ROUTING_KEY = "new"
DLQ_NAME = "payments.dlq"
RETRY_QUEUE_PREFIX = "payments.retry."

# Заголовок-счётчик попыток обработки (включая текущую)
ATTEMPT_HEADER = "x-attempts"
REASON_HEADER = "x-failure-reason"

# Декларативные объекты (используются и subscriber'ом, и при явном declare)
PAYMENTS_EXCHANGE = RabbitExchange(
    PAYMENTS_EXCHANGE_NAME, type=ExchangeType.DIRECT, durable=True
)
MAIN_QUEUE = RabbitQueue(MAIN_QUEUE_NAME, durable=True, routing_key=MAIN_ROUTING_KEY)
DLQ_QUEUE = RabbitQueue(DLQ_NAME, durable=True)


def retry_queue_name(level: int) -> str:
    """level — порядковый номер retry-уровня, начиная с 1."""
    return f"{RETRY_QUEUE_PREFIX}{level}"


def build_retry_queues(settings: Settings) -> list[RabbitQueue]:
    """Очередь на каждый TTL-уровень. Кол-во = max_attempts - 1."""
    queues: list[RabbitQueue] = []
    for idx, ttl_ms in enumerate(settings.retry_ttls_ms, start=1):
        queues.append(
            RabbitQueue(
                retry_queue_name(idx),
                durable=True,
                arguments={
                    "x-message-ttl": ttl_ms,
                    # По истечении TTL вернуть сообщение в основную очередь через default-exchange.
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": MAIN_QUEUE_NAME,
                },
            )
        )
    return queues


async def declare_topology(broker: RabbitBroker, settings: Settings) -> None:
    """Идемпотентно объявить всю топологию при старте consumer-процесса."""
    await broker.declare_exchange(PAYMENTS_EXCHANGE)
    await broker.declare_queue(MAIN_QUEUE)
    for queue in build_retry_queues(settings):
        await broker.declare_queue(queue)
    await broker.declare_queue(DLQ_QUEUE)
