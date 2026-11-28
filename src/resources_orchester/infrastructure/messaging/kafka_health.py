"""
Kafka availability for the dependency monitor:

* ``ping_kafka``: the availability check (startup and background re-checks);
* ``report_connection_errors``: lets a long-running client (the Kafka listener) tell the monitor
  at once that it lost the broker, instead of waiting for the next scheduled check.
"""
import contextvars
import logging
from contextvars import ContextVar
from typing import Callable, Optional

from aiokafka.client import AIOKafkaClient

from resources_orchester.infrastructure.bootstrap.settings import KafkaSettings

# aiokafka handles connection errors internally (it never raises them to the caller) and logs them at
# ERROR level. Both features read those records; ContextVars limit them to the tasks that asked for it
# (tasks inherit the context of the task that created them, so aiokafka's internal tasks are included):
# * while a check runs its records are dropped: a failure is an expected answer ("not available"),
#   already reported by the monitor;
# * in a context with ``report_connection_errors`` every ERROR record calls the callback.
_checking: ContextVar[bool] = ContextVar("kafka_availability_check", default=False)
_on_connection_error: ContextVar[Optional[Callable[[], None]]] = ContextVar("kafka_on_connection_error", default=None)
_AIOKAFKA_LOGGERS = ("aiokafka", "aiokafka.conn")


class _AiokafkaRecords(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if _checking.get():
            return False
        callback = _on_connection_error.get()
        if callback is not None and record.levelno >= logging.ERROR:
            callback()
        return True


_filter = _AiokafkaRecords()
for _name in _AIOKAFKA_LOGGERS:
    logging.getLogger(_name).addFilter(_filter)    # idempotent: a logger keeps one copy of a filter


def report_connection_errors(callback: Callable[[], None]) -> contextvars.Context:
    """
    A copy of the current context in which aiokafka connection errors call ``callback``.
    Run a task in it: ``asyncio.create_task(coro, context=report_connection_errors(callback))``.
    """
    context = contextvars.copy_context()
    context.run(_on_connection_error.set, callback)
    return context


async def ping_kafka(settings: KafkaSettings, timeout_seconds: float) -> None:
    """
    Bootstraps a short-lived client against ``bootstrap_servers`` (connect + metadata request).
    Raises if no broker answers. ``timeout_seconds`` bounds every connection attempt, so a
    blackholed address does not hang the caller for ``request_timeout_ms``.
    """
    token = _checking.set(True)
    client = AIOKafkaClient(bootstrap_servers=settings.bootstrap_servers,
                            request_timeout_ms=max(1, int(timeout_seconds * 1000)))
    try:
        await client.bootstrap()
    finally:
        await client.close()
        _checking.reset(token)
