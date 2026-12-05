import asyncio
import contextlib
import functools
import logging

from fastapi import FastAPI

from resources_orchester.infrastructure.bootstrap.dependencies import build_apply_resource_update_factory
from resources_orchester.infrastructure.bootstrap.dependency_monitor import KAFKA, POSTGRES, DependencyMonitor, DependencyStatus
from resources_orchester.infrastructure.bootstrap.settings import Settings
from resources_orchester.infrastructure.messaging.kafka_health import ping_kafka, report_connection_errors
from resources_orchester.infrastructure.messaging.kafka_workers.kafka_consumer_update import KafkaUpdateConsumerService
from resources_orchester.infrastructure.messaging.kafka_workers.kafka_producer import WorkerKafkaProducer
from resources_orchester.infrastructure.messaging.outbox_relay import OutboxRelay
from resources_orchester.infrastructure.persistence.embeddings.embedding_factory import build_embedding_client
from resources_orchester.infrastructure.persistence.postgre_database import DatabaseManager

logger = logging.getLogger(__name__)


def _log_unexpected_exit(task: asyncio.Task) -> None:
    if not task.cancelled() and task.exception() is not None:
        logger.error("Background task %s stopped unexpectedly", task.get_name(), exc_info=task.exception())


async def _stop(task: asyncio.Task) -> None:
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await task


async def _run_kafka_listener_while_broker_is_reachable(consumer: KafkaUpdateConsumerService, monitor: DependencyMonitor,
                                                        settings: Settings) -> None:
    """
    The Kafka listener (update consumer) only runs while the broker is reachable:

    * broker not reachable (at startup or later): the listener is deactivated (one warning, no
      connection retries filling the log) until the dependency monitor sees the broker again;
    * broker reachable: the listener is activated; if the broker is lost it is deactivated again
      (its connection errors trigger an immediate re-check, so this takes milliseconds).
    """
    bootstrap_servers = settings.kafka.bootstrap_servers
    while True:
        if not monitor.is_available(KAFKA):
            logger.warning("Kafka listener DEACTIVATED: broker %s not reachable. It is activated automatically when "
                           "the broker becomes reachable (checked every %.0fs)",
                           bootstrap_servers, settings.health.recheck_interval_seconds)
            await monitor.wait_until_available(KAFKA)

        logger.info("Kafka listener ACTIVATED on %s", bootstrap_servers)
        # connection errors of the listener trigger an immediate re-check: if the broker is really
        # gone the listener is deactivated at once, not at the next scheduled check
        listener = asyncio.create_task(consumer.run(), name="kafka-listener",
                                       context=report_connection_errors(monitor.request_check))
        broker_lost = asyncio.create_task(monitor.wait_until_unavailable(KAFKA), name="kafka-listener-watch")
        try:
            await asyncio.wait({listener, broker_lost}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            await _stop(broker_lost)
            await _stop(listener)
        if listener.done() and not listener.cancelled() and listener.exception() is not None:
            # the listener crashed with the broker still reachable: log it and try again after a pause
            logger.error("Kafka listener stopped unexpectedly", exc_info=listener.exception())
            await asyncio.sleep(settings.kafka.consumer_retry_backoff_seconds)


def _kafka_available_flag(app: FastAPI):
    """
    Keeps the server-wide flag ``app.state.kafka_available`` ("is the Kafka broker available?") equal to
    the Kafka status of the dependency monitor: it is updated by the monitor on every Kafka check, so it
    is False from startup until a check reaches the broker and whenever the broker is lost afterwards.
    """
    def update(status: DependencyStatus) -> None:
        if status.name == KAFKA:
            app.state.kafka_available = status.available
    return update


def _log_startup_status(monitor: DependencyMonitor) -> None:
    for status in monitor.snapshot().values():
        if status.available:
            logger.info("Startup check: %s is available", status.name)
        else:
            logger.warning("Startup check: %s is NOT available (%s)", status.name, status.detail)
    if not monitor.is_available(POSTGRES):
        logger.warning("DEGRADED MODE: endpoints that need PostgreSQL answer 503 and the outbox relay and the "
                       "Kafka consumer wait for it; it is re-checked in background and used as soon as it is back")
    if not monitor.is_available(KAFKA):
        logger.warning("DEGRADED MODE: Kafka is down; resources are still created and their events wait in the "
                       "outbox until it is back (the producer connects on the first publish); the message of every "
                       "resource created meanwhile is written to the pending-messages folder; the Kafka listener "
                       "is deactivated until the broker is reachable")


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Creates the application-scoped resources ONCE, exposes them through ``app.state`` for the
    providers in bootstrap/dependencies.py, and releases them on shutdown.

    PostgreSQL and Kafka are checked at startup (bounded by HEALTH_CHECK_TIMEOUT_SECONDS) and then
    periodically by the dependency monitor. Neither is required to start: what is missing runs in
    degraded mode (see bootstrap/dependency_monitor.py) and is picked up again when it comes back.
    The Kafka listener only runs while the broker is reachable.
    """
    settings: Settings = app.state.settings

    database = DatabaseManager(settings.database)
    producer = WorkerKafkaProducer(settings.kafka)
    monitor = DependencyMonitor(
        probes={POSTGRES: database.ping,
                KAFKA: functools.partial(ping_kafka, settings.kafka, settings.health.check_timeout_seconds)},
        timeout_seconds=settings.health.check_timeout_seconds,
        interval_seconds=settings.health.recheck_interval_seconds,
        on_status=_kafka_available_flag(app),
    )
    relay = OutboxRelay(database, producer, settings.kafka,
                        database_available=functools.partial(monitor.is_available, POSTGRES),
                        on_cycle_failure=monitor.request_check)
    consumer = KafkaUpdateConsumerService(settings.kafka, build_apply_resource_update_factory(database),
                                          wait_until_database_available=functools.partial(monitor.wait_until_available, POSTGRES))
    embedding_client = build_embedding_client(settings.embedding)
    logger.info("Embedding model: %s", embedding_client.model_name)
    if settings.embedding.provider == "voyage" and settings.embedding.api_key is None:
        logger.warning("EMBEDDING_API_KEY is not set: registering and similarity search of accesses will answer 503")

    await monitor.check_all()
    _log_startup_status(monitor)
    if monitor.is_available(KAFKA):
        await producer.start()   # otherwise it connects lazily on the first publish (no startup wait)

    monitor_task = asyncio.create_task(monitor.run(), name="dependency-monitor")
    relay_task = asyncio.create_task(relay.run(), name="outbox-relay")
    consumer_task = asyncio.create_task(_run_kafka_listener_while_broker_is_reachable(consumer, monitor, settings),
                                        name="kafka-update-consumer")
    for task in (monitor_task, relay_task, consumer_task):
        task.add_done_callback(_log_unexpected_exit)

    app.state.database = database
    app.state.dependency_monitor = monitor
    app.state.dependency_monitor_task = monitor_task
    app.state.kafka_producer = producer
    app.state.outbox_relay = relay
    app.state.outbox_relay_task = relay_task
    app.state.kafka_consumer_task = consumer_task
    app.state.embedding_client = embedding_client
    try:
        yield
    finally:
        # stop the tasks that use the producer / pool before closing them
        await _stop(consumer_task)
        await _stop(relay_task)
        await _stop(monitor_task)
        await producer.close()
        await embedding_client.close()
        await database.dispose()
        logger.info("Application resources released (consumer, outbox relay, dependency monitor and producer stopped, "
                    "embedding client closed, DB pool disposed)")
