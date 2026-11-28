"""
The Kafka listener only runs while the broker is reachable (bootstrap/lifespan.py), and the Kafka
availability check does not fill the log with aiokafka errors (messaging/kafka_health.py).
No Docker needed: the broker is either a closed local port or a fake.
"""
import asyncio
import logging
from typing import List

import pytest

from resources_orchester.infrastructure.bootstrap import lifespan as lifespan_module
from resources_orchester.infrastructure.bootstrap.dependency_monitor import KAFKA, DependencyMonitor
from resources_orchester.infrastructure.bootstrap.settings import HealthSettings, KafkaSettings
from resources_orchester.infrastructure.messaging import kafka_health
from resources_orchester.infrastructure.messaging.kafka_workers import kafka_consumer_update

from test.infraestructure.app_tester import build_test_app
from test.infraestructure.test_degraded_mode import _free_port, _unconfigured_database, _unreachable_kafka
from test.infraestructure.test_dependency_monitor import SwitchableProbe


class FakeListener:
    """Stands in for KafkaUpdateConsumerService: records each activation and deactivation."""

    def __init__(self):
        self.activations = 0
        self.deactivations = 0
        self.running = False

    async def run(self) -> None:
        self.activations += 1
        self.running = True
        try:
            await asyncio.Event().wait()
        finally:
            self.running = False
            self.deactivations += 1


async def _until(condition, timeout: float = 2.0) -> None:
    for _ in range(int(timeout / 0.01)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


def _settings():
    return build_test_app(health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60)).state.settings


@pytest.mark.asyncio
async def test_listener_is_deactivated_while_the_broker_is_unreachable_and_follows_its_availability():
    broker = SwitchableProbe(up=False)
    monitor = DependencyMonitor({KAFKA: broker}, timeout_seconds=0.5, interval_seconds=60)
    await monitor.check_all()
    listener = FakeListener()

    supervisor = asyncio.create_task(
        lifespan_module._run_kafka_listener_while_broker_is_reachable(listener, monitor, _settings()))  # type: ignore[arg-type]
    try:
        await asyncio.sleep(0.1)
        assert listener.activations == 0, "broker unreachable: the listener is not started"

        broker.up = True
        await monitor.check(KAFKA)
        await _until(lambda: listener.running)

        broker.up = False
        await monitor.check(KAFKA)
        await _until(lambda: not listener.running)
        assert listener.deactivations == 1

        broker.up = True
        await monitor.check(KAFKA)
        await _until(lambda: listener.running)
        assert listener.activations == 2, "re-activated without a restart"
    finally:
        supervisor.cancel()
        await asyncio.gather(supervisor, return_exceptions=True)
    assert not listener.running, "shutdown stops the listener"


@pytest.mark.asyncio
async def test_listener_connection_errors_trigger_an_immediate_recheck():
    """The broker is lost while the listener runs: aiokafka only logs it, so its ERROR records ask for a re-check."""
    checks: List[int] = []
    context = kafka_health.report_connection_errors(lambda: checks.append(1))

    async def listener_losing_the_broker() -> None:
        logging.getLogger("aiokafka").error('Unable connect to node with id 1: [Errno 111] Connection refused')
        logging.getLogger("aiokafka").info("not an error")

    await asyncio.create_task(listener_losing_the_broker(), context=context)
    logging.getLogger("aiokafka").error("an error outside the listener context")

    assert checks == [1]


@pytest.mark.asyncio
async def test_availability_check_does_not_log_aiokafka_errors(caplog):
    caplog.set_level(logging.DEBUG, logger="aiokafka")

    with pytest.raises(Exception):
        await kafka_health.ping_kafka(KafkaSettings(bootstrap_servers=f"127.0.0.1:{_free_port()}"), timeout_seconds=0.5)
    logging.getLogger("aiokafka").error("a real client error is still logged")

    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == ["a real client error is still logged"]


@pytest.mark.asyncio
async def test_server_without_broker_never_starts_the_listener_nor_logs_kafka_errors(monkeypatch, caplog):
    """What `fastapi run src/main.py` does with no broker: one warning, no consumer, no connection retries in the log."""
    consumers_created: List[object] = []
    real_consumer = kafka_consumer_update.AIOKafkaConsumer

    def counting_consumer(*args, **kwargs):
        consumers_created.append(1)
        return real_consumer(*args, **kwargs)

    monkeypatch.setattr(kafka_consumer_update, "AIOKafkaConsumer", counting_consumer)
    caplog.set_level(logging.INFO)
    app = build_test_app(database=_unconfigured_database(), kafka=_unreachable_kafka(),
                         health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=0.1))

    async with app.router.lifespan_context(app):
        await asyncio.sleep(1.0)          # ~10 background re-checks of the broker
        assert not app.state.kafka_consumer_task.done()

    assert consumers_created == []
    assert [r.getMessage() for r in caplog.records if r.name.startswith("aiokafka") and r.levelno >= logging.ERROR] == []
    assert sum("Kafka listener DEACTIVATED" in r.getMessage() for r in caplog.records) == 1
