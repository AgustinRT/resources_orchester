"""
DependencyMonitor (bootstrap/dependency_monitor.py) with fake probes: no Docker needed.
"""
import asyncio
import logging

import pytest

from resources_orchester.infrastructure.bootstrap.dependency_monitor import DependencyMonitor


class SwitchableProbe:
    """Probe double: succeeds or fails depending on ``up``; counts its calls."""

    def __init__(self, up: bool, error: Exception = ConnectionRefusedError("connection refused")):
        self.up = up
        self.error = error
        self.calls = 0

    async def __call__(self) -> None:
        self.calls += 1
        if not self.up:
            raise self.error


def _monitor(timeout: float = 1.0, interval: float = 60.0, **probes) -> DependencyMonitor:
    return DependencyMonitor(probes=probes, timeout_seconds=timeout, interval_seconds=interval)


@pytest.mark.asyncio
async def test_nothing_is_available_before_the_first_check():
    monitor = _monitor(db=SwitchableProbe(up=True))

    assert not monitor.is_available("db")
    assert monitor.status("db").checked_at is None
    assert monitor.degraded


@pytest.mark.asyncio
async def test_check_all_records_every_status():
    monitor = _monitor(db=SwitchableProbe(up=True), broker=SwitchableProbe(up=False))

    statuses = await monitor.check_all()

    assert statuses["db"].available and statuses["db"].detail == "ok"
    assert not statuses["broker"].available
    assert statuses["broker"].detail == "ConnectionRefusedError: connection refused"
    assert monitor.degraded


@pytest.mark.asyncio
async def test_a_probe_that_hangs_is_bounded_by_the_timeout():
    async def hangs() -> None:
        await asyncio.sleep(60)

    monitor = _monitor(timeout=0.2, db=hangs)

    status = await asyncio.wait_for(monitor.check("db"), timeout=2)

    assert not status.available and status.detail == "timed out"


@pytest.mark.asyncio
async def test_error_details_are_one_short_line():
    monitor = _monitor(db=SwitchableProbe(up=False, error=RuntimeError("first line\nsecond line\n" + "x" * 1000)))

    detail = (await monitor.check("db")).detail

    assert detail == "RuntimeError: first line"


@pytest.mark.asyncio
async def test_error_details_do_not_repeat_the_error_name():
    """Some drivers (aiokafka) already start their message with the class name."""
    class KafkaConnectionError(Exception):
        pass

    monitor = _monitor(db=SwitchableProbe(up=False, error=KafkaConnectionError("KafkaConnectionError: Unable to bootstrap")))

    assert (await monitor.check("db")).detail == "KafkaConnectionError: Unable to bootstrap"


@pytest.mark.asyncio
async def test_status_changes_are_logged_once(caplog):
    probe = SwitchableProbe(up=True)
    monitor = _monitor(db=probe)
    caplog.set_level(logging.INFO, logger="resources_orchester.infrastructure.bootstrap.dependency_monitor")

    await monitor.check("db")            # first check: reported by the lifespan, not here
    probe.up = False
    for _ in range(3):
        await monitor.check("db")        # lost once, then still down: no repeated warnings
    probe.up = True
    await monitor.check("db")

    messages = [record.getMessage() for record in caplog.records]
    assert len(messages) == 2
    assert "db became unavailable" in messages[0]
    assert "db is available again" in messages[1]


@pytest.mark.asyncio
async def test_wait_until_available_blocks_until_the_dependency_is_back():
    probe = SwitchableProbe(up=False)
    monitor = _monitor(db=probe)
    await monitor.check("db")

    waiter = asyncio.create_task(monitor.wait_until_available("db"))
    await asyncio.sleep(0.05)
    assert not waiter.done()

    probe.up = True
    await monitor.check("db")
    await asyncio.wait_for(waiter, timeout=1)


@pytest.mark.asyncio
async def test_run_rechecks_periodically_and_recovers_without_restart():
    probe = SwitchableProbe(up=False)
    monitor = _monitor(interval=0.05, db=probe)
    await monitor.check("db")

    task = asyncio.create_task(monitor.run())
    try:
        probe.up = True
        await asyncio.wait_for(monitor.wait_until_available("db"), timeout=2)
        assert probe.calls >= 2
    finally:
        task.cancel()


@pytest.mark.asyncio
async def test_request_check_rechecks_before_the_interval():
    probe = SwitchableProbe(up=True)
    monitor = _monitor(interval=60.0, db=probe)
    await monitor.check("db")

    task = asyncio.create_task(monitor.run())
    try:
        probe.up = False
        monitor.request_check()
        for _ in range(100):
            if not monitor.is_available("db"):
                break
            await asyncio.sleep(0.01)
        assert not monitor.is_available("db")
    finally:
        task.cancel()


@pytest.mark.asyncio
async def test_wait_until_unavailable_blocks_while_the_dependency_is_available():
    probe = SwitchableProbe(up=True)
    monitor = _monitor(db=probe)
    await asyncio.wait_for(monitor.wait_until_unavailable("db"), timeout=1)   # not checked yet = unavailable
    await monitor.check("db")

    waiter = asyncio.create_task(monitor.wait_until_unavailable("db"))
    await asyncio.sleep(0.05)
    assert not waiter.done()

    probe.up = False
    await monitor.check("db")
    await asyncio.wait_for(waiter, timeout=1)


@pytest.mark.asyncio
async def test_on_status_receives_the_initial_status_and_every_check():
    """The hook behind the server-wide ``app.state.kafka_available`` flag (bootstrap/lifespan.py)."""
    broker = SwitchableProbe(up=False)
    seen = []
    monitor = DependencyMonitor(probes={"kafka": broker}, timeout_seconds=1.0, interval_seconds=60.0,
                                on_status=lambda status: seen.append((status.name, status.available)))
    assert seen == [("kafka", False)], "known (as unavailable) before the first check"

    await monitor.check("kafka")
    broker.up = True
    await monitor.check("kafka")
    await monitor.check("kafka")

    assert seen == [("kafka", False), ("kafka", False), ("kafka", True), ("kafka", True)]
    assert seen[-1][1] == monitor.is_available("kafka")
