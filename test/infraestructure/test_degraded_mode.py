"""
Degraded mode: the server starts and serves without PostgreSQL and/or Kafka (see
bootstrap/dependency_monitor.py).

Everything here runs WITHOUT Docker (dependencies are pointed at closed or silent local ports)
except the last test, which uses the PostgreSQL Testcontainer to show that the service recovers
without a restart when the database becomes reachable.
"""
import asyncio
import contextlib
import logging
import socket
import time
import uuid
from typing import AsyncIterator, List, Optional

import pytest
from fastapi import FastAPI
from sqlalchemy.exc import OperationalError

from resources_orchester.infrastructure.bootstrap.dependencies import get_search_resources
from resources_orchester.infrastructure.bootstrap.dependency_monitor import KAFKA, POSTGRES, DependencyMonitor
from resources_orchester.infrastructure.bootstrap.settings import (
    DatabaseSettings,
    HealthSettings,
    KafkaSettings,
    PendingResourceSettings,
)
from resources_orchester.infrastructure.messaging.kafka_workers.kafka_consumer_update import KafkaUpdateConsumerService
from resources_orchester.infrastructure.messaging.outbox_relay import OutboxRelay

from test.infraestructure.app_tester import build_test_app, client_for
from test.infraestructure.kafka_container_tester import tcp_forwarder

FAST_HEALTH = HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=0.2)


def _free_port() -> int:
    """A local port nobody listens on: connections are refused at once."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.asynccontextmanager
async def _silent_server() -> AsyncIterator[int]:
    """Accepts TCP connections and never answers (a host that is starting up / a black hole)."""
    async def never_answer(reader, writer):
        with contextlib.suppress(Exception):
            await reader.read()          # until the client gives up
        writer.close()

    server = await asyncio.start_server(never_answer, "127.0.0.1", 0)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()


def _unreachable_database(port: Optional[int] = None) -> DatabaseSettings:
    return DatabaseSettings(_env_file=None, host="127.0.0.1", port=port or _free_port(),
                            user="admin", password="secret", db="resourcesdb")


def _unconfigured_database() -> DatabaseSettings:
    """What the service gets in a sandbox without .env: no credentials at all (explicit None beats env vars)."""
    return DatabaseSettings(_env_file=None, host="127.0.0.1", port=_free_port(), user=None, password=None, db=None)


def _unreachable_kafka(port: Optional[int] = None) -> KafkaSettings:
    return KafkaSettings(bootstrap_servers=f"127.0.0.1:{port or _free_port()}",
                         consumer_retry_backoff_seconds=0.2, outbox_poll_interval_seconds=0.1)


async def _requests_while_degraded(app: FastAPI) -> dict:
    async with client_for(app) as client:
        return {
            "root": await client.get("/"),
            "health": await client.get("/health"),
            "search": await client.get(app.url_path_for("search_resources_endpoint"), params={"name": "x"}),
            "create": await client.post(app.url_path_for("create_message_resource_endpoint", id_user="u"),
                                        json={"name": "n", "type": "messaging", "type_data": "json", "description": ["es_ES d"],
                                              "process_apply_add": ["communication"], "resource": []}),
            "accesses": await client.get(app.url_path_for("search_resource_access_endpoint"), params={"username": "x"}),
        }


# =======================================================================
# Startup without dependencies
# =======================================================================

@pytest.mark.asyncio
@pytest.mark.parametrize("database", [_unconfigured_database, _unreachable_database], ids=["not-configured", "unreachable"])
async def test_server_starts_and_serves_without_postgres_and_kafka(database):
    app = build_test_app(database=database(), kafka=_unreachable_kafka(), health=FAST_HEALTH)

    started = time.perf_counter()
    async with app.router.lifespan_context(app):
        startup_seconds = time.perf_counter() - started
        responses = await _requests_while_degraded(app)
        background = [app.state.kafka_consumer_task, app.state.outbox_relay_task, app.state.dependency_monitor_task]
        assert not any(task.done() for task in background), "background workers keep running in degraded mode"

    assert startup_seconds < 5
    assert responses["root"].status_code == 200
    health = responses["health"]
    assert health.status_code == 200
    assert health.json()["status"] == "degraded"
    assert {name: dep["available"] for name, dep in health.json()["dependencies"].items()} == {POSTGRES: False, KAFKA: False}

    # creating a resource has an alternative persistence (pending store, see test_pending_resources.py)
    assert responses["create"].status_code == 202
    for name in ("search", "accesses"):
        assert responses[name].status_code == 503, name
        assert responses[name].headers["Retry-After"]
        assert responses[name].json()["detail"]["success"] is False
    assert all(task.done() for task in background), "shutdown stops the background workers"


@pytest.mark.asyncio
async def test_not_configured_database_is_reported_with_the_missing_settings():
    app = build_test_app(database=_unconfigured_database(), kafka=_unreachable_kafka(), health=FAST_HEALTH)

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            postgres = (await client.get("/health")).json()["dependencies"][POSTGRES]

    assert "POSTGRES_USER" in postgres["detail"] and "POSTGRES_PASSWORD" in postgres["detail"]


@pytest.mark.asyncio
async def test_startup_does_not_hang_on_dependencies_that_never_answer():
    """Hosts that accept the connection but never answer (e.g. still starting): bounded by HEALTH_CHECK_TIMEOUT_SECONDS."""
    async with _silent_server() as silent_port:
        app = build_test_app(database=_unreachable_database(silent_port), kafka=_unreachable_kafka(silent_port),
                             health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60))

        started = time.perf_counter()
        async with app.router.lifespan_context(app):
            startup_seconds = time.perf_counter() - started
            monitor: DependencyMonitor = app.state.dependency_monitor
            statuses = monitor.snapshot()

    assert startup_seconds < 3
    assert not statuses[POSTGRES].available and not statuses[KAFKA].available


@pytest.mark.asyncio
async def test_relay_does_not_fail_every_poll_while_postgres_is_down(caplog):
    caplog.set_level(logging.ERROR, logger="resources_orchester.infrastructure.messaging.outbox_relay")
    app = build_test_app(database=_unreachable_database(), kafka=_unreachable_kafka(), health=FAST_HEALTH)

    async with app.router.lifespan_context(app):
        await asyncio.sleep(1.0)          # ~10 relay polls (outbox_poll_interval_seconds=0.1)

    assert [r for r in caplog.records if "Outbox relay cycle failed" in r.getMessage()] == []


# =======================================================================
# Runtime failures
# =======================================================================

@pytest.mark.asyncio
async def test_database_connection_error_during_a_request_answers_503_and_triggers_a_recheck():
    """The DB fails between two checks: a connection error in a request becomes a 503 (was a bare 500)."""
    class FailingSearch:
        async def search_resources_by_name(self, name, data_use=None):
            raise OperationalError("SELECT 1", {}, Exception("server closed the connection unexpectedly"))

    class RecordingMonitor:
        checks_requested = 0

        def request_check(self) -> None:
            self.checks_requested += 1

    app = build_test_app()
    app.state.dependency_monitor = monitor = RecordingMonitor()
    app.dependency_overrides[get_search_resources] = FailingSearch

    async with client_for(app) as client:
        response = await client.get(app.url_path_for("search_resources_endpoint"), params={"name": "x"})

    assert response.status_code == 503
    assert response.json()["detail"]["success"] is False
    assert monitor.checks_requested == 1


@pytest.mark.asyncio
async def test_relay_skips_cycles_while_the_database_is_unavailable_and_reports_failures():
    class UnreachableDatabase:
        sessions_opened = 0

        @contextlib.asynccontextmanager
        async def session(self):
            self.sessions_opened += 1
            raise ConnectionRefusedError("database down")
            yield  # pragma: no cover

    database, failures = UnreachableDatabase(), []
    available = False
    relay = OutboxRelay(database, publisher=None, settings=KafkaSettings(outbox_poll_interval_seconds=0.02),  # type: ignore[arg-type]
                        database_available=lambda: available, on_cycle_failure=lambda: failures.append(1))

    task = asyncio.create_task(relay.run())
    try:
        await asyncio.sleep(0.2)
        assert database.sessions_opened == 0, "no cycle runs while the database is unavailable"

        available = True                  # the monitor thinks it is back, but it is not
        for _ in range(100):
            if failures:
                break
            await asyncio.sleep(0.01)
        assert failures, "a failed cycle asks the monitor to re-check"
    finally:
        task.cancel()


@pytest.mark.asyncio
async def test_consumer_holds_messages_while_the_database_is_unavailable(monkeypatch):
    """Updates received while the database is down are applied when it is back, not discarded."""
    class Message:
        topic, offset, value = "report", 0, {}

    class FakeKafkaConsumer:
        async def start(self) -> None: ...
        async def stop(self) -> None: ...

        async def __aiter__(self):
            yield Message()
            await asyncio.Event().wait()     # then idle, like a real consumer

    database_back = asyncio.Event()
    processed: List[Message] = []
    consumer = KafkaUpdateConsumerService(KafkaSettings(consumer_topics=["report"]), apply_update_factory=None,  # type: ignore[arg-type]
                                          wait_until_database_available=database_back.wait)
    monkeypatch.setattr(consumer, "_build_consumer", FakeKafkaConsumer)

    async def record(message) -> None:
        processed.append(message)
    monkeypatch.setattr(consumer, "process_message", record)

    task = asyncio.create_task(consumer.run())
    try:
        await asyncio.sleep(0.1)
        assert processed == [], "the message waits for the database"
        database_back.set()
        for _ in range(100):
            if processed:
                break
            await asyncio.sleep(0.01)
        assert len(processed) == 1
    finally:
        task.cancel()


# =======================================================================
# Recovery (needs Docker: PostgreSQL Testcontainer)
# =======================================================================

@pytest.mark.asyncio
@pytest.mark.usefixtures("truncate_resource_tables")     # the resource created once the database is back is committed
async def test_postgres_reachable_later_is_used_without_restart(database_settings: DatabaseSettings, tmp_path, family_applications):
    """
    Started while PostgreSQL is unreachable: queries 503, creating a resource writes a pending file (202).
    Once reachable the same process serves normally: queries 200, creating stores in the database (201, no file).
    """
    port = _free_port()
    late_database = database_settings.model_copy(update={"host": "127.0.0.1", "port": port})
    app = build_test_app(database=late_database, kafka=_unreachable_kafka(), health=FAST_HEALTH,
                         pending_resources=PendingResourceSettings(dir=tmp_path))
    search_url = app.url_path_for("search_resources_endpoint")
    create_url = app.url_path_for("create_message_resource_endpoint", id_user="u")
    payload = {"name": f"late_{uuid.uuid4().hex[:8]}", "type": "messaging", "type_data": "json", "description": ["es_ES d"],
               "process_apply_add": ["communication"], "resource": []}

    # The forwarder outlives the lifespan (the pool is disposed first) and then drops whatever is
    # still connected: closing it waits for every proxied connection, and a health check cancelled
    # mid-connect at shutdown can leave one that only the garbage collector would close.
    async with contextlib.AsyncExitStack() as network:
        async with app.router.lifespan_context(app):
            async with client_for(app) as client:
                assert (await client.get(search_url, params={"name": "x"})).status_code == 503
                assert (await client.post(create_url, json=payload)).status_code == 202

                forwarder = await network.enter_async_context(
                    tcp_forwarder(port, f"{database_settings.host}:{database_settings.port}"))
                network.callback(forwarder.abort_clients)      # runs before the forwarder closes (LIFO)
                monitor: DependencyMonitor = app.state.dependency_monitor
                await asyncio.wait_for(monitor.wait_until_available(POSTGRES), timeout=10)
                response = await client.get(search_url, params={"name": "x"})
                health = (await client.get("/health")).json()
                created = await client.post(create_url, json=payload)
                found = await client.get(search_url, params={"name": payload["name"]})

    assert response.status_code == 200
    assert health["dependencies"][POSTGRES]["available"] is True
    assert created.status_code == 201 and [r["name"] for r in found.json()] == [payload["name"]]
    assert len(list(tmp_path.rglob("*.json"))) == 1, "only the resource created while the database was down is pending"
