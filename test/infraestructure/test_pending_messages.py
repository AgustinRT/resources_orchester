"""
Creating resources while the Kafka broker is unavailable (real application: lifespan + DI + router).

* The server-wide flag ``app.state.kafka_available`` tells whether the broker is available; it is kept
  up to date by the dependency monitor.
* While it is False, POST /v1/resources/{id_user}/messages/create keeps the message of the new resource
  in <PENDING_MESSAGES_DIR>/<source>_<timestamp>.json (content: MessageResourcePayload), whether the
  resource was persisted in the database (201) or kept as pending because the database is down too (202).

No Docker needed: the broker is a closed local port (or a switchable fake probe) and the database is
either not configured / unreachable, or replaced by in-memory ports.
"""
import asyncio
import re
from pathlib import Path
from typing import AsyncIterator

import pytest
from fastapi import FastAPI

from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.infrastructure.api_router.router import PENDING_REFERENCE_HEADER
from resources_orchester.infrastructure.bootstrap import dependencies
from resources_orchester.infrastructure.bootstrap import lifespan as lifespan_module
from resources_orchester.infrastructure.bootstrap.dependency_monitor import KAFKA, POSTGRES, DependencyMonitor
from resources_orchester.infrastructure.bootstrap.settings import (
    PENDING_MESSAGES_DEFAULT_DIR,
    PROJECT_ROOT,
    HealthSettings,
    PendingMessageSettings,
    PendingResourceSettings,
)
from resources_orchester.infrastructure.messaging.dtos.message_resource_payload import MessageResourcePayload

from test.application.test_use_cases import FakeUnitOfWork, calls, ports  # noqa: F401 (fixtures)
from test.infraestructure.app_tester import build_test_app, client_for
from test.infraestructure.test_degraded_mode import _unconfigured_database, _unreachable_database, _unreachable_kafka
from test.infraestructure.test_dependency_monitor import SwitchableProbe

PAYLOAD = {"name": "orders_topic", "type": "messaging", "type_data": "json", "description": ["es_ES pedidos", "en_US orders"],
           "process_apply_add": ["communication"], "resource": [{"name": "order_id", "type": "uuid", "description": ["identificador"]}]}
MESSAGE_FILE = re.compile(r"^orders_topic_\d{8}T\d{6}\.\d{6}Z(_\d+)?\.json$")


def _app(tmp_path: Path, database=_unconfigured_database, messages_dir: Path | None = None) -> FastAPI:
    return build_test_app(database=database(), kafka=_unreachable_kafka(),
                          health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60),
                          pending_resources=PendingResourceSettings(dir=tmp_path / "persist_pending"),
                          pending_messages=PendingMessageSettings(dir=messages_dir or tmp_path / "message_pending"))


def _messages(tmp_path: Path) -> list[Path]:
    return sorted((tmp_path / "message_pending").glob("*.json"))


def _pending_resources(tmp_path: Path) -> list[Path]:
    return sorted((tmp_path / "persist_pending").rglob("*.json"))


def _create_url(app: FastAPI) -> str:
    return app.url_path_for("create_message_resource_endpoint", id_user="u1")


def _assert_is_the_message_of_the_payload(message_file: Path) -> MessageResourcePayload:
    assert MESSAGE_FILE.match(message_file.name), message_file.name
    message = MessageResourcePayload.model_validate_json(message_file.read_text(encoding="utf-8"))
    assert message.source == "orders_topic"
    assert message.family_resource.value == "communication" and message.type_resource.value == "messaging"
    assert (message.content.competence, message.content.type_data, message.content.process_apply) == ("messaging", "json", ["communication"])
    assert message.content.description == {"es_ES": "es_ES pedidos", "en_US": "en_US orders"}
    assert [field["name"] for field in message.content.fields] == ["order_id"]
    return message


# =======================================================================
# The global flag
# =======================================================================

@pytest.mark.asyncio
async def test_kafka_available_flag_is_false_while_the_broker_is_unreachable(tmp_path):
    app = _app(tmp_path)

    async with app.router.lifespan_context(app):
        flag = app.state.kafka_available
        async with client_for(app) as client:
            health = (await client.get("/health")).json()

    assert flag is False
    assert health["dependencies"][KAFKA]["available"] is False


@pytest.mark.asyncio
async def test_kafka_available_flag_follows_the_broker_and_drives_the_pending_messages(tmp_path, monkeypatch):
    """The flag is updated by every Kafka check; only requests made while it is False write a message file."""
    broker = SwitchableProbe(up=False)

    async def fake_ping_kafka(*_args) -> None:
        await broker()

    async def no_listener(*_args) -> None:          # the real listener would connect to the (fake) broker
        await asyncio.Event().wait()

    monkeypatch.setattr(lifespan_module, "ping_kafka", fake_ping_kafka)
    monkeypatch.setattr(lifespan_module, "_run_kafka_listener_while_broker_is_reachable", no_listener)
    app = _app(tmp_path)

    async with app.router.lifespan_context(app):
        monitor: DependencyMonitor = app.state.dependency_monitor
        async with client_for(app) as client:
            flags = [app.state.kafka_available]
            await client.post(_create_url(app), json=PAYLOAD)
            messages_while_down = len(_messages(tmp_path))

            broker.up = True
            await monitor.check(KAFKA)
            flags.append(app.state.kafka_available)
            await client.post(_create_url(app), json=PAYLOAD)
            messages_while_up = len(_messages(tmp_path))

            broker.up = False
            await monitor.check(KAFKA)
            flags.append(app.state.kafka_available)
            await client.post(_create_url(app), json=PAYLOAD)

    assert flags == [False, True, False]
    assert (messages_while_down, messages_while_up, len(_messages(tmp_path))) == (1, 1, 2)
    assert len(_pending_resources(tmp_path)) == 3, "the resource itself is always kept (database down)"


# =======================================================================
# DONE-WHEN: no broker -> the endpoint writes the message file, persisted or not
# =======================================================================

@pytest.mark.asyncio
@pytest.mark.parametrize("database", [_unconfigured_database, _unreachable_database], ids=["not-configured", "unreachable"])
async def test_without_kafka_nor_database_the_resource_and_its_message_are_written_to_files(tmp_path, database):
    app = _app(tmp_path, database)

    async with app.router.lifespan_context(app):
        assert not app.state.kafka_available and not app.state.dependency_monitor.is_available(POSTGRES)
        async with client_for(app) as client:
            response = await client.post(_create_url(app), json=PAYLOAD)

    assert response.status_code == 202, "not persisted: kept as a pending resource"
    [resource_file] = _pending_resources(tmp_path)
    assert response.headers[PENDING_REFERENCE_HEADER] == resource_file.relative_to(tmp_path / "persist_pending").as_posix()

    [message_file] = _messages(tmp_path)
    assert message_file.parent == tmp_path / "message_pending", "flat: <PENDING_MESSAGES_DIR>/<source>_<timestamp>.json"
    message = _assert_is_the_message_of_the_payload(message_file)
    resource = DataResources.model_validate_json(resource_file.read_text(encoding="utf-8"))
    assert message.content.fields == [field.model_dump() for field in resource.fields]
    assert response.json() == resource.model_dump(mode="json")


@pytest.fixture
def database_up(calls, ports):  # noqa: F811 (pytest fixtures)
    """Overrides the database side of the DI graph with in-memory ports: PostgreSQL 'available', no Docker."""
    application_query, reference_command, event_outbox = ports

    async def no_session():
        yield None

    return {dependencies.get_database_available: lambda: True,
            dependencies.get_db_session: no_session,
            dependencies.get_unit_of_work: lambda: FakeUnitOfWork(calls),
            dependencies.get_application_query_port_out: lambda: application_query,
            dependencies.get_reference_command_port_out: lambda: reference_command,
            dependencies.get_event_outbox_port_out: lambda: event_outbox}


@pytest.mark.asyncio
async def test_without_kafka_a_resource_persisted_in_the_database_also_writes_its_message_file(tmp_path, database_up, calls):  # noqa: F811
    app = _app(tmp_path)
    app.dependency_overrides.update(database_up)

    async with app.router.lifespan_context(app):
        assert app.state.kafka_available is False
        async with client_for(app) as client:
            response = await client.post(_create_url(app), json=PAYLOAD)

    assert response.status_code == 201, "persisted in the database"
    assert PENDING_REFERENCE_HEADER not in response.headers
    assert "outbox.add" in calls and "uow.commit" in calls, "the event is also in the outbox, published when Kafka is back"
    assert _pending_resources(tmp_path) == []
    [message_file] = _messages(tmp_path)
    _assert_is_the_message_of_the_payload(message_file)


@pytest.mark.asyncio
async def test_every_request_without_kafka_gets_its_own_message_file(tmp_path):
    app = _app(tmp_path)

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            responses = [await client.post(_create_url(app), json=PAYLOAD) for _ in range(3)]
            other = await client.post(_create_url(app), json={**PAYLOAD, "name": "invoices_topic"})

    assert [r.status_code for r in responses + [other]] == [202] * 4
    names = [path.name for path in _messages(tmp_path)]
    assert len(names) == 4 and sum(name.startswith("invoices_topic_") for name in names) == 1


@pytest.mark.asyncio
async def test_invalid_requests_write_no_message(tmp_path):
    app = _app(tmp_path)

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            response = await client.post(_create_url(app), json={"name": "no_description"})

    assert response.status_code == 400
    assert _messages(tmp_path) == [] and _pending_resources(tmp_path) == []


@pytest.mark.asyncio
async def test_if_the_message_file_cannot_be_written_the_resource_is_still_kept(tmp_path, caplog):
    blocked = tmp_path / "blocked"
    blocked.write_text("a file where the pending-messages folder should be")
    app = _app(tmp_path, messages_dir=blocked)

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            response = await client.post(_create_url(app), json=PAYLOAD)

    assert response.status_code == 202, "the resource was kept: failing would make the client create it twice"
    assert len(_pending_resources(tmp_path)) == 1
    assert any("orders_topic" in r.getMessage() and r.levelname == "ERROR" for r in caplog.records)


# =======================================================================
# Wiring and configuration
# =======================================================================

def _dependency_calls(dependant) -> set:
    calls = {dependant.call}
    for sub in dependant.dependencies:
        calls |= _dependency_calls(sub)
    return calls


def test_create_endpoint_reads_the_kafka_flag_and_gets_the_pending_message_store():
    app = build_test_app()
    routes = {getattr(r, "name", None): r
              for outer in app.routes for r in getattr(getattr(outer, "original_router", None), "routes", [outer])}

    assert {dependencies.get_kafka_available, dependencies.get_pending_message_store} <= _dependency_calls(
        routes["create_message_resource_endpoint"].dependant)


def test_pending_messages_folder_defaults_to_src_temp_resource_message_pending(monkeypatch):
    monkeypatch.delenv("PENDING_MESSAGES_DIR", raising=False)
    assert PendingMessageSettings().dir == PENDING_MESSAGES_DEFAULT_DIR == PROJECT_ROOT / "src" / "temp_resource" / "message_pending"

    monkeypatch.setenv("PENDING_MESSAGES_DIR", "data/messages")           # relative: from the project root, not the CWD
    assert PendingMessageSettings().dir == PROJECT_ROOT / "data" / "messages"
