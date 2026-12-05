"""
Creating resources while PostgreSQL is unavailable (real application: lifespan + DI + router).
POST /v1/resources/{id_user}/messages/create answers 202 and the resource is written by the
alternative persistence to <PENDING_RESOURCES_DIR>/<competence>/<type_data>/<name>_<timestamp>.json.
No Docker needed (the database is not configured / unreachable).
"""
import re
from pathlib import Path

import pytest
from fastapi import FastAPI

from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.infrastructure.api_router.router import PENDING_REFERENCE_HEADER
from resources_orchester.infrastructure.bootstrap import dependencies
from resources_orchester.infrastructure.bootstrap.dependency_monitor import POSTGRES
from resources_orchester.infrastructure.bootstrap.settings import (
    PENDING_RESOURCES_DEFAULT_DIR,
    PROJECT_ROOT,
    HealthSettings,
    PendingResourceSettings,
)

from test.infraestructure.app_tester import build_test_app, client_for
from test.infraestructure.test_degraded_mode import _unconfigured_database, _unreachable_database, _unreachable_kafka

PAYLOAD = {"name": "orders_topic", "type": "messaging", "type_data": "json", "description": ["es_ES pedidos", "en_US orders"],
           "process_apply_add": ["billing"], "resource": [{"name": "order_id", "type": "uuid", "description": ["identificador"]}]}
FILE_NAME = re.compile(r"^orders_topic_\d{8}T\d{6}\.\d{6}Z(_\d+)?\.json$")


def _app(pending_dir: Path, database=_unconfigured_database) -> FastAPI:
    return build_test_app(database=database(), kafka=_unreachable_kafka(),
                          health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60),
                          pending_resources=PendingResourceSettings(dir=pending_dir))


def _files(base: Path) -> list[Path]:
    return sorted(path for path in base.rglob("*.json"))


@pytest.mark.asyncio
@pytest.mark.parametrize("database", [_unconfigured_database, _unreachable_database], ids=["not-configured", "unreachable"])
async def test_create_without_database_writes_the_resource_to_a_pending_file(tmp_path, database):
    app = _app(tmp_path, database)

    async with app.router.lifespan_context(app):
        assert not app.state.dependency_monitor.is_available(POSTGRES)
        async with client_for(app) as client:
            response = await client.post(app.url_path_for("create_message_resource_endpoint", id_user="u1"), json=PAYLOAD)

    assert response.status_code == 202
    [written] = _files(tmp_path)
    assert written.parent == tmp_path / "messaging" / "json"
    assert FILE_NAME.match(written.name), written.name
    assert response.headers[PENDING_REFERENCE_HEADER] == f"messaging/json/{written.name}"

    stored = DataResources.model_validate_json(written.read_text(encoding="utf-8"))
    assert (stored.name, stored.competence, stored.type_data, stored.process_apply) == ("orders_topic", "messaging", "json", ["billing"])
    assert stored.description == {"es_ES": "es_ES pedidos", "en_US": "en_US orders"}
    assert [field.name for field in stored.fields] == ["order_id"]
    assert response.json() == stored.model_dump(mode="json"), "the body is the resource (the reference goes in the header)"


@pytest.mark.asyncio
async def test_every_request_gets_its_own_file(tmp_path):
    app = _app(tmp_path)

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            url = app.url_path_for("create_message_resource_endpoint", id_user="u1")
            responses = [await client.post(url, json=PAYLOAD) for _ in range(3)]
            other = await client.post(url, json={**PAYLOAD, "name": "invoices_topic"})

    assert [r.status_code for r in responses + [other]] == [202] * 4
    names = [path.name for path in _files(tmp_path)]
    assert len(names) == 4 and sum(name.startswith("invoices_topic_") for name in names) == 1


@pytest.mark.asyncio
async def test_invalid_requests_are_still_rejected_and_write_nothing(tmp_path):
    app = _app(tmp_path)

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            response = await client.post(app.url_path_for("create_message_resource_endpoint", id_user="u1"),
                                         json={"name": "no_description"})

    assert response.status_code == 400
    assert _files(tmp_path) == []


@pytest.mark.asyncio
async def test_if_the_pending_file_cannot_be_written_the_client_gets_500(tmp_path):
    blocked = tmp_path / "blocked"
    blocked.write_text("a file where the pending folder should be")
    app = _app(blocked)

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            response = await client.post(app.url_path_for("create_message_resource_endpoint", id_user="u1"), json=PAYLOAD)

    assert response.status_code == 500


@pytest.mark.asyncio
async def test_queries_still_answer_503_without_database(tmp_path):
    app = _app(tmp_path)

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            search = await client.get(app.url_path_for("search_resources_endpoint"), params={"name": "orders"})

    assert search.status_code == 503


def _dependency_calls(dependant) -> set:
    calls = {dependant.call}
    for sub in dependant.dependencies:
        calls |= _dependency_calls(sub)
    return calls


def test_only_the_use_cases_that_need_the_database_are_gated():
    app = build_test_app()
    routes = {getattr(r, "name", None): r
              for outer in app.routes for r in getattr(getattr(outer, "original_router", None), "routes", [outer])}

    create = _dependency_calls(routes["create_message_resource_endpoint"].dependant)
    assert dependencies.require_database not in create
    assert {dependencies.get_pending_resource_store, dependencies.get_database_available} <= create
    for name in ("search_resources_endpoint", "create_resource_access_endpoint",
                 "search_resource_access_endpoint", "similar_resource_access_endpoint"):
        assert dependencies.require_database in _dependency_calls(routes[name].dependant), name


def test_pending_folder_defaults_to_src_temp_resource_persist_pending(monkeypatch):
    monkeypatch.delenv("PENDING_RESOURCES_DIR", raising=False)
    assert PendingResourceSettings().dir == PENDING_RESOURCES_DEFAULT_DIR == PROJECT_ROOT / "src" / "temp_resource" / "persist_pending"

    monkeypatch.setenv("PENDING_RESOURCES_DIR", "data/pending")          # relative: from the project root, not the CWD
    assert PendingResourceSettings().dir == PROJECT_ROOT / "data" / "pending"
