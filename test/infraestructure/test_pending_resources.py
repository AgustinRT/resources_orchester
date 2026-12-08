"""
Creating resources while PostgreSQL is unavailable (real application: lifespan + DI + router).
POST /v1/resources/{id_user}/messages/create answers 202 and the resource is written by the
alternative persistence to <PENDING_RESOURCES_DIR>/<competence>/<type_data>/<name>_<timestamp>.json.
No Docker needed (the database is not configured / unreachable).
"""
import json
import re
from pathlib import Path

import pytest
from fastapi import FastAPI

from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.infrastructure.api_router.router import PENDING_REFERENCE_HEADER
from resources_orchester.infrastructure.bootstrap import dependencies
from resources_orchester.infrastructure.bootstrap.dependency_monitor import POSTGRES
from resources_orchester.infrastructure.bootstrap.settings import (
    PENDING_RESOURCES_DEFAULT_DIR,
    PROJECT_ROOT,
    HealthSettings,
    PendingResourceSettings,
    SampleApplicationSettings,
)

from test.infraestructure.app_tester import build_test_app, client_for
from test.infraestructure.fake_applications import ONE_PER_FAMILY, application
from test.infraestructure.test_degraded_mode import _unconfigured_database, _unreachable_database, _unreachable_kafka

PAYLOAD = {"name": "orders_topic", "type": "messaging", "type_data": "json", "description": ["es_ES pedidos", "en_US orders"],
           "process_apply_add": ["communication"], "resource": [{"name": "order_id", "type": "uuid", "description": ["identificador"]}]}
FILE_NAME = re.compile(r"^orders_topic_\d{8}T\d{6}\.\d{6}Z(_\d+)?\.json$")


def _app(pending_dir: Path, database=_unconfigured_database, sample_applications: SampleApplicationSettings | None = None,
         fallback_applications=ONE_PER_FAMILY) -> FastAPI:
    return build_test_app(database=database(), kafka=_unreachable_kafka(),
                          health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60),
                          pending_resources=PendingResourceSettings(dir=pending_dir),
                          sample_applications=sample_applications, fallback_applications=fallback_applications)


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
    assert (stored.name, stored.competence, stored.type_data, stored.process_apply) == ("orders_topic", "messaging", "json", ["communication"])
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


# --- applications: process_apply_add (FamilyResource values) is validated against the fallback applications -------
# The applications are test doubles (test/infraestructure/fake_applications.py), except where the real file adapter
# is exercised, with a file written to tmp_path by the test itself.

async def _create(app: FastAPI, payload: dict):
    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            return await client.post(app.url_path_for("create_message_resource_endpoint", id_user="u1"), json=payload)


@pytest.mark.asyncio
async def test_without_database_a_resource_with_at_least_one_family_with_applications_is_kept(tmp_path):
    only_datas = [application(7, "datas_app", FamilyResource.DATAS)]
    app = _app(tmp_path, fallback_applications=only_datas)

    response = await _create(app, {**PAYLOAD, "process_apply_add": ["communication", "datas"]})

    assert response.status_code == 202
    [written] = _files(tmp_path)
    assert DataResources.model_validate_json(written.read_text(encoding="utf-8")).process_apply == ["communication", "datas"]


@pytest.mark.asyncio
@pytest.mark.parametrize("process_apply_add", [None, [], ["communication", "context"]], ids=["absent", "empty", "no-application"])
async def test_without_database_a_resource_without_applications_is_rejected_and_nothing_is_written(tmp_path, process_apply_add):
    app = _app(tmp_path, fallback_applications=[application(7, "datas_app", FamilyResource.DATAS)])
    payload = {key: value for key, value in PAYLOAD.items() if key != "process_apply_add"}
    if process_apply_add is not None:
        payload["process_apply_add"] = process_apply_add

    response = await _create(app, payload)

    assert response.status_code == 400
    assert response.json()["detail"]["message"] == "Petición no válida; el recurso no se ha creado."
    assert "process_apply_add" in response.json()["detail"]["detalle"]
    assert PENDING_REFERENCE_HEADER not in response.headers
    assert _files(tmp_path) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["billing", "ms_order", "Communication", "COMUNICATION", ""])
async def test_entries_that_are_not_family_resources_are_rejected(tmp_path, entry):
    app = _app(tmp_path)

    response = await _create(app, {**PAYLOAD, "process_apply_add": ["communication", entry]})

    assert response.status_code == 400
    assert [e["field"] for e in response.json()["detail"]["errors"]] == ["process_apply_add.1"]
    assert _files(tmp_path) == []


@pytest.mark.asyncio
async def test_without_database_the_real_file_adapter_is_used(tmp_path):
    """End to end with FileApplicationRepository: SAMPLE_APPLICATIONS_FILE is read (a file written by this test)."""
    applications_file = tmp_path / "applications.json"
    applications_file.write_text(json.dumps([
        {"name_application": "context_app", "description_application": "d", "type_application_id": 1,
         "location_application": {"familly": "context"}}]), encoding="utf-8")
    pending = tmp_path / "pending"
    app = _app(pending, sample_applications=SampleApplicationSettings(file=applications_file), fallback_applications=None)

    accepted = await _create(app, {**PAYLOAD, "process_apply_add": ["context"]})
    rejected = await _create(app, {**PAYLOAD, "process_apply_add": ["communication"]})

    assert (accepted.status_code, rejected.status_code) == (202, 400)
    assert len(_files(pending)) == 1


@pytest.mark.asyncio
async def test_without_database_nor_applications_file_the_client_gets_500_and_nothing_is_written(tmp_path):
    pending = tmp_path / "pending"
    app = _app(pending, sample_applications=SampleApplicationSettings(file=tmp_path / "missing.json"), fallback_applications=None)

    response = await _create(app, PAYLOAD)

    assert response.status_code == 500
    assert "missing.json" not in response.text   # internal details are logged, not returned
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
