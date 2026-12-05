"""
POST /v1/resources/{id_user}/messages/create with the new processing of MessagesRequestDTO:

* an invalid request (no name, missing/unknown type, type_data not valid for the type, entries of another model,
  unknown fields...) answers 400 Bad Request listing every problem, and the use case is never called;
* the OpenAPI document (/openapi.json, shown by /docs) describes the structure, the rules and the 400;
* end to end with the real DI graph and no Docker: every valid type creates a resource of that type.
"""
import re
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI

from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.infrastructure.api_router.router import INVALID_REQUEST_MESSAGE
from resources_orchester.infrastructure.bootstrap.dependencies import get_create_message_resource, get_search_resources
from resources_orchester.infrastructure.bootstrap.settings import HealthSettings, PendingMessageSettings, PendingResourceSettings
from resources_orchester.infrastructure.messaging.dtos.message_resource_payload import MessageResourcePayload

from test.domain.resource_type_spec import (
    CONTEXT_ENTRY,
    FIELD_ENTRY,
    INVALID,
    RELATIONAL_ENTRY,
    SPEC_FAMILY,
    SPEC_FIELD_MODEL,
    SPEC_TYPE_DATA,
    VALID,
    request,
    request_for,
)
from test.infraestructure.app_tester import build_test_app, client_for
from test.infraestructure.test_degraded_mode import _unconfigured_database, _unreachable_kafka


def _url(app: FastAPI) -> str:
    return app.url_path_for("create_message_resource_endpoint", id_user="u1")


@pytest.fixture
def app() -> FastAPI:
    return build_test_app()


@pytest.fixture
def service(app: FastAPI) -> AsyncMock:
    """The use case, mocked: these tests are about the HTTP contract (no database, no Kafka)."""
    mock = AsyncMock()

    async def echo(dto):
        return DataResources(name=dto.name, description={}, competence=dto.type.value, type_data=dto.type_data.value, fields=[])
    mock.create_message_resource.side_effect = echo
    app.dependency_overrides[get_create_message_resource] = lambda: mock
    yield mock
    app.dependency_overrides.clear()


def _problems(response) -> dict:
    """{field: message} of a 400 answer."""
    detail = response.json()["detail"]
    assert detail["message"] == INVALID_REQUEST_MESSAGE
    return {problem["field"]: problem["message"] for problem in detail["errors"]}


# =======================================================================
# 400 Bad Request
# =======================================================================

@pytest.mark.asyncio
async def test_without_name_the_answer_is_bad_request(app, service):
    body = request()
    del body["name"]

    async with client_for(app) as client:
        response = await client.post(_url(app), json=body)

    assert response.status_code == 400
    assert _problems(response) == {"name": "Field required"}
    assert "name: Field required" in response.json()["detail"]["detalle"]
    service.create_message_resource.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("changes, field", [
    ({"name": "   "}, "name"),
    ({"name": None}, "name"),
    ({"name": "x" * 151}, "name"),
    ({"type": None}, "type"),
    ({"type": "database"}, "type"),
    ({"type": "ASYNC_MESSAGE"}, "type"),
    ({"type_data": None}, "type_data"),
    ({"type_data": "xml"}, "type_data"),
    ({"type": "technical_context", "type_data": "sql", "resource": [CONTEXT_ENTRY]}, "type_data"),
    ({"type": "bbdd", "type_data": "sql", "resource": [FIELD_ENTRY]}, "resource"),
    ({"type": "messaging", "type_data": "json", "resource": [RELATIONAL_ENTRY]}, "resource"),
    ({"type": "template_code", "type_data": "md", "resource": [{**CONTEXT_ENTRY, "context": ""}]}, "resource"),
    ({"fields_add": []}, "fields_add"),
    ({"description": "not a list"}, "description"),
])
async def test_missing_or_wrong_values_answer_bad_request_on_the_field(app, service, changes, field):
    async with client_for(app) as client:
        response = await client.post(_url(app), json=request(**changes))

    assert response.status_code == 400
    assert field in _problems(response)
    service.create_message_resource.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["type", "type_data"])
async def test_missing_type_or_type_data_answers_bad_request(app, service, field):
    body = request()
    del body[field]

    async with client_for(app) as client:
        response = await client.post(_url(app), json=body)

    assert response.status_code == 400 and _problems(response) == {field: "Field required"}


@pytest.mark.asyncio
async def test_the_incorrect_example_of_the_task_explains_the_valid_combinations(app, service):
    async with client_for(app) as client:
        response = await client.post(_url(app), json={"name": "foo_resource", "type": "technical_context",
                                                      "type_data": "sql", "description": ["es_ES d"]})

    assert response.status_code == 400
    message = _problems(response)["type_data"]
    assert message.startswith("type_data 'sql' no es válido para type 'technical_context'")
    assert "technical_context: md" in message


@pytest.mark.asyncio
async def test_an_entry_of_another_model_names_the_expected_model(app, service):
    async with client_for(app) as client:
        response = await client.post(_url(app), json=request_for("bbdd", "sql", resource=[RELATIONAL_ENTRY, FIELD_ENTRY]))

    assert response.status_code == 400
    message = _problems(response)["resource"]
    assert message.startswith("resource[1] no es un RelationalDataResource válido (type 'bbdd'")
    assert "type_command" in message and "sql" in message


@pytest.mark.asyncio
async def test_every_problem_is_reported_at_once(app, service):
    async with client_for(app) as client:
        response = await client.post(_url(app), json={"type": "nope", "description": ["d"], "extra": 1})

    assert response.status_code == 400
    assert set(_problems(response)) == {"name", "type", "type_data", "extra"}


@pytest.mark.asyncio
@pytest.mark.parametrize("content", [b"{not json", b"", b"[]"])
async def test_a_body_that_is_not_a_json_object_answers_bad_request(app, service, content):
    async with client_for(app) as client:
        response = await client.post(_url(app), content=content, headers={"Content-Type": "application/json"})

    assert response.status_code == 400
    service.create_message_resource.assert_not_awaited()


@pytest.mark.asyncio
async def test_every_combination_is_accepted_or_rejected_as_in_the_table(app, service):
    async with client_for(app) as client:
        accepted = [(await client.post(_url(app), json=request_for(t, d))).status_code for t, d in VALID]
        rejected = [(await client.post(_url(app), json=request_for(t, d))).status_code for t, d in INVALID]

    assert set(accepted) == {201} and set(rejected) == {400}
    assert service.create_message_resource.await_count == len(VALID)


@pytest.mark.asyncio
async def test_other_endpoints_keep_fastapi_validation_status(app, service):
    """Only the creation endpoint answers 400: the search still answers FastAPI's 422."""
    app.dependency_overrides[get_search_resources] = lambda: AsyncMock()
    async with client_for(app) as client:
        response = await client.get(app.url_path_for("search_resources_endpoint"), params={"name": "x", "type": "nope"})

    assert response.status_code == 422


# =======================================================================
# OpenAPI documentation (/openapi.json, rendered by /docs)
# =======================================================================

@pytest.fixture
def openapi(app: FastAPI) -> dict:
    return app.openapi()


def _create_operation(openapi: dict) -> dict:
    return next(path["post"] for url, path in openapi["paths"].items() if url.endswith("/messages/create"))


def _resolve(openapi: dict, schema: dict) -> dict:
    ref = schema.get("$ref")
    return openapi["components"]["schemas"][ref.rsplit("/", 1)[-1]] if ref else schema


def test_openapi_documents_the_structure_of_the_dto(openapi):
    body = _resolve(openapi, _create_operation(openapi)["requestBody"]["content"]["application/json"]["schema"])
    properties = body["properties"]

    assert set(properties) == {"name", "type", "type_data", "description", "process_apply_add", "process_apply_del", "resource"}
    assert {"name", "type", "type_data"} <= set(body["required"])
    assert properties["name"]["maxLength"] == 150 and properties["name"]["minLength"] == 1
    assert set(_resolve(openapi, properties["type"])["enum"]) == set(SPEC_TYPE_DATA)
    assert set(_resolve(openapi, properties["type_data"])["enum"]) == set().union(*SPEC_TYPE_DATA.values())
    assert body["additionalProperties"] is False


def test_openapi_documents_the_rules_of_each_type(openapi):
    body = openapi["components"]["schemas"]["MessagesRequestDTO"]

    assert {t: set(data) for t, data in body["x-valid-type-data"].items()} == SPEC_TYPE_DATA
    assert body["x-resource-entry-by-type"] == {t: model.__name__ for t, model in SPEC_FIELD_MODEL.items()}
    assert "bbdd: RelationalDataResource" in body["properties"]["resource"]["description"]
    assert "type_command" in body["properties"]["resource"]["description"]


def test_openapi_documents_400_and_not_422_for_the_creation(openapi):
    operation = _create_operation(openapi)

    assert "400" in operation["responses"] and "422" not in operation["responses"]
    examples = operation["requestBody"]["content"]["application/json"]["examples"]
    assert {"bbdd", "technical_context", "invalid_combination", "missing_name"} <= set(examples)
    assert "422" in openapi["paths"]["/v1/resources/search"]["get"]["responses"], "other endpoints unchanged"


# =======================================================================
# End to end: real DI graph, no Docker (database and broker down -> pending files)
# =======================================================================

@pytest.mark.asyncio
@pytest.mark.parametrize("resource_type, type_data", VALID)
async def test_every_valid_type_creates_a_resource_of_that_type_end_to_end(tmp_path: Path, resource_type, type_data):
    app = build_test_app(database=_unconfigured_database(), kafka=_unreachable_kafka(),
                         health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60),
                         pending_resources=PendingResourceSettings(dir=tmp_path / "resources"),
                         pending_messages=PendingMessageSettings(dir=tmp_path / "messages"))

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            response = await client.post(_url(app), json=request_for(resource_type, type_data, name="foo_resource"))

    assert response.status_code == 202
    body = response.json()
    assert (body["name"], body["competence"], body["type_data"]) == ("foo_resource", resource_type, type_data)

    [written] = list((tmp_path / "resources").rglob("*.json"))
    stored = DataResources.model_validate_json(written.read_text(encoding="utf-8"))
    assert (stored.competence, stored.type_data) == (resource_type, type_data)
    assert [type(entry) for entry in stored.fields] == [SPEC_FIELD_MODEL[resource_type]]
    assert written.parent.relative_to(tmp_path / "resources").as_posix() == f"{resource_type}/{re.sub('/', '_', type_data)}"

    [message_file] = list((tmp_path / "messages").glob("*.json"))
    message = MessageResourcePayload.model_validate_json(message_file.read_text(encoding="utf-8"))
    assert (message.family_resource.value, message.type_resource.value) == (SPEC_FAMILY[resource_type], resource_type)
