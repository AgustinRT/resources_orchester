"""
Creation window of the resource list (/root_view/create): "Create New" (below the list) opens a pop-up with the fields
of the detail window as a form (competence, type_data and process_apply are combo boxes; process_apply admits several).
"Create" (left of "Close") creates the resource through the same request model and use case as
POST /v1/resources/{id_user}/messages/create. Every field is mandatory; every problem is shown to the user.
Real application (create_app, lifespan, DI, router, templates). No Docker needed.
"""
import json
import re
from pathlib import Path
from typing import Dict, List, Optional
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi import FastAPI

from resources_orchester.domain.api_dtos.messages_request_dto import MessagesRequestDTO
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.enum.type_data import ResourceTypeData
from resources_orchester.domain.exception.infrastructure_exceptions import MessagingException, PersistenceException
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.infrastructure.api_router.resource_form import ResourceForm, competence_rules
from resources_orchester.infrastructure.bootstrap import dependencies
from resources_orchester.infrastructure.bootstrap.settings import HealthSettings, PendingResourceSettings

from test.infraestructure.app_tester import build_test_app, client_for
from test.infraestructure.html_page import Element, parse_html
from test.infraestructure.test_degraded_mode import _unconfigured_database, _unreachable_kafka
from test.infraestructure.test_web_root_view import PAGE, _items

CREATE = "/root_view/create"
FIELD_ENTRY = {"name": "order_id", "type": "uuid", "description": ["identificador del pedido"], "validations": ["not null"]}
SQL_ENTRY = {"name": "create_orders", "type_command": "create", "description": "Crea la tabla.",
             "sql": "CREATE TABLE orders (\n    id BIGINT PRIMARY KEY\n);"}
VALID = {"name": "orders_topic", "competence": "messaging", "type_data": "json", "description_es_ES": "pedidos",
         "description_en_US": "orders", "process_apply": ["communication", "datas"], "content": json.dumps([FIELD_ENTRY])}


def _app(pending_dir: Path) -> FastAPI:
    """Without database, with the reference applications (the shipped sample_applications.json, no test doubles)."""
    return build_test_app(database=_unconfigured_database(), kafka=_unreachable_kafka(),
                          health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60),
                          pending_resources=PendingResourceSettings(dir=pending_dir), fallback_applications=None)


async def _post(app: FastAPI, form: Dict, follow: bool = False):
    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            response = await client.post(CREATE, data=form)
            if follow and response.status_code == 303:
                return response, await client.get(response.headers["location"])
            return response, None


def _window(page: Element) -> Element:
    return page.find("form", "create-form")


def _errors(page: Element) -> Dict[str, List[str]]:
    """The errors shown next to each field (by the id of the field they describe)."""
    return {ul.attrs["id"].removeprefix("error-"): [li.text for li in ul.find_all("li")]
            for ul in _window(page).find_all("ul", "field-error")}


def _summary(page: Element) -> List[str]:
    return [li.text for li in _window(page).find(class_="form-errors").find_all("li")]


def _files(base: Path) -> List[Path]:
    return sorted(base.rglob("*.json"))


# --- opening the window -----------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_new_below_the_list_opens_the_creation_window_over_the_list(tmp_path):
    app = _app(tmp_path)
    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            page = parse_html((await client.get(PAGE)).text)
            button = page.find("footer", "page-footer").find("a", "create-new")
            response = await client.get(button.attrs["href"])

    assert button.text == "Create New" and button.attrs["href"] == CREATE
    assert response.status_code == 200
    window = _window(parse_html(response.text))
    assert window.attrs["role"] == "dialog" and window.attrs["aria-modal"] == "true"
    assert (window.attrs["method"], window.attrs["action"]) == ("post", CREATE)
    assert parse_html(response.text).find("ul", "resource-list") is not None, "the list stays behind the window"
    assert _window(parse_html(response.text)).find_all(class_="form-errors") == [], "no errors before submitting"


@pytest.mark.asyncio
async def test_the_window_has_the_fields_of_the_detail_window_as_a_form(tmp_path):
    page = parse_html((await _open_form(tmp_path)).text)
    window = _window(page)

    def control(name: str) -> Element:
        [element] = [e for e in window.elements() if e.attrs.get("name") == name]
        return element

    def options(select: Element) -> List[str]:
        return [o.attrs["value"] for o in select.find_all("option") if o.attrs["value"]]

    assert control("name").tag == "input"
    assert control("type_data").tag == "select" and options(control("type_data")) == [t.value for t in ResourceTypeData]
    assert control("competence").tag == "select" and options(control("competence")) == [d.value for d in DataUse]
    assert "multiple" not in control("type_data").attrs and "multiple" not in control("competence").attrs
    process_apply = control("process_apply")
    assert process_apply.tag == "select" and "multiple" in process_apply.attrs, "one or several"
    assert options(process_apply) == [f.value for f in FamilyResource]
    assert control("description_es_ES").tag == control("description_en_US").tag == "textarea"
    assert control("content").tag == "textarea"
    # every control has a label, and every field is mandatory
    labels = {label.attrs["for"]: label.text for label in window.find_all("label")}
    for name in ("name", "type_data", "competence", "description_es_ES", "description_en_US", "process_apply", "content"):
        assert control(name).attrs["id"] in labels, name
        assert "required" in control(name).attrs, name
    assert labels["create-content"] == "Content"
    # the same places as in the detail window
    header = window.find(class_="form-header")
    assert [e.attrs.get("name") for e in header.elements() if e.tag in ("input", "select")] == ["name", "type_data", "competence"]
    row = window.find(class_="detail-row")
    assert row.find(class_="detail-description") is not None and row.find(class_="detail-process-apply") is not None
    assert process_apply in row.find(class_="detail-process-apply").elements()
    assert control("content") in window.find(class_="detail-content").elements()


@pytest.mark.asyncio
async def test_create_is_left_of_close_in_the_top_right_corner_and_the_outside_does_not_close(tmp_path):
    app = _app(tmp_path)
    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            page = parse_html((await client.get(CREATE)).text)
            css = (await client.get("/static/main_style.css")).text

    actions = _window(page).find(class_="modal-actions")
    create, close = actions.find("button", "modal-create"), actions.find("a", "modal-close")
    assert [e for e in actions.elements() if e in (create, close)] == [create, close], "Create on the left of Close"
    assert (create.text, create.attrs["type"]) == ("Create", "submit")
    assert (close.text, close.attrs["href"]) == ("Close", PAGE)
    assert page.find(class_="modal-backdrop").tag == "div", "a click outside does not lose what was typed"
    rule = re.search(r"\.modal-actions\s*\{([^}]*)\}", css).group(1)
    assert "position: absolute" in rule and "top: 1rem" in rule and "right: 1rem" in rule


async def _open_form(tmp_path: Path):
    app = _app(tmp_path)
    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            return await client.get(CREATE)


# --- creating ------------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_completed_form_creates_the_resource_and_it_appears_in_the_list(tmp_path):
    response, page = await _post(_app(tmp_path), VALID, follow=True)

    assert response.status_code == 303
    location = urlsplit(response.headers["location"])
    assert location.path == PAGE and parse_qs(location.query) == {"created": ["orders_topic"], "pending": ["true"]}
    listed = parse_html(page.text)
    assert "orders_topic" in listed.find(class_="notice").text
    assert [item["name"] for item in _items(listed)] == ["orders_topic"]
    [written] = _files(tmp_path)
    stored = DataResources.model_validate_json(written.read_text(encoding="utf-8"))
    assert stored.description == {"es_ES": "pedidos", "en_US": "orders"}
    assert stored.process_apply == ["communication", "datas"]
    assert (stored.competence, stored.type_data, [f.name for f in stored.fields]) == ("messaging", "json", ["order_id"])


@pytest.mark.asyncio
async def test_the_form_goes_through_the_same_request_and_use_case_as_the_api(tmp_path):
    """The form and the API build the same MessagesRequestDTO and call the same inbound port with it."""
    app = build_test_app(pending_resources=PendingResourceSettings(dir=tmp_path))
    service = AsyncMock()
    service.create_message_resource.return_value = DataResources(
        name="orders_table", description={"es_ES": "tabla"}, competence="bbdd", type_data="sql", fields=[])
    app.dependency_overrides[dependencies.get_create_message_resource] = lambda: service
    app.dependency_overrides[dependencies.get_database_available] = lambda: True
    app.dependency_overrides[dependencies.get_resource_query_port_out] = lambda: _EmptyDatabase()
    api_body = {"name": "orders_table", "type": "bbdd", "type_data": "sql", "description": ["tabla", "table"],
                "process_apply_add": ["datas"], "resource": [SQL_ENTRY]}
    form = {"name": "orders_table", "competence": "bbdd", "type_data": "sql", "description_es_ES": "tabla",
            "description_en_US": "table", "process_apply": ["datas"], "content": json.dumps(SQL_ENTRY)}

    async with client_for(app) as client:
        by_form = await client.post(CREATE, data=form)
        by_api = await client.post(app.url_path_for("create_message_resource_endpoint", id_user="u1"), json=api_body)

    assert (by_form.status_code, by_api.status_code) == (303, 201)
    [form_request], [api_request] = [call.args for call in service.create_message_resource.await_args_list]
    assert isinstance(form_request, MessagesRequestDTO) and form_request == api_request
    assert parse_qs(urlsplit(by_form.headers["location"]).query) == {"created": ["orders_table"]}, "stored (not pending)"


class _EmptyDatabase:
    async def list_data_resources(self):
        return []


# --- errors: the user is told what is wrong, nothing is created --------------------------------------------------

@pytest.mark.asyncio
async def test_an_empty_form_reports_every_mandatory_field(tmp_path):
    response, _ = await _post(_app(tmp_path), {})

    assert response.status_code == 400
    page = parse_html(response.text)
    errors = _errors(page)
    assert list(errors) == ["name", "type_data", "competence", "description", "process_apply", "content"]
    assert errors["description"] == ["The description in es_ES is required.", "The description in en_US is required."]
    assert len(_summary(page)) == 7
    assert _window(page).find(class_="form-errors").attrs["role"] == "alert"
    assert _files(tmp_path) == []


@pytest.mark.asyncio
async def test_blank_values_are_missing_values(tmp_path):
    form = {**VALID, "name": "   ", "description_es_ES": " \n ", "content": "  "}

    response, _ = await _post(_app(tmp_path), form)

    assert response.status_code == 400
    assert set(_errors(parse_html(response.text))) == {"name", "description", "content"}


@pytest.mark.asyncio
@pytest.mark.parametrize("changes, field, message", [
    ({"type_data": "sql"}, "type_data", "type_data 'sql' is not valid for competence 'messaging' (valid: json)."),
    ({"competence": "unknown"}, "competence", "Unknown competence 'unknown'."),
    ({"type_data": "yaml"}, "type_data", "Unknown type_data 'yaml'."),
    ({"process_apply": ["communication", "billing"]}, "process_apply", "Unknown process_apply 'billing'."),
    ({"process_apply": []}, "process_apply", "Select at least one process_apply."),
    ({"content": "[{"}, "content", "Content is not valid JSON"),
    ({"content": "[]"}, "content", "Content needs at least one entry."),
    ({"content": "3"}, "content", "Content must be a JSON list of entries"),
    ({"content": json.dumps([SQL_ENTRY])}, "content", "resource[0] no es un DataFieldResource válido"),
    ({"name": "n" * 151}, "name", "String should have at most 150 characters"),
], ids=["type_data-not-for-competence", "unknown-competence", "unknown-type_data", "unknown-process_apply",
        "no-process_apply", "content-not-json", "content-empty", "content-not-entries", "content-wrong-model", "name-too-long"])
async def test_each_wrong_value_is_reported_on_its_field(tmp_path, changes, field, message):
    response, _ = await _post(_app(tmp_path), {**VALID, **changes})

    assert response.status_code == 400
    errors = _errors(parse_html(response.text))
    assert list(errors) == [field]
    assert any(text.startswith(message) for text in errors[field]), errors
    assert _files(tmp_path) == []


@pytest.mark.asyncio
async def test_a_process_apply_without_applications_is_reported_and_nothing_is_created(tmp_path):
    """The reference data has no application with the familly "context": the use case refuses it (as the API does)."""
    response, _ = await _post(_app(tmp_path), {**VALID, "process_apply": ["context"]})

    assert response.status_code == 400
    errors = _errors(parse_html(response.text))
    assert list(errors) == ["process_apply"] and "process_apply_add ['context']" in errors["process_apply"][0]
    assert _files(tmp_path) == []


@pytest.mark.asyncio
async def test_the_values_entered_are_kept_with_the_errors(tmp_path):
    form = {**VALID, "type_data": "md", "process_apply": ["datas", "communication"]}

    response, _ = await _post(_app(tmp_path), form)

    window = _window(parse_html(response.text))
    values = {e.attrs["name"]: e for e in window.elements() if "name" in e.attrs and e.tag in ("input", "select", "textarea")}
    assert values["name"].attrs["value"] == "orders_topic"
    assert [o.attrs["value"] for o in values["type_data"].find_all("option") if "selected" in o.attrs] == ["md"]
    assert [o.attrs["value"] for o in values["competence"].find_all("option") if "selected" in o.attrs] == ["messaging"]
    assert [o.attrs["value"] for o in values["process_apply"].find_all("option") if "selected" in o.attrs] == [
        "communication", "datas"]
    assert values["description_es_ES"].text == "pedidos" and values["description_en_US"].text == "orders"
    assert json.loads(values["content"].text) == [FIELD_ENTRY]
    assert values["type_data"].attrs["aria-invalid"] == "true" and values["type_data"].attrs["aria-describedby"] == "error-type_data"
    assert "aria-invalid" not in values["name"].attrs


@pytest.mark.asyncio
@pytest.mark.parametrize("failure, status, message", [
    (PersistenceException("commit rejected"), 500, "The resource could not be saved; nothing was created."),
    (MessagingException("broker down"), 503, "The messaging service is not available; the resource was not created."),
])
async def test_a_failure_of_the_service_is_reported_without_internal_details(tmp_path, failure, status, message):
    app = _app(tmp_path)
    service = AsyncMock()
    service.create_message_resource.side_effect = failure
    app.dependency_overrides[dependencies.get_create_message_resource] = lambda: service

    response, _ = await _post(app, VALID)

    assert response.status_code == status
    page = parse_html(response.text)
    assert _errors(page) == {} and any(message in text for text in _summary(page))
    assert failure.message not in response.text


@pytest.mark.asyncio
async def test_entered_values_are_escaped_when_shown_again(tmp_path):
    hostile = "</textarea><script>alert(1)</script>"
    response, _ = await _post(_app(tmp_path), {**VALID, "name": '"><script>alert(2)</script>', "content": hostile})

    assert "<script>alert" not in response.text
    window = _window(parse_html(response.text))
    assert [e for e in window.find_all("textarea") if e.attrs["name"] == "content"][0].text == hostile


# --- the help of the combo boxes ----------------------------------------------------------------------------------

def test_every_competence_offers_its_type_data_keys_and_an_example_that_is_a_valid_content():
    rules = competence_rules()

    assert set(rules) == {d.value for d in DataUse}
    for competence, rule in rules.items():
        form = ResourceForm(name="n", competence=competence, type_data=rule["type_data"][0], description_es_ES="d",
                            description_en_US="d", process_apply=["datas"], content=rule["example"])
        request, errors = form.validate()
        assert errors == {} and request is not None, (competence, errors)
    assert rules["bbdd"]["type_data"] == ["sql", "json"] and "type_command" in rules["bbdd"]["keys"]


@pytest.mark.asyncio
async def test_content_accepts_one_entry_without_a_list(tmp_path):
    response, _ = await _post(_app(tmp_path), {**VALID, "content": json.dumps(FIELD_ENTRY)})

    assert response.status_code == 303
    assert len(_files(tmp_path)) == 1


# --- with the database (Testcontainers / PostgreSQL) -------------------------------------------------------------

@pytest.mark.asyncio
async def test_with_the_database_the_form_stores_and_links_the_resource(database_settings, truncate_resource_tables):
    """
    End to end with the reference data of init.sql (MS_producer_question: "communication", MS_listener_question:
    "datas"): the form creates the resource in the database, it is listed and its detail shows both applications.
    """
    app = build_test_app(database=database_settings, kafka=_unreachable_kafka(),
                         health=HealthSettings(check_timeout_seconds=2, recheck_interval_seconds=60))

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            created = await client.post(CREATE, data=VALID)
            page = parse_html((await client.get(created.headers["location"])).text)
            [link] = [item.find("a", "resource-link") for item in page.find_all("li", "resource-item")
                      if item.find(class_="resource-name").text == "orders_topic"]
            detail = parse_html((await client.get(link.attrs["href"])).text)

    assert created.status_code == 303 and "pending" not in created.headers["location"]
    assert page.find(class_="data-source").attrs["data-source"] == "database"
    assert page.find(class_="notice").text == "Resource 'orders_topic' created."
    assert [li.text for li in detail.find_all("li", "detail-application")] == ["MS_listener_question", "MS_producer_question"]
