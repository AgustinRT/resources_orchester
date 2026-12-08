"""
Web page /root_view: "Resource List" title, the scrollable list of every existing resource (name, competence,
type_data, description) and the "create new" button. With the database, the resources come from it; without it,
from the pending files (src/temp_resource/persist_pending by default; a tmp_path here). Real application (create_app,
lifespan, DI, router, template). No Docker needed: the database is either unavailable or replaced by a test double.
"""
import re
from pathlib import Path
from typing import Dict, List, Optional

import pytest
from fastapi import FastAPI

from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.model.application import Application
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.stored_data_resource import StoredDataResource
from resources_orchester.infrastructure.bootstrap import dependencies
from resources_orchester.infrastructure.bootstrap.settings import HealthSettings, PendingResourceSettings
from resources_orchester.infrastructure.persistence.pending.file_pending_resource_store import FilePendingResourceStore

from test.infraestructure.app_tester import build_test_app, client_for
from test.infraestructure.html_page import Element, parse_html
from test.infraestructure.test_degraded_mode import _unconfigured_database, _unreachable_kafka

PAGE = "/root_view"


def _resource(name: str, competence: str = "messaging", type_data: str = "json", **description: str) -> DataResources:
    return DataResources(name=name, description=description or {"es_ES": f"{name} es", "en_US": f"{name} en"},
                         competence=competence, type_data=type_data, fields=[])


def _app_without_database(pending_dir: Path) -> FastAPI:
    return build_test_app(database=_unconfigured_database(), kafka=_unreachable_kafka(),
                          health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60),
                          pending_resources=PendingResourceSettings(dir=pending_dir))


class _DatabaseResources:
    """ResourceQueryPortOut double: what the database holds (ids 1, 2... in the given order) and its links."""

    def __init__(self, resources: List[DataResources], links: Optional[Dict[int, List[Application]]] = None):
        self.stored = {index: resource for index, resource in enumerate(resources, start=1)}
        self.links = links or {}

    async def list_data_resources(self) -> List[StoredDataResource]:
        return [StoredDataResource(dictionary_id=i, data_use=DataUse.MESSAGING, resource=r)
                for i, r in sorted(self.stored.items(), key=lambda item: item[1].name)]

    async def get_data_resource(self, dictionary_id: int) -> Optional[StoredDataResource]:
        resource = self.stored.get(dictionary_id)
        return None if resource is None else StoredDataResource(dictionary_id=dictionary_id, data_use=DataUse.MESSAGING,
                                                                 resource=resource)

    async def get_linked_applications(self, dictionary_id: int) -> List[Application]:
        return self.links.get(dictionary_id, [])

    async def search_data_resources_by_name(self, name_fragment, data_use=None):
        raise AssertionError("not used by the page")


def _app_with_database(resources: List[DataResources], pending_dir: Path,
                       links: Optional[Dict[int, List[Application]]] = None) -> FastAPI:
    app = build_test_app(pending_resources=PendingResourceSettings(dir=pending_dir))
    database = _DatabaseResources(resources, links)
    app.dependency_overrides[dependencies.get_database_available] = lambda: True
    app.dependency_overrides[dependencies.get_resource_query_port_out] = lambda: database
    return app


async def _get_page(app: FastAPI, with_lifespan: bool = True):
    async def get():
        async with client_for(app) as client:
            return await client.get(PAGE)
    if not with_lifespan:
        return await get()
    async with app.router.lifespan_context(app):
        return await get()


def _items(page: Element) -> List[dict]:
    """name, competence, type_data and description (language -> text) of every listed resource, in order."""
    items = []
    for item in page.find("ul", "resource-list").find_all("li", "resource-item"):
        terms, texts = item.find_all("dt"), item.find_all("dd")
        items.append({"name": item.find(class_="resource-name").text,
                      "competence": item.find(class_="resource-competence").text,
                      "type_data": item.find(class_="resource-type-data").text,
                      "description": {dt.text: dd.text for dt, dd in zip(terms, texts)}})
    return items


def _as_item(resource: DataResources) -> dict:
    return {"name": resource.name, "competence": resource.competence, "type_data": resource.type_data,
            "description": resource.description}


# --- the page -------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_the_page_has_the_title_the_list_box_and_the_create_button_in_that_order(tmp_path):
    response = await _get_page(_app_without_database(tmp_path))

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    page = parse_html(response.text)
    title, box, button = page.find("h1", "page-title"), page.find("section", "resource-list-box"), page.find("a", "brutal-button")
    assert title.text == "Resource List"
    assert button.text == "Create New"
    order = [e for e in page.elements() if e in (title, box, button)]
    assert order == [title, box, button], "title above the list, button below it"
    assert box.find("ul", "resource-list") is not None
    assert page.find("link").attrs["href"].endswith("/static/main_style.css")


@pytest.mark.asyncio
async def test_create_new_is_centered_below_the_list_and_opens_the_creation_window(tmp_path):
    app = _app_without_database(tmp_path)
    page = parse_html((await _get_page(app)).text)

    button = page.find("a", "brutal-button")
    footer = page.find("footer", "page-footer")

    assert button in footer.elements() and button.attrs["href"] == app.url_path_for("create_page")
    async with client_for(app) as client:
        css = (await client.get("/static/main_style.css")).text
    footer_rule = re.search(r"\.page-footer\s*\{([^}]*)\}", css).group(1)
    assert "justify-content: center" in footer_rule and "flex: none" in footer_rule, "centered, never shrunk away"


@pytest.mark.asyncio
async def test_the_old_address_redirects_to_the_page(tmp_path):
    app = _app_without_database(tmp_path)
    async with client_for(app) as client:
        response = await client.get(app.url_path_for("legacy_root_page"))

    assert response.status_code == 308 and response.headers["location"] == PAGE


@pytest.mark.asyncio
async def test_the_page_is_not_part_of_the_api_schema(tmp_path):
    app = _app_without_database(tmp_path)
    async with client_for(app) as client:
        paths = (await client.get("/openapi.json")).json()["paths"]

    assert not [path for path in paths if path.endswith("root_view")]


# --- without database: the pending files ---------------------------------------------------------------

@pytest.mark.asyncio
async def test_without_database_no_pending_files_is_an_empty_list(tmp_path):
    page = parse_html((await _get_page(_app_without_database(tmp_path / "not_created_yet"))).text)

    assert _items(page) == []
    assert page.find("ul", "resource-list").find_all("li") == []
    assert page.find(class_="data-source").attrs["data-source"] == "pending"


@pytest.mark.asyncio
async def test_without_database_the_pending_files_are_listed_with_their_data(tmp_path):
    store = FilePendingResourceStore(tmp_path)
    resources = [_resource("orders_topic"), _resource("accounts", "bbdd", "sql", es_ES="tabla de cuentas"),
                 _resource("guide", "technical_context", "md", es_ES="guía", en_US="guide")]
    for resource in resources:
        await store.save_pending(resource)

    page = parse_html((await _get_page(_app_without_database(tmp_path))).text)

    assert _items(page) == [_as_item(r) for r in sorted(resources, key=lambda r: r.name)]
    assert "3 resources" in page.find(class_="data-source").text


@pytest.mark.asyncio
async def test_without_database_a_resource_created_through_the_api_appears_in_the_list(tmp_path):
    app = _app_without_database(tmp_path)
    payload = {"name": "new_topic", "type": "messaging", "type_data": "json", "description": ["es_ES nuevo", "en_US new"],
               "process_apply_add": ["communication"]}

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            before = _items(parse_html((await client.get(PAGE)).text))
            created = await client.post(app.url_path_for("create_message_resource_endpoint", id_user="u1"), json=payload)
            after = _items(parse_html((await client.get(PAGE)).text))

    assert before == [] and created.status_code == 202
    assert after == [{"name": "new_topic", "competence": "messaging", "type_data": "json",
                      "description": created.json()["description"]}]


@pytest.mark.asyncio
async def test_without_database_the_shipped_applications_file_lets_new_resources_appear(tmp_path):
    """
    No test doubles: the applications come from the shipped sample file (MS_producer_question: "communication",
    MS_listener_question: "datas"). A resource linked to them is created (202) and listed; "context" finds none (400).
    """
    app = build_test_app(database=_unconfigured_database(), kafka=_unreachable_kafka(),
                         health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60),
                         pending_resources=PendingResourceSettings(dir=tmp_path), fallback_applications=None)
    create_url = app.url_path_for("create_message_resource_endpoint", id_user="u1")
    payload = {"name": "questions_topic", "type": "messaging", "type_data": "json", "description": ["es_ES preguntas"]}

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            created = await client.post(create_url, json={**payload, "process_apply_add": ["communication", "datas"]})
            rejected = await client.post(create_url, json={**payload, "name": "orphan", "process_apply_add": ["context"]})
            listed = _items(parse_html((await client.get(PAGE)).text))

    assert (created.status_code, rejected.status_code) == (202, 400)
    assert [item["name"] for item in listed] == ["questions_topic"]


@pytest.mark.asyncio
async def test_an_unreadable_pending_file_does_not_break_the_page(tmp_path):
    await FilePendingResourceStore(tmp_path).save_pending(_resource("orders_topic"))
    (tmp_path / "messaging" / "json" / "broken.json").write_text("{", encoding="utf-8")

    response = await _get_page(_app_without_database(tmp_path))

    assert response.status_code == 200
    assert [item["name"] for item in _items(parse_html(response.text))] == ["orders_topic"]


# --- with database: the database resources ---------------------------------------------------------------

@pytest.mark.asyncio
async def test_with_database_the_database_resources_are_listed_and_not_the_pending_files(tmp_path):
    await FilePendingResourceStore(tmp_path).save_pending(_resource("only_pending"))
    stored = [_resource("zeta_topic"), _resource("alpha_table", "bbdd", "sql")]

    page = parse_html((await _get_page(_app_with_database(stored, tmp_path), with_lifespan=False)).text)

    assert _items(page) == [_as_item(stored[1]), _as_item(stored[0])]
    assert page.find(class_="data-source").attrs["data-source"] == "database"


@pytest.mark.asyncio
async def test_with_an_empty_database_the_list_is_empty(tmp_path):
    page = parse_html((await _get_page(_app_with_database([], tmp_path), with_lifespan=False)).text)

    assert _items(page) == []


# --- safety and robustness -------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_resource_data_is_escaped_never_rendered_as_html(tmp_path):
    hostile = _resource("<script>alert('name')</script>", es_ES="<img src=x onerror=alert(1)>")

    response = await _get_page(_app_with_database([hostile], tmp_path), with_lifespan=False)

    assert "<script>alert" not in response.text and "<img src=x" not in response.text
    assert "&lt;script&gt;" in response.text
    assert _items(parse_html(response.text))[0]["name"] == "<script>alert('name')</script>"


@pytest.mark.asyncio
async def test_the_page_and_its_stylesheet_do_not_depend_on_the_working_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)     # templates and static files are located relative to the package
    app = _app_with_database([_resource("orders_topic")], tmp_path)

    async with client_for(app) as client:
        page, css = await client.get(PAGE), await client.get("/static/main_style.css")

    assert page.status_code == 200 and css.status_code == 200
    assert css.headers["content-type"].startswith("text/css")


@pytest.mark.asyncio
async def test_the_stylesheet_sizes_and_centers_the_list_as_required(tmp_path):
    async with client_for(build_test_app()) as client:
        css = (await client.get("/static/main_style.css")).text

    def rule(selector: str) -> str:
        match = re.search(re.escape(selector) + r"\s*\{([^}]*)\}", css)
        assert match, selector
        return match.group(1)

    box, main, body, title = rule(".resource-list-box"), rule(".page-main"), rule("body.resources-page"), rule(".page-header")
    assert "width: 82.5vw" in box and "max-height: 50vh" in box and "overflow-y: auto" in box
    assert "border: var(--brutal-border-strong-width) solid" in box and "--brutal-border-strong-width: 4px" in css
    assert "min-height: 0" in box and "flex: 0 1 auto" in box, "shrinks so the title and the button stay visible"
    assert "align-items: center" in main and "justify-content: center" in main
    assert "height: 100vh" in body and "flex-direction: column" in body
    assert "text-align: left" in title
