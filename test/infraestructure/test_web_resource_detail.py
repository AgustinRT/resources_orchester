"""
Detail window of the resource list (/root_view): clicking an item (its link) opens a pop-up with the resource's
name, type_data, competence, description, the applications of process_apply (Application.name) and its content
("Content" text box). "Close" (top-right) and a click outside the window go back to the list. Real application
(create_app, DI, router, template). No Docker needed: the database is unavailable or replaced by a test double.
"""
import html
import re
from pathlib import Path
from typing import List
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi import FastAPI

from resources_orchester.domain.enum.context_type import ContextType
from resources_orchester.domain.enum.sql_command_type import SqlCommandType
from resources_orchester.domain.model.application import Application
from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource
from resources_orchester.infrastructure.api_router.resource_presenter import SEPARATOR, fields_as_text
from resources_orchester.infrastructure.bootstrap.settings import HealthSettings, PendingResourceSettings
from resources_orchester.infrastructure.persistence.pending.file_pending_resource_store import FilePendingResourceStore

from test.infraestructure.app_tester import build_test_app, client_for
from test.infraestructure.html_page import Element, parse_html
from test.infraestructure.test_degraded_mode import _unconfigured_database, _unreachable_kafka
from test.infraestructure.test_web_root_view import PAGE, _app_with_database, _app_without_database

SQL = "CREATE TABLE orders (\n    id BIGINT PRIMARY KEY\n);"
MARKDOWN = "# Orders\n\n* publishes `orders`\n    indented line"
FIELDS = [DataFieldResource(name="order_id", type="uuid", description={"es_ES": "identificador"}, validations=["not null", "uuid"]),
          RelationalDataResource(name="create_orders", type_command=SqlCommandType.CREATE, description="Crea la tabla.", sql=SQL),
          ContextDataResource(name="overview", type_context=ContextType.TECHNIC, description="Visión general.", context=MARKDOWN)]
ORDERS = DataResources(name="orders_topic", competence="messaging", type_data="json", fields=FIELDS,
                       description={"es_ES": "pedidos", "en_US": "orders"})
ACCOUNTS = DataResources(name="accounts_table", competence="bbdd", type_data="sql", fields=[], description={"es_ES": "cuentas"})


def _application(application_id: int, name: str) -> Application:
    return Application(application_id=application_id, name=name, description="d", type_application_id=1)


PRODUCER, LISTENER = _application(1, "MS_producer_question"), _application(2, "MS_listener_question")


async def _open(app: FastAPI, url: str):
    async with client_for(app) as client:
        return await client.get(url)


def _item_links(page: Element) -> List[Element]:
    return [item.find("a", "resource-link") for item in page.find("ul", "resource-list").find_all("li", "resource-item")]


async def _click_item(app: FastAPI, name: str):
    """What a click on the item does: follow its link. Returns (list page, detail response)."""
    async with client_for(app) as client:
        page = parse_html((await client.get(PAGE)).text)
        [link] = [a for a in _item_links(page) if a.find(class_="resource-name").text == name]
        return page, await client.get(link.attrs["href"])


def _modal(page: Element) -> Element:
    return page.find("section", "modal")


# --- opening the window --------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_every_list_item_links_to_its_detail_window(tmp_path):
    app = _app_with_database([ORDERS, ACCOUNTS], tmp_path)          # ids: orders 1, accounts 2 (listed by name)

    page = parse_html((await _open(app, PAGE)).text)

    links = _item_links(page)
    assert [urlsplit(a.attrs["href"]).path for a in links] == [PAGE, PAGE]
    assert [parse_qs(urlsplit(a.attrs["href"]).query)["resource"] for a in links] == [["2"], ["1"]]
    assert page.find_all(class_="modal-layer") == [], "no window until an item is clicked"


@pytest.mark.asyncio
async def test_clicking_an_item_opens_its_detail_window_over_the_list(tmp_path):
    app = _app_with_database([ORDERS, ACCOUNTS], tmp_path, links={1: [LISTENER, PRODUCER]})

    list_page, response = await _click_item(app, "orders_topic")

    assert response.status_code == 200
    page = parse_html(response.text)
    modal = _modal(page)
    assert modal.attrs["role"] == "dialog" and modal.attrs["aria-modal"] == "true"
    assert modal.find(class_="detail-name").text == "orders_topic"
    assert [a.find(class_="resource-name").text for a in _item_links(page)] == ["accounts_table", "orders_topic"], \
        "the list stays behind the window"
    assert "has-modal" in page.find("body").classes


@pytest.mark.asyncio
async def test_the_window_shows_every_detail_in_its_place(tmp_path):
    app = _app_with_database([ORDERS], tmp_path, links={1: [LISTENER, PRODUCER]})

    modal = _modal(parse_html((await _click_item(app, "orders_topic"))[1].text))

    # name (top-left), then type_data, then competence: the header, in this order
    header = modal.find("header", "detail-header")
    assert [(e.tag, e.text) for e in header.elements()] == [("h2", "orders_topic"), ("span", "json"), ("span", "messaging")]
    assert [e.classes[-1] for e in header.elements()] == ["detail-name", "detail-type-data", "detail-competence"]
    # description (left) and process_apply (right, a vertical list of Application.name) in one row, below the name
    row = modal.find(class_="detail-row")
    description, process_apply = row.find(class_="detail-description"), row.find(class_="detail-process-apply")
    assert [e for e in row.elements() if e in (description, process_apply)] == [description, process_apply]
    assert {dt.text: dd.text for dt, dd in zip(description.find_all("dt"), description.find_all("dd"))} == ORDERS.description
    assert [li.text for li in process_apply.find("ul", "detail-applications").find_all("li")] == [
        "MS_listener_question", "MS_producer_question"]
    # "Content": a text box with the fields, below both
    content = modal.find(class_="detail-content")
    elements = modal.elements()
    assert elements.index(content) > elements.index(row)
    assert content.find("label").text == "Content" and content.find("label").attrs["for"] == "detail-content-text"
    box = content.find("textarea")
    assert box.attrs["id"] == "detail-content-text" and "readonly" in box.attrs
    assert box.attrs["wrap"] == "off", "lines (SQL, documents) are never wrapped: the box scrolls instead"
    assert box.text == " ".join(fields_as_text(FIELDS).split())


@pytest.mark.asyncio
async def test_the_content_box_keeps_sql_and_documents_exactly(tmp_path):
    app = _app_with_database([ORDERS], tmp_path)

    body = (await _click_item(app, "orders_topic"))[1].text

    raw = re.search(r'<textarea[^>]*id="detail-content-text"[^>]*>(.*?)</textarea>', body, re.S).group(1)
    assert "\n" + SQL + "\n" in raw and "\n" + MARKDOWN in raw, "line breaks and indentation as stored"
    assert html.unescape(raw) == fields_as_text(FIELDS), "the text box holds exactly the content text"


def test_the_content_text_of_every_kind_of_field():
    text = fields_as_text(FIELDS)

    blocks = text.split(SEPARATOR)
    assert blocks[0] == "[field] order_id\ntype: uuid\ndescription (es_ES): identificador\nvalidations: not null; uuid"
    assert blocks[1] == "[sql: create] create_orders\ndescription: Crea la tabla.\nsql:\n" + SQL
    assert blocks[2] == "[context: technic] overview\ndescription: Visión general.\ncontext:\n" + MARKDOWN
    assert fields_as_text([]) == ""


@pytest.mark.asyncio
async def test_a_resource_without_applications_or_content(tmp_path):
    app = _app_with_database([ACCOUNTS], tmp_path)

    modal = _modal(parse_html((await _click_item(app, "accounts_table"))[1].text))

    assert [li.text for li in modal.find("ul", "detail-applications").find_all("li")] == ["none"]
    assert modal.find("textarea").text == ""


# --- closing the window --------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_close_and_a_click_outside_go_back_to_the_list_at_the_item(tmp_path):
    app = _app_with_database([ORDERS, ACCOUNTS], tmp_path)

    _, response = await _click_item(app, "orders_topic")

    page = parse_html(response.text)
    anchor = next(item.attrs["id"] for item in page.find_all("li", "resource-item")
                  if item.find(class_="resource-name").text == "orders_topic")
    close = page.find("a", "modal-close")
    outside = page.find("a", "modal-backdrop")
    assert close.text == "Close"
    assert close.attrs["href"] == outside.attrs["href"] == f"{PAGE}#{anchor}"
    assert f'window.location.href = "{PAGE}#{anchor}"' in response.text, "Escape closes it too"
    layer = page.find(class_="modal-layer")
    assert [e for e in layer.elements() if e in (outside, _modal(page))] == [outside, _modal(page)], \
        "the outside is not part of the window: clicks inside never reach it"
    back = await _open(app, close.attrs["href"].split("#")[0])
    assert back.status_code == 200 and parse_html(back.text).find_all(class_="modal-layer") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("reference", ["999", "not-an-id", "../../etc/passwd"])
async def test_an_unknown_resource_answers_404_with_a_window_that_goes_back_to_the_list(tmp_path, reference):
    app = _app_with_database([ORDERS], tmp_path)

    response = await _open(app, f"{PAGE}?resource={reference}")

    assert response.status_code == 404
    page = parse_html(response.text)
    assert _modal(page).find(class_="detail-name").text == "Resource not found"
    assert page.find("a", "modal-close").attrs["href"] == PAGE
    assert [a.find(class_="resource-name").text for a in _item_links(page)] == ["orders_topic"]


# --- without database: the pending files ------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_without_database_a_new_resource_opens_with_the_applications_of_the_shipped_file(tmp_path):
    """
    End to end with the reference data (no test doubles): created through the API without database, listed from its
    pending file, and its window shows the applications of its process_apply found in sample_applications.json.
    """
    app = build_test_app(database=_unconfigured_database(), kafka=_unreachable_kafka(),
                         health=HealthSettings(check_timeout_seconds=0.5, recheck_interval_seconds=60),
                         pending_resources=PendingResourceSettings(dir=tmp_path), fallback_applications=None)
    payload = {"name": "questions_topic", "type": "bbdd", "type_data": "sql", "description": ["es_ES preguntas"],
               "process_apply_add": ["datas", "communication"],
               "resource": [{"name": "create_questions", "type_command": "create", "description": "Crea la tabla.", "sql": SQL}]}

    async with app.router.lifespan_context(app):
        async with client_for(app) as client:
            created = await client.post(app.url_path_for("create_message_resource_endpoint", id_user="u1"), json=payload)
            page = parse_html((await client.get(PAGE)).text)
            [link] = _item_links(page)
            detail = await client.get(link.attrs["href"])

    assert created.status_code == 202
    assert parse_qs(urlsplit(link.attrs["href"]).query)["resource"] == [created.headers["X-Pending-Reference"]]
    modal = _modal(parse_html(detail.text))
    assert detail.status_code == 200
    assert [li.text for li in modal.find_all("li", "detail-application")] == ["MS_listener_question", "MS_producer_question"]
    assert "CREATE TABLE orders" in modal.find("textarea").text


@pytest.mark.asyncio
@pytest.mark.parametrize("reference", ["missing.json", "../outside.json", "/etc/passwd"])
async def test_without_database_an_unknown_or_outside_reference_is_not_found(tmp_path, reference):
    (tmp_path / "outside.json").write_text(ORDERS.model_dump_json(), encoding="utf-8")
    pending = tmp_path / "pending"
    await FilePendingResourceStore(pending).save_pending(ORDERS)

    app = _app_without_database(pending)
    async with app.router.lifespan_context(app):
        response = await _open(app, f"{PAGE}?resource={reference}")

    assert response.status_code == 404


# --- safety and style ------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_detail_data_is_escaped_never_rendered_as_html(tmp_path):
    hostile = DataResources(name="x<script>alert(1)</script>", competence="messaging", type_data="json",
                            description={"es_ES": "<img src=x onerror=alert(2)>"},
                            fields=[RelationalDataResource(name="n", type_command=SqlCommandType.CREATE, description="d",
                                                           sql="</textarea><script>alert(3)</script>")])
    app = _app_with_database([hostile], tmp_path, links={1: [_application(9, "<b>app</b>")]})

    response = await _open(app, f"{PAGE}?resource=1")

    assert "<script>alert" not in response.text and "<img src=x" not in response.text and "<b>app</b>" not in response.text
    assert "&lt;/textarea&gt;&lt;script&gt;" in response.text
    modal = _modal(parse_html(response.text))
    assert modal.find(class_="detail-name").text == "x<script>alert(1)</script>"


@pytest.mark.asyncio
async def test_the_stylesheet_sizes_and_places_the_window_as_required(tmp_path):
    async with client_for(build_test_app()) as client:
        css = (await client.get("/static/main_style.css")).text

    def rule(selector: str) -> str:
        match = re.search(r"(?:^|\n)" + re.escape(selector) + r"\s*\{([^}]*)\}", css)
        assert match, selector
        return match.group(1)

    layer, outside, modal, close = rule(".modal-layer"), rule(".modal-backdrop"), rule(".modal"), rule(".modal-actions")
    assert "position: fixed" in layer and "align-items: center" in layer and "justify-content: center" in layer
    assert "position: absolute" in outside and all(f"{side}: 0" in outside for side in ("top", "right", "bottom", "left"))
    assert "width: 80vw" in modal and "height: 75vh" in modal
    assert "position: absolute" in close and "top: 1rem" in close and "right: 1rem" in close
    assert "width: 66.6667%" in rule(".detail-description") and "width: 33.3333%" in rule(".detail-process-apply")
    assert "display: flex" in rule(".detail-row") and "width: 100%" in rule(".detail-content-text")
