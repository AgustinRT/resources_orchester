"""
Web pages (HTML) of the service. Driving adapter: it only talks to the inbound ports (use cases).

* ``/root_view``: the resource list (every existing resource: from the database, or from the pending files
  while the database is unavailable) and the "Create New" button (below the list, always visible).
* ``/root_view?resource=<reference>``: the same page with the detail window of that resource open (each item of the
  list links to it). "Close" and a click outside the window go back to the list (``/root_view#<item>``, so the list
  scrolls back to the item); Escape does the same. Unknown reference: 404, with a "not found" window.
* ``/root_view/create``: the same page with the creation window open: a form with the fields of the detail window.
  "Create" posts it to the same address: it becomes the request of ``POST /v1/resources/{id_user}/messages/create``
  (MessagesRequestDTO) and goes through the same use case (CreateMessageResourcePortIn). Every field is mandatory;
  a problem re-opens the window with the values entered and every error (400). Success: back to the list with a
  notice (303). "Close" goes back to the list; a click outside does NOT close it (it would lose what was typed).
"""
import logging
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

from fastapi import APIRouter, Query, Request, status
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates

from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.enum.type_data import ResourceTypeData
from resources_orchester.domain.exception.domain_exceptions import NotFoundException, ValidationException
from resources_orchester.domain.exception.infrastructure_exceptions import MessagingException, PersistenceException
from resources_orchester.domain.model.pending_data_resources import PendingDataResources
from resources_orchester.domain.model.resource_listing import ListedResource
from resources_orchester.infrastructure.api_router.resource_form import (
    FIELD_LABELS,
    ResourceForm,
    competence_rules,
)
from resources_orchester.infrastructure.api_router.resource_presenter import fields_as_text
from resources_orchester.infrastructure.bootstrap.dependencies import (
    CreateMessageResourceService,
    DatabaseAvailable,
    ListResourcesService,
    ResourceDetailService,
)
from resources_orchester.infrastructure.bootstrap.settings import WEB_TEMPLATES_DIR

logger = logging.getLogger(__name__)

# Autoescaping is on for .html templates: names and descriptions come from requests and are never rendered as HTML.
templates = Jinja2Templates(directory=WEB_TEMPLATES_DIR)

# The user of the resources created from the web page (the API takes it from the URL: /{id_user}/messages/create).
WEB_FORM_USER = "root_view"


def _list_items(page_path: str, listed: List[ListedResource]) -> List[Dict[str, Any]]:
    """Each listed resource with the id of its list item (anchor) and the address of its detail window."""
    return [{"anchor": f"item-{index}", "listed": entry,
             "detail_url": f"{page_path}?{urlencode({'resource': entry.reference})}"}
            for index, entry in enumerate(listed, start=1)]


async def _page_context(request: Request, service: ListResourcesService, database_available: bool) -> Dict[str, Any]:
    """What every variant of the page needs: the list, its source and the addresses of the page."""
    page_path = request.app.url_path_for("root_page")
    return {
        "page_path": page_path,
        "items": _list_items(page_path, await service.list_resources()),
        "database_available": database_available,
        "create_url": request.app.url_path_for("create_page"),
        "detail_open": False,
        "create_open": False,
        "notice": None,
    }


def _created_notice(name: Optional[str], pending: bool) -> Optional[str]:
    if not name:
        return None
    if pending:
        return f"Resource '{name}' saved as pending: the database is unavailable, so it is not stored in it yet."
    return f"Resource '{name}' created."


async def root_page(request: Request, service: ListResourcesService, detail_service: ResourceDetailService,
                    database_available: DatabaseAvailable,
                    resource: Optional[str] = Query(None, description="Reference of the resource whose detail is shown."),
                    created: Optional[str] = Query(None, description="Name of the resource just created (notice)."),
                    pending: bool = Query(False, description="The resource just created was saved as pending."),
                    ) -> HTMLResponse:
    context = await _page_context(request, service, database_available)
    context["notice"] = _created_notice(created, pending)
    status_code = status.HTTP_200_OK
    if resource is not None:
        detail = await detail_service.get_resource_detail(resource)
        anchor = next((item["anchor"] for item in context["items"] if item["listed"].reference == resource), None)
        context.update(detail_open=True, detail=detail,
                       close_url=f"{context['page_path']}#{anchor}" if anchor else context["page_path"])
        if detail is None:
            status_code = status.HTTP_404_NOT_FOUND
        else:
            context["content"] = fields_as_text(detail.resource.fields)
    return templates.TemplateResponse(request=request, name="init.html", context=context, status_code=status_code)


def _create_window(context: Dict[str, Any], form: ResourceForm, errors: Dict[str, List[str]]) -> Dict[str, Any]:
    context.update(
        create_open=True,
        form=form,
        errors=errors,
        error_labels=FIELD_LABELS,
        close_url=context["page_path"],
        competences=[data_use.value for data_use in DataUse],
        type_data_values=[type_data.value for type_data in ResourceTypeData],
        process_apply_values=[family.value for family in FamilyResource],
        competence_rules=competence_rules(),
    )
    return context


async def create_page(request: Request, service: ListResourcesService, database_available: DatabaseAvailable) -> HTMLResponse:
    """The list with the creation window open, empty."""
    context = _create_window(await _page_context(request, service, database_available), ResourceForm(), {})
    return templates.TemplateResponse(request=request, name="init.html", context=context)


async def create_submit(request: Request, service: ListResourcesService, creator: CreateMessageResourceService,
                        database_available: DatabaseAvailable) -> Response:
    """
    Creates the resource of the form with the same request model and use case as the API. Success: 303 to the list
    (with a notice). Otherwise the window again, with the values and every error: 400 (the request is not valid, or
    no process_apply has applications), 500 (it could not be stored) or 503 (messaging unavailable).
    """
    form = ResourceForm.from_form(await request.form())
    payload, errors = form.validate()
    status_code = status.HTTP_400_BAD_REQUEST
    if payload is not None:
        try:
            created = await creator.create_message_resource(payload)
        except NotFoundException as error:
            errors = {"process_apply": [error.message]}
        except ValidationException as error:
            errors = {"form": [error.message]}
        except PersistenceException as error:
            logger.error("Web form: error de persistencia al crear el recurso '%s' (%s): %s", form.name, WEB_FORM_USER, error)
            errors = {"form": ["The resource could not be saved; nothing was created. Please try again later."]}
            status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
        except MessagingException as error:
            logger.error("Web form: mensajería no disponible al crear el recurso '%s' (%s): %s", form.name, WEB_FORM_USER, error)
            errors = {"form": ["The messaging service is not available; the resource was not created."]}
            status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        else:
            is_pending = isinstance(created, PendingDataResources)
            logger.info("Web form: recurso '%s' creado por %s%s", created.name, WEB_FORM_USER, " (pendiente)" if is_pending else "")
            query = {"created": created.name, **({"pending": "true"} if is_pending else {})}
            return RedirectResponse(f"{request.app.url_path_for('root_page')}?{urlencode(query)}",
                                    status_code=status.HTTP_303_SEE_OTHER)
    context = _create_window(await _page_context(request, service, database_available), form, errors)
    return templates.TemplateResponse(request=request, name="init.html", context=context, status_code=status_code)


async def legacy_root_page(request: Request) -> RedirectResponse:
    """The page used to be under the API prefix (/v1/resources/root_view): redirect to its address."""
    return RedirectResponse(request.app.url_path_for("root_page"), status_code=status.HTTP_308_PERMANENT_REDIRECT)


def build_web_router() -> APIRouter:
    """The HTML pages, at the root of the site (not under the API prefix) and out of the OpenAPI schema."""
    router = APIRouter()
    router.add_api_route("/root_view", root_page, methods=["GET"], response_class=HTMLResponse, include_in_schema=False)
    router.add_api_route("/root_view/create", create_page, methods=["GET"], response_class=HTMLResponse,
                         include_in_schema=False)
    router.add_api_route("/root_view/create", create_submit, methods=["POST"], response_class=HTMLResponse,
                         include_in_schema=False)
    return router
