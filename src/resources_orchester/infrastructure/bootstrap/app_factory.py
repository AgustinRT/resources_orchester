from typing import Optional

import logging

from fastapi import FastAPI, Request
from fastapi.exception_handlers import http_exception_handler
from fastapi.staticfiles import StaticFiles
from sqlalchemy.exc import OperationalError

from resources_orchester.infrastructure.api_router.router import build_router, remove_unused_validation_responses
from resources_orchester.infrastructure.api_router.web_manger import build_web_router
from resources_orchester.infrastructure.bootstrap.dependencies import database_unavailable
from resources_orchester.infrastructure.bootstrap.dependency_monitor import DependencyMonitor
from resources_orchester.infrastructure.bootstrap.lifespan import lifespan
from resources_orchester.infrastructure.bootstrap.settings import WEB_STATIC_DIR, Settings, load_settings

logger = logging.getLogger(__name__)


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    """
    Application factory. Settings are loaded once here (or injected, e.g. by tests) and kept in
    ``app.state.settings``; the lifespan builds the app-scoped resources from them.
    """
    settings = settings or load_settings()

    app = FastAPI(
        title="general resources orchestator",
        description="application for manage de RAG to use from multiple MS and MCPs, give an API to update and revies the resources and share updates to MCPs",
        version="0.0.1",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.mount("/static", StaticFiles(directory=WEB_STATIC_DIR), name="static")
    app.include_router(build_router(settings.api))
    app.include_router(build_web_router())

    generate_openapi = app.openapi

    def openapi() -> dict:
        """FastAPI's schema (built once and cached), without the 422 of the routes that answer 400 instead."""
        if app.openapi_schema is None:
            app.openapi_schema = remove_unused_validation_responses(generate_openapi())
        return app.openapi_schema

    app.openapi = openapi  # type: ignore[method-assign]

    @app.get("/")
    async def root():
        return {
            "message": app.description,
            "version": app.version
        }

    @app.get("/health")
    async def health(request: Request):
        """
        Always 200 while the server is up (it keeps serving in degraded mode). ``status`` is "ok" when
        every dependency is available and "degraded" otherwise; ``dependencies`` gives the details.
        """
        monitor: DependencyMonitor = request.app.state.dependency_monitor
        return {
            "status": "degraded" if monitor.degraded else "ok",
            "dependencies": {name: dep.as_dict() for name, dep in monitor.snapshot().items()},
        }

    @app.exception_handler(OperationalError)
    async def database_operational_error(request: Request, error: OperationalError):
        """
        The database failed while serving a request (e.g. it went down after the last check): answer
        503 instead of a bare 500 and ask the monitor to re-check now, so the next requests get the
        fast 503 of the degraded mode (and the workers pause) if it is really down.
        """
        logger.error("Database error on %s %s: %s", request.method, request.url.path, str(error).splitlines()[0])
        monitor: DependencyMonitor | None = getattr(request.app.state, "dependency_monitor", None)
        if monitor is not None:
            monitor.request_check()
        return await http_exception_handler(request, database_unavailable("Error de conexión con la base de datos"))

    return app
