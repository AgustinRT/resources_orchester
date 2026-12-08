import logging
from typing import Annotated, Any, Callable, Coroutine, Dict, List, Optional
from fastapi import APIRouter, Body, HTTPException, Query, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from resources_orchester.domain.api_dtos.messages_request_dto import EXAMPLE_REQUEST, MessagesRequestDTO
from resources_orchester.domain.api_dtos.resource_access_dto import (
    ResourceAccessDTO,
    ResourceAccessListResponseDTO,
    ResourceAccessMatchDTO,
    ResourceAccessRegisteredResponseDTO,
    ResourceAccessRequestDTO,
    ResourceAccessSimilarResponseDTO,
)
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.exception.domain_exceptions import NotFoundException, ValidationException
from resources_orchester.domain.exception.infrastructure_exceptions import (
    EmbeddingException,
    MessagingException,
    PersistenceException,
)
from resources_orchester.infrastructure.api_router.web_manger import legacy_root_page
from resources_orchester.infrastructure.bootstrap.dependencies import (
    CreateMessageResourceService,
    ResourceAccessService,
    SearchResourcesService,
)
from resources_orchester.infrastructure.bootstrap.settings import ApiSettings
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.pending_data_resources import PendingDataResources

PENDING_REFERENCE_HEADER = "X-Pending-Reference"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

CREATE_RESOURCE_EXAMPLES = {
    "contract_http": {"summary": "Contrato HTTP (json): campos", "value": EXAMPLE_REQUEST},
    "messaging": {"summary": "Mensajería (json): campos", "value": {
        "name": "orders_topic", "type": "messaging", "type_data": "json", "description": ["es_ES pedidos", "en_US orders"],
        "process_apply_add": ["communication"],
        "resource": [{"name": "order_id", "type": "uuid", "description": ["identificador"]}]}},
    "bbdd": {"summary": "Base de datos (sql): código SQL", "value": {
        "name": "orders_table", "type": "bbdd", "type_data": "sql", "description": ["es_ES tabla de pedidos"],
        "process_apply_add": ["datas"],
        "resource": [{"name": "create_orders", "type_command": "create", "description": "Crea la tabla de pedidos.",
                      "sql": "CREATE TABLE orders (\n    id BIGINT PRIMARY KEY\n);"}]}},
    "technical_context": {"summary": "Contexto técnico (md): documento", "value": {
        "name": "orders_architecture", "type": "technical_context", "type_data": "md", "description": ["es_ES arquitectura"],
        "process_apply_add": ["context"],
        "resource": [{"name": "overview", "type_context": "technic", "description": "Visión general del servicio de pedidos.",
                      "context": "# Pedidos\n\nEl servicio publica en el topic `orders`."}]}},
    "invalid_combination": {"summary": "Inválido: technical_context solo admite md (400)", "value": {
        "name": "foo_resource", "type": "technical_context", "type_data": "sql", "description": ["es_ES d"]}},
    "missing_name": {"summary": "Inválido: sin name (400)", "value": {
        "type": "messaging", "type_data": "json", "description": ["es_ES d"]}},
}

INVALID_REQUEST_MESSAGE = "Petición no válida; el recurso no se ha creado."
INVALID_REQUEST_STATUS_EXTENSION = "x-invalid-request-status"


def remove_unused_validation_responses(openapi_schema: Dict[str, Any]) -> Dict[str, Any]:
    """Drops the default 422 response of the operations that answer invalid requests with 400 (never 422)."""
    for path in openapi_schema.get("paths", {}).values():
        for operation in path.values():
            if isinstance(operation, dict) and operation.get(INVALID_REQUEST_STATUS_EXTENSION) == status.HTTP_400_BAD_REQUEST:
                operation.get("responses", {}).pop("422", None)
    return openapi_schema


def _invalid_request_errors(error: RequestValidationError) -> List[Dict[str, str]]:
    """One {"field", "message"} per problem, JSON-safe (the raw errors may hold exception objects)."""
    problems = []
    for item in error.errors():
        location = [str(part) for part in item.get("loc", ()) if part != "body"]
        message = str(item.get("msg", "")).removeprefix("Value error, ")
        problems.append({"field": ".".join(location) or "body", "message": message})
    return problems


class BadRequestOnInvalidBodyRoute(APIRoute):
    """
    Route whose invalid requests (body or parameters that do not match the DTO: missing or wrong name, type,
    type_data, resource...) answer 400 Bad Request instead of FastAPI's default 422, with every problem listed:
    {"detail": {"message", "detalle", "errors": [{"field", "message"}]}}. Only the routes that use it are affected.
    Its operations are marked in OpenAPI (``x-invalid-request-status: 400``) so the 422 FastAPI documents by default
    is removed from them (``remove_unused_validation_responses``).
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.openapi_extra = {**(self.openapi_extra or {}), INVALID_REQUEST_STATUS_EXTENSION: status.HTTP_400_BAD_REQUEST}

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def handler_with_bad_request(request: Request) -> Response:
            try:
                return await handler(request)
            except RequestValidationError as error:
                problems = _invalid_request_errors(error)
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail={
                    "message": INVALID_REQUEST_MESSAGE,
                    "detalle": " | ".join(f"{p['field']}: {p['message']}" for p in problems),
                    "errors": problems,
                })

        return handler_with_bad_request


async def create_message_resource_endpoint(
    payload_message: Annotated[MessagesRequestDTO, Body(openapi_examples=CREATE_RESOURCE_EXAMPLES)],
    id_user: str,
    service: CreateMessageResourceService,
    response: Response,
):
    """
    Endpoint que gestiona la creación de recursos de Mensajería.
    Flujo: DTO (HTTP) -> Service Layer (Caso de Uso) -> Domain Model.

    201: recurso guardado en la base de datos. 202: base de datos no disponible, el recurso se ha
    guardado en el almacén alternativo (pendiente de persistir); su referencia va en X-Pending-Reference.
    400: la petición no es válida (p. ej. sin name, type ausente o desconocido, una combinación type /
    type_data no permitida, entradas de resource que no son del modelo del type o un campo desconocido), o
    ninguna entrada de process_apply_add corresponde a una aplicación registrada (por su familly).
    El recurso se asocia a todas las aplicaciones cuya familly (location_application ->> 'familly') es una de
    las entradas de process_apply_add.
    """
    try:
        created_resource = await service.create_message_resource(payload_message)
        if isinstance(created_resource, PendingDataResources):
            logger.warning("Base de datos no disponible: recurso '%s' del usuario %s guardado como pendiente (%s)",
                           created_resource.name, id_user, created_resource.pending_reference)
            response.status_code = status.HTTP_202_ACCEPTED
            response.headers[PENDING_REFERENCE_HEADER] = created_resource.pending_reference
        return created_resource

    except PersistenceException as e:
        # La transacción no se ha podido confirmar (p. ej. fallo en el COMMIT): nada se ha guardado
        # ni se publicará. Es un error del servidor, no del cliente.
        logger.error(f"Error de persistencia al crear mensaje para usuario {id_user}: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail={
                "message": "No se ha podido guardar el recurso; no se ha creado ni notificado.",
                "detalle": "Error de persistencia"
            }
        )
    except ValidationException as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"message": INVALID_REQUEST_MESSAGE, "detalle": e.message}
        )
    except NotFoundException as e:
        # Ninguna entrada de process_apply_add corresponde a una aplicación registrada: nada se guarda ni se publica.
        logger.warning(f"Recurso no creado para usuario {id_user}: {e.message}")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"message": INVALID_REQUEST_MESSAGE, "detalle": e.message}
        )
    except MessagingException as e:
        # El broker no está disponible: no es un error del cliente. La transacción se revierte.
        logger.error(f"Kafka no disponible al crear mensaje para usuario {id_user}: {e}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "message": "Servicio de mensajería no disponible; el recurso no se ha creado.",
                "detalle": e.message
            }
        )
    except Exception as e:
        
        logger.error(f"Error al crear mensaje para usuario {id_user}: {e}")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, 
            detail={
                "message": "Fallo en el proceso de creación de recurso.",
                "detalle": str(e) 
            }
        )


async def search_resources_endpoint(
    service: SearchResourcesService,
    name: Annotated[str, Query(min_length=1, max_length=150, description="Fragmento del nombre del recurso (coincidencia parcial, sin distinguir mayúsculas/minúsculas).")],
    data_use: Annotated[Optional[DataUse], Query(alias="type", description="Tipo de recurso por el que filtrar. Si se omite se buscan todos los tipos.")] = None,
):
    """
    Endpoint de consulta de recursos persistidos por nombre y, opcionalmente, por tipo.
    Flujo: Query params (HTTP) -> Service Layer (Caso de Uso) -> Puerto de lectura -> Domain Models.
    Devuelve una lista (vacía si no hay coincidencias).
    """
    try:
        return await service.search_resources_by_name(name, data_use)
    except ValidationException as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "message": "Parámetros de búsqueda no válidos.",
                "detalle": e.message
            }
        )


def _access_failure(status_code: int, message: str, detail: str) -> HTTPException:
    """Error response of the resource-access endpoints: {"success": false, "message", "detalle"}."""
    return HTTPException(status_code=status_code, detail={"success": False, "message": message, "detalle": detail})


def _embedding_unavailable(error: EmbeddingException, action: str) -> HTTPException:
    logger.error("Modelo de embeddings no disponible al %s: %s", action, error.message)
    return _access_failure(status.HTTP_503_SERVICE_UNAVAILABLE,
                           f"Modelo de IA no disponible; no se ha podido {action}.", error.message)


async def create_resource_access_endpoint(
    payload_access: ResourceAccessRequestDTO,
    service: ResourceAccessService,
) -> ResourceAccessRegisteredResponseDTO:
    """
    Registra el acceso de un usuario a un recurso, con el embedding de su prompt.
    Flujo: DTO (HTTP, 422 si la estructura no es válida) -> ResourceAccessPortIn -> ResourceAccess (dominio)
    -> ResourceAccessPortOut (embedding + PostgreSQL). Si algo falla no se guarda nada.
    """
    try:
        access = await service.register_access(payload_access)
    except ValidationException as e:
        raise _access_failure(status.HTTP_400_BAD_REQUEST, "Acceso no válido; no se ha registrado.", e.message)
    except NotFoundException as e:
        raise _access_failure(status.HTTP_404_NOT_FOUND, "Recurso no registrado; no se ha registrado el acceso.", e.message)
    except EmbeddingException as e:
        raise _embedding_unavailable(e, "registrar el acceso")
    except PersistenceException as e:
        logger.error("Error de persistencia al registrar acceso de %s al recurso %s: %s",
                     payload_access.username, payload_access.resource_id, e)
        raise _access_failure(status.HTTP_500_INTERNAL_SERVER_ERROR, "No se ha podido registrar el acceso.",
                              "Error de persistencia")

    logger.info("Acceso registrado: usuario=%s recurso=%s modelo=%s", access.username, access.resource_id, access.model_name)
    return ResourceAccessRegisteredResponseDTO(success=True, message="Acceso al recurso registrado.",
                                               data=ResourceAccessDTO.from_domain(access))


async def search_resource_access_endpoint(
    service: ResourceAccessService,
    username: Annotated[Optional[str], Query(min_length=1, max_length=150, description="Usuario (coincidencia exacta).")] = None,
    resource: Annotated[Optional[int], Query(gt=0, description="Recurso (data_dict_registry.dictionary_id).")] = None,
) -> ResourceAccessListResponseDTO:
    """
    Accesos de un usuario y/o de un recurso (coincidencia exacta; al menos uno de los dos), más recientes primero.
    Flujo: Query params -> ResourceAccessPortIn -> ResourceAccessPortOut.
    """
    try:
        accesses = await service.search_accesses(username=username, resource_id=resource)
    except ValidationException as e:
        raise _access_failure(status.HTTP_400_BAD_REQUEST, "Parámetros de consulta no válidos.", e.message)
    except PersistenceException as e:
        logger.error("Error de persistencia al consultar accesos (usuario=%s recurso=%s): %s", username, resource, e)
        raise _access_failure(status.HTTP_500_INTERNAL_SERVER_ERROR, "No se ha podido consultar los accesos.",
                              "Error de persistencia")

    return ResourceAccessListResponseDTO(success=True, message=f"{len(accesses)} acceso(s) encontrado(s).",
                                         results=[ResourceAccessDTO.from_domain(a) for a in accesses])


async def similar_resource_access_endpoint(
    service: ResourceAccessService,
    predicate: Annotated[str, Query(min_length=1, description="Texto a comparar con los prompts almacenados.")],
    resource: Annotated[Optional[int], Query(gt=0, description="Limitar la búsqueda a este recurso.")] = None,
) -> ResourceAccessSimilarResponseDTO:
    """
    Accesos cuyo prompt es similar a ``predicate`` (límite y similitud mínima configurados), más similares primero.
    Flujo: Query params -> ResourceAccessPortIn -> ResourceAccessPortOut (embedding + búsqueda vectorial).
    """
    try:
        matches = await service.search_similar_accesses(predicate, resource_id=resource)
    except ValidationException as e:
        raise _access_failure(status.HTTP_400_BAD_REQUEST, "Parámetros de consulta no válidos.", e.message)
    except EmbeddingException as e:
        raise _embedding_unavailable(e, "buscar accesos similares")
    except PersistenceException as e:
        logger.error("Error de persistencia en la búsqueda por similitud (recurso=%s): %s", resource, e)
        raise _access_failure(status.HTTP_500_INTERNAL_SERVER_ERROR, "No se ha podido consultar los accesos.",
                              "Error de persistencia")

    return ResourceAccessSimilarResponseDTO(success=True, message=f"{len(matches)} acceso(s) similar(es) encontrado(s).",
                                            results=[ResourceAccessMatchDTO.from_match(m) for m in matches])


def build_router(api_settings: ApiSettings) -> APIRouter:
    """Registers the endpoints under the paths configured in ApiSettings (loaded once at startup)."""
    router = APIRouter(prefix=api_settings.prefix)
    router.add_api_route(api_settings.new_resource, create_message_resource_endpoint, methods=["POST"],
                         response_model=DataResources, status_code=status.HTTP_201_CREATED,
                         route_class_override=BadRequestOnInvalidBodyRoute,
                         responses={status.HTTP_202_ACCEPTED: {
                             "model": DataResources,
                             "description": "Base de datos no disponible: recurso guardado como pendiente (cabecera X-Pending-Reference)."},
                                    status.HTTP_400_BAD_REQUEST: {
                             "description": "Petición no válida (name, type, type_data, resource...) o ninguna entrada "
                                            "de process_apply_add corresponde a una aplicación registrada: "
                                            '{"detail": {"message", "detalle", "errors": [{"field", "message"}]}}. '
                                            "Nada se guarda ni se publica."}})
    router.add_api_route(api_settings.search_resource, search_resources_endpoint, methods=["GET"],
                         response_model=List[DataResources], status_code=status.HTTP_200_OK)
    router.add_api_route(api_settings.new_resource_access, create_resource_access_endpoint, methods=["POST"],
                         response_model=ResourceAccessRegisteredResponseDTO, status_code=status.HTTP_201_CREATED)
    router.add_api_route(api_settings.search_resource_access, search_resource_access_endpoint, methods=["GET"],
                         response_model=ResourceAccessListResponseDTO, status_code=status.HTTP_200_OK)
    router.add_api_route(api_settings.similar_resource_access, similar_resource_access_endpoint, methods=["GET"],
                         response_model=ResourceAccessSimilarResponseDTO, status_code=status.HTTP_200_OK)
    # The page moved to /root_view (web router, without the API prefix): the old address redirects there.
    router.add_api_route("/root_view", legacy_root_page, methods=["GET"], include_in_schema=False)
    return router


