import logging
from typing import List, Optional

from resources_orchester.application.ports.inbound.create_message_resource_port_in import CreateMessageResourcePortIn
from resources_orchester.application.ports.outbound.application_query_port_out import ApplicationQueryPortOut
from resources_orchester.application.ports.outbound.event_outbox_port_out import EventOutboxPortOut
from resources_orchester.application.ports.outbound.pending_message_store_port_out import PendingMessageStorePortOut
from resources_orchester.application.ports.outbound.pending_resource_store_port_out import PendingResourceStorePortOut
from resources_orchester.application.ports.outbound.reference_command_port_out import ReferenceCommandPortOut
from resources_orchester.application.ports.outbound.unit_of_work_port import UnitOfWorkPort
from resources_orchester.application.use_cases.applications_lookup import applications_of
from resources_orchester.application.use_cases.mappers import descriptions_to_dict, resource_to_domain
from resources_orchester.domain.api_dtos.messages_request_dto import MessagesRequestDTO
from resources_orchester.domain.model.resource_type_rules import family_for
from resources_orchester.domain.events.resource_updated_event import ResourceUpdatedEvent
from resources_orchester.domain.exception.domain_exceptions import NotFoundException
from resources_orchester.domain.exception.infrastructure_exceptions import MessagingException, PersistenceException
from resources_orchester.domain.model.application import Application
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.pending_data_resources import PendingDataResources

logger = logging.getLogger(__name__)


class CreateMessageResource(CreateMessageResourcePortIn):
    """
    Registers a resource, links it to every application of its ``process_apply_add`` entries and records the
    ResourceUpdatedEvent in the outbox, all in ONE unit of work committed before returning.

    * Applications: every entry of ``process_apply_add`` is a FamilyResource, and the applications of each entry are
      ``SELECT ra.* FROM registry_applications ra WHERE :entry = ra.location_application ->> 'familly'``
      (``ApplicationQueryPortOut.get_applications_by_familly``). The resource is linked ONCE to every application
      found (an entry may find several, several entries may find the same one). Entries that find none are
      logged and skipped. If no entry finds any application (or there are no entries) a NotFoundException is
      raised before anything is written: the resource is not created.

    * The DataResources comes from the (already validated) request: ``name`` -> name, ``type`` (DataUse) ->
      competence, ``type_data`` -> type_data, ``resource`` -> fields, every entry as the model of the type
      (DataFieldResource, RelationalDataResource or ContextDataResource). The event gets the FamilyResource
      and the DataUse of the type (domain/model/resource_type_rules.py).

    * If anything fails (including the commit) nothing is stored and nothing is published.
    * Publishing to Kafka happens after the commit (outbox relay), so a broker outage does not
      prevent creating resources: the event is delivered when Kafka is reachable again.
    * Database unavailable (``database_available=False``): the entries are validated with the same rule against
      ``fallback_application_query`` (the sample applications file) and, if at least one application is
      found, the resource is kept by the alternative persistence (``pending_resource_store``) instead, and a
      PendingDataResources is returned. Nothing is written to the database, no link is created and no event is
      recorded: the resource is stored, linked (and then published) when it is persisted later.
    * Kafka broker unavailable (``broker_available=False``): once the resource is kept (database or
      pending store, whichever was used), its message is also kept by the alternative messaging
      (``pending_message_store``). The message is kept only if the resource was. If it cannot be
      kept, the error is logged and the request still succeeds: the resource is already stored, and
      failing now would make the client retry and create it twice.
    """

    def __init__(self, unit_of_work: UnitOfWorkPort, application_query_port_out: ApplicationQueryPortOut,
                 reference_command_port_out: ReferenceCommandPortOut, event_outbox_port_out: EventOutboxPortOut,
                 *, pending_resource_store: Optional[PendingResourceStorePortOut] = None, database_available: bool = True,
                 pending_message_store: Optional[PendingMessageStorePortOut] = None, broker_available: bool = True,
                 fallback_application_query: Optional[ApplicationQueryPortOut] = None):
        self._uow = unit_of_work
        self._application_query_port_out = application_query_port_out
        self._fallback_application_query = fallback_application_query
        self._reference_command_port_out = reference_command_port_out
        self._event_outbox_port_out = event_outbox_port_out
        self._pending_resource_store = pending_resource_store
        self._database_available = database_available
        self._pending_message_store = pending_message_store
        self._broker_available = broker_available

    async def create_message_resource(self, payload_message: MessagesRequestDTO) -> DataResources:
        data_use = payload_message.type
        data_resources = DataResources(
            name=payload_message.name,
            description=descriptions_to_dict(payload_message.description),
            competence=data_use.value,
            process_apply=[family.value for family in payload_message.process_apply_add] if payload_message.process_apply_add else None,
            type_data=payload_message.type_data.value,
            fields=resource_to_domain(data_use, payload_message.resource),
        )
        event = ResourceUpdatedEvent(resource=data_resources, family=family_for(data_use), data_use=data_use)
        result = await self._keep_as_pending(data_resources) if not self._database_available else await self._store(event)
        if not self._broker_available:
            await self._keep_message_as_pending(event)
        return result

    async def _store(self, event: ResourceUpdatedEvent) -> DataResources:
        data_resources = event.resource

        async with self._uow:
            applications = await self._applications_of(data_resources, self._application_query_port_out)

            stored = await self._reference_command_port_out.save_data_dictionary_reference(data_resources)
            for application in applications:
                await self._reference_command_port_out.save_data_reference_application(stored, application)
            await self._event_outbox_port_out.add(event)
            await self._uow.commit()

        logger.info("Recurso '%s' creado y asociado a las aplicaciones %s", data_resources.name,
                    [application.name for application in applications])
        return data_resources

    async def _keep_as_pending(self, data_resources: DataResources) -> PendingDataResources:
        if self._pending_resource_store is None:
            raise PersistenceException("Base de datos no disponible y sin almacén alternativo configurado.")
        if self._fallback_application_query is None:
            raise PersistenceException("Base de datos no disponible y sin fichero alternativo de aplicaciones configurado.")
        await self._applications_of(data_resources, self._fallback_application_query)
        reference = await self._pending_resource_store.save_pending(data_resources)
        return PendingDataResources(**data_resources.model_dump(), pending_reference=reference)

    @staticmethod
    async def _applications_of(data_resources: DataResources, applications: ApplicationQueryPortOut) -> List[Application]:
        """
        The applications the resource must be linked to: those of every ``process_apply`` entry (their familly), each one
        once, in order of appearance. Raises NotFoundException if there are none.
        """
        entries = list(dict.fromkeys(data_resources.process_apply or []))

        def unmatched(entry: str) -> None:
            logger.warning("Recurso '%s': ninguna aplicación registrada con la familly '%s'; se ignora",
                           data_resources.name, entry)

        found = await applications_of(entries, applications, on_unmatched=unmatched)
        if not found:
            raise NotFoundException(
                f"El recurso '{data_resources.name}' no se ha creado: ninguna entrada de process_apply_add "
                f"{entries} corresponde a una aplicación registrada (location_application ->> 'familly').")
        return found

    async def _keep_message_as_pending(self, event: ResourceUpdatedEvent) -> None:
        name = event.resource.name
        if self._pending_message_store is None:
            logger.error("Kafka no disponible y sin almacén alternativo de mensajes: el mensaje del recurso '%s' "
                         "no se ha guardado como pendiente", name)
            return
        try:
            reference = await self._pending_message_store.save_pending_message(event)
        except MessagingException as error:
            logger.error("Kafka no disponible: no se pudo guardar como pendiente el mensaje del recurso '%s': %s",
                         name, error.message)
            return
        logger.warning("Kafka no disponible: mensaje del recurso '%s' guardado como pendiente (%s)", name, reference)
