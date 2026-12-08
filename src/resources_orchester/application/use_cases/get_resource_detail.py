from typing import Optional

from resources_orchester.application.ports.inbound.resource_detail_port_in import ResourceDetailPortIn
from resources_orchester.application.ports.outbound.application_query_port_out import ApplicationQueryPortOut
from resources_orchester.application.ports.outbound.pending_resource_query_port_out import PendingResourceQueryPortOut
from resources_orchester.application.ports.outbound.resource_query_port_out import ResourceQueryPortOut
from resources_orchester.application.use_cases.applications_lookup import applications_of
from resources_orchester.application.use_cases.list_resources import as_resource
from resources_orchester.domain.model.resource_listing import ResourceDetail

_MAX_DICTIONARY_ID = 2**31 - 1      # data_dict_registry.dictionary_id is an INTEGER: larger ids cannot exist


class GetResourceDetail(ResourceDetailPortIn):
    """
    Read-only use case behind the detail window of the resource list. Same source as ListResources:

    * Database available: the reference is the ``dictionary_id``; the applications are the ones the resource is
      linked to (``link_dict_application``).
    * Database unavailable: the reference is the pending reference; a pending resource is not linked yet, so its
      applications are found from its ``process_apply`` entries with the rule used to accept it (familly) against
      ``fallback_application_query`` (the sample applications file).

    Unknown or malformed references: None.
    """

    def __init__(self, resource_query_port_out: ResourceQueryPortOut, pending_resource_query: PendingResourceQueryPortOut,
                 fallback_application_query: ApplicationQueryPortOut, *, database_available: bool = True):
        self._resource_query_port_out = resource_query_port_out
        self._pending_resource_query = pending_resource_query
        self._fallback_application_query = fallback_application_query
        self._database_available = database_available

    async def get_resource_detail(self, reference: str) -> Optional[ResourceDetail]:
        if self._database_available:
            return await self._stored_detail(reference)
        return await self._pending_detail(reference)

    async def _stored_detail(self, reference: str) -> Optional[ResourceDetail]:
        if not reference.isascii() or not reference.isdigit() or int(reference) > _MAX_DICTIONARY_ID:
            return None
        dictionary_id = int(reference)
        stored = await self._resource_query_port_out.get_data_resource(dictionary_id)
        if stored is None:
            return None
        applications = await self._resource_query_port_out.get_linked_applications(dictionary_id)
        return ResourceDetail(reference=reference, resource=stored.resource, applications=applications)

    async def _pending_detail(self, reference: str) -> Optional[ResourceDetail]:
        pending = await self._pending_resource_query.get_pending(reference)
        if pending is None:
            return None
        applications = await applications_of(pending.process_apply or [], self._fallback_application_query)
        return ResourceDetail(reference=pending.pending_reference, resource=as_resource(pending), applications=applications)
