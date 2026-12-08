from typing import List

from resources_orchester.application.ports.inbound.list_resources_port_in import ListResourcesPortIn
from resources_orchester.application.ports.outbound.pending_resource_query_port_out import PendingResourceQueryPortOut
from resources_orchester.application.ports.outbound.resource_query_port_out import ResourceQueryPortOut
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.resource_listing import ListedResource


def as_resource(resource: DataResources) -> DataResources:
    """The plain DataResources (a PendingDataResources without its pending_reference, which goes to the reference)."""
    return DataResources.model_validate(resource.model_dump(include=set(DataResources.model_fields)))


class ListResources(ListResourcesPortIn):
    """
    Read-only use case behind the resource list of the web page (no unit of work, no events).

    * Database available: the resources stored in the database (``resource_query_port_out``); the reference of each
      one is its ``dictionary_id``.
    * Database unavailable (``database_available=False``): the resources kept by the alternative persistence
      (``pending_resource_query``, the files of the pending store), listed in the same way; the reference is the
      pending reference. The database is not used.
    """

    def __init__(self, resource_query_port_out: ResourceQueryPortOut, pending_resource_query: PendingResourceQueryPortOut,
                 *, database_available: bool = True):
        self._resource_query_port_out = resource_query_port_out
        self._pending_resource_query = pending_resource_query
        self._database_available = database_available

    async def list_resources(self) -> List[ListedResource]:
        if self._database_available:
            return [ListedResource(reference=str(stored.dictionary_id), resource=stored.resource)
                    for stored in await self._resource_query_port_out.list_data_resources()]
        return [ListedResource(reference=pending.pending_reference, resource=as_resource(pending))
                for pending in await self._pending_resource_query.list_pending()]
