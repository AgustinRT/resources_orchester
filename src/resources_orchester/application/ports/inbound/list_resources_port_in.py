from typing import List, Protocol

from resources_orchester.domain.model.resource_listing import ListedResource


class ListResourcesPortIn(Protocol):
    """
    Use case (read-only): every existing resource, from the database or, while it is unavailable, the pending ones,
    each with the reference that selects it (see ResourceDetailPortIn).
    """

    async def list_resources(self) -> List[ListedResource]: ...
