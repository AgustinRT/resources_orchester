from typing import Optional, Protocol

from resources_orchester.domain.model.resource_listing import ResourceDetail


class ResourceDetailPortIn(Protocol):
    """Use case (read-only): one resource of the list (by its reference) with its associated applications."""

    async def get_resource_detail(self, reference: str) -> Optional[ResourceDetail]:
        """The detail of the resource with that reference (as given by ListResourcesPortIn), or None if there is none."""
        ...
