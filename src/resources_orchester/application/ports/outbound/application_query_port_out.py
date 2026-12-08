from typing import List, Optional, Protocol

from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.model.application import Application


class ApplicationQueryPortOut(Protocol):
    """Driven port (read side) over the registered applications."""

    async def get_application_by_name(self, name_application: str) -> Optional[Application]:
        """The application with that unique name, or None."""
        ...

    async def get_application(self, id_application: int) -> Optional[Application]:
        """The application with that id, or None."""
        ...

    async def get_all_applications(self) -> List[Application]:
        """Every registered application, ordered by name."""
        ...

    async def get_applications_by_familly(self, family: FamilyResource) -> List[Application]:
        """
        Every application whose location familly is the value of ``family``, ordered by id ([] if none):
        ``SELECT ra.* FROM registry_applications ra WHERE :family = ra.location_application ->> 'familly'``.
        The comparison is exact (case-sensitive) and an application without a familly never matches.
        """
        ...
