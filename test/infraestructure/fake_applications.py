"""
In-memory ApplicationQueryPortOut for tests: the applications are given by each test (never read from, nor written to,
the data files of the repository). Same matching rule as the real adapters (Application.belongs_to_familly).
"""
from typing import Iterable, List, Optional

from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.model.application import Application


def application(application_id: int, name: str, family: Optional[FamilyResource]) -> Application:
    location = {} if family is None else {"familly": family.value}
    return Application(application_id=application_id, name=name, description=f"{name} (test double)",
                       type_application_id=1, location=location)


class InMemoryApplicationQuery:
    """ApplicationQueryPortOut over a fixed list of applications."""

    def __init__(self, applications: Iterable[Application]):
        self._applications = list(applications)

    async def get_application_by_name(self, name_application: str) -> Optional[Application]:
        return next((a for a in self._applications if a.name == name_application), None)

    async def get_application(self, id_application: int) -> Optional[Application]:
        return next((a for a in self._applications if a.application_id == id_application), None)

    async def get_all_applications(self) -> List[Application]:
        return sorted(self._applications, key=lambda a: a.name)

    async def get_applications_by_familly(self, family: FamilyResource) -> List[Application]:
        return sorted((a for a in self._applications if a.belongs_to_familly(family)), key=lambda a: a.application_id)


# One application per FamilyResource: every valid request finds one.
ONE_PER_FAMILY = [application(index, f"test_{family.value}_app", family) for index, family in enumerate(FamilyResource, start=1)]
