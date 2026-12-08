"""
The applications of a resource's ``process_apply`` entries, by familly: the applications of an entry are
``SELECT ra.* FROM registry_applications ra WHERE :entry = ra.location_application ->> 'familly'``
(ApplicationQueryPortOut.get_applications_by_familly). Shared by the creation of resources (to link them) and the
resource detail (to show the applications of a pending resource, which is not linked yet).
"""
from typing import Callable, Dict, Iterable, List, Optional

from resources_orchester.application.ports.outbound.application_query_port_out import ApplicationQueryPortOut
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.model.application import Application


async def applications_of(entries: Iterable[str], applications: ApplicationQueryPortOut,
                          on_unmatched: Optional[Callable[[str], None]] = None) -> List[Application]:
    """
    Every application of the entries, each one once, in order of appearance. A repeated entry is looked up once.
    ``on_unmatched`` is called with every entry that finds no application, including entries that are not a
    FamilyResource value (they are never looked up; e.g. pending files written before entries had to be one).
    """
    found: Dict[int, Application] = {}
    for entry in dict.fromkeys(entries):
        try:
            family = FamilyResource(entry)
        except ValueError:
            matches: List[Application] = []
        else:
            matches = await applications.get_applications_by_familly(family)
        if not matches and on_unmatched is not None:
            on_unmatched(entry)
        for application in matches:
            found.setdefault(application.application_id, application)
    return list(found.values())
