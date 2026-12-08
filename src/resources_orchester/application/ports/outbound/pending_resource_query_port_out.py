from typing import List, Optional, Protocol

from resources_orchester.domain.model.pending_data_resources import PendingDataResources


class PendingResourceQueryPortOut(Protocol):
    """
    Driven port (read side) over the alternative persistence: the resources kept as pending while the
    database was unavailable (see PendingResourceStorePortOut), with their pending reference.
    """

    async def list_pending(self) -> List[PendingDataResources]:
        """
        Every pending resource, ordered by name ([] if there is none). An item that cannot be read as a
        DataResources is skipped (and reported by the adapter), it never hides the others.
        """
        ...

    async def get_pending(self, reference: str) -> Optional[PendingDataResources]:
        """
        The pending resource with that reference (as returned by ``save_pending``), or None if there is none or
        the reference does not designate a pending resource of this store.
        """
        ...
