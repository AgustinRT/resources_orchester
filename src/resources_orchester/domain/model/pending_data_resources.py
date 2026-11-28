from pydantic import Field

from resources_orchester.domain.model.data_resources import DataResources


class PendingDataResources(DataResources):
    """
    A resource accepted while the database was unavailable: it is kept by the alternative
    persistence (pending store) and is NOT in the database yet, nor has its event been published.
    ``pending_reference`` identifies it in the pending store (e.g. the file it was written to).
    """
    pending_reference: str = Field(..., description="Identificador del recurso en el almacén de pendientes.")
