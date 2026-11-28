from typing import Protocol

from resources_orchester.domain.model.data_resources import DataResources


class PendingResourceStorePortOut(Protocol):
    """
    Driven port: alternative persistence used while the database is unavailable. Keeps resources
    that could not be stored in the database so they can be persisted later.
    """

    async def save_pending(self, resource: DataResources) -> str:
        """Stores ``resource`` as pending and returns its reference. Raises PersistenceException if it cannot."""
        ...
