from typing import Protocol

from resources_orchester.domain.events.resource_updated_event import ResourceUpdatedEvent


class PendingMessageStorePortOut(Protocol):
    """
    Driven port: alternative messaging used while the Kafka broker is unavailable. Physically keeps
    the messages that could not be published, so they can be sent later.
    """

    async def save_pending_message(self, event: ResourceUpdatedEvent) -> str:
        """
        Stores the message of ``event`` as pending and returns its reference.
        Raises MessagingException if it cannot be stored.
        """
        ...
