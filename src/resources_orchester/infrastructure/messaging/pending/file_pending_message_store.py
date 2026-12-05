"""
Alternative messaging while the Kafka broker is unavailable: the message of every resource that
could not be published is written as one JSON file

    <base_dir>/<source>_<timestamp>.json

e.g. src/temp_resource/message_pending/orders_topic_20261127T211234.123456Z.json.

The content is the MessageResourcePayload built from the DataResources (the ``message_data`` the Kafka
producer would have sent; ``MessageResourcePayload.model_validate_json`` reads it back). ``source`` is
the resource name and the timestamp is the processing time in UTC, so the files sort chronologically.
"""
import asyncio
from datetime import datetime
from pathlib import Path
from typing import Callable

from resources_orchester.application.ports.outbound.pending_message_store_port_out import PendingMessageStorePortOut
from resources_orchester.domain.events.resource_updated_event import ResourceUpdatedEvent
from resources_orchester.domain.exception.infrastructure_exceptions import MessagingException
from resources_orchester.infrastructure.messaging.dtos.message_resource_payload import MessageResourcePayload
from resources_orchester.infrastructure.pending_files import safe_path_component, utc_now, utc_timestamp, write_new_file


def to_message_payload(event: ResourceUpdatedEvent) -> MessageResourcePayload:
    """Same conversion as the Kafka producer (WorkerKafkaProducer.publish_resource_updated)."""
    destination = {"family_destination": event.family, "resource_value": event.data_use}
    return MessageResourcePayload.from_data_resources(destination, event.resource)


class FilePendingMessageStore(PendingMessageStorePortOut):
    """
    PendingMessageStorePortOut on the file system. Writes are atomic and never overwrite another file
    (same source and timestamp: ``_1``, ``_2``... suffix). Runs in a worker thread: the event loop is
    never blocked.
    """

    def __init__(self, base_dir: Path, clock: Callable[[], datetime] = utc_now):
        self._base_dir = base_dir
        self._clock = clock

    async def save_pending_message(self, event: ResourceUpdatedEvent) -> str:
        payload = to_message_payload(event)
        base_name = f"{safe_path_component(payload.source)}_{utc_timestamp(self._clock())}"
        try:
            path = await asyncio.to_thread(write_new_file, self._base_dir, base_name, payload.model_dump_json(indent=2))
        except OSError as error:
            raise MessagingException(f"No se pudo guardar como pendiente el mensaje del recurso '{payload.source}': {error}") from error
        return path.relative_to(self._base_dir).as_posix()
