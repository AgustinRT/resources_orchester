"""
Alternative persistence while PostgreSQL is unavailable: every resource is written as one JSON file

    <base_dir>/<competence>/<type_data>/<name>_<timestamp>.json

e.g. src/temp_resource/persist_pending/messaging/json/orders_topic_20261127T211234.123456Z.json.
The file content is the DataResources (``DataResources.model_validate_json`` reads it back).
"""
import asyncio
from datetime import datetime
from pathlib import Path
from typing import Callable

from resources_orchester.application.ports.outbound.pending_resource_store_port_out import PendingResourceStorePortOut
from resources_orchester.domain.exception.infrastructure_exceptions import PersistenceException
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.infrastructure.pending_files import (
    TIMESTAMP_FORMAT,
    safe_path_component,
    utc_now,
    utc_timestamp,
    write_new_file,
)

__all__ = ["TIMESTAMP_FORMAT", "FilePendingResourceStore", "safe_path_component"]


class FilePendingResourceStore(PendingResourceStorePortOut):
    """
    PendingResourceStorePortOut on the file system. Each write is atomic and exclusive: the JSON is
    written to a hidden temporary file and then linked to its final name, so a reader never sees a
    half-written file and two resources with the same name and timestamp never overwrite each other
    (the second one gets a ``_1`` suffix). Runs in a worker thread: the event loop is never blocked.
    """

    def __init__(self, base_dir: Path, clock: Callable[[], datetime] = utc_now):
        self._base_dir = base_dir
        self._clock = clock

    async def save_pending(self, resource: DataResources) -> str:
        directory = self._base_dir / safe_path_component(resource.competence) / safe_path_component(resource.type_data)
        base_name = f"{safe_path_component(resource.name)}_{utc_timestamp(self._clock())}"
        try:
            path = await asyncio.to_thread(write_new_file, directory, base_name, resource.model_dump_json(indent=2))
        except OSError as error:
            raise PersistenceException(f"No se pudo guardar el recurso '{resource.name}' como pendiente: {error}") from error
        return path.relative_to(self._base_dir).as_posix()
