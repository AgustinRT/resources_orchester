"""
Alternative persistence while PostgreSQL is unavailable: every resource is written as one JSON file

    <base_dir>/<competence>/<type_data>/<name>_<timestamp>.json

e.g. src/temp_resource/persist_pending/messaging/json/orders_topic_20261127T211234.123456Z.json.
The file content is the DataResources (``DataResources.model_validate_json`` reads it back, which is what
``list_pending`` does to list them).
"""
import asyncio
import logging
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Callable, List, Optional

from pydantic import ValidationError

from resources_orchester.application.ports.outbound.pending_resource_query_port_out import PendingResourceQueryPortOut
from resources_orchester.application.ports.outbound.pending_resource_store_port_out import PendingResourceStorePortOut
from resources_orchester.domain.exception.infrastructure_exceptions import PersistenceException
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.pending_data_resources import PendingDataResources
from resources_orchester.infrastructure.pending_files import (
    TIMESTAMP_FORMAT,
    safe_path_component,
    utc_now,
    utc_timestamp,
    write_new_file,
)

__all__ = ["TIMESTAMP_FORMAT", "FilePendingResourceStore", "safe_path_component"]

logger = logging.getLogger(__name__)


class FilePendingResourceStore(PendingResourceStorePortOut, PendingResourceQueryPortOut):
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

    async def list_pending(self) -> List[PendingDataResources]:
        return await asyncio.to_thread(self._read_all)

    async def get_pending(self, reference: str) -> Optional[PendingDataResources]:
        return await asyncio.to_thread(self._read_one, reference)

    def _read_all(self) -> List[PendingDataResources]:
        """
        Every ``*.json`` under the base folder (any depth), as PendingDataResources (the reference is the path relative
        to the base folder, as returned by ``save_pending``), ordered by name and then by reference (the timestamp in
        the name keeps homonyms in creation order). The temporary files of a write in progress are hidden ``.tmp``
        files and never match; files that ``get_pending`` would refuse (hidden, or links that lead out of the folder)
        are not listed either. A file that cannot be read or is not a DataResources is logged and skipped.
        No folder yet: [].
        """
        if not self._base_dir.is_dir():
            return []
        references = (path.relative_to(self._base_dir).as_posix() for path in self._base_dir.rglob("*.json"))
        found = [resource for reference in references
                 for resource in [self._read_one(reference)] if resource is not None]
        return sorted(found, key=lambda resource: (resource.name, resource.pending_reference))

    def _read_one(self, reference: str) -> Optional[PendingDataResources]:
        path = self._path_of(reference)
        return self._read(path, reference) if path is not None else None

    def _path_of(self, reference: str) -> Optional[Path]:
        """
        The file of a reference, only if it is one of this store: a relative path to a visible ``.json`` file inside
        the base folder. References come from clients (e.g. a URL), so anything else (``..``, absolute paths, links
        that lead out of the folder, hidden files) is None.
        """
        relative = PurePosixPath(reference)
        if (not reference or relative.is_absolute() or ".." in relative.parts or relative.suffix != ".json"
                or any(part.startswith(".") for part in relative.parts)):
            return None
        base = self._base_dir.resolve()
        path = (base / relative).resolve()
        if not path.is_relative_to(base) or not path.is_file():
            return None
        return path

    @staticmethod
    def _read(path: Path, reference: str) -> Optional[PendingDataResources]:
        try:
            resource = DataResources.model_validate_json(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, ValidationError) as error:
            logger.warning("Recurso pendiente ilegible, se omite (%s): %s", reference, str(error).splitlines()[0])
            return None
        return PendingDataResources(**resource.model_dump(), pending_reference=reference)
