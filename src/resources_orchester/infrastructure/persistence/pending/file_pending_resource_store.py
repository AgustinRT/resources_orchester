"""
Alternative persistence while PostgreSQL is unavailable: every resource is written as one JSON file

    <base_dir>/<competence>/<type_data>/<name>_<timestamp>.json

e.g. src/temp_resource/persist_pending/messaging/json/orders_topic_20261127T211234.123456Z.json.
The file content is the DataResources (``DataResources.model_validate_json`` reads it back).
"""
import asyncio
import contextlib
import itertools
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from resources_orchester.application.ports.outbound.pending_resource_store_port_out import PendingResourceStorePortOut
from resources_orchester.domain.exception.infrastructure_exceptions import PersistenceException
from resources_orchester.domain.model.data_resources import DataResources

_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")
_MAX_COMPONENT_LENGTH = 100
TIMESTAMP_FORMAT = "%Y%m%dT%H%M%S.%fZ"     # UTC, sortable, valid in file names


def safe_path_component(value: str) -> str:
    """
    The values come from the request (e.g. the resource name): they must never change the folder
    the file is written to (no "/", "..", hidden names...). Other characters become "_".
    """
    cleaned = _UNSAFE.sub("_", value).strip("._-")[:_MAX_COMPONENT_LENGTH]
    return cleaned or "unnamed"


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class FilePendingResourceStore(PendingResourceStorePortOut):
    """
    PendingResourceStorePortOut on the file system. Each write is atomic and exclusive: the JSON is
    written to a hidden temporary file and then linked to its final name, so a reader never sees a
    half-written file and two resources with the same name and timestamp never overwrite each other
    (the second one gets a ``_1`` suffix). Runs in a worker thread: the event loop is never blocked.
    """

    def __init__(self, base_dir: Path, clock: Callable[[], datetime] = _utc_now):
        self._base_dir = base_dir
        self._clock = clock

    async def save_pending(self, resource: DataResources) -> str:
        directory = self._base_dir / safe_path_component(resource.competence) / safe_path_component(resource.type_data)
        base_name = f"{safe_path_component(resource.name)}_{self._clock().astimezone(timezone.utc).strftime(TIMESTAMP_FORMAT)}"
        try:
            path = await asyncio.to_thread(self._write, directory, base_name, resource.model_dump_json(indent=2))
        except OSError as error:
            raise PersistenceException(f"No se pudo guardar el recurso '{resource.name}' como pendiente: {error}") from error
        return path.relative_to(self._base_dir).as_posix()

    @staticmethod
    def _write(directory: Path, base_name: str, content: str) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(dir=directory, prefix=".", suffix=".tmp")
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as file:
                file.write(content)
                file.flush()
                os.fsync(file.fileno())
            for attempt in itertools.count():
                target = directory / (f"{base_name}.json" if attempt == 0 else f"{base_name}_{attempt}.json")
                try:
                    os.link(temporary, target)      # atomic, and fails if the name is taken
                    return target
                except FileExistsError:
                    continue
            raise AssertionError("unreachable")
        finally:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(temporary)
