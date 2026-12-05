"""
Shared file helpers of the alternative stores used while a dependency is unavailable:

* ``persistence/pending``  - resources that could not be stored in PostgreSQL;
* ``messaging/pending``    - messages that could not be published to Kafka.

Both write one JSON file per item, named ``<name>_<timestamp>.json``, atomically and without ever
overwriting another file.
"""
import contextlib
import itertools
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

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


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_timestamp(moment: datetime) -> str:
    """``moment`` (any time zone) as the UTC file-name timestamp, e.g. 20261127T211234.123456Z."""
    return moment.astimezone(timezone.utc).strftime(TIMESTAMP_FORMAT)


def write_new_file(directory: Path, base_name: str, content: str) -> Path:
    """
    Writes ``content`` to ``directory/<base_name>.json`` and returns the path. Blocking: call it in a
    worker thread. Atomic and exclusive: the content goes to a hidden temporary file first and is then
    linked to its final name, so a reader never sees a half-written file and an existing file is never
    overwritten (``_1``, ``_2``... suffix). Raises OSError if it cannot be written (nothing is left behind).
    """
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
