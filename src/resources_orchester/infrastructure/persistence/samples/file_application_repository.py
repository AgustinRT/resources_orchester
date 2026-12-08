"""
Registered applications read from a JSON file: the alternative used to validate new resources while PostgreSQL
is unavailable (by default ``src/temp_resource/samples_logic/applications_object/sample_applications.json``).

The file is a list of ``registry_applications`` rows::

    [{"name_application": "MS_producer_question", "description_application": "...", "type_application_id": 1,
      "location_application": {...}}, ...]

``application_id`` is optional: without it an application gets its 1-based position in the file (the id the
sequence of ``database/init.sql`` gives to the rows it seeds in that order). ``location_application`` defaults to
``{}`` like the column. Applications are matched by their familly with the same rule as the database
(``location_application ->> 'familly'``, see ``domain/model/application.py``).
"""
import asyncio
import json
from pathlib import Path
from typing import Any, List, Optional

from pydantic import ValidationError

from resources_orchester.application.ports.outbound.application_query_port_out import ApplicationQueryPortOut
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.exception.infrastructure_exceptions import PersistenceException
from resources_orchester.domain.model.application import Application


class FileApplicationRepository(ApplicationQueryPortOut):
    """
    ApplicationQueryPortOut over a JSON file. The file is read (in a worker thread) on the first query and kept
    for the life of the adapter, which is built per request: every request sees the current file. A missing,
    unreadable or malformed file raises PersistenceException (the applications cannot be known).
    """

    def __init__(self, path: Path):
        self._path = path
        self._applications: Optional[List[Application]] = None

    async def _load(self) -> List[Application]:
        if self._applications is None:
            self._applications = await asyncio.to_thread(self._read)
        return self._applications

    def _read(self) -> List[Application]:
        try:
            rows = json.loads(self._path.read_text(encoding="utf-8"))
        except OSError as error:
            raise PersistenceException(f"No se pudo leer el fichero de aplicaciones '{self._path}': {error}") from error
        except ValueError as error:   # json.JSONDecodeError, UnicodeDecodeError
            raise PersistenceException(f"El fichero de aplicaciones '{self._path}' no es JSON válido: {error}") from error
        if not isinstance(rows, list):
            raise PersistenceException(f"El fichero de aplicaciones '{self._path}' debe contener una lista de aplicaciones.")

        applications = [self._to_domain(position, row) for position, row in enumerate(rows, start=1)]
        ids = [application.application_id for application in applications]
        if len(set(ids)) != len(ids):
            raise PersistenceException(f"El fichero de aplicaciones '{self._path}' repite algún application_id: {ids}")
        return applications

    def _to_domain(self, position: int, row: Any) -> Application:
        problem = f"La aplicación {position} del fichero '{self._path}' no es válida"
        if not isinstance(row, dict):
            raise PersistenceException(f"{problem}: debe ser un objeto.")
        try:
            return Application(application_id=row.get("application_id", position),
                               name=row["name_application"],
                               description=row["description_application"],
                               type_application_id=row["type_application_id"],
                               location=row.get("location_application") or {})
        except KeyError as error:
            raise PersistenceException(f"{problem}: falta la clave {error}.") from error
        except ValidationError as error:
            raise PersistenceException(f"{problem}: {error}") from error

    async def get_application_by_name(self, name_application: str) -> Optional[Application]:
        return next((a for a in await self._load() if a.name == name_application), None)

    async def get_application(self, id_application: int) -> Optional[Application]:
        return next((a for a in await self._load() if a.application_id == id_application), None)

    async def get_all_applications(self) -> List[Application]:
        return sorted(await self._load(), key=lambda application: application.name)

    async def get_applications_by_familly(self, family: FamilyResource) -> List[Application]:
        matches = [a for a in await self._load() if a.belongs_to_familly(family)]
        return sorted(matches, key=lambda application: application.application_id)
