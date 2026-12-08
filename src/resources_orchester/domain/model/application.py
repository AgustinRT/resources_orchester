import json
from typing import Any, Dict, Optional

from pydantic import BaseModel, ConfigDict, Field

from resources_orchester.domain.enum.family_resources import FamilyResource

# Key of ``location`` (column ``registry_applications.location_application``) that holds the familly of an
# application. Spelled "familly" everywhere (database, sample applications file, code): it is the key the data uses.
# The entries of ``process_apply_add`` are matched against it:
#   SELECT ra.* FROM registry_applications ra WHERE :process_apply = ra.location_application ->> 'familly'
LOCATION_FAMILLY_KEY = "familly"


def location_text(location: Any, key: str) -> Optional[str]:
    """
    ``location ->> key`` with PostgreSQL's semantics, for adapters that do not run on PostgreSQL (e.g. the sample
    applications file): None when ``location`` is not an object or has no such key or the value is JSON null; the
    string itself for a string; the JSON text of any other value (``1``, ``true``, ``{"a": 1}``...).
    """
    if not isinstance(location, dict):
        return None
    value = location.get(key)
    if value is None:
        return None
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


class Application(BaseModel):
    """
    Aplicación registrada (microservicio, BD, front-end, ...) que consume o produce recursos.
    Modelo de dominio: la capa de aplicación nunca ve la entidad ORM que lo persiste.
    """
    model_config = ConfigDict(frozen=True)

    application_id: int = Field(..., description="Identificador de la aplicación.")
    name: str = Field(..., description="Nombre ÚNICO de la aplicación (ej: 'MS_listener_question').")
    description: str = Field(..., description="Descripción de la aplicación.")
    type_application_id: int = Field(..., description="Tipo de aplicación (MSH, MSS, DB, APPB, APPN...).")
    location: Dict[str, Any] = Field(default_factory=dict, description="Localización (region, group, familly...).")

    @property
    def familly(self) -> Optional[str]:
        """``location ->> 'familly'``: the familly the entries of ``process_apply_add`` are matched against."""
        return location_text(self.location, LOCATION_FAMILLY_KEY)

    def belongs_to_familly(self, family: FamilyResource) -> bool:
        """Same rule as ``:familly = location_application ->> 'familly'`` (exact, case-sensitive; never matches NULL)."""
        return self.familly is not None and self.familly == family.value
