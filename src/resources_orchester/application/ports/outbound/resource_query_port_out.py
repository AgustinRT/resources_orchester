from typing import List, Optional, Protocol

from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.model.application import Application
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.stored_data_resource import StoredDataResource


class ResourceQueryPortOut(Protocol):
    """
    Puerto de Salida (Driven / Output Port) de SOLO LECTURA sobre los recursos persistidos.

    Lo define la capa de aplicación (quien lo necesita) y lo implementa la infraestructura
    (ReferenceRepository). A diferencia de los puertos de persistencia existentes, su contrato
    está expresado únicamente en modelos de dominio: ninguna entidad ORM cruza esta frontera.
    """

    async def search_data_resources_by_name(self, name_fragment: str, data_use: Optional[DataUse] = None) -> List[DataResources]:
        """
        Devuelve los recursos cuyo nombre contiene ``name_fragment`` (coincidencia parcial,
        sin distinguir mayúsculas/minúsculas). Los caracteres comodín de LIKE (``%``, ``_``)
        se tratan como literales. Si se indica ``data_use`` solo se devuelven recursos de ese tipo.
        Devuelve una lista vacía si no hay coincidencias.
        """
        ...

    async def list_data_resources(self) -> List[StoredDataResource]:
        """Todos los recursos persistidos con su identidad, ordenados por nombre (lista vacía si no hay ninguno)."""
        ...

    async def get_data_resource(self, dictionary_id: int) -> Optional[StoredDataResource]:
        """El recurso persistido con ese id, o None."""
        ...

    async def get_linked_applications(self, dictionary_id: int) -> List[Application]:
        """Las aplicaciones asociadas al recurso (link_dict_application), ordenadas por nombre ([] si ninguna)."""
        ...
