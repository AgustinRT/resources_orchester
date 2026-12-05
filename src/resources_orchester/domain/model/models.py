# Este archivo está vacío o puede ser usado para un índice de modelos.

from .data_resources import DataResources
from .context_resource import ContextResource
from .communications_resource import CommunicationsResource
from .relational_data_resource import RelationalDataResource
from .context_data_resource import ContextDataResource

class ModelContainer():
    """Contenedor principal que agrupa todos los modelos del dominio."""
    data_resources: DataResources
    context_resource: ContextResource
    comunications_resource: CommunicationsResource
    relational_data_resource: RelationalDataResource
    context_data_resource: ContextDataResource