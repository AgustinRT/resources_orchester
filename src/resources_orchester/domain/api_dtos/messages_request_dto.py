from typing import Annotated, Any, Dict, List, Mapping, Optional, Type

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError, ValidationInfo, field_validator

from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.enum.type_data import ResourceTypeData
from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource
from resources_orchester.domain.model.resource_type_rules import (
    TYPE_RULES,
    field_model_for,
    field_model_table,
    is_valid_type_data,
    valid_type_data_table,
)
from .data_field import DataField


class ResourceItem(DataField):
    """
    Request shape of a DataFieldResource entry of ``MessagesRequestDTO.resource`` (types messaging and
    contract_http): the description is a list (its first item becomes es_ES). Strict: unknown keys are rejected.
    """
    model_config = ConfigDict(extra="forbid")

    description: List[str] = Field(..., min_length=1, description="Descripción del campo (la primera entrada se guarda como es_ES).")


# What each entry of ``resource`` must be, depending on the content of the type (resource_type_rules.py).
REQUEST_ENTRY_MODELS: Mapping[type, Type[BaseModel]] = {
    DataFieldResource: ResourceItem,
    RelationalDataResource: RelationalDataResource,
    ContextDataResource: ContextDataResource,
}


def _keys(model: Type[BaseModel]) -> str:
    return ", ".join(name + ("" if info.is_required() else " (opcional)") for name, info in model.model_fields.items())


_ENTRY_KEYS = "; ".join(f"{field_model.__name__}: {_keys(REQUEST_ENTRY_MODELS[field_model])}"
                        for field_model in dict.fromkeys(rule.field_model for rule in TYPE_RULES.values()))

EXAMPLE_REQUEST: Dict[str, Any] = {
    "name": "foo_resource",
    "type": "contract_http",
    "type_data": "json",
    "description": ["es_ES contrato del endpoint de pedidos", "en_US orders endpoint contract"],
    "process_apply_add": ["communication"],
    "resource": [{"name": "order_id", "type": "uuid", "description": ["identificador del pedido"],
                  "validations": ["not null"]}],
}

_ResourceName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=150)]


class MessagesRequestDTO(BaseModel):
    """
    DTO de creación de recursos. ``type`` (DataUse) es el área de trabajo, ``type_data`` el tipo de dato (solo las
    combinaciones de resource_type_rules.py) y ``resource`` el contenido, cuyas entradas son del modelo que marca
    ``type``. Cualquier incumplimiento es un 400 (Bad Request) del endpoint.
    """
    model_config = ConfigDict(extra="forbid", json_schema_extra={
        "description": "Creación de un recurso. 'type' es el área de trabajo y 'type_data' el tipo de dato que contiene; "
                       f"combinaciones válidas (type: type_data): {valid_type_data_table()}. Cada entrada de 'resource' "
                       f"es del modelo que corresponde a 'type' ({field_model_table()}). Un campo ausente o no válido, una "
                       "combinación no permitida o un campo desconocido responden 400.",
        "examples": [EXAMPLE_REQUEST],
        # the same rules, machine-readable (OpenAPI extensions)
        "x-valid-type-data": {t.value: [d.value for d in rule.type_data] for t, rule in TYPE_RULES.items()},
        "x-resource-entry-by-type": {t.value: rule.field_model.__name__ for t, rule in TYPE_RULES.items()},
    })

    name: _ResourceName = Field(..., description="Nombre del recurso (obligatorio, 1-150 caracteres): DataResources.name.")
    type: DataUse = Field(..., description="Área de trabajo del recurso (obligatorio): DataResources.competence.")
    type_data: ResourceTypeData = Field(
        ..., description=f"Tipo de dato que contiene el recurso (obligatorio): DataResources.type_data. "
                         f"Valores válidos según 'type': {valid_type_data_table()}.")
    description: List[str] = Field(..., description="Descripción detallada en formato de lista (primera entrada: es_ES, última: en_US).")
    process_apply_add: Optional[List[FamilyResource]] = Field(
        None, description=f"Familias (FamilyResource: {', '.join(f.value for f in FamilyResource)}) de las aplicaciones a "
                          "las que se asocia el recurso (location_application ->> 'familly'). Se asocia a todas las "
                          "aplicaciones de cada familia; un valor que no es una FamilyResource, o ninguna entrada que "
                          "corresponda a una aplicación registrada, responde 400 y el recurso no se crea.")
    process_apply_del: Optional[List[str]] = Field(None, description="Procesos de los que se debe eliminar la asociación.")
    resource: List[Dict[str, Any]] = Field(
        default_factory=list,
        description=f"Contenido del recurso (DataResources.fields): una entrada por elemento, del modelo que marca 'type' "
                    f"({field_model_table()}). Claves de cada modelo: {_ENTRY_KEYS}. Claves desconocidas: 400.")

    @field_validator("type_data")
    @classmethod
    def _type_data_is_valid_for_the_type(cls, type_data: ResourceTypeData, info: ValidationInfo) -> ResourceTypeData:
        data_use = info.data.get("type")
        if data_use is None:          # 'type' is missing or invalid: already reported on its own
            return type_data
        if not is_valid_type_data(data_use, type_data):
            raise ValueError(f"type_data '{type_data.value}' no es válido para type '{data_use.value}'. "
                             f"Combinaciones válidas: {valid_type_data_table()}")
        return type_data

    @field_validator("resource")
    @classmethod
    def _every_entry_is_the_model_of_the_type(cls, resource: List[Dict[str, Any]], info: ValidationInfo) -> List[Dict[str, Any]]:
        data_use = info.data.get("type")
        if data_use is None:          # without a valid type the content cannot be checked (type already reported)
            return resource
        field_model = field_model_for(data_use)
        entry_model = REQUEST_ENTRY_MODELS[field_model]
        for index, entry in enumerate(resource):
            try:
                entry_model.model_validate(entry)
            except ValidationError as error:
                problems = "; ".join(f"{'.'.join(str(part) for part in e['loc']) or 'entrada'}: {e['msg']}" for e in error.errors())
                raise ValueError(f"resource[{index}] no es un {field_model.__name__} válido (type '{data_use.value}' requiere "
                                 f"las claves {_keys(entry_model)}): {problems}") from None
        return resource
