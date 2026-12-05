"""
The rules of each work area (``DataUse``, the ``type`` of the creation request), in ONE table:

| type               | valid type_data | family        | content (DataResources.fields) |
|--------------------|-----------------|---------------|--------------------------------|
| messaging          | json            | COMUNICATION  | DataFieldResource              |
| contract_http      | json            | COMUNICATION  | DataFieldResource              |
| bbdd               | sql, json       | DATAS         | RelationalDataResource         |
| functional_context | md              | CONTEXT       | ContextDataResource            |
| technical_context  | md              | CONTEXT       | ContextDataResource            |
| template_code      | md              | CONTEXT       | ContextDataResource            |
| template_visual    | html/md         | CONTEXT       | ContextDataResource            |

The request DTO validates against it, the creation use case builds the DataResources and its event from it,
the database adapter reads resources back with it and the API documentation is generated from it.
"""
from dataclasses import dataclass
from typing import Mapping, Tuple, Type, Union

from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.enum.type_data import ResourceTypeData
from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource

FieldModel = Type[Union[DataFieldResource, RelationalDataResource, ContextDataResource]]


@dataclass(frozen=True)
class TypeRule:
    type_data: Tuple[ResourceTypeData, ...]      # valid values; the first one is the default
    family: FamilyResource
    field_model: FieldModel                      # what every entry of DataResources.fields is


_J, _S, _M, _H = ResourceTypeData.JSON, ResourceTypeData.SQL, ResourceTypeData.MD, ResourceTypeData.HTML_MD

TYPE_RULES: Mapping[DataUse, TypeRule] = {
    DataUse.MESSAGING: TypeRule((_J,), FamilyResource.COMUNICATION, DataFieldResource),
    DataUse.BBDD: TypeRule((_S, _J), FamilyResource.DATAS, RelationalDataResource),
    DataUse.CONTRACT_HTTP: TypeRule((_J,), FamilyResource.COMUNICATION, DataFieldResource),
    DataUse.FUNCTIONAL_CONTEXT: TypeRule((_M,), FamilyResource.CONTEXT, ContextDataResource),
    DataUse.TECHNICAL_CONTEXT: TypeRule((_M,), FamilyResource.CONTEXT, ContextDataResource),
    DataUse.TEMPLATE_CODE: TypeRule((_M,), FamilyResource.CONTEXT, ContextDataResource),
    DataUse.TEMPLATE_VISUAL: TypeRule((_H,), FamilyResource.CONTEXT, ContextDataResource),
}

# Competences of the draft use cases (draft_resources.py), never created through the API.
_LEGACY_COMPETENCES: Mapping[str, DataUse] = {"database": DataUse.BBDD, "api_gateway": DataUse.CONTRACT_HTTP}


def is_valid_type_data(data_use: DataUse, type_data: ResourceTypeData) -> bool:
    return type_data in TYPE_RULES[data_use].type_data


def default_type_data(data_use: DataUse) -> ResourceTypeData:
    """The type_data of a stored resource (the database keeps the DataUse only)."""
    return TYPE_RULES[data_use].type_data[0]


def family_for(data_use: DataUse) -> FamilyResource:
    return TYPE_RULES[data_use].family


def field_model_for(data_use: DataUse) -> FieldModel:
    return TYPE_RULES[data_use].field_model


def data_use_for_competence(competence: str) -> DataUse:
    """DataUse of a DataResources (its competence is the DataUse value). Raises ValueError for unknown competences."""
    if competence in _LEGACY_COMPETENCES:
        return _LEGACY_COMPETENCES[competence]
    try:
        return DataUse(competence)
    except ValueError:
        raise ValueError(f"Competencia '{competence}' desconocida: debe ser una de {[d.value for d in DataUse]}") from None


def valid_type_data_table() -> str:
    """Human-readable list of the valid combinations (error messages and API documentation)."""
    return "; ".join(f"{data_use.value}: {', '.join(data.value for data in rule.type_data)}"
                     for data_use, rule in TYPE_RULES.items())


def field_model_table() -> str:
    """Human-readable content of each type (API documentation)."""
    return "; ".join(f"{data_use.value}: {rule.field_model.__name__}" for data_use, rule in TYPE_RULES.items())
