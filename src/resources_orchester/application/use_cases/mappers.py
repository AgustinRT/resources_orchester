"""DTO -> domain conversions shared by the use cases."""
from typing import Any, Dict, List, Optional, Union

from resources_orchester.domain.api_dtos.data_field import DataField
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource
from resources_orchester.domain.model.resource_type_rules import field_model_for

ResourceFieldValue = Union[DataFieldResource, RelationalDataResource, ContextDataResource]


def descriptions_to_dict(descriptions: List[str]) -> Dict[str, str]:
    """Multilingual description from the DTO list: first item -> es_ES, last item -> en_US."""
    if not descriptions:
        return {}
    return {"es_ES": descriptions[0], "en_US": descriptions[-1]}


def fields_to_domain(fields: Optional[List[DataField]]) -> List[DataFieldResource]:
    """DTO fields -> domain fields (the DTO description list becomes {'es_ES': first item})."""
    return [
        DataFieldResource(name=field.name, type=field.type, description={"es_ES": field.description[0]},
                          validations=field.validations)
        for field in fields or []
    ]


def resource_to_domain(data_use: DataUse, resource: List[Dict[str, Any]]) -> List[ResourceFieldValue]:
    """
    ``MessagesRequestDTO.resource`` -> DataResources.fields, every entry as the model of ``data_use``
    (resource_type_rules.py): DataFieldResource (from the request shape: description list -> {'es_ES': first}),
    RelationalDataResource or ContextDataResource. The DTO has already rejected invalid entries.
    """
    field_model = field_model_for(data_use)
    if field_model is DataFieldResource:
        return list(fields_to_domain([DataField.model_validate(entry) for entry in resource]))
    return [field_model.model_validate(entry) for entry in resource]
