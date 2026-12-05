"""
What an entry of ``DataResources.fields`` (and ``ResourceUpdate.fields``) can be:

* DataFieldResource       - one field of a data structure (messaging / json ...);
* RelationalDataResource  - plain-text SQL code;
* ContextDataResource     - a plain-text Markdown / HTML document.

Entries that come as dicts (request, database JSONB, pending files, Kafka) are validated by exactly ONE of
the three models, chosen by their keys, so errors name the model that applies and an entry is never turned
into another kind silently (e.g. a SQL entry losing its ``sql`` as a DataFieldResource, which ignores
unknown keys):

* ``sql`` or ``type_command``      -> RelationalDataResource
* ``context`` or ``type_context``  -> ContextDataResource
* anything else                    -> DataFieldResource
"""
from typing import Annotated, Any, Dict, Optional, Union

from pydantic import BaseModel, Discriminator, Tag

from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource

FIELD = "field"
RELATIONAL = "relational"
CONTEXT = "context"

_KIND_BY_MODEL: Dict[type[BaseModel], str] = {DataFieldResource: FIELD, RelationalDataResource: RELATIONAL, ContextDataResource: CONTEXT}


def resource_field_kind(value: Any) -> Optional[str]:
    """Which model an entry is (or must be validated as). None: not an entry at all (neither a model nor a dict)."""
    for model, kind in _KIND_BY_MODEL.items():
        if isinstance(value, model):
            return kind
    if isinstance(value, dict):
        if "sql" in value or "type_command" in value:
            return RELATIONAL
        if "context" in value or "type_context" in value:
            return CONTEXT
        return FIELD
    return None


ResourceField = Annotated[
    Union[
        Annotated[DataFieldResource, Tag(FIELD)],
        Annotated[RelationalDataResource, Tag(RELATIONAL)],
        Annotated[ContextDataResource, Tag(CONTEXT)],
    ],
    Discriminator(resource_field_kind, custom_error_type="invalid_resource_field",
                  custom_error_message="Each field must be a DataFieldResource, a RelationalDataResource or a "
                                       "ContextDataResource (an object)"),
]
