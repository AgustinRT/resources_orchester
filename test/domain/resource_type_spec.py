"""
The rules of the task, written literally (NOT imported from the implementation), shared by the tests of the
request DTO, the creation use case and the endpoint: the implementation must match them.
"""
import itertools

from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource

SPEC_TYPE_DATA = {
    "messaging": {"json"},
    "bbdd": {"sql", "json"},
    "contract_http": {"json"},
    "functional_context": {"md"},
    "technical_context": {"md"},
    "template_code": {"md"},
    "template_visual": {"html/md"},
}
SPEC_FAMILY = {
    "messaging": "communication", "contract_http": "communication",
    "functional_context": "context", "technical_context": "context", "template_code": "context", "template_visual": "context",
    "bbdd": "datas",
}
SPEC_FIELD_MODEL = {
    "messaging": DataFieldResource, "contract_http": DataFieldResource,
    "bbdd": RelationalDataResource,
    "functional_context": ContextDataResource, "technical_context": ContextDataResource,
    "template_code": ContextDataResource, "template_visual": ContextDataResource,
}

ALL_TYPE_DATA = sorted(set().union(*SPEC_TYPE_DATA.values()))
VALID = sorted((t, d) for t, allowed in SPEC_TYPE_DATA.items() for d in allowed)
INVALID = sorted((t, d) for t, d in itertools.product(SPEC_TYPE_DATA, ALL_TYPE_DATA) if d not in SPEC_TYPE_DATA[t])

# One valid request entry of each kind of content (the request shape of a DataFieldResource has a description list).
FIELD_ENTRY = {"name": "order_id", "type": "uuid", "description": ["identificador del pedido"], "validations": ["not null"]}
RELATIONAL_ENTRY = {"name": "create_orders", "type_command": "create", "description": "Crea la tabla de pedidos.",
                    "sql": "CREATE TABLE orders (\n    id BIGINT PRIMARY KEY\n);\n"}
CONTEXT_ENTRY = {"name": "overview", "type_context": "technic", "description": "Visión general del servicio de pedidos.",
                 "context": "# Pedidos\n\nEl servicio publica en el topic `orders`.\n"}
ENTRY_BY_MODEL = {DataFieldResource: FIELD_ENTRY, RelationalDataResource: RELATIONAL_ENTRY, ContextDataResource: CONTEXT_ENTRY}


def entry_for(resource_type: str) -> dict:
    """A valid ``resource`` entry for a resource of ``resource_type``."""
    return ENTRY_BY_MODEL[SPEC_FIELD_MODEL[resource_type]]


# A FamilyResource value: the applications of the tests (in-memory doubles) are found by it.
APPLICATION_FAMILY = "communication"


def request(**overrides) -> dict:
    """A valid creation request body (contract_http/json with one field, linked to the "communication" family), with ``overrides``."""
    return {"name": "foo_resource", "type": "contract_http", "type_data": "json", "description": ["es_ES d", "en_US d"],
            "process_apply_add": [APPLICATION_FAMILY], "resource": [FIELD_ENTRY], **overrides}


def request_for(resource_type: str, type_data: str, **overrides) -> dict:
    """A valid request for any valid combination, with one entry of the right kind."""
    return request(**{"type": resource_type, "type_data": type_data, "resource": [entry_for(resource_type)], **overrides})
