"""
DataResources.fields accepts the three kinds of content: DataFieldResource, RelationalDataResource and
ContextDataResource (domain/model/resource_field.py). Entries given as dicts (request, database JSONB,
pending files, Kafka) become the model their keys identify.
"""
import pytest
from pydantic import ValidationError

from resources_orchester.domain.enum.context_type import ContextType
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.sql_command_type import SqlCommandType
from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource
from resources_orchester.domain.model.resource_field import resource_field_kind
from resources_orchester.domain.model.resource_update import ResourceUpdate

FIELD = {"name": "order_id", "type": "uuid", "description": {"es_ES": "identificador"}, "validations": ["not null"]}
RELATIONAL = {"name": "orders_table", "type_command": "create", "description": "Crea la tabla de pedidos.",
              "sql": "CREATE TABLE orders (\n    id BIGINT PRIMARY KEY\n);\n"}
CONTEXT = {"name": "orders_context", "type_context": "functional", "description": "Ciclo de vida de un pedido.",
           "context": "# Pedidos\n\n1. `created`\n2. `paid`\n"}

KINDS = [
    pytest.param(DataFieldResource, FIELD, "messaging", "json", id="DataFieldResource"),
    pytest.param(RelationalDataResource, RELATIONAL, "bbdd", "sql", id="RelationalDataResource"),
    pytest.param(ContextDataResource, CONTEXT, "functional_context", "md", id="ContextDataResource"),
]


def _resource(fields: list, competence: str = "messaging", type_data: str = "json") -> DataResources:
    return DataResources(name="foo_resource", description={"es_ES": "d"}, competence=competence, type_data=type_data, fields=fields)


# =======================================================================
# DONE-WHEN: a DataResources with each of the three kinds of fields
# =======================================================================

@pytest.mark.parametrize("model, data, competence, type_data", KINDS)
def test_a_data_resources_can_be_created_with_each_kind_of_field(model, data, competence, type_data):
    entry = model(**data)

    resource = _resource([entry], competence, type_data)

    assert resource.fields == [entry]
    assert type(resource.fields[0]) is model


@pytest.mark.parametrize("model, data, competence, type_data", KINDS)
def test_a_field_given_as_a_dict_becomes_its_model(model, data, competence, type_data):
    resource = _resource([data], competence, type_data)

    [entry] = resource.fields
    assert type(entry) is model
    assert entry == model(**data)


@pytest.mark.parametrize("model, data, competence, type_data", KINDS)
def test_each_kind_of_field_round_trips_through_json(model, data, competence, type_data):
    """What the database (JSONB), the pending files and Kafka rely on."""
    resource = _resource([data, data], competence, type_data)

    restored = DataResources.model_validate_json(resource.model_dump_json())

    assert restored == resource
    assert [type(entry) for entry in restored.fields] == [model, model]


def test_the_three_kinds_can_be_mixed_in_one_resource():
    resource = _resource([FIELD, RELATIONAL, CONTEXT, DataFieldResource(**FIELD)])

    assert [type(entry) for entry in resource.fields] == [DataFieldResource, RelationalDataResource, ContextDataResource,
                                                          DataFieldResource]
    assert resource.fields[1].type_command == SqlCommandType.CREATE            # type: ignore[union-attr]
    assert resource.fields[2].type_context == ContextType.FUNCTIONAL           # type: ignore[union-attr]
    assert DataResources.model_validate_json(resource.model_dump_json()) == resource


def test_the_sql_and_the_document_are_kept_exactly():
    resource = DataResources.model_validate_json(_resource([RELATIONAL, CONTEXT]).model_dump_json())

    assert resource.fields[0].sql == RELATIONAL["sql"]             # type: ignore[union-attr]
    assert resource.fields[1].context == CONTEXT["context"]        # type: ignore[union-attr]


def test_a_resource_without_fields_is_still_valid():
    assert _resource([]).fields == []


# =======================================================================
# Which model validates a dict
# =======================================================================

@pytest.mark.parametrize("entry, kind", [
    (FIELD, "field"),
    (RELATIONAL, "relational"),
    (CONTEXT, "context"),
    ({"sql": "SELECT 1"}, "relational"),
    ({"type_command": "alter"}, "relational"),
    ({"context": "# x"}, "context"),
    ({"type_context": "code"}, "context"),
    ({}, "field"),
    (DataFieldResource(**FIELD), "field"),
    (RelationalDataResource(**RELATIONAL), "relational"),
    (ContextDataResource(**CONTEXT), "context"),
    ("not an entry", None),
    (42, None),
])
def test_the_kind_of_an_entry_is_decided_by_its_keys(entry, kind):
    assert resource_field_kind(entry) == kind


# =======================================================================
# Invalid entries: the error names the model that applies
# =======================================================================

@pytest.mark.parametrize("entry, location", [
    ({**RELATIONAL, "type_command": "drop"}, ("fields", 0, "relational", "type_command")),
    ({k: v for k, v in RELATIONAL.items() if k != "type_command"}, ("fields", 0, "relational", "type_command")),
    ({**RELATIONAL, "sql": "   "}, ("fields", 0, "relational", "sql")),
    ({**CONTEXT, "type_context": "technical"}, ("fields", 0, "context", "type_context")),
    ({k: v for k, v in CONTEXT.items() if k != "context"}, ("fields", 0, "context", "context")),
    ({k: v for k, v in FIELD.items() if k != "type"}, ("fields", 0, "field", "type")),
])
def test_an_invalid_entry_is_reported_on_the_model_it_is(entry, location):
    with pytest.raises(ValidationError) as error:
        _resource([entry])

    assert location in [e["loc"] for e in error.value.errors()]


def test_a_field_with_sql_is_not_silently_turned_into_a_data_field():
    """DataFieldResource ignores unknown keys: without the discrimination the SQL would be dropped silently."""
    with pytest.raises(ValidationError):
        _resource([{**FIELD, "sql": "DROP TABLE orders;"}])


@pytest.mark.parametrize("entry", ["CREATE TABLE x ();", 42, None, ["name", "type"]])
def test_entries_that_are_not_objects_are_rejected(entry):
    with pytest.raises(ValidationError) as error:
        _resource([entry])

    [problem] = error.value.errors()
    assert problem["type"] == "invalid_resource_field" and problem["loc"] == ("fields", 0)


# =======================================================================
# Updates (Kafka) carry the same kinds of fields
# =======================================================================

def test_a_resource_update_accepts_the_three_kinds_of_fields():
    update = ResourceUpdate(name="orders", data_use=DataUse.BBDD, description={"es_ES": "d"},
                            fields=[FIELD, RELATIONAL, CONTEXT])

    assert [type(entry) for entry in update.fields] == [DataFieldResource, RelationalDataResource, ContextDataResource]
