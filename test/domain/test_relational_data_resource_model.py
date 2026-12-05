"""Domain rules of RelationalDataResource (plain-text SQL resource)."""
import pytest
from pydantic import ValidationError

from resources_orchester.domain.enum.sql_command_type import SqlCommandType
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource

SQL = """CREATE TABLE orders (
    id     BIGINT PRIMARY KEY,
    total  NUMERIC(10, 2) NOT NULL
);
"""
VALID = {"name": "orders_table", "type_command": "create", "description": "Crea la tabla de pedidos.", "sql": SQL}


def test_a_valid_resource_keeps_its_fields():
    resource = RelationalDataResource(**VALID)

    assert (resource.name, resource.type_command, resource.description) == (
        "orders_table", SqlCommandType.CREATE, "Crea la tabla de pedidos.")
    assert resource.sql == SQL, "the SQL is kept exactly as given (indentation, line breaks)"


@pytest.mark.parametrize("type_command, expected", [
    ("create", SqlCommandType.CREATE), ("alter", SqlCommandType.ALTER), ("function", SqlCommandType.FUNCTION)])
def test_the_three_natures_of_command_are_accepted(type_command, expected):
    assert RelationalDataResource(**{**VALID, "type_command": type_command}).type_command == expected


def test_the_natures_of_command_are_exactly_create_alter_function():
    assert [command.value for command in SqlCommandType] == ["create", "alter", "function"]


def test_name_and_description_are_trimmed():
    resource = RelationalDataResource(**{**VALID, "name": "  orders_table ", "description": " Crea la tabla. "})

    assert (resource.name, resource.description) == ("orders_table", "Crea la tabla.")


def test_it_round_trips_through_json():
    resource = RelationalDataResource(**VALID)

    assert RelationalDataResource.model_validate_json(resource.model_dump_json()) == resource
    assert resource.model_dump(mode="json") == VALID


def test_it_is_immutable():
    resource = RelationalDataResource(**VALID)
    with pytest.raises(ValidationError):
        resource.sql = "DROP TABLE orders;"  # type: ignore[misc]


@pytest.mark.parametrize("changes, bad_field", [
    ({"name": None}, "name"),
    ({"name": "   "}, "name"),
    ({"name": "x" * 151}, "name"),
    ({"type_command": "drop"}, "type_command"),
    ({"type_command": "CREATE"}, "type_command"),
    ({"type_command": None}, "type_command"),
    ({"description": ""}, "description"),
    ({"description": {"es_ES": "multilingüe"}}, "description"),   # a plain str, not the multilingual dict
    ({"sql": ""}, "sql"),
    ({"sql": " \n\t "}, "sql"),
    ({"sql": None}, "sql"),
    ({"unknown": "x"}, "unknown"),
])
def test_invalid_fields_are_rejected(changes, bad_field):
    with pytest.raises(ValidationError) as error:
        RelationalDataResource(**{**VALID, **changes})

    assert [e["loc"] for e in error.value.errors()] == [(bad_field,)]


@pytest.mark.parametrize("missing", ["name", "type_command", "description", "sql"])
def test_every_field_is_required(missing):
    body = {k: v for k, v in VALID.items() if k != missing}

    with pytest.raises(ValidationError) as error:
        RelationalDataResource(**body)

    assert [(e["loc"], e["type"]) for e in error.value.errors()] == [((missing,), "missing")]
