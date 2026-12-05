"""Domain rules of ContextDataResource (plain-text Markdown / HTML context)."""
import pytest
from pydantic import ValidationError

from resources_orchester.domain.enum.context_type import ContextType
from resources_orchester.domain.model.context_data_resource import ContextDataResource

MARKDOWN = """# Pedidos

Un pedido pasa por los estados:

1. `created`
2. `paid`

    código indentado (significativo en Markdown)
"""
HTML = "<section>\n  <h1>Pedidos</h1>\n  <p>Plantilla visual.</p>\n</section>\n"
VALID = {"name": "orders_context", "type_context": "functional", "description": "Ciclo de vida de un pedido; "
         "úsalo para responder dudas de negocio.", "context": MARKDOWN}


def test_a_valid_resource_keeps_its_fields():
    resource = ContextDataResource(**VALID)

    assert (resource.name, resource.type_context, resource.description) == (
        "orders_context", ContextType.FUNCTIONAL, VALID["description"])
    assert resource.context == MARKDOWN, "the document is kept exactly as given (indentation, line breaks)"


def test_an_html_document_is_accepted_as_is():
    assert ContextDataResource(**{**VALID, "type_context": "visual", "context": HTML}).context == HTML


@pytest.mark.parametrize("type_context, expected", [
    ("technic", ContextType.TECHNIC), ("functional", ContextType.FUNCTIONAL),
    ("code", ContextType.CODE), ("visual", ContextType.VISUAL)])
def test_the_four_types_of_context_are_accepted(type_context, expected):
    assert ContextDataResource(**{**VALID, "type_context": type_context}).type_context == expected


def test_the_types_of_context_are_exactly_technic_functional_code_visual():
    assert [context_type.value for context_type in ContextType] == ["technic", "functional", "code", "visual"]


def test_name_and_description_are_trimmed():
    resource = ContextDataResource(**{**VALID, "name": " orders_context  ", "description": "  Uso. "})

    assert (resource.name, resource.description) == ("orders_context", "Uso.")


def test_it_round_trips_through_json():
    resource = ContextDataResource(**VALID)

    assert ContextDataResource.model_validate_json(resource.model_dump_json()) == resource
    assert resource.model_dump(mode="json") == VALID


def test_it_is_immutable():
    resource = ContextDataResource(**VALID)
    with pytest.raises(ValidationError):
        resource.context = "# otro"  # type: ignore[misc]


@pytest.mark.parametrize("changes, bad_field", [
    ({"name": None}, "name"),
    ({"name": "  "}, "name"),
    ({"name": "x" * 151}, "name"),
    ({"type_context": "technical"}, "type_context"),
    ({"type_context": "functional_context"}, "type_context"),   # the work area, not the type of context
    ({"type_context": "VISUAL"}, "type_context"),
    ({"type_context": None}, "type_context"),
    ({"description": ""}, "description"),
    ({"description": {"es_ES": "multilingüe"}}, "description"),   # a plain str, not the multilingual dict
    ({"context": ""}, "context"),
    ({"context": "\n   \n"}, "context"),
    ({"context": None}, "context"),
    ({"sections": []}, "sections"),                               # unknown key
])
def test_invalid_fields_are_rejected(changes, bad_field):
    with pytest.raises(ValidationError) as error:
        ContextDataResource(**{**VALID, **changes})

    assert [e["loc"] for e in error.value.errors()] == [(bad_field,)]


@pytest.mark.parametrize("missing", ["name", "type_context", "description", "context"])
def test_every_field_is_required(missing):
    with pytest.raises(ValidationError) as error:
        ContextDataResource(**{k: v for k, v in VALID.items() if k != missing})

    assert [(e["loc"], e["type"]) for e in error.value.errors()] == [((missing,), "missing")]
