"""
MessagesRequestDTO (body of POST /v1/resources/{id_user}/messages/create): required ``name``, ``type`` (DataUse,
the work area), ``type_data`` (valid for the type) and ``resource`` entries of the model the type requires.
Validation errors here become 400 Bad Request at the endpoint (see test_api_router_resource_types.py).
"""
import pytest
from pydantic import ValidationError

from resources_orchester.domain.api_dtos.messages_request_dto import MessagesRequestDTO
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.enum.type_data import ResourceTypeData
from resources_orchester.domain.model.resource_type_rules import (
    TYPE_RULES,
    data_use_for_competence,
    default_type_data,
    family_for,
    field_model_for,
)

from test.domain.resource_type_spec import (
    ALL_TYPE_DATA,
    CONTEXT_ENTRY,
    FIELD_ENTRY,
    INVALID,
    RELATIONAL_ENTRY,
    SPEC_FAMILY,
    SPEC_FIELD_MODEL,
    SPEC_TYPE_DATA,
    VALID,
    entry_for,
    request,
    request_for,
)


def _errors(body: dict) -> list:
    with pytest.raises(ValidationError) as error:
        MessagesRequestDTO.model_validate(body)
    return error.value.errors()


# =======================================================================
# The rules table is exactly the one of the task
# =======================================================================

def test_data_use_has_exactly_the_work_areas_of_the_request_type():
    assert [data_use.value for data_use in DataUse] == ["messaging", "bbdd", "contract_http", "functional_context",
                                                        "technical_context", "template_code", "template_visual"]
    assert set(TYPE_RULES) == set(DataUse), "every work area has its rules"


def test_valid_type_data_of_each_type():
    assert {t.value: {d.value for d in rule.type_data} for t, rule in TYPE_RULES.items()} == SPEC_TYPE_DATA
    assert {d.value for d in ResourceTypeData} == set(ALL_TYPE_DATA)


def test_family_of_each_type():
    assert {t.value: family_for(t).value for t in DataUse} == SPEC_FAMILY
    assert family_for(DataUse.MESSAGING) == family_for(DataUse.CONTRACT_HTTP) == FamilyResource.COMUNICATION
    assert family_for(DataUse.BBDD) == FamilyResource.DATAS


def test_content_model_of_each_type():
    assert {t.value: field_model_for(t) for t in DataUse} == SPEC_FIELD_MODEL


@pytest.mark.parametrize("data_use, type_data", [(DataUse.MESSAGING, "json"), (DataUse.BBDD, "sql"),
                                                 (DataUse.TEMPLATE_VISUAL, "html/md"), (DataUse.TECHNICAL_CONTEXT, "md")])
def test_default_type_data_of_a_stored_resource(data_use, type_data):
    assert default_type_data(data_use).value == type_data


@pytest.mark.parametrize("competence, data_use", [(d.value, d) for d in DataUse] + [("database", DataUse.BBDD),
                                                                                   ("api_gateway", DataUse.CONTRACT_HTTP)])
def test_the_data_use_of_a_competence(competence, data_use):
    assert data_use_for_competence(competence) == data_use


@pytest.mark.parametrize("competence", ["restAPI", "MESSAGING", "", "async_message"])
def test_an_unknown_competence_is_an_error_not_a_silent_default(competence):
    with pytest.raises(ValueError, match="desconocida"):
        data_use_for_competence(competence)


# =======================================================================
# name
# =======================================================================

def test_name_is_required():
    body = request()
    del body["name"]

    assert [(e["loc"], e["type"]) for e in _errors(body)] == [(("name",), "missing")]


@pytest.mark.parametrize("name", [None, "", "   ", "x" * 151, 42])
def test_an_empty_too_long_or_non_text_name_is_rejected(name):
    assert [e["loc"] for e in _errors(request(name=name))] == [("name",)]


def test_name_is_trimmed():
    assert MessagesRequestDTO.model_validate(request(name="  foo_resource ")).name == "foo_resource"


# =======================================================================
# type and type_data
# =======================================================================

@pytest.mark.parametrize("resource_type, type_data", VALID)
def test_every_valid_combination_is_accepted(resource_type, type_data):
    dto = MessagesRequestDTO.model_validate(request_for(resource_type, type_data))

    assert (dto.type, dto.type_data) == (DataUse(resource_type), ResourceTypeData(type_data))


@pytest.mark.parametrize("resource_type, type_data", INVALID)
def test_every_other_combination_is_rejected_on_type_data(resource_type, type_data):
    [error] = _errors(request_for(resource_type, type_data))     # the entry is right for the type: only type_data fails

    assert error["loc"] == ("type_data",)
    assert f"type_data '{type_data}' no es válido para type '{resource_type}'" in error["msg"]
    assert "technical_context: md" in error["msg"], "the message lists the valid combinations"


@pytest.mark.parametrize("field", ["type", "type_data"])
def test_type_and_type_data_are_required(field):
    body = request()
    del body[field]

    assert [(e["loc"], e["type"]) for e in _errors(body)] == [((field,), "missing")]


@pytest.mark.parametrize("field, value", [("type", "database"), ("type", "MESSAGING"), ("type", "ASYNC_MESSAGE"),
                                          ("type", ""), ("type", None), ("type_data", "xml"), ("type_data", "html"),
                                          ("type_data", None)])
def test_unknown_values_are_rejected(field, value):
    assert [e["loc"] for e in _errors(request(**{field: value}))] == [(field,)]


def test_an_unknown_type_is_the_only_error_reported():
    """Without a valid type neither type_data nor the content can be checked: only the type is reported."""
    assert [e["loc"] for e in _errors(request(type="unknown", type_data="sql", resource=[{"x": 1}]))] == [("type",)]


# =======================================================================
# resource: entries of the model of the type
# =======================================================================

@pytest.mark.parametrize("resource_type, type_data", VALID)
def test_the_entries_of_the_model_of_the_type_are_accepted(resource_type, type_data):
    entries = [entry_for(resource_type), entry_for(resource_type)]

    assert MessagesRequestDTO.model_validate(request_for(resource_type, type_data, resource=entries)).resource == entries


@pytest.mark.parametrize("resource_type, type_data, wrong_entry", [
    ("messaging", "json", RELATIONAL_ENTRY), ("messaging", "json", CONTEXT_ENTRY),
    ("contract_http", "json", RELATIONAL_ENTRY),
    ("bbdd", "sql", FIELD_ENTRY), ("bbdd", "json", CONTEXT_ENTRY),
    ("functional_context", "md", FIELD_ENTRY), ("technical_context", "md", RELATIONAL_ENTRY),
    ("template_code", "md", FIELD_ENTRY), ("template_visual", "html/md", RELATIONAL_ENTRY),
])
def test_an_entry_of_another_model_is_rejected_naming_the_expected_one(resource_type, type_data, wrong_entry):
    [error] = _errors(request_for(resource_type, type_data, resource=[entry_for(resource_type), wrong_entry]))

    assert error["loc"] == ("resource",)
    expected = SPEC_FIELD_MODEL[resource_type].__name__
    assert f"resource[1] no es un {expected} válido (type '{resource_type}'" in error["msg"]


@pytest.mark.parametrize("resource_type, type_data, entry, problem", [
    ("messaging", "json", {**FIELD_ENTRY, "description": []}, "description"),
    ("messaging", "json", {k: v for k, v in FIELD_ENTRY.items() if k != "type"}, "type"),
    ("bbdd", "sql", {**RELATIONAL_ENTRY, "type_command": "drop"}, "type_command"),
    ("bbdd", "sql", {**RELATIONAL_ENTRY, "sql": "  "}, "sql"),
    ("technical_context", "md", {**CONTEXT_ENTRY, "type_context": "technical"}, "type_context"),
    ("template_visual", "html/md", {k: v for k, v in CONTEXT_ENTRY.items() if k != "context"}, "context"),
])
def test_an_invalid_entry_reports_its_position_and_problem(resource_type, type_data, entry, problem):
    [error] = _errors(request_for(resource_type, type_data, resource=[entry]))

    assert error["loc"] == ("resource",)
    assert "resource[0]" in error["msg"] and problem in error["msg"]


def test_resource_defaults_to_empty_and_entries_must_be_objects():
    body = request()
    del body["resource"]

    assert MessagesRequestDTO.model_validate(body).resource == []
    assert _errors(request(resource=["not an object"]))[0]["loc"][0] == "resource"


@pytest.mark.parametrize("removed", ["fields_add", "fields_del"])
def test_the_removed_fields_are_rejected_instead_of_ignored(removed):
    [error] = _errors(request(**{removed: []}))

    assert error["loc"] == (removed,) and error["type"] == "extra_forbidden"
