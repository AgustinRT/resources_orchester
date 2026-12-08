"""
CreateMessageResource builds the DataResources from the request: name -> name, type (DataUse) -> competence,
type_data -> type_data, resource -> fields (every entry as the model of the type), and the event gets the
FamilyResource and DataUse of the type. In-memory fakes only.
"""
import pytest

from resources_orchester.domain.api_dtos.messages_request_dto import MessagesRequestDTO
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.events.resource_updated_event import ResourceUpdatedEvent
from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource
from resources_orchester.domain.enum.context_type import ContextType
from resources_orchester.domain.enum.sql_command_type import SqlCommandType

from test.application.test_use_cases import _create_message_resource, calls, ports  # noqa: F401 (fixtures)
from test.domain.resource_type_spec import (
    CONTEXT_ENTRY,
    FIELD_ENTRY,
    RELATIONAL_ENTRY,
    SPEC_FAMILY,
    SPEC_FIELD_MODEL,
    VALID,
    entry_for,
    request_for,
)


def _dto(resource_type: str, type_data: str, **overrides) -> MessagesRequestDTO:
    return MessagesRequestDTO.model_validate(request_for(resource_type, type_data, **overrides))


def _recorded_event(ports) -> ResourceUpdatedEvent:
    _, _, event_outbox = ports
    [event] = [call.args[0] for call in event_outbox.add.await_args_list]
    return event


@pytest.mark.asyncio
@pytest.mark.parametrize("resource_type, type_data", VALID)
async def test_each_type_creates_a_data_resources_as_the_rules_say(calls, ports, resource_type, type_data):
    use_case, uow = _create_message_resource(calls, ports)

    result = await use_case.create_message_resource(_dto(resource_type, type_data, name="foo_resource"))

    assert result.name == "foo_resource"
    assert (result.competence, result.type_data) == (resource_type, type_data)
    assert [type(entry) for entry in result.fields] == [SPEC_FIELD_MODEL[resource_type]]
    event = _recorded_event(ports)
    assert event.resource == result
    assert (event.family.value, event.data_use) == (SPEC_FAMILY[resource_type], DataUse(resource_type))
    assert uow.committed


@pytest.mark.asyncio
@pytest.mark.parametrize("resource_type", ["messaging", "contract_http"])
async def test_messaging_and_contract_http_get_data_fields(calls, ports, resource_type):
    use_case, _ = _create_message_resource(calls, ports)
    second = {"name": "total", "type": "numeric", "description": ["importe", "amount"]}

    result = await use_case.create_message_resource(_dto(resource_type, "json", resource=[FIELD_ENTRY, second]))

    assert result.fields == [
        DataFieldResource(name="order_id", type="uuid", description={"es_ES": "identificador del pedido"}, validations=["not null"]),
        DataFieldResource(name="total", type="numeric", description={"es_ES": "importe"}, validations=None),
    ]
    assert _recorded_event(ports).family == FamilyResource.COMUNICATION


@pytest.mark.asyncio
@pytest.mark.parametrize("type_data", ["sql", "json"])
async def test_bbdd_gets_relational_resources_and_the_data_family(calls, ports, type_data):
    use_case, _ = _create_message_resource(calls, ports)

    result = await use_case.create_message_resource(_dto("bbdd", type_data, resource=[RELATIONAL_ENTRY]))

    assert result.fields == [RelationalDataResource(**RELATIONAL_ENTRY)]
    assert result.fields[0].type_command == SqlCommandType.CREATE                  # type: ignore[union-attr]
    assert result.fields[0].sql == RELATIONAL_ENTRY["sql"], "kept exactly"         # type: ignore[union-attr]
    assert (_recorded_event(ports).family, _recorded_event(ports).data_use) == (FamilyResource.DATAS, DataUse.BBDD)


@pytest.mark.asyncio
@pytest.mark.parametrize("resource_type, type_data", [("functional_context", "md"), ("technical_context", "md"),
                                                      ("template_code", "md"), ("template_visual", "html/md")])
async def test_context_types_get_context_resources_and_the_context_family(calls, ports, resource_type, type_data):
    use_case, _ = _create_message_resource(calls, ports)
    visual = {**CONTEXT_ENTRY, "type_context": "visual", "context": "<section>\n  <h1>Pedidos</h1>\n</section>\n"}

    result = await use_case.create_message_resource(_dto(resource_type, type_data, resource=[CONTEXT_ENTRY, visual]))

    assert result.fields == [ContextDataResource(**CONTEXT_ENTRY), ContextDataResource(**visual)]
    assert [entry.type_context for entry in result.fields] == [ContextType.TECHNIC, ContextType.VISUAL]  # type: ignore[union-attr]
    assert _recorded_event(ports).family == FamilyResource.CONTEXT


@pytest.mark.asyncio
async def test_a_resource_without_entries_has_no_fields(calls, ports):
    use_case, _ = _create_message_resource(calls, ports)

    result = await use_case.create_message_resource(_dto("technical_context", "md", resource=[]))

    assert result.fields == []


@pytest.mark.asyncio
async def test_the_pending_paths_get_the_same_resource_and_event(calls, ports):
    """Database down (pending resource) and broker down (pending message): same DataResources and family."""
    from test.application.test_create_message_resource_pending import RecordingPendingStore
    from test.application.test_create_message_resource_pending_message import RecordingPendingMessageStore
    from resources_orchester.application.use_cases.create_message_resource import CreateMessageResource
    from test.application.test_use_cases import FakeUnitOfWork, fallback_applications_port

    application_query, reference_command, event_outbox = ports
    resources, messages = RecordingPendingStore(calls), RecordingPendingMessageStore(calls)
    use_case = CreateMessageResource(unit_of_work=FakeUnitOfWork(calls), application_query_port_out=application_query,
                                     reference_command_port_out=reference_command, event_outbox_port_out=event_outbox,
                                     pending_resource_store=resources, database_available=False,
                                     pending_message_store=messages, broker_available=False,
                                     fallback_application_query=fallback_applications_port(calls))

    await use_case.create_message_resource(_dto("bbdd", "sql", resource=[entry_for("bbdd")]))

    [resource] = resources.saved
    [event] = messages.saved
    assert (resource.competence, resource.type_data, type(resource.fields[0])) == ("bbdd", "sql", RelationalDataResource)
    assert (event.resource, event.family, event.data_use) == (resource, FamilyResource.DATAS, DataUse.BBDD)
