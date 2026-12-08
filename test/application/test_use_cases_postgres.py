"""
Integration tests (Testcontainers / PostgreSQL) of the use cases wired with the REAL persistence
adapters and the REAL SqlAlchemyUnitOfWork over the Postgres test container (fixtures in
test/conftest.py). The test session runs inside an outer transaction: a use case's commit only
releases a savepoint, and everything is rolled back when the test ends.
"""
import uuid
from typing import List

import pytest
import pytest_asyncio
from sqlalchemy import text

from resources_orchester.application.ports.outbound.application_query_port_out import ApplicationQueryPortOut
from resources_orchester.application.ports.outbound.event_outbox_port_out import EventOutboxPortOut
from resources_orchester.application.ports.outbound.reference_command_port_out import ReferenceCommandPortOut
from resources_orchester.application.ports.outbound.reference_query_port_out import ReferenceQueryPortOut
from resources_orchester.application.ports.outbound.resource_query_port_out import ResourceQueryPortOut
from resources_orchester.application.ports.outbound.unit_of_work_port import UnitOfWorkPort
from resources_orchester.application.use_cases.apply_resource_update import ApplyResourceUpdate
from resources_orchester.application.use_cases.create_message_resource import CreateMessageResource
from resources_orchester.application.use_cases.search_resources import SearchResources
from resources_orchester.domain.api_dtos.data_field import DataField
from resources_orchester.domain.api_dtos.messages_request_dto import MessagesRequestDTO
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.events.resource_updated_event import ResourceUpdatedEvent
from resources_orchester.domain.exception.domain_exceptions import NotFoundException, ValidationException
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.resource_update import ResourceUpdate
from resources_orchester.infrastructure.persistence.repositories.outbox_repository import OutboxRepository

from test.infraestructure.postgres_container_tester import insert_test_application
from test.infraestructure.utils_tester import create_random_data_resources


@pytest_asyncio.fixture
async def search_resources(resource_query_port_out: ResourceQueryPortOut) -> SearchResources:
    return SearchResources(resource_query_port_out=resource_query_port_out)


@pytest_asyncio.fixture
async def create_message_resource(unit_of_work: UnitOfWorkPort, application_query_port_out: ApplicationQueryPortOut,
                                  reference_command_port_out: ReferenceCommandPortOut,
                                  event_outbox_port_out: EventOutboxPortOut) -> CreateMessageResource:
    return CreateMessageResource(unit_of_work=unit_of_work, application_query_port_out=application_query_port_out,
                                 reference_command_port_out=reference_command_port_out, event_outbox_port_out=event_outbox_port_out)


@pytest_asyncio.fixture
async def apply_resource_update(unit_of_work: UnitOfWorkPort, reference_query_port_out: ReferenceQueryPortOut,
                                reference_command_port_out: ReferenceCommandPortOut) -> ApplyResourceUpdate:
    return ApplyResourceUpdate(unit_of_work=unit_of_work, reference_query_port_out=reference_query_port_out,
                               reference_command_port_out=reference_command_port_out)


async def _pending_events(session_connect) -> List[ResourceUpdatedEvent]:
    rows = await OutboxRepository(session_connect).lock_pending(1000)
    return [ResourceUpdatedEvent.model_validate(row.payload) for row in rows]


async def _seed(reference_command_port_out: ReferenceCommandPortOut, name: str, competence: str) -> DataResources:
    resource = create_random_data_resources()
    resource.name = name
    resource.competence = competence
    await reference_command_port_out.save_data_dictionary_reference(resource)
    return resource


@pytest.mark.asyncio
async def test_search_resources_by_name_returns_partial_matches(search_resources: SearchResources, reference_command_port_out: ReferenceCommandPortOut, session_connect):
    token = uuid.uuid4().hex
    await _seed(reference_command_port_out, f"customer_{token}_created", "messaging")
    await _seed(reference_command_port_out, f"customer_{token}_deleted", "database")
    await _seed(reference_command_port_out, f"invoice_{uuid.uuid4().hex}", "messaging")

    results: List[DataResources] = await search_resources.search_resources_by_name(f"CUSTOMER_{token}")

    assert [r.name for r in results] == [f"customer_{token}_created", f"customer_{token}_deleted"]
    assert all(isinstance(r, DataResources) for r in results)
    assert await _pending_events(session_connect) == []  # read-only use case: no event recorded


@pytest.mark.asyncio
async def test_search_resources_by_name_and_type(search_resources: SearchResources, reference_command_port_out: ReferenceCommandPortOut):
    token = uuid.uuid4().hex
    await _seed(reference_command_port_out, f"stock_{token}", "messaging")
    await _seed(reference_command_port_out, f"stock_{token}_table", "bbdd")

    results = await search_resources.search_resources_by_name(token, DataUse.BBDD)

    assert [(r.name, r.competence) for r in results] == [(f"stock_{token}_table", "bbdd")]


@pytest.mark.asyncio
async def test_search_resources_by_name_trims_the_search_term(search_resources: SearchResources, reference_command_port_out: ReferenceCommandPortOut):
    token = uuid.uuid4().hex
    await _seed(reference_command_port_out, f"payment_{token}", "messaging")

    results = await search_resources.search_resources_by_name(f"   {token}  ")

    assert [r.name for r in results] == [f"payment_{token}"]


@pytest.mark.asyncio
async def test_search_resources_by_name_without_matches(search_resources: SearchResources):
    assert await search_resources.search_resources_by_name(f"nothing_{uuid.uuid4().hex}") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("blank_name", ["", "   ", None])
async def test_search_resources_by_name_rejects_blank_names(search_resources: SearchResources, blank_name):
    """A blank term would match every row; the use case rejects it instead of dumping the table."""
    with pytest.raises(ValidationException):
        await search_resources.search_resources_by_name(blank_name)


@pytest.mark.asyncio
async def test_resource_created_by_the_use_case_can_be_found_by_name(create_message_resource: CreateMessageResource,
                                                                   search_resources: SearchResources, session_connect):
    """Round trip: CreateMessageResource commits the name (and the event in the outbox), SearchResources finds it."""
    token = uuid.uuid4().hex
    await insert_test_application(session_connect, f"test_communication_{token}", '{"familly": "communication"}')
    payload = MessagesRequestDTO(
        name=f"question_asked_{token}",
        type="messaging",
        type_data="json",
        description=["es_ES pregunta emitida", "en_US question emitted"],
        process_apply_add=["communication"],
        resource=[DataField(name="question_id", type="uuid", description=["identificador"], validations=["mandatory"]).model_dump()],
    )

    created = await create_message_resource.create_message_resource(payload)
    results = await search_resources.search_resources_by_name(f"ASKED_{token}", DataUse.MESSAGING)

    assert len(results) == 1
    found = results[0]
    assert found.name == created.name
    assert found.description == created.description
    assert found.fields == created.fields
    assert (found.competence, found.type_data) == (created.competence, created.type_data)
    # the event was recorded in the outbox in the same transaction (published later by the relay)
    assert await _pending_events(session_connect) == [
        ResourceUpdatedEvent(resource=created, family=FamilyResource.COMUNICATION, data_use=DataUse.MESSAGING)]


@pytest.mark.asyncio
async def test_failed_creation_leaves_neither_resource_nor_event(create_message_resource: CreateMessageResource,
                                                                 search_resources: SearchResources, session_connect,
                                                                 application_query_port_out: ApplicationQueryPortOut):
    """Everything happens in one unit of work: if it fails before the commit, nothing remains."""
    name = f"orphan_{uuid.uuid4().hex}"
    with pytest.raises(NotFoundException):
        await create_message_resource.create_message_resource(
            MessagesRequestDTO(name=name, type="messaging", type_data="json", description=["d"],
                               process_apply_add=["context"]))

    assert await _pending_events(session_connect) == []
    assert await search_resources.search_resources_by_name(name) == []


async def _linked_applications(session_connect, resource_name: str) -> List[str]:
    """Names of the applications linked (link_dict_application) to the resources with that name."""
    rows = await session_connect.execute(text(
        "SELECT ra.name_application FROM link_dict_application l "
        "JOIN data_dict_registry d ON d.dictionary_id = l.dictionary_id "
        "JOIN registry_applications ra ON ra.application_id = l.application_id "
        "WHERE d.name_data = :name ORDER BY ra.name_application"), {"name": resource_name})
    return list(rows.scalars().all())


@pytest.mark.asyncio
async def test_a_resource_is_linked_to_every_application_of_its_process_apply_entries(
        create_message_resource: CreateMessageResource, search_resources: SearchResources, session_connect):
    """
    One link per application found, with the seed data of init.sql (MS_producer_question: "communication",
    MS_listener_question: "datas") plus a second "communication" application of this test: "communication" finds two
    applications, "datas" one, "context" none (skipped) and a repeated entry adds nothing. One resource row and one event.
    """
    second_communication = f"test_communication_worker_{uuid.uuid4().hex[:8]}"
    await insert_test_application(session_connect, second_communication, '{"familly": "communication"}')
    name = f"multi_{uuid.uuid4().hex}"
    await create_message_resource.create_message_resource(MessagesRequestDTO(
        name=name, type="messaging", type_data="json", description=["es_ES d"],
        process_apply_add=["communication", "context", "datas", "communication"]))

    assert await _linked_applications(session_connect, name) == sorted(
        ["MS_listener_question", "MS_producer_question", second_communication])
    assert [r.name for r in await search_resources.search_resources_by_name(name)] == [name]
    assert [e.resource.name for e in await _pending_events(session_connect)] == [name]


@pytest.mark.asyncio
@pytest.mark.parametrize("process_apply_add", [None, [], ["context"], ["context", "context"]],
                         ids=["absent", "empty", "no-application", "repeated-no-application"])
async def test_a_resource_without_valid_applications_is_not_created(create_message_resource: CreateMessageResource,
                                                                    search_resources: SearchResources, session_connect,
                                                                    process_apply_add):
    """
    No entry finds an application (no seed application of init.sql has the familly "context"): no resource, no link,
    no event.
    """
    name = f"unlinked_{uuid.uuid4().hex}"
    with pytest.raises(NotFoundException, match="process_apply_add"):
        await create_message_resource.create_message_resource(MessagesRequestDTO(
            name=name, type="messaging", type_data="json", description=["es_ES d"], process_apply_add=process_apply_add))

    assert await search_resources.search_resources_by_name(name) == []
    assert await _linked_applications(session_connect, name) == []
    assert await _pending_events(session_connect) == []


@pytest.mark.asyncio
async def test_apply_resource_update_replaces_the_stored_resource(apply_resource_update: ApplyResourceUpdate,
                                                                  reference_command_port_out: ReferenceCommandPortOut,
                                                                  search_resources: SearchResources, session_connect):
    token = uuid.uuid4().hex
    await _seed(reference_command_port_out, f"ticket_{token}", "messaging")
    await _seed(reference_command_port_out, f"ticket_{token}", "bbdd")  # same name, other type: untouched
    update = ResourceUpdate(name=f"ticket_{token}", data_use=DataUse.MESSAGING, description={"es_ES": "actualizado"},
                            fields=[DataFieldResource(name="ticket_id", type="uuid", description={"es_ES": "pk"})])

    stored = await apply_resource_update.apply(update)
    results = {r.competence: r for r in await search_resources.search_resources_by_name(token)}

    assert stored.resource.description == {"es_ES": "actualizado"}
    assert (results["messaging"].description, results["messaging"].fields) == (update.description, update.fields)
    assert results["bbdd"].description != update.description
    assert await _pending_events(session_connect) == []  # applying an external update does not publish


@pytest.mark.asyncio
async def test_apply_resource_update_unknown_or_ambiguous(apply_resource_update: ApplyResourceUpdate,
                                                         reference_command_port_out: ReferenceCommandPortOut, session_connect):
    token = uuid.uuid4().hex
    await _seed(reference_command_port_out, f"dup_{token}", "messaging")
    await _seed(reference_command_port_out, f"dup_{token}", "messaging")
    # Commit the seed data (releases a savepoint here): a failed unit of work rolls back EVERYTHING
    # uncommitted in its session, which would otherwise include these seeds.
    await session_connect.commit()

    with pytest.raises(NotFoundException):
        await apply_resource_update.apply(ResourceUpdate(name=f"missing_{token}", data_use=DataUse.MESSAGING, description={}, fields=[]))
    with pytest.raises(ValidationException):
        await apply_resource_update.apply(ResourceUpdate(name=f"dup_{token}", data_use=DataUse.MESSAGING, description={}, fields=[]))
