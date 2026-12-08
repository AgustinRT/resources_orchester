"""
CreateMessageResource links the new resource to every application found for the entries of ``process_apply_add``
(FamilyResource values, matched with ``location_application ->> 'familly'``), and does not create it when no entry
finds an application. The same rule is applied against the database port and, while the database is unavailable,
against the fallback port (sample applications file). In-memory fakes only: the applications are defined here.
"""
import logging
from typing import List, Optional, Sequence, Tuple

import pytest
from pydantic import ValidationError

from resources_orchester.application.use_cases.create_message_resource import CreateMessageResource
from resources_orchester.domain.api_dtos.messages_request_dto import MessagesRequestDTO
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.exception.domain_exceptions import NotFoundException
from resources_orchester.domain.exception.infrastructure_exceptions import PersistenceException
from resources_orchester.domain.model.application import Application
from resources_orchester.domain.model.pending_data_resources import PendingDataResources

from test.application.test_create_message_resource_pending import RecordingPendingStore
from test.application.test_create_message_resource_pending_message import RecordingPendingMessageStore
from test.application.test_use_cases import FakeUnitOfWork, calls, ports  # noqa: F401 (fixtures)

USE_CASE_LOGGER = "resources_orchester.application.use_cases.create_message_resource"


def _application(application_id: int, name: str, family: Optional[FamilyResource]) -> Application:
    location = {"region": "eu-west-1"} if family is None else {"region": "eu-west-1", "familly": family.value}
    return Application(application_id=application_id, name=name, description="d", type_application_id=1, location=location)


# No application of the family "context".
COMMUNICATION_API = _application(1, "communication_api", FamilyResource.COMUNICATION)
COMMUNICATION_WORKER = _application(2, "communication_worker", FamilyResource.COMUNICATION)
DATAS_APP = _application(3, "datas_app", FamilyResource.DATAS)
WITHOUT_FAMILY = _application(4, "no_family", None)


class InMemoryApplications:
    """ApplicationQueryPortOut double: answers get_applications_by_familly with the familly rule, records each call."""

    def __init__(self, calls: List[str], applications: Sequence[Application], label: str = "applications"):
        self.calls = calls
        self.applications = list(applications)
        self.label = label
        self.families: List[str] = []

    async def get_applications_by_familly(self, family: FamilyResource) -> List[Application]:
        assert isinstance(family, FamilyResource), "the port receives FamilyResource values"
        self.calls.append(f"{self.label}.by_family")
        self.families.append(family.value)
        return sorted((a for a in self.applications if a.belongs_to_familly(family)), key=lambda a: a.application_id)

    async def get_application_by_name(self, name_application: str) -> Optional[Application]:
        raise AssertionError("not used to create resources")

    async def get_application(self, id_application: int) -> Optional[Application]:
        raise AssertionError("not used to create resources")

    async def get_all_applications(self) -> List[Application]:
        raise AssertionError("not used to create resources")


REGISTERED = [COMMUNICATION_API, COMMUNICATION_WORKER, DATAS_APP, WITHOUT_FAMILY]


def _dto(process_apply_add: Optional[List[str]]) -> MessagesRequestDTO:
    return MessagesRequestDTO(name="orders_topic", type="messaging", type_data="json", description=["es_ES d", "en_US d"],
                              process_apply_add=process_apply_add)


def _database_use_case(calls, ports, applications: InMemoryApplications) -> CreateMessageResource:
    _, reference_command, event_outbox = ports
    return CreateMessageResource(unit_of_work=FakeUnitOfWork(calls), application_query_port_out=applications,
                                 reference_command_port_out=reference_command, event_outbox_port_out=event_outbox)


def _linked(ports) -> List[str]:
    _, reference_command, _ = ports
    return [call.args[1].name for call in reference_command.save_data_reference_application.await_args_list]


# --- database available ------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_one_link_per_application_of_every_entry(calls, ports):
    applications = InMemoryApplications(calls, REGISTERED)

    result = await _database_use_case(calls, ports, applications).create_message_resource(_dto(["datas", "communication"]))

    assert applications.families == ["datas", "communication"], "every entry is looked up"
    assert _linked(ports) == ["datas_app", "communication_api", "communication_worker"], "a family may have several applications"
    assert calls == ["uow.begin", "applications.by_family", "applications.by_family", "save_reference",
                     "link_application", "link_application", "link_application", "outbox.add", "uow.commit", "uow.end"]
    assert result.process_apply == ["datas", "communication"]


@pytest.mark.asyncio
async def test_every_link_is_made_with_the_stored_resource(calls, ports):
    _, reference_command, _ = ports
    applications = InMemoryApplications(calls, REGISTERED)

    await _database_use_case(calls, ports, applications).create_message_resource(_dto(["communication"]))

    [saved_call] = reference_command.save_data_dictionary_reference.await_args_list
    assert saved_call.args[0].name == "orders_topic"
    link_calls = reference_command.save_data_reference_application.await_args_list
    assert len(link_calls) == 2
    assert all(call.args[0] is link_calls[0].args[0] for call in link_calls), "all links use the one stored resource"
    assert link_calls[0].args[0].dictionary_id == 10


@pytest.mark.asyncio
async def test_repeated_entries_and_shared_applications_are_linked_once(calls, ports):
    """The link table key is (resource, application): linking twice would fail, so each application is linked once."""
    applications = InMemoryApplications(calls, REGISTERED)

    await _database_use_case(calls, ports, applications).create_message_resource(
        _dto(["communication", "communication", "communication"]))

    assert applications.families == ["communication"], "a repeated entry is looked up once"
    assert _linked(ports) == ["communication_api", "communication_worker"]


@pytest.mark.asyncio
async def test_entries_without_applications_are_skipped_and_logged(calls, ports, caplog):
    caplog.set_level(logging.WARNING, logger=USE_CASE_LOGGER)
    applications = InMemoryApplications(calls, REGISTERED)

    await _database_use_case(calls, ports, applications).create_message_resource(_dto(["context", "datas"]))

    assert _linked(ports) == ["datas_app"]
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any("'context'" in message for message in warnings)


@pytest.mark.asyncio
@pytest.mark.parametrize("process_apply_add", [None, [], ["context"], ["context", "context"]],
                         ids=["absent", "empty", "no-application", "repeated-no-application"])
async def test_without_any_application_the_resource_is_not_created(calls, ports, process_apply_add):
    applications = InMemoryApplications(calls, REGISTERED)
    _, reference_command, event_outbox = ports

    with pytest.raises(NotFoundException, match="no se ha creado"):
        await _database_use_case(calls, ports, applications).create_message_resource(_dto(process_apply_add))

    reference_command.save_data_dictionary_reference.assert_not_awaited()
    reference_command.save_data_reference_application.assert_not_awaited()
    event_outbox.add.assert_not_awaited()
    assert "uow.commit" not in calls and calls[-1] == "uow.end"


@pytest.mark.asyncio
async def test_applications_without_family_are_never_linked(calls, ports):
    """An application without a family (NULL ->> 'familly') matches no FamilyResource."""
    applications = InMemoryApplications(calls, [WITHOUT_FAMILY])

    with pytest.raises(NotFoundException):
        await _database_use_case(calls, ports, applications).create_message_resource(
            _dto([family.value for family in FamilyResource]))


@pytest.mark.parametrize("entry", ["billing", "ms_order", "Communication", "COMUNICATION", " communication", ""])
def test_entries_are_family_resources_not_free_text(entry):
    """process_apply_add only admits FamilyResource values: anything else never reaches the use case."""
    with pytest.raises(ValidationError) as error:
        _dto(["datas", entry])
    assert [e["loc"] for e in error.value.errors()] == [("process_apply_add", 1)]


def test_family_resources_are_accepted_by_value():
    assert _dto(["communication", "context", "datas"]).process_apply_add == list(FamilyResource)


@pytest.mark.asyncio
async def test_the_database_path_never_reads_the_fallback(calls, ports):
    database = InMemoryApplications(calls, REGISTERED, label="database")
    fallback = InMemoryApplications(calls, REGISTERED, label="fallback")
    _, reference_command, event_outbox = ports
    use_case = CreateMessageResource(unit_of_work=FakeUnitOfWork(calls), application_query_port_out=database,
                                     reference_command_port_out=reference_command, event_outbox_port_out=event_outbox,
                                     pending_resource_store=RecordingPendingStore(calls), database_available=True,
                                     fallback_application_query=fallback)

    await use_case.create_message_resource(_dto(["communication"]))

    assert fallback.families == [] and database.families == ["communication"]


# --- database unavailable: same rule against the fallback (sample applications file) ------------------

def _pending_use_case(calls, ports, fallback: Optional[InMemoryApplications], *, broker_available: bool = True,
                      messages: Optional[RecordingPendingMessageStore] = None
                      ) -> Tuple[CreateMessageResource, RecordingPendingStore, InMemoryApplications]:
    database = InMemoryApplications(calls, REGISTERED, label="database")
    store = RecordingPendingStore(calls)
    _, reference_command, event_outbox = ports
    use_case = CreateMessageResource(unit_of_work=FakeUnitOfWork(calls), application_query_port_out=database,
                                     reference_command_port_out=reference_command, event_outbox_port_out=event_outbox,
                                     pending_resource_store=store, database_available=False,
                                     pending_message_store=messages, broker_available=broker_available,
                                     fallback_application_query=fallback)
    return use_case, store, database


@pytest.mark.asyncio
async def test_database_down_validates_against_the_fallback_and_keeps_the_resource_pending(calls, ports):
    fallback = InMemoryApplications(calls, REGISTERED, label="fallback")
    use_case, store, database = _pending_use_case(calls, ports, fallback)

    result = await use_case.create_message_resource(_dto(["context", "communication", "datas"]))

    assert isinstance(result, PendingDataResources)
    assert fallback.families == ["context", "communication", "datas"]
    assert database.families == []
    assert calls == ["fallback.by_family"] * 3 + ["pending.save"], "no unit of work, no link, no event"
    [saved] = store.saved
    assert saved.process_apply == ["context", "communication", "datas"], "the request is kept as sent, for the later persistence"


@pytest.mark.asyncio
@pytest.mark.parametrize("process_apply_add", [None, ["context"]], ids=["absent", "no-application"])
async def test_database_down_without_any_application_keeps_neither_resource_nor_message(calls, ports, process_apply_add):
    fallback = InMemoryApplications(calls, REGISTERED, label="fallback")
    messages = RecordingPendingMessageStore(calls)
    use_case, store, _ = _pending_use_case(calls, ports, fallback, broker_available=False, messages=messages)

    with pytest.raises(NotFoundException):
        await use_case.create_message_resource(_dto(process_apply_add))

    assert "pending.save" not in calls and "message.save" not in calls
    assert store.saved == [] and messages.saved == []


@pytest.mark.asyncio
async def test_database_down_without_a_fallback_fails_and_keeps_nothing(calls, ports):
    use_case, _, _ = _pending_use_case(calls, ports, None)

    with pytest.raises(PersistenceException, match="aplicaciones"):
        await use_case.create_message_resource(_dto(["communication"]))

    assert calls == []


@pytest.mark.asyncio
async def test_an_unreadable_fallback_propagates_its_error_and_keeps_nothing(calls, ports):
    class BrokenFallback(InMemoryApplications):
        async def get_applications_by_familly(self, family: FamilyResource) -> List[Application]:
            raise PersistenceException("sample file missing")

    use_case, store, _ = _pending_use_case(calls, ports, BrokenFallback(calls, []))

    with pytest.raises(PersistenceException, match="sample file missing"):
        await use_case.create_message_resource(_dto(["communication"]))

    assert store.saved == []
