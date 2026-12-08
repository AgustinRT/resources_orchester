"""
CreateMessageResource while the Kafka broker is unavailable: once the resource is kept (database or
pending-resource store) its message goes to the alternative messaging (PendingMessageStorePortOut).
In-memory fakes only.
"""
import logging
from typing import List

import pytest

from resources_orchester.application.use_cases.create_message_resource import CreateMessageResource
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.events.resource_updated_event import ResourceUpdatedEvent
from resources_orchester.domain.exception.infrastructure_exceptions import MessagingException, PersistenceException
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.pending_data_resources import PendingDataResources

from test.application.test_create_message_resource_pending import RecordingPendingStore
from test.application.test_use_cases import (  # noqa: F401 (fixtures)
    FakeUnitOfWork,
    calls,
    create_mock_messages_dto,
    fallback_applications_port,
    ports,
)

USE_CASE_LOGGER = "resources_orchester.application.use_cases.create_message_resource"


class RecordingPendingMessageStore:
    """PendingMessageStorePortOut double: keeps the events it receives."""

    def __init__(self, calls: List[str], fail_with: Exception | None = None):
        self.calls = calls
        self.saved: List[ResourceUpdatedEvent] = []
        self.fail_with = fail_with

    async def save_pending_message(self, event: ResourceUpdatedEvent) -> str:
        self.calls.append("message.save")
        if self.fail_with is not None:
            raise self.fail_with
        self.saved.append(event)
        return f"{event.resource.name}_TS.json"


def _use_case(calls, ports, *, database_available: bool, broker_available: bool, message_store,
              fail_commit_with: Exception | None = None) -> CreateMessageResource:
    application_query, reference_command, event_outbox = ports
    return CreateMessageResource(unit_of_work=FakeUnitOfWork(calls, fail_commit_with), application_query_port_out=application_query,
                                 reference_command_port_out=reference_command, event_outbox_port_out=event_outbox,
                                 pending_resource_store=RecordingPendingStore(calls), database_available=database_available,
                                 pending_message_store=message_store, broker_available=broker_available,
                                 fallback_application_query=fallback_applications_port(calls))


def _the_resource_of(result: DataResources) -> DataResources:
    return DataResources.model_validate(result.model_dump(exclude={"pending_reference"}))


# --- broker unavailable: the message is kept, whether the resource was persisted or not --------------

@pytest.mark.asyncio
async def test_broker_down_and_database_up_persists_the_resource_then_keeps_its_message(calls, ports):
    messages = RecordingPendingMessageStore(calls)

    result = await _use_case(calls, ports, database_available=True, broker_available=False,
                             message_store=messages).create_message_resource(create_mock_messages_dto())

    assert calls == ["uow.begin", "get_application", "save_reference", "link_application", "outbox.add",
                     "uow.commit", "uow.end", "message.save"], "the message is kept only after the commit"
    assert not isinstance(result, PendingDataResources)
    [event] = messages.saved
    assert event.resource == result
    assert (event.family, event.data_use) == (FamilyResource.COMUNICATION, DataUse.MESSAGING)
    _, _, event_outbox = ports
    assert event_outbox.add.call_args.args[0] == event, "the same event the outbox will publish when Kafka is back"


@pytest.mark.asyncio
async def test_broker_down_and_database_down_keeps_both_the_resource_and_its_message(calls, ports):
    messages = RecordingPendingMessageStore(calls)

    result = await _use_case(calls, ports, database_available=False, broker_available=False,
                             message_store=messages).create_message_resource(create_mock_messages_dto())

    assert calls == ["fallback.get_application", "pending.save", "message.save"], \
        "no database port: applications validated against the fallback, resource file first, then message file"
    assert isinstance(result, PendingDataResources)
    [event] = messages.saved
    assert event.resource == _the_resource_of(result)
    assert event.resource.name == "test_resource"


@pytest.mark.asyncio
async def test_the_message_is_logged_with_its_reference(calls, ports, caplog):
    caplog.set_level(logging.WARNING, logger=USE_CASE_LOGGER)

    await _use_case(calls, ports, database_available=False, broker_available=False,
                    message_store=RecordingPendingMessageStore(calls)).create_message_resource(create_mock_messages_dto())

    assert any("test_resource_TS.json" in record.getMessage() for record in caplog.records)


# --- broker available: nothing changes ----------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("database_available", [True, False], ids=["database-up", "database-down"])
async def test_broker_up_never_uses_the_pending_messages(calls, ports, database_available):
    messages = RecordingPendingMessageStore(calls)

    await _use_case(calls, ports, database_available=database_available, broker_available=True,
                    message_store=messages).create_message_resource(create_mock_messages_dto())

    assert "message.save" not in calls and messages.saved == []


# --- the resource was not kept: no message about it -----------------------------------------------------

@pytest.mark.asyncio
async def test_commit_failure_keeps_no_message(calls, ports):
    messages = RecordingPendingMessageStore(calls)
    use_case = _use_case(calls, ports, database_available=True, broker_available=False, message_store=messages,
                         fail_commit_with=PersistenceException("commit rejected"))

    with pytest.raises(PersistenceException):
        await use_case.create_message_resource(create_mock_messages_dto())

    assert "message.save" not in calls


@pytest.mark.asyncio
async def test_pending_resource_failure_keeps_no_message(calls, ports):
    messages = RecordingPendingMessageStore(calls)
    application_query, reference_command, event_outbox = ports
    use_case = CreateMessageResource(unit_of_work=FakeUnitOfWork(calls), application_query_port_out=application_query,
                                     reference_command_port_out=reference_command, event_outbox_port_out=event_outbox,
                                     pending_resource_store=RecordingPendingStore(calls, fail_with=PersistenceException("disk full")),
                                     database_available=False, pending_message_store=messages, broker_available=False,
                                     fallback_application_query=fallback_applications_port(calls))

    with pytest.raises(PersistenceException, match="disk full"):
        await use_case.create_message_resource(create_mock_messages_dto())

    assert "message.save" not in calls


# --- the message cannot be kept: the resource is, so the request still succeeds ----------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("database_available", [True, False], ids=["database-up", "database-down"])
async def test_a_failing_message_store_is_logged_and_does_not_fail_the_request(calls, ports, caplog, database_available):
    caplog.set_level(logging.ERROR, logger=USE_CASE_LOGGER)
    messages = RecordingPendingMessageStore(calls, fail_with=MessagingException("disk full"))

    result = await _use_case(calls, ports, database_available=database_available, broker_available=False,
                             message_store=messages).create_message_resource(create_mock_messages_dto())

    assert result.name == "test_resource"
    assert calls[-1] == "message.save"
    [error] = caplog.records
    assert "test_resource" in error.getMessage() and "disk full" in error.getMessage()


@pytest.mark.asyncio
async def test_broker_down_without_a_message_store_is_logged_and_does_not_fail_the_request(calls, ports, caplog):
    caplog.set_level(logging.ERROR, logger=USE_CASE_LOGGER)

    result = await _use_case(calls, ports, database_available=True, broker_available=False,
                             message_store=None).create_message_resource(create_mock_messages_dto())

    assert result.name == "test_resource"
    assert any("test_resource" in record.getMessage() for record in caplog.records)
