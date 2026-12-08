"""
CreateMessageResource while the database is unavailable: the resource goes to the alternative
persistence (PendingResourceStorePortOut) and nothing touches the database ports. In-memory fakes only.
"""
from typing import List

import pytest

from resources_orchester.application.use_cases.create_message_resource import CreateMessageResource
from resources_orchester.domain.exception.infrastructure_exceptions import PersistenceException
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.pending_data_resources import PendingDataResources

from test.application.test_use_cases import (  # noqa: F401 (fixtures)
    FakeUnitOfWork,
    calls,
    create_mock_messages_dto,
    fallback_applications,
    ports,
)


class RecordingPendingStore:
    """PendingResourceStorePortOut double: keeps the resources it receives."""

    def __init__(self, calls: List[str], fail_with: Exception | None = None):
        self.calls = calls
        self.saved: List[DataResources] = []
        self.fail_with = fail_with

    async def save_pending(self, resource: DataResources) -> str:
        self.calls.append("pending.save")
        if self.fail_with is not None:
            raise self.fail_with
        self.saved.append(resource)
        return f"{resource.competence}/{resource.type_data}/{resource.name}_TS.json"


def _use_case(calls, ports, pending_store, database_available: bool, fallback_applications=None) -> CreateMessageResource:
    application_query, reference_command, event_outbox = ports
    return CreateMessageResource(unit_of_work=FakeUnitOfWork(calls), application_query_port_out=application_query,
                                 reference_command_port_out=reference_command, event_outbox_port_out=event_outbox,
                                 pending_resource_store=pending_store, database_available=database_available,
                                 fallback_application_query=fallback_applications)


@pytest.mark.asyncio
async def test_database_unavailable_keeps_the_resource_in_the_pending_store_only(calls, ports, fallback_applications):
    store = RecordingPendingStore(calls)

    result = await _use_case(calls, ports, store, database_available=False,
                             fallback_applications=fallback_applications).create_message_resource(create_mock_messages_dto())

    assert calls == ["fallback.get_application", "pending.save"], \
        "applications validated against the fallback; no unit of work, no database port, no outbox event"
    assert isinstance(result, PendingDataResources)
    assert result.pending_reference == "messaging/json/test_resource_TS.json"
    assert store.saved == [DataResources.model_validate(result.model_dump(exclude={"pending_reference"}))]
    assert (result.name, result.competence, result.type_data) == ("test_resource", "messaging", "json")


@pytest.mark.asyncio
async def test_database_available_stores_in_the_database_and_not_in_the_pending_store(calls, ports, fallback_applications):
    store = RecordingPendingStore(calls)

    result = await _use_case(calls, ports, store, database_available=True,
                             fallback_applications=fallback_applications).create_message_resource(create_mock_messages_dto())

    assert "pending.save" not in calls and "fallback.get_application" not in calls
    assert calls[-2:] == ["uow.commit", "uow.end"]
    assert not isinstance(result, PendingDataResources)


@pytest.mark.asyncio
async def test_database_unavailable_without_a_pending_store_fails_without_touching_the_database(calls, ports):
    with pytest.raises(PersistenceException):
        await _use_case(calls, ports, None, database_available=False).create_message_resource(create_mock_messages_dto())
    assert calls == []


@pytest.mark.asyncio
async def test_a_failing_pending_store_propagates_its_error(calls, ports, fallback_applications):
    store = RecordingPendingStore(calls, fail_with=PersistenceException("disk full"))

    with pytest.raises(PersistenceException, match="disk full"):
        await _use_case(calls, ports, store, database_available=False,
                        fallback_applications=fallback_applications).create_message_resource(create_mock_messages_dto())
