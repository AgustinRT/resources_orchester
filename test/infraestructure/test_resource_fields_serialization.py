"""
The three kinds of DataResources.fields survive every place a resource is stored or transported, without
Docker: the database row (JSONB values), the pending-resource files and the Kafka payload (published and
consumed as an update).
"""
import json

import pytest

from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.events.resource_updated_event import ResourceUpdatedEvent
from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource
from resources_orchester.infrastructure.messaging.dtos.message_resource_payload import MessageResourcePayload
from resources_orchester.infrastructure.messaging.kafka_workers.kafka_consumer_update import to_resource_update
from resources_orchester.infrastructure.messaging.pending.file_pending_message_store import FilePendingMessageStore
from resources_orchester.infrastructure.persistence.entities.data_dict_registry import DataRefDict
from resources_orchester.infrastructure.persistence.pending.file_pending_resource_store import FilePendingResourceStore
from resources_orchester.infrastructure.persistence.repositories.reference_repository import ReferenceRepository

from test.domain.test_data_resources_fields import CONTEXT, FIELD, RELATIONAL

KINDS = [DataFieldResource, RelationalDataResource, ContextDataResource]


def _mixed(competence: str = "messaging", type_data: str = "json") -> DataResources:
    return DataResources(name="orders", description={"es_ES": "d"}, competence=competence, type_data=type_data,
                         fields=[FIELD, RELATIONAL, CONTEXT])


def test_database_row_values_are_plain_json_and_read_back_as_the_same_kinds():
    resource = _mixed()

    values = ReferenceRepository._record_values(resource)
    stored_json = json.loads(json.dumps(values["fields"]))          # what the JSONB column keeps
    record = DataRefDict(dictionary_id=1, name_data=values["name_data"], data_use_dictionay=values["data_use_dictionay"],
                         description_data=values["description_data"], fields=stored_json)
    restored = ReferenceRepository._to_domain(record)

    assert values["fields"][1]["type_command"] == "create" and values["fields"][2]["type_context"] == "functional"
    assert restored.fields == resource.fields
    assert [type(entry) for entry in restored.fields] == KINDS


@pytest.mark.asyncio
async def test_pending_resource_files_keep_the_kinds(tmp_path):
    resource = _mixed("bbdd", "sql")

    reference = await FilePendingResourceStore(tmp_path).save_pending(resource)

    restored = DataResources.model_validate_json((tmp_path / reference).read_text(encoding="utf-8"))
    assert restored == resource and [type(entry) for entry in restored.fields] == KINDS


@pytest.mark.asyncio
async def test_pending_message_files_carry_every_kind_as_json(tmp_path):
    event = ResourceUpdatedEvent(resource=_mixed(), family=FamilyResource.DATAS, data_use=DataUse.MESSAGING)

    reference = await FilePendingMessageStore(tmp_path).save_pending_message(event)

    message = MessageResourcePayload.model_validate_json((tmp_path / reference).read_text(encoding="utf-8"))
    assert message.content.fields == [FIELD, RELATIONAL, CONTEXT]


def test_a_published_message_consumed_as_an_update_keeps_the_kinds():
    """Kafka: the payload this service publishes, read back by the update consumer."""
    resource = _mixed("bbdd", "sql")
    published = MessageResourcePayload.from_data_resources(
        {"family_destination": FamilyResource.DATAS, "resource_value": DataUse.BBDD}, resource).model_dump(mode="json")

    update = to_resource_update(MessageResourcePayload.model_validate(json.loads(json.dumps(published))))

    assert update.fields == resource.fields
    assert [type(entry) for entry in update.fields] == KINDS
