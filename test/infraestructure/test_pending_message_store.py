"""
FilePendingMessageStore (infrastructure/messaging/pending): the alternative messaging used while the Kafka
broker is unavailable. Each message is the MessageResourcePayload of a DataResources, written to
<base_dir>/<source>_<timestamp>.json. No Docker needed (tmp_path only).
"""
import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.events.resource_updated_event import ResourceUpdatedEvent
from resources_orchester.domain.exception.infrastructure_exceptions import MessagingException
from resources_orchester.infrastructure.messaging.dtos.message_resource_payload import MessageResourcePayload
from resources_orchester.infrastructure.messaging.pending.file_pending_message_store import (
    FilePendingMessageStore,
    to_message_payload,
)

from test.infraestructure.utils_tester import create_random_data_resources

PROCESSED_AT = datetime(2026, 11, 27, 21, 12, 34, 123456, tzinfo=timezone.utc)


def _event(name: str = "orders_topic") -> ResourceUpdatedEvent:
    resource = create_random_data_resources().model_copy(update={"name": name, "competence": "messaging", "type_data": "json"})
    return ResourceUpdatedEvent(resource=resource, family=FamilyResource.DATAS, data_use=DataUse.MESSAGING)


def _files(base: Path) -> list[Path]:
    return sorted(path for path in base.rglob("*") if path.is_file())


@pytest.mark.asyncio
async def test_file_is_named_after_the_source_and_the_processing_timestamp(tmp_path):
    store = FilePendingMessageStore(tmp_path, clock=lambda: PROCESSED_AT)

    reference = await store.save_pending_message(_event())

    expected = tmp_path / "orders_topic_20261127T211234.123456Z.json"
    assert _files(tmp_path) == [expected], "one flat file directly in the pending-messages folder"
    assert reference == "orders_topic_20261127T211234.123456Z.json"


@pytest.mark.asyncio
async def test_file_content_is_the_message_resource_payload_of_the_resource(tmp_path):
    event = _event()

    reference = await FilePendingMessageStore(tmp_path).save_pending_message(event)

    stored = MessageResourcePayload.model_validate_json((tmp_path / reference).read_text(encoding="utf-8"))
    assert stored == to_message_payload(event)
    assert stored.source == event.resource.name
    assert (stored.family_resource, stored.type_resource) == (FamilyResource.DATAS, DataUse.MESSAGING)
    resource = event.resource
    assert (stored.content.description, stored.content.competence, stored.content.type_data, stored.content.process_apply) == (
        resource.description, resource.competence, resource.type_data, resource.process_apply)
    assert stored.content.fields == [field.model_dump() for field in resource.fields]


@pytest.mark.asyncio
async def test_content_is_what_the_kafka_producer_would_have_sent(tmp_path):
    """Same payload as WorkerKafkaProducer.publish_resource_updated puts in ``message_data``."""
    event = _event()
    destination = {"family_destination": event.family, "resource_value": event.data_use}
    sent_to_kafka = MessageResourcePayload.from_data_resources(destination, event.resource).model_dump(mode="json")

    reference = await FilePendingMessageStore(tmp_path).save_pending_message(event)

    assert json.loads((tmp_path / reference).read_text(encoding="utf-8")) == sent_to_kafka


@pytest.mark.asyncio
async def test_timestamp_is_the_processing_time_in_utc(tmp_path):
    local_time = datetime(2026, 11, 27, 23, 12, 34, 0, tzinfo=timezone.utc).astimezone()   # any local zone

    reference = await FilePendingMessageStore(tmp_path, clock=lambda: local_time).save_pending_message(_event())

    assert reference == "orders_topic_20261127T231234.000000Z.json"


@pytest.mark.asyncio
@pytest.mark.parametrize("source, expected_file", [
    ("../../../etc/passwd", "etc_passwd"),
    ("/absolute/path", "absolute_path"),
    ("orders topic (v2)", "orders_topic_v2"),
    ("..", "unnamed"),
    ("", "unnamed"),
])
async def test_sources_from_the_request_never_leave_the_folder(tmp_path, source, expected_file):
    base = tmp_path / "message_pending"

    reference = await FilePendingMessageStore(base, clock=lambda: PROCESSED_AT).save_pending_message(_event(source))

    [written] = _files(tmp_path)
    assert written.parent == base
    assert reference == f"{expected_file}_20261127T211234.123456Z.json"
    assert MessageResourcePayload.model_validate_json(written.read_text()).source == source, "the content keeps the real source"


@pytest.mark.asyncio
async def test_same_source_and_timestamp_never_overwrite_each_other(tmp_path):
    store = FilePendingMessageStore(tmp_path, clock=lambda: PROCESSED_AT)
    first, second = _event(), _event()

    references = [await store.save_pending_message(first), await store.save_pending_message(second)]

    assert references == ["orders_topic_20261127T211234.123456Z.json", "orders_topic_20261127T211234.123456Z_1.json"]
    assert [MessageResourcePayload.model_validate_json((tmp_path / r).read_text()) for r in references] == [
        to_message_payload(first), to_message_payload(second)]


@pytest.mark.asyncio
async def test_concurrent_saves_keep_every_message_and_leave_no_temporary_files(tmp_path):
    store = FilePendingMessageStore(tmp_path, clock=lambda: PROCESSED_AT)

    references = await asyncio.gather(*(store.save_pending_message(_event()) for _ in range(20)))

    assert len(set(references)) == 20
    assert len(_files(tmp_path)) == 20 and not any(path.name.startswith(".") for path in _files(tmp_path))


@pytest.mark.asyncio
async def test_a_write_failure_raises_messaging_exception_and_leaves_nothing(tmp_path):
    blocked = tmp_path / "not_a_folder"
    blocked.write_text("a file where the folder should be")

    with pytest.raises(MessagingException, match="orders_topic"):
        await FilePendingMessageStore(blocked).save_pending_message(_event())

    assert _files(tmp_path) == [blocked]


@pytest.mark.asyncio
@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores file permissions")
async def test_a_read_only_folder_raises_messaging_exception(tmp_path):
    tmp_path.chmod(0o500)
    try:
        with pytest.raises(MessagingException):
            await FilePendingMessageStore(tmp_path / "message_pending").save_pending_message(_event())
    finally:
        tmp_path.chmod(0o700)
