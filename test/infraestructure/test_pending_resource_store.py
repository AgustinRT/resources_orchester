"""
FilePendingResourceStore (alternative persistence while the database is unavailable) on a real
file system (pytest's tmp_path). No Docker needed.
"""
import asyncio
import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

from resources_orchester.domain.exception.infrastructure_exceptions import PersistenceException
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.infrastructure.persistence.pending.file_pending_resource_store import (
    FilePendingResourceStore,
    safe_path_component,
)

from test.infraestructure.utils_tester import create_random_data_resources

PROCESSED_AT = datetime(2026, 11, 27, 21, 12, 34, 123456, tzinfo=timezone.utc)


def _resource(name: str = "orders_topic", competence: str = "messaging", type_data: str = "json") -> DataResources:
    resource = create_random_data_resources()
    return resource.model_copy(update={"name": name, "competence": competence, "type_data": type_data})


def _files(base: Path) -> list[Path]:
    return sorted(path for path in base.rglob("*") if path.is_file())


@pytest.mark.asyncio
async def test_file_is_created_under_competence_and_type_with_the_name_and_timestamp(tmp_path):
    store = FilePendingResourceStore(tmp_path, clock=lambda: PROCESSED_AT)

    reference = await store.save_pending(_resource())

    expected = tmp_path / "messaging" / "json" / "orders_topic_20261127T211234.123456Z.json"
    assert _files(tmp_path) == [expected]
    assert reference == "messaging/json/orders_topic_20261127T211234.123456Z.json"


@pytest.mark.asyncio
async def test_file_content_is_the_resource(tmp_path):
    resource = _resource()

    reference = await FilePendingResourceStore(tmp_path).save_pending(resource)

    assert DataResources.model_validate_json((tmp_path / reference).read_text(encoding="utf-8")) == resource


@pytest.mark.asyncio
async def test_timestamp_is_the_processing_time_in_utc(tmp_path):
    local_time = datetime(2026, 11, 27, 23, 12, 34, 0, tzinfo=timezone.utc).astimezone()   # any local zone

    reference = await FilePendingResourceStore(tmp_path, clock=lambda: local_time).save_pending(_resource())

    assert reference.endswith("orders_topic_20261127T231234.000000Z.json")


@pytest.mark.asyncio
@pytest.mark.parametrize("name, expected_file", [
    ("../../../etc/passwd", "etc_passwd"),
    ("/absolute/path", "absolute_path"),
    ("orders topic (v2)", "orders_topic_v2"),
    ("..", "unnamed"),
    ("", "unnamed"),
])
async def test_names_from_the_request_never_leave_the_folder(tmp_path, name, expected_file):
    base = tmp_path / "pending"
    store = FilePendingResourceStore(base, clock=lambda: PROCESSED_AT)

    reference = await store.save_pending(_resource(name=name, competence="../x", type_data="a/b"))

    [written] = _files(tmp_path)
    assert written.resolve().is_relative_to(base.resolve())
    assert reference == f"x/a_b/{expected_file}_20261127T211234.123456Z.json"


def test_safe_path_component_keeps_ordinary_names():
    assert safe_path_component("orders_topic-v2.1") == "orders_topic-v2.1"


@pytest.mark.asyncio
async def test_same_name_and_timestamp_never_overwrite_each_other(tmp_path):
    store = FilePendingResourceStore(tmp_path, clock=lambda: PROCESSED_AT)
    first, second = _resource(), _resource()

    references = [await store.save_pending(first), await store.save_pending(second)]

    assert references == ["messaging/json/orders_topic_20261127T211234.123456Z.json",
                          "messaging/json/orders_topic_20261127T211234.123456Z_1.json"]
    assert [DataResources.model_validate_json((tmp_path / r).read_text()) for r in references] == [first, second]


@pytest.mark.asyncio
async def test_concurrent_saves_keep_every_resource_and_leave_no_temporary_files(tmp_path):
    store = FilePendingResourceStore(tmp_path, clock=lambda: PROCESSED_AT)
    resources = [_resource() for _ in range(20)]

    references = await asyncio.gather(*(store.save_pending(resource) for resource in resources))

    assert len(set(references)) == 20
    assert len(_files(tmp_path)) == 20 and not any(path.name.startswith(".") for path in _files(tmp_path))


@pytest.mark.asyncio
async def test_a_write_failure_raises_persistence_exception_and_leaves_nothing(tmp_path):
    blocked = tmp_path / "not_a_folder"
    blocked.write_text("a file where the folder should be")

    with pytest.raises(PersistenceException, match="orders_topic"):
        await FilePendingResourceStore(blocked).save_pending(_resource())

    assert _files(tmp_path) == [blocked]


@pytest.mark.asyncio
@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores file permissions")
async def test_a_read_only_folder_raises_persistence_exception(tmp_path):
    tmp_path.chmod(0o500)
    try:
        with pytest.raises(PersistenceException):
            await FilePendingResourceStore(tmp_path / "pending").save_pending(_resource())
    finally:
        tmp_path.chmod(0o700)
