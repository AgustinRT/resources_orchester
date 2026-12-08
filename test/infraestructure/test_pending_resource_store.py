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


# --- list_pending / get_pending: the pending resources read back (web page without database) ----------------

def _plain(resources) -> list:
    """The DataResources part of PendingDataResources (without the pending reference)."""
    return [DataResources.model_validate(r.model_dump(exclude={"pending_reference"})) for r in resources]


@pytest.mark.asyncio
async def test_list_pending_reads_back_every_saved_resource_with_its_reference_ordered_by_name(tmp_path):
    store = FilePendingResourceStore(tmp_path)
    saved = [_resource("orders_topic"), _resource("accounts_table", "bbdd", "sql"), _resource("guide", "technical_context", "md")]
    references = {resource.name: await store.save_pending(resource) for resource in saved}

    listed = await store.list_pending()

    assert _plain(listed) == sorted(saved, key=lambda resource: resource.name)
    assert [r.pending_reference for r in listed] == [references[r.name] for r in listed], "the reference save_pending gave"


@pytest.mark.asyncio
async def test_list_pending_keeps_homonyms_in_creation_order(tmp_path):
    moments = iter([datetime(2026, 1, 1, tzinfo=timezone.utc), datetime(2026, 1, 2, tzinfo=timezone.utc)])
    store = FilePendingResourceStore(tmp_path, clock=lambda: next(moments))
    first, second = _resource("orders_topic"), _resource("orders_topic")
    await store.save_pending(first)
    await store.save_pending(second)

    assert _plain(await store.list_pending()) == [first, second]


@pytest.mark.asyncio
async def test_list_pending_without_folder_or_files_is_empty(tmp_path):
    assert await FilePendingResourceStore(tmp_path / "not_created_yet").list_pending() == []
    assert await FilePendingResourceStore(tmp_path).list_pending() == []


@pytest.mark.asyncio
async def test_list_pending_skips_unreadable_files_and_writes_in_progress(tmp_path, caplog):
    store = FilePendingResourceStore(tmp_path)
    good = _resource("orders_topic")
    await store.save_pending(good)
    folder = tmp_path / "messaging" / "json"
    (folder / "broken_20260101T000000.000000Z.json").write_text("{not json", encoding="utf-8")
    (folder / "other_20260101T000000.000000Z.json").write_text('{"name": "only a name"}', encoding="utf-8")
    (folder / ".abc123.tmp").write_text(good.model_dump_json(), encoding="utf-8")          # write in progress
    (folder / ".hidden.json").write_text(good.model_dump_json(), encoding="utf-8")
    (folder / "notes.txt").write_text("not a resource", encoding="utf-8")

    assert _plain(await store.list_pending()) == [good]
    assert sum("broken_" in record.getMessage() or "other_" in record.getMessage() for record in caplog.records) == 2


@pytest.mark.asyncio
async def test_get_pending_returns_the_resource_of_a_reference(tmp_path):
    store = FilePendingResourceStore(tmp_path)
    resource = _resource("orders_topic")
    reference = await store.save_pending(resource)

    found = await store.get_pending(reference)

    assert found is not None and found.pending_reference == reference
    assert _plain([found]) == [resource]


@pytest.mark.asyncio
@pytest.mark.parametrize("reference", ["", "missing.json", "messaging/json", "messaging/json/../json/x.json",
                                       "../outside.json", "/etc/passwd", "messaging/json/.hidden.json",
                                       "messaging/json/notes.txt", "messaging/json/broken.json"])
async def test_get_pending_of_anything_else_is_none(tmp_path, reference):
    store = FilePendingResourceStore(tmp_path / "pending")
    await store.save_pending(_resource("orders_topic"))
    folder = tmp_path / "pending" / "messaging" / "json"
    (folder / ".hidden.json").write_text(_resource("hidden").model_dump_json(), encoding="utf-8")
    (folder / "notes.txt").write_text(_resource("notes").model_dump_json(), encoding="utf-8")
    (folder / "broken.json").write_text("{", encoding="utf-8")
    (tmp_path / "outside.json").write_text(_resource("outside").model_dump_json(), encoding="utf-8")

    assert await store.get_pending(reference) is None


@pytest.mark.asyncio
async def test_links_that_lead_out_of_the_folder_are_neither_listed_nor_read(tmp_path):
    store = FilePendingResourceStore(tmp_path / "pending")
    await store.save_pending(_resource("orders_topic"))
    outside = tmp_path / "secret.json"
    outside.write_text(_resource("secret").model_dump_json(), encoding="utf-8")
    (tmp_path / "pending" / "messaging" / "json" / "link.json").symlink_to(outside)

    assert [r.name for r in await store.list_pending()] == ["orders_topic"]
    assert await store.get_pending("messaging/json/link.json") is None
