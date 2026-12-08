"""
ListResources and GetResourceDetail (resource list of the web page and its detail window): the database when it is
available, the pending resources (files) when it is not. In-memory fakes only.
"""
from typing import Dict, List, Optional

import pytest

from resources_orchester.application.use_cases.get_resource_detail import GetResourceDetail
from resources_orchester.application.use_cases.list_resources import ListResources
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.model.application import Application
from resources_orchester.domain.model.data_resources import DataResources
from resources_orchester.domain.model.pending_data_resources import PendingDataResources
from resources_orchester.domain.model.resource_listing import ListedResource, ResourceDetail
from resources_orchester.domain.model.stored_data_resource import StoredDataResource


def _resource(name: str, process_apply: Optional[List[str]] = None) -> DataResources:
    return DataResources(name=name, description={"es_ES": name}, competence="messaging", type_data="json",
                         process_apply=process_apply, fields=[])


def _application(application_id: int, name: str, familly: str) -> Application:
    return Application(application_id=application_id, name=name, description="d", type_application_id=1,
                       location={"familly": familly})


PRODUCER = _application(1, "MS_producer_question", "communication")
LISTENER = _application(2, "MS_listener_question", "datas")


class _Database:
    """ResourceQueryPortOut double: stored resources by id, and the applications linked to each one."""

    def __init__(self, stored: Dict[int, DataResources], links: Optional[Dict[int, List[Application]]] = None):
        self.stored, self.links, self.calls = stored, links or {}, 0

    async def list_data_resources(self) -> List[StoredDataResource]:
        self.calls += 1
        return [StoredDataResource(dictionary_id=i, data_use=DataUse.MESSAGING, resource=r)
                for i, r in sorted(self.stored.items(), key=lambda item: item[1].name)]

    async def get_data_resource(self, dictionary_id: int) -> Optional[StoredDataResource]:
        self.calls += 1
        resource = self.stored.get(dictionary_id)
        return StoredDataResource(dictionary_id=dictionary_id, data_use=DataUse.MESSAGING, resource=resource) if resource else None

    async def get_linked_applications(self, dictionary_id: int) -> List[Application]:
        return self.links.get(dictionary_id, [])

    async def search_data_resources_by_name(self, name_fragment, data_use=None):
        raise AssertionError("not used")


class _Pending:
    """PendingResourceQueryPortOut double: pending resources by reference."""

    def __init__(self, pending: Dict[str, DataResources]):
        self.pending, self.calls = pending, 0

    def _as_pending(self, reference: str) -> PendingDataResources:
        return PendingDataResources(**self.pending[reference].model_dump(), pending_reference=reference)

    async def list_pending(self) -> List[PendingDataResources]:
        self.calls += 1
        return [self._as_pending(reference) for reference in sorted(self.pending, key=lambda ref: self.pending[ref].name)]

    async def get_pending(self, reference: str) -> Optional[PendingDataResources]:
        self.calls += 1
        return self._as_pending(reference) if reference in self.pending else None


class _Applications:
    """ApplicationQueryPortOut double (the sample applications file)."""

    def __init__(self, applications: List[Application]):
        self.applications = applications

    async def get_applications_by_familly(self, family: FamilyResource) -> List[Application]:
        return [a for a in self.applications if a.belongs_to_familly(family)]


STORED = {7: _resource("zeta_topic"), 3: _resource("alpha_table")}
PENDING_REF = "messaging/json/pending_topic_20260101T000000.000000Z.json"
PENDING = {PENDING_REF: _resource("pending_topic", ["datas", "communication", "context", "billing"])}


# --- ListResources -----------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_database_available_lists_the_database_resources_with_their_id():
    database, pending = _Database(STORED), _Pending(PENDING)

    result = await ListResources(database, pending, database_available=True).list_resources()

    assert result == [ListedResource(reference="3", resource=STORED[3]), ListedResource(reference="7", resource=STORED[7])]
    assert pending.calls == 0


@pytest.mark.asyncio
async def test_database_unavailable_lists_the_pending_resources_with_their_reference():
    database, pending = _Database(STORED), _Pending(PENDING)

    result = await ListResources(database, pending, database_available=False).list_resources()

    assert result == [ListedResource(reference=PENDING_REF, resource=PENDING[PENDING_REF])]
    assert type(result[0].resource) is DataResources, "the pending reference is the reference, not part of the resource"
    assert database.calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("database_available", [True, False])
async def test_no_resources_is_an_empty_list(database_available):
    assert await ListResources(_Database({}), _Pending({}), database_available=database_available).list_resources() == []


# --- GetResourceDetail -------------------------------------------------------------------------------------

def _detail_use_case(database_available: bool, database=None, pending=None, applications=None) -> GetResourceDetail:
    return GetResourceDetail(database or _Database(STORED, {7: [LISTENER, PRODUCER]}), pending or _Pending(PENDING),
                             applications or _Applications([PRODUCER, LISTENER]), database_available=database_available)


@pytest.mark.asyncio
async def test_database_detail_has_the_linked_applications():
    detail = await _detail_use_case(True).get_resource_detail("7")

    assert detail == ResourceDetail(reference="7", resource=STORED[7], applications=[LISTENER, PRODUCER])


@pytest.mark.asyncio
async def test_database_detail_of_a_resource_without_links_has_no_applications():
    detail = await _detail_use_case(True).get_resource_detail("3")

    assert detail is not None and detail.applications == []


@pytest.mark.asyncio
@pytest.mark.parametrize("reference", ["999", "abc", "", "-1", "3.0", " 3", "٣", str(2**31), PENDING_REF])
async def test_database_detail_of_an_unknown_or_malformed_reference_is_none(reference):
    database = _Database(STORED)

    assert await _detail_use_case(True, database=database).get_resource_detail(reference) is None


@pytest.mark.asyncio
async def test_pending_detail_finds_the_applications_of_its_process_apply_in_the_fallback():
    """Not linked yet: its entries are resolved by familly (entries without applications, or invalid, are skipped)."""
    database = _Database(STORED)

    detail = await _detail_use_case(False, database=database).get_resource_detail(PENDING_REF)

    assert detail == ResourceDetail(reference=PENDING_REF, resource=PENDING[PENDING_REF], applications=[LISTENER, PRODUCER])
    assert database.calls == 0, "the database is not used while it is unavailable"


@pytest.mark.asyncio
async def test_pending_detail_without_process_apply_has_no_applications():
    pending = _Pending({"a.json": _resource("no_process_apply")})

    detail = await _detail_use_case(False, pending=pending).get_resource_detail("a.json")

    assert detail is not None and detail.applications == []


@pytest.mark.asyncio
@pytest.mark.parametrize("reference", ["missing.json", "7"])
async def test_pending_detail_of_an_unknown_reference_is_none(reference):
    assert await _detail_use_case(False).get_resource_detail(reference) is None
