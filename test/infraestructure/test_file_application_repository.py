"""
FileApplicationRepository: the registered applications read from a JSON file (used while PostgreSQL is unavailable),
matched by FamilyResource with the same rule as the database (``location_application ->> 'familly'``). No Docker needed.

Every test writes its own input to tmp_path: the data files of the repository are only read, never changed.
"""
import json
from pathlib import Path
from typing import Any

import pytest

from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.exception.infrastructure_exceptions import PersistenceException
from resources_orchester.domain.model.application import Application
from resources_orchester.infrastructure.bootstrap.settings import (
    PROJECT_ROOT,
    SAMPLE_APPLICATIONS_DEFAULT_FILE,
    SampleApplicationSettings,
)
from resources_orchester.infrastructure.persistence.samples.file_application_repository import FileApplicationRepository

COMMUNICATION, CONTEXT, DATAS = FamilyResource.COMUNICATION, FamilyResource.CONTEXT, FamilyResource.DATAS


def _row(name: str, location: Any = None, **extra) -> dict:
    row = {"name_application": name, "description_application": f"{name} description", "type_application_id": 1, **extra}
    if location is not None:
        row["location_application"] = location
    return row


def _repository(tmp_path: Path, rows: Any) -> FileApplicationRepository:
    path = tmp_path / "applications.json"
    path.write_text(json.dumps(rows), encoding="utf-8")
    return FileApplicationRepository(path)


@pytest.mark.asyncio
async def test_applications_of_a_family_are_every_match_ordered_by_id(tmp_path):
    repository = _repository(tmp_path, [_row("api", {"region": "eu-west-1", "familly": "communication"}),
                                        _row("tables", {"familly": "datas"}),
                                        _row("worker", {"familly": "communication"})])

    communication = await repository.get_applications_by_familly(COMMUNICATION)

    assert [(a.application_id, a.name) for a in communication] == [(1, "api"), (3, "worker")]
    assert all(isinstance(a, Application) for a in communication)
    assert communication[0].location == {"region": "eu-west-1", "familly": "communication"}
    assert communication[0].familly == "communication"
    assert [a.name for a in await repository.get_applications_by_familly(DATAS)] == ["tables"]
    assert await repository.get_applications_by_familly(CONTEXT) == []


@pytest.mark.asyncio
async def test_only_the_exact_value_under_the_key_family_matches(tmp_path):
    """->> 'familly': another key (also the spelling "family"), another case, JSON null or no location never match."""
    repository = _repository(tmp_path, [
        _row("no_location"),
        _row("other_key", {"family": "communication"}),
        _row("other_case", {"familly": "Communication"}),
        _row("padded", {"familly": " communication"}),
        _row("enum_name", {"familly": "COMUNICATION"}),
        _row("null_family", {"familly": None}),
        _row("exact", {"familly": "communication"}),
    ])

    assert [a.name for a in await repository.get_applications_by_familly(COMMUNICATION)] == ["exact"]


@pytest.mark.asyncio
async def test_ids_are_the_file_ones_or_the_position(tmp_path):
    repository = _repository(tmp_path, [_row("first", {"familly": "datas"}), _row("explicit", {"familly": "datas"}, application_id=40),
                                        _row("third", {"familly": "datas"})])

    assert [(a.application_id, a.name) for a in await repository.get_applications_by_familly(DATAS)] == [
        (1, "first"), (3, "third"), (40, "explicit")]
    assert (await repository.get_application(40)).name == "explicit"      # type: ignore[union-attr]
    assert await repository.get_application(2) is None


@pytest.mark.asyncio
async def test_the_other_queries_of_the_port(tmp_path):
    repository = _repository(tmp_path, [_row("zeta", {"familly": "datas"}), _row("alpha")])

    assert [a.name for a in await repository.get_all_applications()] == ["alpha", "zeta"]
    assert (await repository.get_application_by_name("zeta")).application_id == 1   # type: ignore[union-attr]
    assert await repository.get_application_by_name("missing") is None
    assert (await repository.get_application_by_name("alpha")).location == {}      # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_the_file_is_read_once_per_adapter(tmp_path):
    """The adapter is built per request: one read per request, and every request sees the current file."""
    path = tmp_path / "applications.json"
    path.write_text(json.dumps([_row("a", {"familly": "datas"})]), encoding="utf-8")
    repository = FileApplicationRepository(path)
    assert len(await repository.get_applications_by_familly(DATAS)) == 1

    path.write_text(json.dumps([_row("a", {"familly": "datas"}), _row("b", {"familly": "datas"})]), encoding="utf-8")

    assert len(await repository.get_applications_by_familly(DATAS)) == 1
    assert len(await FileApplicationRepository(path).get_applications_by_familly(DATAS)) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("content, problem", [
    (None, "No se pudo leer"),
    ("not json", "no es JSON válido"),
    (json.dumps({"name_application": "a"}), "debe contener una lista"),
    (json.dumps(["a"]), "debe ser un objeto"),
    (json.dumps([{"description_application": "d", "type_application_id": 1}]), "falta la clave 'name_application'"),
    (json.dumps([_row("a", type_application_id="x")]), "no es válida"),
    (json.dumps([_row("a", ["not", "an", "object"])]), "no es válida"),
    (json.dumps([_row("a", application_id=2), _row("b")]), "repite algún application_id"),
], ids=["missing", "not-json", "not-a-list", "entry-not-object", "missing-key", "wrong-type", "location-not-object",
        "duplicated-id"])
async def test_an_unusable_file_raises_persistence_exception(tmp_path, content, problem):
    path = tmp_path / "applications.json"
    if content is not None:
        path.write_text(content, encoding="utf-8")

    with pytest.raises(PersistenceException, match=problem):
        await FileApplicationRepository(path).get_applications_by_familly(DATAS)


@pytest.mark.asyncio
async def test_the_shipped_sample_file_is_the_default_and_is_read_as_it_is():
    """src/temp_resource/samples_logic/applications_object/sample_applications.json (read only)."""
    assert SampleApplicationSettings().file == SAMPLE_APPLICATIONS_DEFAULT_FILE
    rows = json.loads(SAMPLE_APPLICATIONS_DEFAULT_FILE.read_text(encoding="utf-8"))

    applications = await FileApplicationRepository(SAMPLE_APPLICATIONS_DEFAULT_FILE).get_all_applications()

    assert sorted((a.name, a.location) for a in applications) == sorted((r["name_application"], r["location_application"])
                                                                         for r in rows)


@pytest.mark.asyncio
async def test_the_shipped_sample_file_resolves_every_family_resource():
    """The reference data: MS_producer_question is "communication", MS_listener_question is "datas", nothing is "context"."""
    repository = FileApplicationRepository(SAMPLE_APPLICATIONS_DEFAULT_FILE)

    found = {family: [a.name for a in await repository.get_applications_by_familly(family)] for family in FamilyResource}

    assert found == {COMMUNICATION: ["MS_producer_question"], DATAS: ["MS_listener_question"], CONTEXT: []}


def test_a_relative_sample_file_is_taken_from_the_project_root(monkeypatch):
    monkeypatch.setenv("SAMPLE_APPLICATIONS_FILE", "somewhere/apps.json")

    assert SampleApplicationSettings().file == PROJECT_ROOT / "somewhere" / "apps.json"
