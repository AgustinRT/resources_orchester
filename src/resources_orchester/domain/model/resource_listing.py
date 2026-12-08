from typing import List

from pydantic import BaseModel, ConfigDict, Field

from resources_orchester.domain.model.application import Application
from resources_orchester.domain.model.data_resources import DataResources


class ListedResource(BaseModel):
    """
    One entry of the resource list: the resource and the reference that identifies it in the place it was read from
    (the ``dictionary_id`` of the database, or the pending reference of the alternative persistence). Names are not
    unique, so the reference is what selects a resource (e.g. to show its detail).
    """
    model_config = ConfigDict(frozen=True)

    reference: str = Field(..., description="Identifier of the resource where it is kept (database id or pending reference).")
    resource: DataResources


class ResourceDetail(ListedResource):
    """A resource with the applications associated to it (``process_apply``, shown by their ``Application.name``)."""

    applications: List[Application] = Field(default_factory=list, description="Applications associated to the resource.")
