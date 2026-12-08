"""
Plain-text presentation of a resource's content (``DataResources.fields``) for the "Content" box of the detail window.
Every entry is written as a block; SQL code and Markdown/HTML documents are copied exactly as stored (never
re-indented), so they can be copied from the box and used as they are. The template escapes the result.
"""
from typing import Iterable, List

from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource

SEPARATOR = "\n\n" + "-" * 60 + "\n\n"


def _data_field(field: DataFieldResource) -> List[str]:
    lines = [f"[field] {field.name}", f"type: {field.type}"]
    lines += [f"description ({language}): {text}" for language, text in field.description.items()]
    if field.validations:
        lines.append("validations: " + "; ".join(field.validations))
    return lines


def _relational(field: RelationalDataResource) -> List[str]:
    return [f"[sql: {field.type_command.value}] {field.name}", f"description: {field.description}", "sql:", field.sql.rstrip("\n")]


def _context(field: ContextDataResource) -> List[str]:
    return [f"[context: {field.type_context.value}] {field.name}", f"description: {field.description}", "context:",
            field.context.rstrip("\n")]


def field_as_text(field: object) -> str:
    if isinstance(field, RelationalDataResource):
        return "\n".join(_relational(field))
    if isinstance(field, ContextDataResource):
        return "\n".join(_context(field))
    if isinstance(field, DataFieldResource):
        return "\n".join(_data_field(field))
    return str(field)


def fields_as_text(fields: Iterable[object]) -> str:
    """Every entry, in order, separated by a line; "" when there are none."""
    return SEPARATOR.join(field_as_text(field) for field in fields)
