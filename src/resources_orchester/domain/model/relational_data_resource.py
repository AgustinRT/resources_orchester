from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from resources_orchester.domain.enum.sql_command_type import SqlCommandType

# Trimmed, non-empty text. Whitespace-only values carry no information.
_NonBlankStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class RelationalDataResource(BaseModel):
    """
    A relational (SQL) resource: plain-text SQL code plus what it is and what it does. It is the content
    of the resources of work area ``bbdd`` with ``type_data`` ``sql``.

    * ``name`` has the same limit as the resource names stored in the database (150 characters).
    * ``sql`` is kept exactly as given (indentation and line breaks included); it only has to contain
      something other than whitespace. It is not parsed or executed.
    * Immutable, and unknown keys are rejected instead of silently dropped.
    """
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: Annotated[_NonBlankStr, StringConstraints(max_length=150)] = Field(
        ..., description="Nombre del recurso.")
    type_command: SqlCommandType = Field(
        ..., description="Naturaleza del comando SQL: 'create', 'alter' o 'function'.")
    description: _NonBlankStr = Field(
        ..., description="Descripción de lo que hace el código SQL.")
    sql: str = Field(
        ..., description="Código SQL en texto plano (se conserva tal cual).")

    @field_validator("sql")
    @classmethod
    def _sql_is_not_blank(cls, sql: str) -> str:
        if not sql.strip():
            raise ValueError("sql must contain SQL code (it is empty or only whitespace).")
        return sql
