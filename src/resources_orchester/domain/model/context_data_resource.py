from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from resources_orchester.domain.enum.context_type import ContextType

# Trimmed, non-empty text. Whitespace-only values carry no information.
_NonBlankStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class ContextDataResource(BaseModel):
    """
    A context resource: a plain-text Markdown (or HTML) document plus what kind of context it is and what it
    is used for. It is the content of the resources with ``type_data`` ``md`` (and ``html/md``).

    * ``name`` has the same limit as the resource names stored in the database (150 characters).
    * ``context`` is kept exactly as given (indentation and line breaks are meaningful in Markdown); it only
      has to contain something other than whitespace. It is not parsed or rendered.
    * Immutable, and unknown keys are rejected instead of silently dropped.
    """
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: Annotated[_NonBlankStr, StringConstraints(max_length=150)] = Field(
        ..., description="Nombre del recurso.")
    type_context: ContextType = Field(
        ..., description="Tipo de contexto: 'technic', 'functional', 'code' o 'visual'.")
    description: _NonBlankStr = Field(
        ..., description="Descripción del contexto y de su uso.")
    context: str = Field(
        ..., description="Documento Markdown (o HTML) en texto plano (se conserva tal cual).")

    @field_validator("context")
    @classmethod
    def _context_is_not_blank(cls, context: str) -> str:
        if not context.strip():
            raise ValueError("context must contain the document (it is empty or only whitespace).")
        return context
