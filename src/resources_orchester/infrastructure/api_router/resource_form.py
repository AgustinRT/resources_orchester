"""
The resource creation form of the web page (/root_view/create): an HTML form adapter in front of the SAME request
model (MessagesRequestDTO) and use case (CreateMessageResourcePortIn) as ``POST /v1/resources/{id_user}/messages/create``.

Form field            -> request (MessagesRequestDTO)
  name                -> name
  competence (combo)  -> type        (a DataUse value: the competence of the resource)
  type_data (combo)   -> type_data   (only the ones valid for the competence: resource_type_rules.py)
  description_es_ES   -> description[0] (es_ES)
  description_en_US   -> description[-1] (en_US)
  process_apply (multiple combo) -> process_apply_add (FamilyResource values)
  content             -> resource    (JSON: a list of entries, or one entry, of the model of the competence)

Every field is mandatory (Content: at least one entry). The problems are collected per field (``errors``), in the
order of the form, so the page can show all of them at once.
"""
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Tuple, Type

from pydantic import BaseModel, ValidationError
from starlette.datastructures import FormData

from resources_orchester.domain.api_dtos.messages_request_dto import REQUEST_ENTRY_MODELS, MessagesRequestDTO
from resources_orchester.domain.enum.data_use import DataUse
from resources_orchester.domain.enum.family_resources import FamilyResource
from resources_orchester.domain.enum.type_data import ResourceTypeData
from resources_orchester.domain.model.context_data_resource import ContextDataResource
from resources_orchester.domain.model.data_field_resource import DataFieldResource
from resources_orchester.domain.model.relational_data_resource import RelationalDataResource
from resources_orchester.domain.model.resource_type_rules import TYPE_RULES, field_model_for

# Form fields, in the order of the form (and of the error list). "form": problems that are not about one field.
FIELD_ORDER = ("name", "type_data", "competence", "description", "process_apply", "content", "form")
FIELD_LABELS = {"name": "name", "type_data": "type_data", "competence": "competence", "description": "description",
                "process_apply": "process_apply", "content": "Content", "form": "resource"}

# Where each part of the request comes from in the form (to place the errors of the request model).
_REQUEST_TO_FORM = {"name": "name", "type": "competence", "type_data": "type_data", "description": "description",
                    "process_apply_add": "process_apply", "resource": "content"}

# One example entry of each kind of content (the request shape).
_ENTRY_EXAMPLES: Mapping[type, Dict[str, Any]] = {
    DataFieldResource: {"name": "order_id", "type": "uuid", "description": ["identificador del pedido"],
                        "validations": ["not null"]},
    RelationalDataResource: {"name": "create_orders", "type_command": "create", "description": "Crea la tabla de pedidos.",
                             "sql": "CREATE TABLE orders (id BIGINT PRIMARY KEY);"},
    ContextDataResource: {"name": "overview", "type_context": "technic", "description": "Visión general del servicio.",
                          "context": "# Orders\n\nThe service publishes to the topic `orders`."},
}


def _entry_keys(model: Type[BaseModel]) -> str:
    return ", ".join(name + ("" if info.is_required() else " (optional)") for name, info in model.model_fields.items())


def competence_rules() -> Dict[str, Dict[str, Any]]:
    """For each competence: its valid type_data, the keys of its Content entries and an example Content."""
    rules = {}
    for data_use, rule in TYPE_RULES.items():
        field_model = rule.field_model
        rules[data_use.value] = {
            "type_data": [type_data.value for type_data in rule.type_data],
            "keys": f"{field_model.__name__}: {_entry_keys(REQUEST_ENTRY_MODELS[field_model])}",
            "example": json.dumps([_ENTRY_EXAMPLES[field_model]], indent=2, ensure_ascii=False),
        }
    return rules


def _message(error: Dict[str, Any]) -> str:
    return str(error.get("msg", "")).removeprefix("Value error, ")


@dataclass
class ResourceForm:
    """The values entered in the form (kept as typed, to show them again with the errors)."""
    name: str = ""
    competence: str = ""
    type_data: str = ""
    description_es_ES: str = ""
    description_en_US: str = ""
    process_apply: List[str] = field(default_factory=list)
    content: str = ""

    @classmethod
    def from_form(cls, form: FormData) -> "ResourceForm":
        def text(key: str) -> str:
            value = form.get(key)
            return value if isinstance(value, str) else ""

        return cls(name=text("name"), competence=text("competence"), type_data=text("type_data"),
                   description_es_ES=text("description_es_ES"), description_en_US=text("description_en_US"),
                   process_apply=[value for value in form.getlist("process_apply") if isinstance(value, str)],
                   content=text("content"))

    def validate(self) -> Tuple[Optional[MessagesRequestDTO], Dict[str, List[str]]]:
        """The request, or None and the problems of each field (all of them)."""
        errors: Dict[str, List[str]] = {}

        def problem(form_field: str, message: str) -> None:
            errors.setdefault(form_field, []).append(message)

        if not self.name.strip():
            problem("name", "The name is required.")
        data_use = self._choice("competence", self.competence, DataUse, problem)
        type_data = self._choice("type_data", self.type_data, ResourceTypeData, problem)
        if data_use is not None and type_data is not None and type_data not in TYPE_RULES[data_use].type_data:
            valid = ", ".join(value.value for value in TYPE_RULES[data_use].type_data)
            problem("type_data", f"type_data '{type_data.value}' is not valid for competence '{data_use.value}' "
                                 f"(valid: {valid}).")
        for language, text in (("es_ES", self.description_es_ES), ("en_US", self.description_en_US)):
            if not text.strip():
                problem("description", f"The description in {language} is required.")
        if not self.process_apply:
            problem("process_apply", "Select at least one process_apply.")
        for value in self.process_apply:
            if value not in {family.value for family in FamilyResource}:
                problem("process_apply", f"Unknown process_apply '{value}'.")
        entries = self._content_entries(data_use, problem)

        if errors:
            return None, self._ordered(errors)
        try:
            request = MessagesRequestDTO.model_validate({
                "name": self.name, "type": self.competence, "type_data": self.type_data,
                "description": [self.description_es_ES.strip(), self.description_en_US.strip()],
                "process_apply_add": list(dict.fromkeys(self.process_apply)), "resource": entries})
        except ValidationError as error:
            for item in error.errors():
                location = item.get("loc") or ("form",)
                problem(_REQUEST_TO_FORM.get(str(location[0]), "form"), _message(dict(item)))
            return None, self._ordered(errors)
        return request, {}

    @staticmethod
    def _choice(form_field: str, value: str, enum: Any, problem) -> Any:
        if not value:
            problem(form_field, f"Select a {form_field}.")
            return None
        try:
            return enum(value)
        except ValueError:
            problem(form_field, f"Unknown {form_field} '{value}'.")
            return None

    def _content_entries(self, data_use: Optional[DataUse], problem) -> List[Any]:
        """The entries of Content (JSON: a list of entries or one entry); at least one."""
        keys = (f" Each entry is a {field_model_for(data_use).__name__} "
                f"({_entry_keys(REQUEST_ENTRY_MODELS[field_model_for(data_use)])}).") if data_use else ""
        if not self.content.strip():
            problem("content", "Content is required: a JSON list with at least one entry." + keys)
            return []
        try:
            value = json.loads(self.content)
        except ValueError as error:
            problem("content", f"Content is not valid JSON: {error}.")
            return []
        entries = value if isinstance(value, list) else [value] if isinstance(value, dict) else None
        if entries is None:
            problem("content", "Content must be a JSON list of entries (or one entry, a JSON object)." + keys)
            return []
        if not entries:
            problem("content", "Content needs at least one entry." + keys)
        return entries

    @staticmethod
    def _ordered(errors: Dict[str, List[str]]) -> Dict[str, List[str]]:
        return {key: errors[key] for key in FIELD_ORDER if key in errors}
