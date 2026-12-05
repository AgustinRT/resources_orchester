from enum import Enum


class DataUse(str, Enum):
    """
    Work area of a resource: the ``type`` of the creation request, the ``competence`` of the DataResources
    and the kind stored in the database (``data_dict_registry.data_use_dictionay`` keeps the member NAME).
    The rules of each one (valid type_data, family, content) are in domain/model/resource_type_rules.py.
    """
    MESSAGING = "messaging"
    BBDD = "bbdd"
    CONTRACT_HTTP = "contract_http"
    FUNCTIONAL_CONTEXT = "functional_context"
    TECHNICAL_CONTEXT = "technical_context"
    TEMPLATE_CODE = "template_code"
    TEMPLATE_VISUAL = "template_visual"
