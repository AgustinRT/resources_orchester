from enum import Enum


class ResourceTypeData(str, Enum):
    """Kind of data contained in a resource (``DataResources.type_data``); which ones each DataUse accepts: resource_type_rules.py."""
    JSON = "json"
    SQL = "sql"
    MD = "md"
    HTML_MD = "html/md"
