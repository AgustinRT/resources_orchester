from enum import Enum


class ContextType(str, Enum):
    """Type of context of a ContextDataResource."""
    TECHNIC = "technic"           # technical context
    FUNCTIONAL = "functional"     # functional context
    CODE = "code"                 # code template
    VISUAL = "visual"             # visual template
