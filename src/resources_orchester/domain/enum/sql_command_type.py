from enum import Enum


class SqlCommandType(str, Enum):
    """Nature of the SQL code of a RelationalDataResource."""
    CREATE = "create"         # creates an object (table, view, index...)
    ALTER = "alter"           # modifies an existing object
    FUNCTION = "function"     # defines a function / procedure
