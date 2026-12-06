"""PEP 249 DB-API 2.0 exception hierarchy for OpenDB."""


class Warning(Exception):
    """Exception raised for important warnings."""


class Error(Exception):
    """Base class for all OpenDB DB-API exceptions."""

    def __init__(self, message="", *, code=None, status=None):
        super().__init__(message)
        self.code = code
        self.status = status


class InterfaceError(Error):
    """Error related to the database interface rather than the database itself."""


class DatabaseError(Error):
    """Error related to the database."""


class DataError(DatabaseError):
    """Error due to problems with processed data (type range, encoding, non-finite float)."""


class OperationalError(DatabaseError):
    """Error related to database operation (locking, I/O, cancellation, resource limits)."""


class IntegrityError(DatabaseError):
    """Relational integrity constraint affected (PRIMARY KEY, UNIQUE, CHECK, FOREIGN KEY, NOT NULL)."""


class InternalError(DatabaseError):
    """Internal database or corruption error."""


class ProgrammingError(DatabaseError):
    """Programming error (bad SQL syntax, unknown table/column, wrong bind count, closed handle)."""


class NotSupportedError(DatabaseError):
    """Unsupported SQL feature or runtime operation."""


def classify_error(status, code_name, message):
    msg_lower = message.lower()
    if status in (4, 6):  # ODB_CORRUPT, ODB_PANIC
        return InternalError(message, code=code_name, status=status)
    if status == 5:  # ODB_UNSUPPORTED
        return NotSupportedError(message, code=code_name, status=status)
    if status in (2, 3, 7):  # ODB_IO, ODB_LOCKED, ODB_CANCELLED
        return OperationalError(message, code=code_name, status=status)
    if any(
        tok in msg_lower
        for tok in (
            "unique constraint",
            "primary key",
            "foreign key",
            "check constraint",
            "not null",
            "duplicate key",
            "duplicate unique",
            "duplicate primary",
            "duplicate insert",
            "referenced by",
            "null primary key",
        )
    ):
        return IntegrityError(message, code=code_name, status=status)
    if any(
        tok in msg_lower
        for tok in (
            "non-finite",
            "utf-8",
            "nul byte",
            "overflow",
            "division by zero",
            "invalid integer",
            "invalid date",
            "invalid timestamp",
            "value type",
            "expects float",
            "expects integer",
            "expects text",
            "expects boolean",
            "expects blob",
        )
    ):
        return DataError(message, code=code_name, status=status)
    if any(
        tok in msg_lower
        for tok in (
            "sql parse",
            "sql tokenization",
            "unknown table",
            "unknown column",
            "parameter",
            "value count",
            "already exists",
            "no active transaction",
            "transaction already active",
            "unknown savepoint",
            "expected sql",
            "closed",
        )
    ):
        return ProgrammingError(message, code=code_name, status=status)
    return OperationalError(message, code=code_name, status=status)
