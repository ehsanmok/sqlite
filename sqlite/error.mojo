"""SQLite result codes, open flags, column types, and structured errors.

Provides:

- ``ResultCode`` constants (primary and extended SQLite result codes).
- ``OpenFlags`` / ``SQLITE_OPEN_*`` constants for ``sqlite3_open_v2``.
- ``SQLITE_PREPARE_*`` constants for ``sqlite3_prepare_v3``.
- ``ColumnType`` enum representing SQLite's five storage classes.
- ``SqliteError`` struct carrying primary code, extended code, message, and
  optional SQL context.
"""


# -----------------------------------------------------------------------
# Result codes (primary)
# -----------------------------------------------------------------------

comptime SQLITE_OK = 0
comptime SQLITE_ERROR = 1
comptime SQLITE_INTERNAL = 2
comptime SQLITE_PERM = 3
comptime SQLITE_ABORT = 4
comptime SQLITE_BUSY = 5
comptime SQLITE_LOCKED = 6
comptime SQLITE_NOMEM = 7
comptime SQLITE_READONLY = 8
comptime SQLITE_INTERRUPT = 9
comptime SQLITE_IOERR = 10
comptime SQLITE_CORRUPT = 11
comptime SQLITE_NOTFOUND = 12
comptime SQLITE_FULL = 13
comptime SQLITE_CANTOPEN = 14
comptime SQLITE_PROTOCOL = 15
comptime SQLITE_SCHEMA = 17
comptime SQLITE_TOOBIG = 18
comptime SQLITE_CONSTRAINT = 19
comptime SQLITE_MISMATCH = 20
comptime SQLITE_MISUSE = 21
comptime SQLITE_NOLFS = 22
comptime SQLITE_AUTH = 23
comptime SQLITE_RANGE = 25
comptime SQLITE_NOTADB = 26
comptime SQLITE_ROW = 100
comptime SQLITE_DONE = 101

# -----------------------------------------------------------------------
# Extended result codes (constraints & busy states)
# -----------------------------------------------------------------------

comptime SQLITE_BUSY_RECOVERY = SQLITE_BUSY | (1 << 8)
comptime SQLITE_BUSY_SNAPSHOT = SQLITE_BUSY | (2 << 8)
comptime SQLITE_CONSTRAINT_CHECK = SQLITE_CONSTRAINT | (1 << 8)
comptime SQLITE_CONSTRAINT_FOREIGNKEY = SQLITE_CONSTRAINT | (3 << 8)
comptime SQLITE_CONSTRAINT_NOTNULL = SQLITE_CONSTRAINT | (5 << 8)
comptime SQLITE_CONSTRAINT_PRIMARYKEY = SQLITE_CONSTRAINT | (6 << 8)
comptime SQLITE_CONSTRAINT_TRIGGER = SQLITE_CONSTRAINT | (7 << 8)
comptime SQLITE_CONSTRAINT_UNIQUE = SQLITE_CONSTRAINT | (8 << 8)
comptime SQLITE_CONSTRAINT_ROWID = SQLITE_CONSTRAINT | (10 << 8)
comptime SQLITE_CONSTRAINT_DATATYPE = SQLITE_CONSTRAINT | (12 << 8)

# -----------------------------------------------------------------------
# sqlite3_open_v2 flags
# -----------------------------------------------------------------------

comptime SQLITE_OPEN_READONLY = 0x00000001
comptime SQLITE_OPEN_READWRITE = 0x00000002
comptime SQLITE_OPEN_CREATE = 0x00000004
comptime SQLITE_OPEN_URI = 0x00000040
comptime SQLITE_OPEN_MEMORY = 0x00000080
comptime SQLITE_OPEN_NOMUTEX = 0x00008000
comptime SQLITE_OPEN_FULLMUTEX = 0x00010000
comptime SQLITE_OPEN_SHAREDCACHE = 0x00020000
comptime SQLITE_OPEN_PRIVATECACHE = 0x00040000
comptime SQLITE_OPEN_NOFOLLOW = 0x01000000

# -----------------------------------------------------------------------
# sqlite3_prepare_v3 flags
# -----------------------------------------------------------------------

comptime SQLITE_PREPARE_PERSISTENT = 0x01
comptime SQLITE_PREPARE_NORMALIZE = 0x02
comptime SQLITE_PREPARE_NO_VTAB = 0x04

# -----------------------------------------------------------------------
# Function encoding & determinism flags (sqlite3_create_function_v2)
# -----------------------------------------------------------------------

comptime SQLITE_UTF8 = 1
comptime SQLITE_DETERMINISTIC = 0x000000800
comptime SQLITE_DIRECTONLY = 0x000080000

# -----------------------------------------------------------------------
# Column storage class codes
# -----------------------------------------------------------------------

comptime SQLITE_INTEGER = 1
comptime SQLITE_FLOAT = 2
comptime SQLITE_TEXT = 3
comptime SQLITE_BLOB = 4
comptime SQLITE_NULL = 5


enum ColumnType(Equatable, TrivialRegisterPassable, Writable):
    """The five fundamental SQLite storage classes."""

    case Integer
    case Float
    case Text
    case Blob
    case Null

    def write_to[W: Writer](self, mut writer: W):
        """Write the SQLite storage class name to ``writer``."""
        writer.write(self.sql_name())

    @staticmethod
    def from_code(code: Int) -> ColumnType:
        """Convert a raw ``SQLITE_*`` column type integer to ``ColumnType``."""
        if code == SQLITE_INTEGER:
            return ColumnType.Integer
        if code == SQLITE_FLOAT:
            return ColumnType.Float
        if code == SQLITE_TEXT:
            return ColumnType.Text
        if code == SQLITE_BLOB:
            return ColumnType.Blob
        return ColumnType.Null

    def code(self) -> Int:
        """Return the underlying SQLite C type code (1..5)."""
        if self == ColumnType.Integer:
            return SQLITE_INTEGER
        if self == ColumnType.Float:
            return SQLITE_FLOAT
        if self == ColumnType.Text:
            return SQLITE_TEXT
        if self == ColumnType.Blob:
            return SQLITE_BLOB
        return SQLITE_NULL

    def sql_name(self) -> StaticString:
        """Return the SQLite storage class name."""
        if self == ColumnType.Integer:
            return "INTEGER"
        if self == ColumnType.Float:
            return "REAL"
        if self == ColumnType.Text:
            return "TEXT"
        if self == ColumnType.Blob:
            return "BLOB"
        return "NULL"


# -----------------------------------------------------------------------
# Structured error
# -----------------------------------------------------------------------


struct SqliteError(Copyable, Movable, Writable):
    """Structured SQLite error carrying result codes, message, and SQL context.

    ``SqliteError`` preserves both the primary SQLite result code (``code``)
    and the extended code (``extended_code``) from ``sqlite3_extended_errcode``,
    making it easy to classify busy locks, constraint violations, and
    read-only failures without substring matching.
    """

    var code: Int
    var extended_code: Int
    var message: String
    var sql: String

    def __init__(
        out self,
        code: Int,
        message: String,
        extended_code: Int = 0,
        sql: String = "",
    ):
        """Construct a ``SqliteError``."""
        self.code = code
        self.extended_code = extended_code if extended_code != 0 else code
        self.message = message
        self.sql = sql

    def is_busy(self) -> Bool:
        """True if the error is ``SQLITE_BUSY`` or ``SQLITE_LOCKED``."""
        return self.code == SQLITE_BUSY or self.code == SQLITE_LOCKED

    def is_constraint(self) -> Bool:
        """True if the error is a ``SQLITE_CONSTRAINT`` violation."""
        return (self.code & 0xFF) == SQLITE_CONSTRAINT

    def is_unique_violation(self) -> Bool:
        """True if the error is a ``UNIQUE`` or ``PRIMARY KEY`` constraint violation.
        """
        return (
            self.extended_code == SQLITE_CONSTRAINT_UNIQUE
            or self.extended_code == SQLITE_CONSTRAINT_PRIMARYKEY
        )

    def is_foreign_key_violation(self) -> Bool:
        """True if the error is a ``FOREIGN KEY`` constraint violation."""
        return self.extended_code == SQLITE_CONSTRAINT_FOREIGNKEY

    def is_datatype_violation(self) -> Bool:
        """True if the error is a ``STRICT`` table ``DATATYPE`` constraint violation.
        """
        return self.extended_code == SQLITE_CONSTRAINT_DATATYPE

    def is_readonly(self) -> Bool:
        """True if the database was opened read-only."""
        return (self.code & 0xFF) == SQLITE_READONLY

    def is_cantopen(self) -> Bool:
        """True if the database file could not be opened."""
        return (self.code & 0xFF) == SQLITE_CANTOPEN

    def write_to[W: Writer](self, mut writer: W):
        """Format a diagnostic error string."""
        writer.write(self.message)
        if self.sql.byte_length() > 0:
            writer.write(" [sql: ", self.sql, "]")
        writer.write(" (sqlite3 rc=", self.code)
        if self.extended_code != self.code:
            writer.write(", ext=", self.extended_code)
        writer.write(")")

    def to_error(self) -> Error:
        """Convert to a standard Mojo ``Error`` with full diagnostic context."""
        return Error(String(self))


def sqlite_error(
    code: Int,
    context: String,
    db_msg: String = "",
    extended_code: Int = 0,
    sql: String = "",
) -> Error:
    """Build a diagnostic Mojo ``Error`` from a SQLite return code and message.
    """
    var msg = context
    if db_msg.byte_length() > 0:
        msg = context + ": " + db_msg
    return SqliteError(
        code=code,
        message=msg,
        extended_code=extended_code,
        sql=sql,
    ).to_error()
