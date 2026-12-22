"""Dynamic SQLite value union (``SqlValue``) backed by Mojo's native ``union``.

``SqlValue`` represents any of SQLite's five storage classes in a single
compact tagged union:

- ``SqlValue.Null()``
- ``SqlValue.Integer(Int)``
- ``SqlValue.Real(Float64)``
- ``SqlValue.Text(String)``
- ``SqlValue.Blob(List[UInt8])``

Used for compact ``Row`` storage (one ``List[SqlValue]`` per row instead of
five parallel lists), parameterized ``execute_params`` / ``query_*`` calls,
fluent ORM ``Query[T]`` parameters, and custom SQL UDF arguments/results.
"""

from .error import ColumnType
from .ffi import Sqlite3FFI


union SqlValue(Copyable, Equatable, Movable, Writable):
    """A single dynamically typed SQLite value."""

    case Null()
    case Integer(Int)
    case Real(Float64)
    case Text(String)
    case Blob(List[UInt8])

    # -- constructors --------------------------------------------------------

    @staticmethod
    @always_inline
    def null() -> SqlValue:
        """Construct a SQL ``NULL`` value."""
        return SqlValue.Null()

    @staticmethod
    @always_inline
    def from_int(v: Int) -> SqlValue:
        """Construct an ``INTEGER`` value."""
        return SqlValue.Integer(v)

    @staticmethod
    @always_inline
    def from_bool(v: Bool) -> SqlValue:
        """Construct an ``INTEGER`` value from a ``Bool`` (1 or 0)."""
        return SqlValue.Integer(1 if v else 0)

    @staticmethod
    @always_inline
    def from_float(v: Float64) -> SqlValue:
        """Construct a ``REAL`` value."""
        return SqlValue.Real(v)

    @staticmethod
    @always_inline
    def from_text(v: String) -> SqlValue:
        """Construct a ``TEXT`` value."""
        return SqlValue.Text(v)

    @staticmethod
    @always_inline
    def from_blob(var v: List[UInt8]) -> SqlValue:
        """Construct a ``BLOB`` value."""
        return SqlValue.Blob(v^)

    # -- inspection ----------------------------------------------------------

    @always_inline
    def column_type(self) -> ColumnType:
        """Return the ``ColumnType`` corresponding to the active variant."""
        match self:
            case Self.Null():
                return ColumnType.Null
            case Self.Integer(_):
                return ColumnType.Integer
            case Self.Real(_):
                return ColumnType.Float
            case Self.Text(_):
                return ColumnType.Text
            case Self.Blob(_):
                return ColumnType.Blob

    @always_inline
    def is_null(self) -> Bool:
        """Return ``True`` if this value is SQL ``NULL``."""
        match self:
            case Self.Null():
                return True
            case _:
                return False

    # -- typed extraction ----------------------------------------------------

    @always_inline
    def as_int(self) -> Int:
        """Return the integer payload, or ``0`` if not ``Integer``."""
        match self:
            case Self.Integer(v):
                return v
            case _:
                return 0

    @always_inline
    def as_bool(self) -> Bool:
        """Return ``True`` when the integer payload is non-zero."""
        return self.as_int() != 0

    @always_inline
    def as_float(self) -> Float64:
        """Return the ``Float64`` payload (coercing ``Integer`` to ``Float64``).
        """
        match self:
            case Self.Real(v):
                return v
            case Self.Integer(v):
                return Float64(v)
            case _:
                return Float64(0.0)

    def as_text(self) -> String:
        """Return the ``String`` payload, or ``""`` if not ``Text``."""
        match self:
            case Self.Text(s):
                return s
            case _:
                return String("")

    def as_blob(self) -> List[UInt8]:
        """Return a copy of the ``BLOB`` payload, or empty list if not ``Blob``.
        """
        match self:
            case Self.Blob(b):
                return b.copy()
            case _:
                return List[UInt8]()

    def try_int(self) -> Optional[Int]:
        """Return ``Some(Int)`` if ``Integer``, otherwise ``None``."""
        match self:
            case Self.Integer(v):
                return v
            case _:
                return None

    def try_float(self) -> Optional[Float64]:
        """Return ``Some(Float64)`` if ``Real`` or ``Integer``, otherwise ``None``.
        """
        match self:
            case Self.Real(v):
                return v
            case Self.Integer(v):
                return Float64(v)
            case _:
                return None

    def try_text(self) -> Optional[String]:
        """Return ``Some(String)`` if ``Text``, otherwise ``None``."""
        match self:
            case Self.Text(s):
                return s
            case _:
                return None

    def try_blob(self) -> Optional[List[UInt8]]:
        """Return ``Some(List[UInt8])`` if ``Blob``, otherwise ``None``."""
        match self:
            case Self.Blob(b):
                return b.copy()
            case _:
                return None

    # -- FFI binding ---------------------------------------------------------

    def bind_to(self, ffi: Sqlite3FFI, stmt: Int, idx: Int) raises:
        """Bind this value to 1-based parameter ``idx`` on ``stmt``."""
        match self:
            case Self.Null():
                ffi.bind_null(stmt, idx)
            case Self.Integer(v):
                ffi.bind_int(stmt, idx, v)
            case Self.Real(v):
                ffi.bind_double(stmt, idx, v)
            case Self.Text(s):
                ffi.bind_text(stmt, idx, s)
            case Self.Blob(b):
                ffi.bind_blob(stmt, idx, Span(b))

    def bind_to_static(self, ffi: Sqlite3FFI, stmt: Int, idx: Int) raises:
        """Bind using ``SQLITE_STATIC`` (caller keeps ``self`` alive past ``step``).
        """
        match self:
            case Self.Null():
                ffi.bind_null(stmt, idx)
            case Self.Integer(v):
                ffi.bind_int(stmt, idx, v)
            case Self.Real(v):
                ffi.bind_double(stmt, idx, v)
            case Self.Text(s):
                ffi.bind_text_static(stmt, idx, s)
            case Self.Blob(b):
                ffi.bind_blob_static(stmt, idx, Span(b))

    # -- equality & formatting -----------------------------------------------

    def __eq__(self, other: Self) -> Bool:
        """Structural equality across storage classes."""
        match self:
            case Self.Null():
                match other:
                    case Self.Null():
                        return True
                    case _:
                        return False
            case Self.Integer(a):
                match other:
                    case Self.Integer(b):
                        return a == b
                    case _:
                        return False
            case Self.Real(a):
                match other:
                    case Self.Real(b):
                        return a == b
                    case _:
                        return False
            case Self.Text(a):
                match other:
                    case Self.Text(b):
                        return a == b
                    case _:
                        return False
            case Self.Blob(a):
                match other:
                    case Self.Blob(b):
                        return a == b
                    case _:
                        return False

    def write_to[W: Writer](self, mut writer: W):
        """Format a human-readable representation."""
        match self:
            case Self.Null():
                writer.write("NULL")
            case Self.Integer(v):
                writer.write(v)
            case Self.Real(v):
                writer.write(v)
            case Self.Text(s):
                writer.write(s)
            case Self.Blob(b):
                writer.write("<BLOB ", len(b), " bytes>")
