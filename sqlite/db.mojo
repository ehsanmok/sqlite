"""Safe, high-performance Mojo API for SQLite -- Layer 2.

Provides ergonomic, memory-safe wrappers over ``sqlite.ffi``:

- ``DatabaseConfig`` -- open flags, statement cache capacity, busy timeout, and
  WAL/PRAGMA presets (``default()``, ``fast_wal()``, ``readonly()``).
- ``Database`` -- owns a SQLite connection and re-entrant LRU statement cache;
  supports ``execute``, ``execute_params``, ``prepare``, ``prepare_cached``,
  convenience ``query_*`` helpers, ``transaction``, ``savepoint``, online
  ``backup_to``/``start_backup``, and custom scalar SQL functions.
- ``Statement`` -- owns a compiled prepared statement (standalone or pooled in
  ``Database``'s LRU cache) with zero-copy bindings, named parameters,
  zero-copy ``step_row()`` + ``column_*`` accessors, lazy ``rows()`` iterator,
  and ``fetchall()``.
- ``Row`` -- compact snapshot of a single result row (single ``List[SqlValue]``
  plus column names) with positional and by-name accessors.
"""

from std.memory import ArcPointer, Pointer

from .backup import Backup
from .cache import StatementCache, _ConnState
from .error import (
    ColumnType,
    SQLITE_OK,
    SQLITE_ROW,
    SQLITE_DONE,
    SQLITE_INTEGER,
    SQLITE_FLOAT,
    SQLITE_TEXT,
    SQLITE_BLOB,
    SQLITE_NULL,
    SQLITE_OPEN_READONLY,
    SQLITE_OPEN_READWRITE,
    SQLITE_OPEN_CREATE,
    SQLITE_OPEN_URI,
    SQLITE_OPEN_NOMUTEX,
    sqlite_error,
)
from .ffi import Sqlite3FFI
from .tx import (
    Savepoint,
    SavepointControl,
    Transaction,
    TransactionMode,
    TxControl,
)
from .udf import ScalarUdfFn, UdfArgs, UdfResult, register_scalar_udf
from .value import SqlValue


# -----------------------------------------------------------------------
# DatabaseConfig
# -----------------------------------------------------------------------


struct DatabaseConfig(Copyable, Movable):
    """Configuration for opening and tuning a ``Database`` connection.

    Use the static presets for common workloads:

    - ``DatabaseConfig.default()`` -- read-write-create with ``SQLITE_OPEN_NOMUTEX``
      (safe multi-thread mode, one connection per thread) and 64-entry MRU/LRU
      statement cache.
    - ``DatabaseConfig.fast_wal()`` -- WAL journal, ``synchronous=NORMAL``,
      in-memory temp store, 64 MiB page cache, 256 MiB mmap, 5 s busy timeout,
      foreign keys enabled, 128-entry MRU/LRU statement cache.
    - ``DatabaseConfig.fast_memory()`` -- ``SQLITE_OPEN_NOMUTEX``,
      ``locking_mode=EXCLUSIVE``, ``journal_mode=OFF``, ``synchronous=OFF``,
      and in-memory temp store for scratch/analytics ``:memory:`` databases.
    - ``DatabaseConfig.readonly()`` -- ``SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX``,
      64-entry cache.
    """

    var flags: Int
    var busy_timeout_ms: Int
    var cache_capacity: Int
    var wal_mode: Bool
    var journal_off: Bool
    var exclusive_locking: Bool
    var foreign_keys: Bool
    var synchronous: String
    var temp_store_memory: Bool
    var cache_size_kib: Int
    var mmap_size_bytes: Int

    def __init__(
        out self,
        *,
        flags: Int = SQLITE_OPEN_READWRITE
        | SQLITE_OPEN_CREATE
        | SQLITE_OPEN_NOMUTEX,
        busy_timeout_ms: Int = 0,
        cache_capacity: Int = 64,
        wal_mode: Bool = False,
        journal_off: Bool = False,
        exclusive_locking: Bool = False,
        foreign_keys: Bool = False,
        synchronous: String = "",
        temp_store_memory: Bool = False,
        cache_size_kib: Int = 0,
        mmap_size_bytes: Int = 0,
    ):
        self.flags = flags
        self.busy_timeout_ms = busy_timeout_ms
        self.cache_capacity = cache_capacity
        self.wal_mode = wal_mode
        self.journal_off = journal_off
        self.exclusive_locking = exclusive_locking
        self.foreign_keys = foreign_keys
        self.synchronous = synchronous
        self.temp_store_memory = temp_store_memory
        self.cache_size_kib = cache_size_kib
        self.mmap_size_bytes = mmap_size_bytes

    @staticmethod
    def default() -> DatabaseConfig:
        """Default read-write-create configuration with 64-statement cache."""
        return DatabaseConfig()

    @staticmethod
    def fast_wal(busy_timeout_ms: Int = 5000) -> DatabaseConfig:
        """High-throughput WAL preset for concurrent server & app workloads."""
        return DatabaseConfig(
            flags=SQLITE_OPEN_READWRITE
            | SQLITE_OPEN_CREATE
            | SQLITE_OPEN_NOMUTEX,
            busy_timeout_ms=busy_timeout_ms,
            cache_capacity=128,
            wal_mode=True,
            foreign_keys=True,
            synchronous="NORMAL",
            temp_store_memory=True,
            cache_size_kib=64_000,
            mmap_size_bytes=268_435_456,
        )

    @staticmethod
    def fast_memory() -> DatabaseConfig:
        """Maximum-throughput preset for ``:memory:`` analytics & scratch DBs.
        """
        return DatabaseConfig(
            flags=SQLITE_OPEN_READWRITE
            | SQLITE_OPEN_CREATE
            | SQLITE_OPEN_NOMUTEX,
            cache_capacity=128,
            journal_off=True,
            exclusive_locking=True,
            synchronous="OFF",
            temp_store_memory=True,
        )

    @staticmethod
    def readonly(busy_timeout_ms: Int = 5000) -> DatabaseConfig:
        """Read-only configuration."""
        return DatabaseConfig(
            flags=SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX,
            busy_timeout_ms=busy_timeout_ms,
            cache_capacity=64,
        )


# -----------------------------------------------------------------------
# Row
# -----------------------------------------------------------------------


struct Row(Copyable, Movable):
    """A compact, owned snapshot of a single result row.

    Stores all column values in a single ``List[SqlValue]`` (1 allocation per
    row instead of 5 parallel lists) along with column names for by-name lookup.
    Column indices are 0-based throughout.
    """

    var _values: List[SqlValue]
    var _col_names: List[String]

    def __init__(
        out self,
        var values: List[SqlValue],
        var col_names: List[String],
    ):
        """Construct a ``Row`` from pre-read ``SqlValue`` entries and names."""
        self._values = values^
        self._col_names = col_names^

    # -- positional accessors ------------------------------------------------

    @always_inline
    def num_cols(self) -> Int:
        """Return the number of columns in this row."""
        return len(self._values)

    @always_inline
    def col_name(self, col: Int) -> String:
        """Return the SQL column name of 0-based column ``col``."""
        return self._col_names[col]

    @always_inline
    def col_type(self, col: Int) -> ColumnType:
        """Return the ``ColumnType`` of 0-based column ``col``."""
        return self._values[col].column_type()

    @always_inline
    def value(self, col: Int) -> SqlValue:
        """Return the dynamic ``SqlValue`` of 0-based column ``col``."""
        return self._values[col].copy()

    @always_inline
    def int_val(self, col: Int) -> Int:
        """Return the integer value of column ``col`` (0 if non-integer)."""
        return self._values[col].as_int()

    @always_inline
    def bool_val(self, col: Int) -> Bool:
        """Return the boolean value of column ``col`` (non-zero integer -> True).
        """
        return self._values[col].as_bool()

    @always_inline
    def float_val(self, col: Int) -> Float64:
        """Return the ``Float64`` value of column ``col`` (0.0 if non-numeric).
        """
        return self._values[col].as_float()

    @always_inline
    def text_val(self, col: Int) -> String:
        """Return the text value of column ``col`` (empty if non-text)."""
        return self._values[col].as_text()

    @always_inline
    def blob_val(self, col: Int) -> List[UInt8]:
        """Return a copy of the BLOB value of column ``col``."""
        return self._values[col].as_blob()

    @always_inline
    def is_null(self, col: Int) -> Bool:
        """Return ``True`` if column ``col`` contains SQL ``NULL``."""
        return self._values[col].is_null()

    # -- by-name accessors ---------------------------------------------------

    def col_index(self, name: StringSpan) -> Int:
        """Return the 0-based index of column ``name``, or ``-1`` if not found.
        """
        var target = String(name)
        for i in range(len(self._col_names)):
            if self._col_names[i] == target:
                return i
        return -1

    def _require_col(self, name: StringSpan) raises -> Int:
        var idx = self.col_index(name)
        if idx < 0:
            raise Error("sqlite: column not found in row: " + String(name))
        return idx

    def get(self, name: StringSpan) raises -> SqlValue:
        """Look up a column's ``SqlValue`` by name."""
        return self._values[self._require_col(name)].copy()

    def int_by_name(self, name: StringSpan) raises -> Int:
        """Look up an ``Int`` column by name."""
        return self._values[self._require_col(name)].as_int()

    def bool_by_name(self, name: StringSpan) raises -> Bool:
        """Look up a ``Bool`` column by name."""
        return self._values[self._require_col(name)].as_bool()

    def float_by_name(self, name: StringSpan) raises -> Float64:
        """Look up a ``Float64`` column by name."""
        return self._values[self._require_col(name)].as_float()

    def text_by_name(self, name: StringSpan) raises -> String:
        """Look up a ``String`` column by name."""
        return self._values[self._require_col(name)].as_text()

    def blob_by_name(self, name: StringSpan) raises -> List[UInt8]:
        """Look up a BLOB column by name."""
        return self._values[self._require_col(name)].as_blob()

    def is_null_by_name(self, name: StringSpan) raises -> Bool:
        """Return ``True`` if the named column is SQL ``NULL``."""
        return self._values[self._require_col(name)].is_null()


# -----------------------------------------------------------------------
# RowIter (lazy iterator for `for row in stmt.rows():`)
# -----------------------------------------------------------------------


struct RowIter[origin: MutOrigin](Copyable, Iterator):
    """Lazy row iterator yielded by ``Statement.rows()``.

    Steps the underlying ``Statement`` one row at a time with no upfront
    ``List[Row]`` allocation::

        var q = db.prepare_cached("SELECT id, name FROM users ORDER BY id")
        for row in q.rows():
            print(row.int_by_name("id"), row.text_by_name("name"))
    """

    comptime Element = Row

    var _stmt: Pointer[Statement, Self.origin]
    var _done: Bool

    def __init__(out self, mut stmt: Statement):
        self._stmt = Pointer(to=stmt).unsafe_origin_cast[Self.origin]()
        self._done = False

    def __iter__(self) -> Self:
        return self.copy()

    def __next__(mut self) raises StopIteration -> Row:
        if self._done:
            raise StopIteration()
        try:
            var maybe = self._stmt[].step()
            if not maybe:
                self._done = True
                raise StopIteration()
            return maybe.take()
        except:
            self._done = True
            raise StopIteration()


# -----------------------------------------------------------------------
# Statement
# -----------------------------------------------------------------------


struct Statement(Movable):
    """A compiled, prepared SQLite statement (standalone or LRU-cached).

    When created via ``db.prepare(sql)``, destruction finalizes the underlying
    ``sqlite3_stmt``. When created via ``db.prepare_cached(sql)``, destruction
    resets, clears bindings, and returns the handle to ``Database``'s LRU cache.

    Parameters use 1-based indexing (matching the SQLite C API); columns use
    0-based indexing.
    """

    var _conn: ArcPointer[_ConnState]
    var _ffi: Pointer[Sqlite3FFI, ImmUntrackedOrigin]
    var _db: Int
    var _handle: Int
    var _sql: String
    var _pooled: Bool
    var _clear_on_release: Bool
    var _cache_slot: Int

    def __init__(
        out self,
        conn: ArcPointer[_ConnState],
        sql: StringSpan,
        *,
        pooled: Bool = False,
        clear_on_release: Bool = True,
    ) raises:
        """Compile a standalone or LRU-cached prepared statement on ``conn``."""
        self._conn = conn.copy()
        self._ffi = conn[].ffi
        self._db = conn[].handle
        self._pooled = pooled
        self._clear_on_release = clear_on_release
        if pooled:
            var pair = conn[].cache.acquire(self._db, sql)
            self._handle = pair[0]
            self._cache_slot = pair[1]
            # Only copy the SQL string on a cache miss (needed to index on release).
            self._sql = String("") if self._cache_slot >= 0 else String(sql)
        else:
            self._handle = self._ffi[].prepare_v2(self._db, sql)
            self._cache_slot = -1
            self._sql = String(sql)

    def __deinit__(deinit self):
        """Return the statement to the cache if pooled, otherwise finalize it.
        """
        if self._handle == 0:
            return
        if self._pooled:
            self._conn[].cache.release(
                self._sql,
                self._handle,
                self._cache_slot,
                self._clear_on_release,
            )
        else:
            self._ffi[].finalize(self._handle)

    # -- lifecycle & metadata ------------------------------------------------

    def reset(self) raises:
        """Reset the statement so it can be re-executed (keeps bindings)."""
        var rc = Int(self._ffi[].reset(self._handle))
        if rc != SQLITE_OK:
            raise sqlite_error(
                rc,
                "sqlite3_reset failed",
                self._ffi[].errmsg(self._db),
                self._ffi[].extended_errcode(self._db),
                self._sql,
            )

    def clear_bindings(self) raises:
        """Reset every bound parameter back to SQL ``NULL``."""
        var rc = Int(self._ffi[].clear_bindings(self._handle))
        if rc != SQLITE_OK:
            raise sqlite_error(
                rc,
                "sqlite3_clear_bindings failed",
                self._ffi[].errmsg(self._db),
                self._ffi[].extended_errcode(self._db),
                self._sql,
            )

    @always_inline
    def is_readonly(self) -> Bool:
        """Return ``True`` if this statement makes no writes to the database."""
        return self._ffi[].stmt_readonly(self._handle)

    @always_inline
    def param_count(self) -> Int:
        """Return the number of SQL parameters in this statement."""
        return self._ffi[].bind_parameter_count(self._handle)

    def param_index(self, name: StringSpan) raises -> Int:
        """Look up the 1-based index of a named parameter (e.g. ``":id"``)."""
        var idx = self._ffi[].bind_parameter_index(self._handle, name)
        if idx == 0:
            raise Error(
                "sqlite: unknown named parameter '"
                + String(name)
                + "' in SQL: "
                + self._sql
            )
        return idx

    def param_name(self, idx: Int) -> String:
        """Return the name of 1-based parameter ``idx`` (empty for ``?``)."""
        return self._ffi[].bind_parameter_name(self._handle, idx)

    # -- positional parameter binding (1-based) ------------------------------

    @always_inline
    def bind_int(self, idx: Int, val: Int) raises:
        """Bind an ``Int`` to 1-based parameter ``idx``."""
        self._ffi[].bind_int(self._handle, idx, val)

    @always_inline
    def bind_bool(self, idx: Int, val: Bool) raises:
        """Bind a ``Bool`` as INTEGER 1/0 to 1-based parameter ``idx``."""
        self._ffi[].bind_int(self._handle, idx, 1 if val else 0)

    @always_inline
    def bind_float(self, idx: Int, val: Float64) raises:
        """Bind a ``Float64`` to 1-based parameter ``idx``."""
        self._ffi[].bind_double(self._handle, idx, val)

    @always_inline
    def bind_text(self, idx: Int, val: StringSpan) raises:
        """Bind UTF-8 text to 1-based parameter ``idx`` (zero Mojo copy)."""
        self._ffi[].bind_text(self._handle, idx, val)

    @always_inline
    def bind_text_static(self, idx: Int, val: StringSpan) raises:
        """Bind UTF-8 text with ``SQLITE_STATIC`` (caller keeps ``val`` alive past ``step``).
        """
        self._ffi[].bind_text_static(self._handle, idx, val)

    @always_inline
    def bind_blob[
        origin: Origin
    ](self, idx: Int, val: Span[UInt8, origin]) raises:
        """Bind a BLOB byte span to 1-based parameter ``idx`` (zero Mojo copy).
        """
        self._ffi[].bind_blob(self._handle, idx, val)

    @always_inline
    def bind_blob(self, idx: Int, val: List[UInt8]) raises:
        """Bind a ``List[UInt8]`` BLOB to 1-based parameter ``idx`` (zero Mojo copy).
        """
        self._ffi[].bind_blob(self._handle, idx, Span(val))

    @always_inline
    def bind_blob_static[
        origin: Origin
    ](self, idx: Int, val: Span[UInt8, origin]) raises:
        """Bind a BLOB byte span with ``SQLITE_STATIC`` (caller keeps ``val`` alive past ``step``).
        """
        self._ffi[].bind_blob_static(self._handle, idx, val)

    @always_inline
    def bind_null(self, idx: Int):
        """Bind SQL ``NULL`` to 1-based parameter ``idx``."""
        self._ffi[].bind_null(self._handle, idx)

    def bind_value(self, idx: Int, val: SqlValue) raises:
        """Bind a dynamic ``SqlValue`` to 1-based parameter ``idx``."""
        val.bind_to(self._ffi[], self._handle, idx)

    def bind_values[
        origin: Origin
    ](self, params: Span[SqlValue, origin]) raises:
        """Bind a sequence of ``SqlValue`` parameters to indices ``1..len(params)``.
        """
        for i in range(len(params)):
            params[i].bind_to(self._ffi[], self._handle, i + 1)

    def bind_values_static[
        origin: Origin
    ](self, params: Span[SqlValue, origin]) raises:
        """Bind a sequence of ``SqlValue`` parameters using ``SQLITE_STATIC``.
        """
        for i in range(len(params)):
            params[i].bind_to_static(self._ffi[], self._handle, i + 1)

    # -- named parameter binding (e.g. ":name", "@name", "$name") ------------

    def bind_named(self, name: StringSpan, val: SqlValue) raises:
        """Bind a dynamic ``SqlValue`` to named parameter ``name``."""
        var idx = self.param_index(name)
        val.bind_to(self._ffi[], self._handle, idx)

    def bind_named_int(self, name: StringSpan, val: Int) raises:
        """Bind an ``Int`` to named parameter ``name``."""
        self.bind_int(self.param_index(name), val)

    def bind_named_bool(self, name: StringSpan, val: Bool) raises:
        """Bind a ``Bool`` to named parameter ``name``."""
        self.bind_bool(self.param_index(name), val)

    def bind_named_float(self, name: StringSpan, val: Float64) raises:
        """Bind a ``Float64`` to named parameter ``name``."""
        self.bind_float(self.param_index(name), val)

    def bind_named_text(self, name: StringSpan, val: StringSpan) raises:
        """Bind UTF-8 text to named parameter ``name``."""
        self.bind_text(self.param_index(name), val)

    def bind_named_blob(self, name: StringSpan, val: List[UInt8]) raises:
        """Bind a BLOB to named parameter ``name``."""
        self.bind_blob(self.param_index(name), val)

    def bind_named_null(self, name: StringSpan) raises:
        """Bind SQL ``NULL`` to named parameter ``name``."""
        self.bind_null(self.param_index(name))

    # -- execution -----------------------------------------------------------

    @always_inline
    def step_row(self) raises -> Bool:
        """Advance the statement by one step without allocating a ``Row``.

        Read the current row with ``column_int``, ``column_text``,
        ``column_text_span``, ``append_column_text``, etc. until the next
        ``step_row()``, ``step()``, or ``reset()``.

        Returns:
            ``True`` when a row is ready, ``False`` on ``SQLITE_DONE``.
        """
        var rc = Int(self._ffi[].step(self._handle))
        if rc == SQLITE_ROW:
            return True
        if rc == SQLITE_DONE:
            return False
        raise sqlite_error(
            rc,
            "sqlite3_step failed",
            self._ffi[].errmsg(self._db),
            self._ffi[].extended_errcode(self._db),
            self._sql,
        )

    def exec(self) raises -> Int:
        """Execute a DML statement to completion and return rows changed."""
        while self.step_row():
            pass
        return self._ffi[].changes(self._db)

    # -- zero-copy column accessors (0-based) --------------------------------

    @always_inline
    def column_count(self) -> Int:
        """Number of columns in the current result row."""
        return self._ffi[].column_count(self._handle)

    @always_inline
    def column_type(self, col: Int) -> Int:
        """Raw SQLite type code of 0-based column ``col``."""
        return self._ffi[].column_type(self._handle, col)

    @always_inline
    def column_type_enum(self, col: Int) -> ColumnType:
        """``ColumnType`` enum of 0-based column ``col``."""
        return ColumnType.from_code(self._ffi[].column_type(self._handle, col))

    def column_name(self, col: Int) -> String:
        """SQL name of 0-based column ``col``."""
        return self._ffi[].column_name(self._handle, col)

    def column_index(self, name: StringSpan) -> Int:
        """Return the 0-based index of column ``name``, or ``-1`` if absent."""
        var target = String(name)
        var ncols = self.column_count()
        for i in range(ncols):
            if self._ffi[].column_name(self._handle, i) == target:
                return i
        return -1

    @always_inline
    def column_is_null(self, col: Int) -> Bool:
        """Whether 0-based column ``col`` is SQL ``NULL``."""
        return self._ffi[].column_type(self._handle, col) == SQLITE_NULL

    @always_inline
    def column_int(self, col: Int) -> Int:
        """Read 0-based column ``col`` as ``Int``."""
        return self._ffi[].column_int(self._handle, col)

    @always_inline
    def column_bool(self, col: Int) -> Bool:
        """Read 0-based column ``col`` as ``Bool`` (non-zero -> True)."""
        return self._ffi[].column_int(self._handle, col) != 0

    @always_inline
    def column_float(self, col: Int) -> Float64:
        """Read 0-based column ``col`` as ``Float64``."""
        return self._ffi[].column_double(self._handle, col)

    @always_inline
    def column_text(self, col: Int) -> String:
        """Read 0-based column ``col`` as an owned ``String`` (embedded NUL safe).
        """
        return self._ffi[].column_text(self._handle, col)

    @always_inline
    def column_text_span(self, col: Int) -> Span[UInt8, MutUntrackedOrigin]:
        """Borrowed UTF-8 byte span for column ``col`` (valid until next step/reset).
        """
        return self._ffi[].column_text_span(self._handle, col)

    def append_column_text(self, col: Int, mut out: List[UInt8]):
        """Append raw UTF-8 bytes of text column ``col`` straight into ``out``.
        """
        var addr = self._ffi[].column_text_addr(self._handle, col)
        var n = self._ffi[].column_text_len(self._handle, col)
        if addr == 0 or n <= 0:
            return
        var p = Pointer[UInt8, MutUntrackedOrigin](unsafe_from_address=addr)
        out.extend(Span[UInt8, MutUntrackedOrigin](unsafe_ptr=p, length=n))

    @always_inline
    def column_blob(self, col: Int) -> List[UInt8]:
        """Read 0-based column ``col`` as an owned BLOB byte list."""
        return self._ffi[].column_blob(self._handle, col)

    @always_inline
    def column_blob_span(self, col: Int) -> Span[UInt8, MutUntrackedOrigin]:
        """Borrowed BLOB byte span for column ``col`` (valid until next step/reset).
        """
        return self._ffi[].column_blob_span(self._handle, col)

    def column_value(self, col: Int) -> SqlValue:
        """Read 0-based column ``col`` into a dynamic ``SqlValue``."""
        var t = self._ffi[].column_type(self._handle, col)
        if t == SQLITE_INTEGER:
            return SqlValue.Integer(self._ffi[].column_int(self._handle, col))
        if t == SQLITE_FLOAT:
            return SqlValue.Real(self._ffi[].column_double(self._handle, col))
        if t == SQLITE_TEXT:
            return SqlValue.Text(self._ffi[].column_text(self._handle, col))
        if t == SQLITE_BLOB:
            return SqlValue.Blob(self._ffi[].column_blob(self._handle, col))
        return SqlValue.Null()

    # -- Row snapshots & iteration -------------------------------------------

    def _snapshot_row(self, col_names: List[String]) -> Row:
        var ncols = len(col_names)
        var values = List[SqlValue](capacity=ncols)
        for col in range(ncols):
            values.append(self.column_value(col))
        return Row(values^, col_names.copy())

    def _read_col_names(self) -> List[String]:
        var ncols = self._ffi[].column_count(self._handle)
        var names = List[String](capacity=ncols)
        for col in range(ncols):
            names.append(self._ffi[].column_name(self._handle, col))
        return names^

    def step(self) raises -> Optional[Row]:
        """Advance by one step and return an owned ``Row`` snapshot if ready."""
        if self.step_row():
            var names = self._read_col_names()
            return self._snapshot_row(names)
        return None

    def fetchall(self) raises -> List[Row]:
        """Step through all remaining rows and return them as ``List[Row]``."""
        var out = List[Row]()
        var names = List[String]()
        var have_names = False
        while self.step_row():
            if not have_names:
                names = self._read_col_names()
                have_names = True
            out.append(self._snapshot_row(names))
        return out^

    def rows(mut self) -> RowIter[origin_of(self)]:
        """Return a lazy ``RowIter`` for ``for row in stmt.rows():`` loops."""
        return RowIter[origin_of(self)](self)


# -----------------------------------------------------------------------
# Database
# -----------------------------------------------------------------------


struct Database(Movable):
    """A SQLite database connection with an integrated LRU statement cache.

    Opens (or creates) the database on construction and cleanly finalizes
    cached statements and closes the connection on destruction.
    """

    var _conn: ArcPointer[_ConnState]

    def __init__(out self, path: String) raises:
        """Open or create a SQLite database with default settings."""
        var ffi = Sqlite3FFI.shared_ptr()
        var handle = ffi[].open(path)
        self._conn = ArcPointer(_ConnState(handle, ffi, cache_capacity=64))

    def __init__(
        out self, path: String, *, flags: Int, busy_timeout_ms: Int = 0
    ) raises:
        """Open a database with explicit ``SQLITE_OPEN_*`` flags."""
        var ffi = Sqlite3FFI.shared_ptr()
        var handle = ffi[].open(path, flags, busy_timeout_ms)
        self._conn = ArcPointer(_ConnState(handle, ffi, cache_capacity=64))

    def __init__(out self, path: String, *, config: DatabaseConfig) raises:
        """Open and tune a database according to ``config``."""
        var ffi = Sqlite3FFI.shared_ptr()
        var handle = ffi[].open(path, config.flags, config.busy_timeout_ms)
        self._conn = ArcPointer(
            _ConnState(handle, ffi, cache_capacity=config.cache_capacity)
        )
        var is_readonly = (config.flags & SQLITE_OPEN_READONLY) != 0
        if not is_readonly:
            if config.exclusive_locking:
                ffi[].exec(handle, "PRAGMA locking_mode=EXCLUSIVE")
            if config.journal_off:
                ffi[].exec(handle, "PRAGMA journal_mode=OFF")
            elif config.wal_mode and path != ":memory:":
                ffi[].exec(handle, "PRAGMA journal_mode=WAL")
            if config.synchronous.byte_length() > 0:
                ffi[].exec(handle, "PRAGMA synchronous=" + config.synchronous)
            if config.foreign_keys:
                ffi[].exec(handle, "PRAGMA foreign_keys=ON")
            if config.temp_store_memory:
                ffi[].exec(handle, "PRAGMA temp_store=MEMORY")
            if config.cache_size_kib > 0:
                ffi[].exec(
                    handle,
                    "PRAGMA cache_size=-" + String(config.cache_size_kib),
                )
            if config.mmap_size_bytes > 0 and path != ":memory:":
                ffi[].exec(
                    handle,
                    "PRAGMA mmap_size=" + String(config.mmap_size_bytes),
                )

    @staticmethod
    def in_memory(cache_capacity: Int = 64) raises -> Database:
        """Open a fresh transient ``:memory:`` database."""
        return Database(
            ":memory:",
            config=DatabaseConfig(cache_capacity=cache_capacity),
        )

    @staticmethod
    def open_readonly(
        path: String, busy_timeout_ms: Int = 5000
    ) raises -> Database:
        """Open an existing database file in read-only mode."""
        return Database(path, config=DatabaseConfig.readonly(busy_timeout_ms))

    @staticmethod
    def open_uri(
        uri: String,
        *,
        readonly: Bool = False,
        busy_timeout_ms: Int = 5000,
        cache_capacity: Int = 64,
    ) raises -> Database:
        """Open a database using an RFC 3986 SQLite URI filename (``SQLITE_OPEN_URI``).

        Supports query parameters such as ``?mode=ro``, ``?mode=memory&cache=shared``,
        ``?immutable=1``, and percent-encoded paths (e.g. ``%20`` for spaces).
        """
        var base_flags = (
            SQLITE_OPEN_READONLY if readonly else SQLITE_OPEN_READWRITE
            | SQLITE_OPEN_CREATE
        )
        return Database(
            uri,
            config=DatabaseConfig(
                flags=base_flags | SQLITE_OPEN_URI | SQLITE_OPEN_NOMUTEX,
                busy_timeout_ms=busy_timeout_ms,
                cache_capacity=cache_capacity,
            ),
        )

    # -- SQL execution & statement preparation -------------------------------

    def execute(self, sql: StringSpan) raises:
        """Execute one or more semicolon-separated SQL statements with no rows.
        """
        self._conn[].ffi[].exec(self._conn[].handle, sql)

    def execute_params[
        origin: Origin
    ](self, sql: StringSpan, params: Span[SqlValue, origin]) raises -> Int:
        """Execute a parameterized DML statement using the statement cache.

        Returns the number of rows modified (``sqlite3_changes``).
        """
        var stmt = self.prepare_cached(sql)
        stmt.bind_values_static(params)
        return stmt.exec()

    def execute_params(
        self, sql: StringSpan, params: List[SqlValue]
    ) raises -> Int:
        """Execute a parameterized DML statement using the statement cache."""
        return self.execute_params(sql, Span(params))

    def prepare(self, sql: StringSpan) raises -> Statement:
        """Compile a standalone prepared ``Statement`` (not pooled)."""
        return Statement(self._conn, sql, pooled=False)

    def prepare_cached(self, sql: StringSpan) raises -> Statement:
        """Acquire a pooled prepared ``Statement`` from the LRU cache.

        When the returned ``Statement`` is destroyed, it is automatically reset,
        cleared of bindings, and returned to the cache for O(1) reuse.
        """
        return Statement(self._conn, sql, pooled=True)

    # -- convenience queries -------------------------------------------------

    def query_all(self, sql: StringSpan) raises -> List[Row]:
        """Execute a SELECT via the statement cache and return all rows."""
        var stmt = self.prepare_cached(sql)
        return stmt.fetchall()

    def query_all(
        self, sql: StringSpan, params: List[SqlValue]
    ) raises -> List[Row]:
        """Execute a parameterized SELECT via the statement cache and return all rows.
        """
        var stmt = self.prepare_cached(sql)
        stmt.bind_values_static(Span(params))
        return stmt.fetchall()

    def query_one(self, sql: StringSpan) raises -> Optional[Row]:
        """Execute a SELECT via the statement cache and return the first row, if any.
        """
        var stmt = self.prepare_cached(sql)
        return stmt.step()

    def query_one(
        self, sql: StringSpan, params: List[SqlValue]
    ) raises -> Optional[Row]:
        """Execute a parameterized SELECT and return the first row, if any."""
        var stmt = self.prepare_cached(sql)
        stmt.bind_values_static(Span(params))
        return stmt.step()

    def query_scalar_int(self, sql: StringSpan) raises -> Optional[Int]:
        """Return column 0 of the first row as ``Int`` (``None`` if no row or NULL).
        """
        var stmt = self.prepare_cached(sql)
        if not stmt.step_row() or stmt.column_is_null(0):
            return None
        return stmt.column_int(0)

    def query_scalar_int(
        self, sql: StringSpan, params: List[SqlValue]
    ) raises -> Optional[Int]:
        """Parameterized ``query_scalar_int``."""
        var stmt = self.prepare_cached(sql)
        stmt.bind_values_static(Span(params))
        if not stmt.step_row() or stmt.column_is_null(0):
            return None
        return stmt.column_int(0)

    def query_scalar_float(self, sql: StringSpan) raises -> Optional[Float64]:
        """Return column 0 of the first row as ``Float64`` (``None`` if no row or NULL).
        """
        var stmt = self.prepare_cached(sql)
        if not stmt.step_row() or stmt.column_is_null(0):
            return None
        return stmt.column_float(0)

    def query_scalar_float(
        self, sql: StringSpan, params: List[SqlValue]
    ) raises -> Optional[Float64]:
        """Parameterized ``query_scalar_float``."""
        var stmt = self.prepare_cached(sql)
        stmt.bind_values_static(Span(params))
        if not stmt.step_row() or stmt.column_is_null(0):
            return None
        return stmt.column_float(0)

    def query_scalar_text(self, sql: StringSpan) raises -> Optional[String]:
        """Return column 0 of the first row as ``String`` (``None`` if no row or NULL).
        """
        var stmt = self.prepare_cached(sql)
        if not stmt.step_row() or stmt.column_is_null(0):
            return None
        return stmt.column_text(0)

    def query_scalar_text(
        self, sql: StringSpan, params: List[SqlValue]
    ) raises -> Optional[String]:
        """Parameterized ``query_scalar_text``."""
        var stmt = self.prepare_cached(sql)
        stmt.bind_values_static(Span(params))
        if not stmt.step_row() or stmt.column_is_null(0):
            return None
        return stmt.column_text(0)

    # -- transactions & savepoints -------------------------------------------

    def transaction(
        self, mode: TransactionMode = TransactionMode.Deferred
    ) raises -> Transaction:
        """Begin a transaction and return an RAII / context-manager guard.

        Supports both ``with db.transaction():`` and ``with db.transaction() as tx:``.
        """
        return Transaction(self._conn, mode)

    def savepoint(self, name: StringSpan) raises -> Savepoint:
        """Begin a nested ``SAVEPOINT`` and return a context-manager guard."""
        return Savepoint(self._conn, name)

    @always_inline
    def in_transaction(self) -> Bool:
        """Return ``True`` if a transaction is currently active on this connection.
        """
        return not self._conn[].ffi[].get_autocommit(self._conn[].handle)

    # -- connection inspection & PRAGMAs -------------------------------------

    @always_inline
    def last_insert_rowid(self) -> Int:
        """Rowid of the most recent successful ``INSERT`` on this connection."""
        return self._conn[].ffi[].last_insert_rowid(self._conn[].handle)

    @always_inline
    def changes(self) -> Int:
        """Number of rows modified by the most recent DML statement."""
        return self._conn[].ffi[].changes(self._conn[].handle)

    @always_inline
    def total_changes(self) -> Int:
        """Total rows modified since this connection was opened."""
        return self._conn[].ffi[].total_changes(self._conn[].handle)

    def last_error(self) -> String:
        """Return the most recent error message for this connection."""
        return self._conn[].ffi[].errmsg(self._conn[].handle)

    @always_inline
    def last_error_code(self) -> Int:
        """Return the most recent extended error code for this connection."""
        return self._conn[].ffi[].extended_errcode(self._conn[].handle)

    def sqlite_version(self) -> String:
        """Return the runtime SQLite C library version string (e.g. ``3.55.0``).
        """
        return self._conn[].ffi[].libversion()

    def enable_wal(self) raises -> String:
        """Switch the database to WAL journal mode and return the active mode.
        """
        var res = self.query_scalar_text("PRAGMA journal_mode=WAL")
        return res.value() if res else String("")

    def enable_foreign_keys(self, enabled: Bool = True) raises:
        """Enable or disable SQLite ``FOREIGN KEY`` constraint enforcement."""
        self.execute(
            "PRAGMA foreign_keys=ON" if enabled else "PRAGMA foreign_keys=OFF"
        )

    def set_busy_timeout(self, ms: Int) raises:
        """Update the lock-retry timeout in milliseconds."""
        var rc = Int(self._conn[].ffi[].busy_timeout(self._conn[].handle, ms))
        if rc != SQLITE_OK:
            raise sqlite_error(
                rc,
                "sqlite3_busy_timeout failed",
                self._conn[].ffi[].errmsg(self._conn[].handle),
                self._conn[].ffi[].extended_errcode(self._conn[].handle),
            )

    def pragma(self, statement: StringSpan) raises -> Optional[Row]:
        """Execute a ``PRAGMA`` statement and return its first result row, if any.
        """
        var sql = String("PRAGMA ") + String(statement)
        var stmt = self.prepare(sql)
        return stmt.step()

    @always_inline
    def interrupt(self):
        """Interrupt any currently running SQLite operation on this connection.
        """
        self._conn[].ffi[].interrupt(self._conn[].handle)

    # -- statement cache introspection ---------------------------------------

    @always_inline
    def cache_hits(self) -> Int:
        """Total hits served from this connection's LRU statement cache."""
        return self._conn[].cache.hits()

    @always_inline
    def cache_misses(self) -> Int:
        """Total misses (fresh prepares) in this connection's statement cache.
        """
        return self._conn[].cache.misses()

    @always_inline
    def cache_size(self) -> Int:
        """Number of idle compiled statements currently cached."""
        return self._conn[].cache.size()

    def clear_statement_cache(self):
        """Finalize and evict all idle statements in the cache."""
        self._conn[].cache.clear()

    # -- online backup & custom SQL functions --------------------------------

    def start_backup(
        self,
        dest: Database,
        dest_name: StringSpan = "main",
        src_name: StringSpan = "main",
    ) raises -> Backup:
        """Start an incremental online backup from ``self`` into ``dest``."""
        return Backup(dest._conn, self._conn, dest_name, src_name)

    def backup_to(self, dest: Database, pages_per_step: Int = -1) raises:
        """Copy this entire database online into ``dest``.

        Pass ``pages_per_step > 0`` to copy in incremental chunks; ``-1`` copies
        all pages in a single step.
        """
        var backup = self.start_backup(dest)
        while not backup.step(pages_per_step):
            pass
        backup.finish()

    def register_scalar_fn[
        func: ScalarUdfFn
    ](
        self,
        name: StringSpan,
        n_args: Int = -1,
        deterministic: Bool = True,
    ) raises:
        """Register a custom Mojo scalar SQL function callable from SQL queries.
        """
        register_scalar_udf[func](
            self._conn[].handle,
            self._conn[].ffi,
            name,
            n_args,
            deterministic,
        )
