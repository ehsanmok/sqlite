"""Low-level zero-copy FFI wrappers for the SQLite C library.

All sqlite3 handles (``sqlite3*``, ``sqlite3_stmt*``, ``sqlite3_backup*``,
``sqlite3_context*``, ``sqlite3_value*``) are stored as ``Int`` (64-bit
pointer address on all supported platforms).

Performance highlights in v0.3.0:

- **Zero heap allocation for out-pointers**: ``open`` and ``prepare_v2``/
  ``prepare_v3`` pass stack addresses directly via ``Pointer(to=...)``.
- **Stack null-termination fast path**: ``open`` and ``exec`` use a 512-byte
  stack ``Array`` with bulk ``unsafe_memcpy``, only allocating on the heap for
  SQL strings >= 512 bytes.
- **Zero-copy parameter binding**: ``bind_text`` and ``bind_blob`` accept
  ``StringSpan`` / ``Span[UInt8]`` without copying in Mojo, and
  ``bind_text_static`` / ``bind_blob_static`` pass ``SQLITE_STATIC`` when the
  caller guarantees lifetime across ``step()``.
- **O(1) text & bulk BLOB decoding**: ``column_text`` uses
  ``sqlite3_column_bytes`` (no ``strlen``, embedded NUL safe) and
  ``column_blob`` performs a single bulk ``Span`` copy.

The library is loaded at runtime via ``OwnedDLHandle`` with ``RTLD.NODELETE``
so Mojo's JIT never needs to resolve SQLite symbols at compile time.

Do not call ``Sqlite3FFI`` methods directly from user code -- use ``sqlite.db``.
"""

from std.benchmark import keep
from std.ffi import OwnedDLHandle, RTLD, CStringSpan, c_char, _get_global
from std.memory import Layout, Pointer, alloc, unsafe_memcpy
from std.os import getenv
from std.sys.info import CompilationTarget

from .error import (
    SQLITE_OK,
    SQLITE_MISUSE,
    SQLITE_ROW,
    SQLITE_DONE,
    SQLITE_OPEN_READONLY,
    SQLITE_OPEN_READWRITE,
    SQLITE_OPEN_CREATE,
    SQLITE_OPEN_URI,
    SQLITE_OPEN_MEMORY,
    SQLITE_OPEN_NOMUTEX,
    SQLITE_OPEN_FULLMUTEX,
    SQLITE_PREPARE_PERSISTENT,
    SQLITE_INTEGER,
    SQLITE_FLOAT,
    SQLITE_TEXT,
    SQLITE_BLOB,
    SQLITE_NULL,
    SQLITE_UTF8,
    SQLITE_DETERMINISTIC,
    sqlite_error,
)

# SQLite destructor sentinels for bind_text / bind_blob / result_text / result_blob.
comptime SQLITE_STATIC: Int = 0
comptime SQLITE_TRANSIENT: Int = -1

# Stack buffer threshold for null-terminated C strings passed to open / exec.
comptime _STACK_CSTR_CAP = 512


# -----------------------------------------------------------------------
# Internal helpers
# -----------------------------------------------------------------------


@always_inline
def _ptr_to_string(addr: Int) -> String:
    """Copy a null-terminated UTF-8 C string at ``addr`` into an owned ``String``.
    """
    if addr == 0:
        return String("")
    var p = Pointer[c_char, MutUntrackedOrigin](unsafe_from_address=addr)
    return String(StringSpan(unsafe_from_utf8=CStringSpan(unsafe_from_ptr=p)))


@always_inline
def _bytes_to_string(addr: Int, n: Int) -> String:
    """Copy ``n`` UTF-8 bytes at ``addr`` into an owned ``String`` (embedded NUL safe).
    """
    if addr == 0 or n <= 0:
        return String("")
    var p = Pointer[UInt8, MutUntrackedOrigin](unsafe_from_address=addr)
    return String(
        unsafe_from_utf8=Span[UInt8, MutUntrackedOrigin](unsafe_ptr=p, length=n)
    )


def _dl_sym[
    FT: TrivialRegisterPassable
](lib: OwnedDLHandle, name: String) raises -> FT:
    """Look up a C-ABI function symbol as a plain callable value."""
    var opt = lib.get_symbol[FT](name)
    if not opt:
        raise Error("sqlite: FFI symbol not found: " + name)
    var addr: Int = Int(opt.value())
    return Pointer(to=addr).unsafe_bitcast[FT]()[]


def _find_sqlite3_library() -> String:
    """Locate ``libsqlite3`` via ``$CONDA_PREFIX`` (pixi) or bare soname."""
    var prefix = getenv("CONDA_PREFIX", "")
    if prefix:
        comptime if CompilationTarget.is_linux():
            return prefix + "/lib/libsqlite3.so.0"
        else:
            return prefix + "/lib/libsqlite3.dylib"
    comptime if CompilationTarget.is_linux():
        return "libsqlite3.so.0"
    else:
        return "libsqlite3.dylib"


@always_inline
def _check(rc: Int32, msg: String) raises:
    """Raise a diagnostic error if ``rc != SQLITE_OK``."""
    if Int(rc) != SQLITE_OK:
        raise sqlite_error(Int(rc), msg)


# -----------------------------------------------------------------------
# Sqlite3FFI
# -----------------------------------------------------------------------


struct Sqlite3FFI(Copyable, Movable):
    """Runtime-loaded SQLite FFI: ``dlopen`` + ``dlsym`` for all C entry-points.

    Function pointers are plain addresses, so copying a ``Sqlite3FFI`` is a
    trivial struct copy with zero ``dlopen``/``dlsym`` work. ``Database``
    resolves symbols once and shares them with every ``Statement``,
    ``Transaction``, ``Savepoint``, ``Backup``, and ``StatementCache``.
    """

    # -- connection functions ------------------------------------------------
    var _fn_open: def(Int, Int, Int32, Int) thin abi("C") -> Int32
    var _fn_busy_timeout: def(Int, Int32) thin abi("C") -> Int32
    var _fn_close: def(Int) thin abi("C") -> Int32
    var _fn_errmsg: def(Int) thin abi("C") -> Int
    var _fn_errcode: def(Int) thin abi("C") -> Int32
    var _fn_extended_errcode: def(Int) thin abi("C") -> Int32
    var _fn_errstr: def(Int32) thin abi("C") -> Int
    var _fn_exec: def(Int, Int, Int, Int, Int) thin abi("C") -> Int32
    var _fn_changes: def(Int) thin abi("C") -> Int32
    var _fn_total_changes: def(Int) thin abi("C") -> Int32
    var _fn_last_insert_rowid: def(Int) thin abi("C") -> Int
    var _fn_get_autocommit: def(Int) thin abi("C") -> Int32
    var _fn_interrupt: def(Int) thin abi("C") -> None
    var _fn_libversion: def() thin abi("C") -> Int

    # -- prepared statement functions ----------------------------------------
    var _fn_prepare_v2: def(Int, Int, Int32, Int, Int) thin abi("C") -> Int32
    var _fn_prepare_v3: def(Int, Int, Int32, UInt32, Int, Int) thin abi(
        "C"
    ) -> Int32
    var _fn_step: def(Int) thin abi("C") -> Int32
    var _fn_reset: def(Int) thin abi("C") -> Int32
    var _fn_clear_bindings: def(Int) thin abi("C") -> Int32
    var _fn_finalize: def(Int) thin abi("C") -> Int32
    var _fn_stmt_readonly: def(Int) thin abi("C") -> Int32

    # -- parameter binding (1-based index) -----------------------------------
    var _fn_bind_int: def(Int, Int32, Int) thin abi("C") -> Int32
    var _fn_bind_double: def(Int, Int32, Float64) thin abi("C") -> Int32
    var _fn_bind_text: def(Int, Int32, Int, Int32, Int) thin abi("C") -> Int32
    var _fn_bind_null: def(Int, Int32) thin abi("C") -> Int32
    var _fn_bind_blob: def(Int, Int32, Int, Int32, Int) thin abi("C") -> Int32
    var _fn_bind_param_count: def(Int) thin abi("C") -> Int32
    var _fn_bind_param_index: def(Int, Int) thin abi("C") -> Int32
    var _fn_bind_param_name: def(Int, Int32) thin abi("C") -> Int

    # -- column reading (0-based index) --------------------------------------
    var _fn_col_count: def(Int) thin abi("C") -> Int32
    var _fn_col_type: def(Int, Int32) thin abi("C") -> Int32
    var _fn_col_name: def(Int, Int32) thin abi("C") -> Int
    var _fn_col_int64: def(Int, Int32) thin abi("C") -> Int
    var _fn_col_double: def(Int, Int32) thin abi("C") -> Float64
    var _fn_col_text: def(Int, Int32) thin abi("C") -> Int
    var _fn_col_blob: def(Int, Int32) thin abi("C") -> Int
    var _fn_col_bytes: def(Int, Int32) thin abi("C") -> Int32

    # -- online backup API ---------------------------------------------------
    var _fn_backup_init: def(Int, Int, Int, Int) thin abi("C") -> Int
    var _fn_backup_step: def(Int, Int32) thin abi("C") -> Int32
    var _fn_backup_finish: def(Int) thin abi("C") -> Int32
    var _fn_backup_remaining: def(Int) thin abi("C") -> Int32
    var _fn_backup_pagecount: def(Int) thin abi("C") -> Int32

    # -- custom SQL function (UDF) API ---------------------------------------
    var _fn_create_function_v2: def(
        Int, Int, Int32, Int32, Int, Int, Int, Int, Int
    ) thin abi("C") -> Int32
    var _fn_user_data: def(Int) thin abi("C") -> Int
    var _fn_val_type: def(Int) thin abi("C") -> Int32
    var _fn_val_int64: def(Int) thin abi("C") -> Int
    var _fn_val_double: def(Int) thin abi("C") -> Float64
    var _fn_val_text: def(Int) thin abi("C") -> Int
    var _fn_val_blob: def(Int) thin abi("C") -> Int
    var _fn_val_bytes: def(Int) thin abi("C") -> Int32
    var _fn_res_int64: def(Int, Int) thin abi("C") -> None
    var _fn_res_double: def(Int, Float64) thin abi("C") -> None
    var _fn_res_text: def(Int, Int, Int32, Int) thin abi("C") -> None
    var _fn_res_blob: def(Int, Int, Int32, Int) thin abi("C") -> None
    var _fn_res_null: def(Int) thin abi("C") -> None
    var _fn_res_error: def(Int, Int, Int32) thin abi("C") -> None

    def __init__(out self, lib_path: String = "") raises:
        """Load ``libsqlite3`` and resolve all SQLite C entry points."""
        var path = lib_path if lib_path else _find_sqlite3_library()
        var lib = OwnedDLHandle(path, RTLD.NOW | RTLD.GLOBAL | RTLD.NODELETE)

        # Connection
        self._fn_open = _dl_sym[
            def(Int, Int, Int32, Int) thin abi("C") -> Int32
        ](lib, "sqlite3_open_v2")
        self._fn_busy_timeout = _dl_sym[def(Int, Int32) thin abi("C") -> Int32](
            lib, "sqlite3_busy_timeout"
        )
        self._fn_close = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_close_v2"
        )
        self._fn_errmsg = _dl_sym[def(Int) thin abi("C") -> Int](
            lib, "sqlite3_errmsg"
        )
        self._fn_errcode = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_errcode"
        )
        self._fn_extended_errcode = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_extended_errcode"
        )
        self._fn_errstr = _dl_sym[def(Int32) thin abi("C") -> Int](
            lib, "sqlite3_errstr"
        )
        self._fn_exec = _dl_sym[
            def(Int, Int, Int, Int, Int) thin abi("C") -> Int32
        ](lib, "sqlite3_exec")
        self._fn_changes = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_changes"
        )
        self._fn_total_changes = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_total_changes"
        )
        self._fn_last_insert_rowid = _dl_sym[def(Int) thin abi("C") -> Int](
            lib, "sqlite3_last_insert_rowid"
        )
        self._fn_get_autocommit = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_get_autocommit"
        )
        self._fn_interrupt = _dl_sym[def(Int) thin abi("C") -> None](
            lib, "sqlite3_interrupt"
        )
        self._fn_libversion = _dl_sym[def() thin abi("C") -> Int](
            lib, "sqlite3_libversion"
        )

        # Prepared statements
        self._fn_prepare_v2 = _dl_sym[
            def(Int, Int, Int32, Int, Int) thin abi("C") -> Int32
        ](lib, "sqlite3_prepare_v2")
        self._fn_prepare_v3 = _dl_sym[
            def(Int, Int, Int32, UInt32, Int, Int) thin abi("C") -> Int32
        ](lib, "sqlite3_prepare_v3")
        self._fn_step = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_step"
        )
        self._fn_reset = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_reset"
        )
        self._fn_clear_bindings = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_clear_bindings"
        )
        self._fn_finalize = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_finalize"
        )
        self._fn_stmt_readonly = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_stmt_readonly"
        )

        # Parameter binding
        self._fn_bind_int = _dl_sym[
            def(Int, Int32, Int) thin abi("C") -> Int32
        ](lib, "sqlite3_bind_int64")
        self._fn_bind_double = _dl_sym[
            def(Int, Int32, Float64) thin abi("C") -> Int32
        ](lib, "sqlite3_bind_double")
        self._fn_bind_text = _dl_sym[
            def(Int, Int32, Int, Int32, Int) thin abi("C") -> Int32
        ](lib, "sqlite3_bind_text")
        self._fn_bind_null = _dl_sym[def(Int, Int32) thin abi("C") -> Int32](
            lib, "sqlite3_bind_null"
        )
        self._fn_bind_blob = _dl_sym[
            def(Int, Int32, Int, Int32, Int) thin abi("C") -> Int32
        ](lib, "sqlite3_bind_blob")
        self._fn_bind_param_count = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_bind_parameter_count"
        )
        self._fn_bind_param_index = _dl_sym[
            def(Int, Int) thin abi("C") -> Int32
        ](lib, "sqlite3_bind_parameter_index")
        self._fn_bind_param_name = _dl_sym[
            def(Int, Int32) thin abi("C") -> Int
        ](lib, "sqlite3_bind_parameter_name")

        # Column reading
        self._fn_col_count = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_column_count"
        )
        self._fn_col_type = _dl_sym[def(Int, Int32) thin abi("C") -> Int32](
            lib, "sqlite3_column_type"
        )
        self._fn_col_name = _dl_sym[def(Int, Int32) thin abi("C") -> Int](
            lib, "sqlite3_column_name"
        )
        self._fn_col_int64 = _dl_sym[def(Int, Int32) thin abi("C") -> Int](
            lib, "sqlite3_column_int64"
        )
        self._fn_col_double = _dl_sym[def(Int, Int32) thin abi("C") -> Float64](
            lib, "sqlite3_column_double"
        )
        self._fn_col_text = _dl_sym[def(Int, Int32) thin abi("C") -> Int](
            lib, "sqlite3_column_text"
        )
        self._fn_col_blob = _dl_sym[def(Int, Int32) thin abi("C") -> Int](
            lib, "sqlite3_column_blob"
        )
        self._fn_col_bytes = _dl_sym[def(Int, Int32) thin abi("C") -> Int32](
            lib, "sqlite3_column_bytes"
        )

        # Online backup
        self._fn_backup_init = _dl_sym[
            def(Int, Int, Int, Int) thin abi("C") -> Int
        ](lib, "sqlite3_backup_init")
        self._fn_backup_step = _dl_sym[def(Int, Int32) thin abi("C") -> Int32](
            lib, "sqlite3_backup_step"
        )
        self._fn_backup_finish = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_backup_finish"
        )
        self._fn_backup_remaining = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_backup_remaining"
        )
        self._fn_backup_pagecount = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_backup_pagecount"
        )

        # Custom SQL functions (UDFs)
        self._fn_create_function_v2 = _dl_sym[
            def(
                Int, Int, Int32, Int32, Int, Int, Int, Int, Int
            ) thin abi("C") -> Int32
        ](lib, "sqlite3_create_function_v2")
        self._fn_user_data = _dl_sym[def(Int) thin abi("C") -> Int](
            lib, "sqlite3_user_data"
        )
        self._fn_val_type = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_value_type"
        )
        self._fn_val_int64 = _dl_sym[def(Int) thin abi("C") -> Int](
            lib, "sqlite3_value_int64"
        )
        self._fn_val_double = _dl_sym[def(Int) thin abi("C") -> Float64](
            lib, "sqlite3_value_double"
        )
        self._fn_val_text = _dl_sym[def(Int) thin abi("C") -> Int](
            lib, "sqlite3_value_text"
        )
        self._fn_val_blob = _dl_sym[def(Int) thin abi("C") -> Int](
            lib, "sqlite3_value_blob"
        )
        self._fn_val_bytes = _dl_sym[def(Int) thin abi("C") -> Int32](
            lib, "sqlite3_value_bytes"
        )
        self._fn_res_int64 = _dl_sym[def(Int, Int) thin abi("C") -> None](
            lib, "sqlite3_result_int64"
        )
        self._fn_res_double = _dl_sym[def(Int, Float64) thin abi("C") -> None](
            lib, "sqlite3_result_double"
        )
        self._fn_res_text = _dl_sym[
            def(Int, Int, Int32, Int) thin abi("C") -> None
        ](lib, "sqlite3_result_text")
        self._fn_res_blob = _dl_sym[
            def(Int, Int, Int32, Int) thin abi("C") -> None
        ](lib, "sqlite3_result_blob")
        self._fn_res_null = _dl_sym[def(Int) thin abi("C") -> None](
            lib, "sqlite3_result_null"
        )
        self._fn_res_error = _dl_sym[
            def(Int, Int, Int32) thin abi("C") -> None
        ](lib, "sqlite3_result_error")

    # -- connection ----------------------------------------------------------

    def open(
        self,
        filename: String,
        flags: Int = SQLITE_OPEN_READWRITE
        | SQLITE_OPEN_CREATE
        | SQLITE_OPEN_NOMUTEX,
        busy_timeout_ms: Int = 0,
    ) raises -> Int:
        """Open a SQLite database with ``sqlite3_open_v2``."""
        var n = filename.byte_length()
        var src = filename.unsafe_ptr()
        var db_handle: Int = 0
        var rc: Int32
        if n < _STACK_CSTR_CAP:
            var stack_buf = Array[UInt8, _STACK_CSTR_CAP](uninitialized=True)
            if n > 0:
                unsafe_memcpy(dest=stack_buf.unsafe_ptr(), src=src, count=n)
            stack_buf[n] = 0
            rc = self._fn_open(
                Int(stack_buf.unsafe_ptr()),
                Int(Pointer(to=db_handle)),
                Int32(flags),
                0,
            )
            keep(stack_buf)
            keep(db_handle)
        else:
            var buf = List[UInt8](unsafe_uninit_length=n + 1)
            unsafe_memcpy(dest=buf.unsafe_ptr(), src=src, count=n)
            buf[n] = 0
            rc = self._fn_open(
                Int(buf.unsafe_ptr()),
                Int(Pointer(to=db_handle)),
                Int32(flags),
                0,
            )
            keep(buf)
            keep(db_handle)
        if Int(rc) != SQLITE_OK:
            var msg = self.errmsg(db_handle)
            var ext = self.extended_errcode(
                db_handle
            ) if db_handle != 0 else Int(rc)
            if db_handle != 0:
                _ = self._fn_close(db_handle)
            raise sqlite_error(
                Int(rc),
                "sqlite3_open_v2('" + filename + "') failed",
                msg,
                ext,
            )
        if busy_timeout_ms > 0:
            _ = self._fn_busy_timeout(db_handle, Int32(busy_timeout_ms))
        return db_handle

    @always_inline
    def close(self, db: Int) -> Int32:
        """Close the database connection via ``sqlite3_close_v2``."""
        if db == 0:
            return Int32(SQLITE_OK)
        return self._fn_close(db)

    @always_inline
    def busy_timeout(self, db: Int, ms: Int) -> Int32:
        """Set the busy timeout in milliseconds on ``db``."""
        return self._fn_busy_timeout(db, Int32(ms))

    def errmsg(self, db: Int) -> String:
        """Return the most recent error message for ``db``."""
        if db == 0:
            return String("")
        return _ptr_to_string(self._fn_errmsg(db))

    @always_inline
    def errcode(self, db: Int) -> Int:
        """Return the primary error code for ``db``."""
        if db == 0:
            return SQLITE_OK
        return Int(self._fn_errcode(db))

    @always_inline
    def extended_errcode(self, db: Int) -> Int:
        """Return the extended error code for ``db``."""
        if db == 0:
            return SQLITE_OK
        return Int(self._fn_extended_errcode(db))

    def errstr(self, rc: Int) -> String:
        """Return SQLite's English description of result code ``rc``."""
        return _ptr_to_string(self._fn_errstr(Int32(rc)))

    @always_inline
    def changes(self, db: Int) -> Int:
        """Rows modified by the most recent DML statement on ``db``."""
        return Int(self._fn_changes(db))

    @always_inline
    def total_changes(self, db: Int) -> Int:
        """Total rows modified since ``db`` was opened."""
        return Int(self._fn_total_changes(db))

    @always_inline
    def last_insert_rowid(self, db: Int) -> Int:
        """Rowid of the most recent successful ``INSERT`` on ``db``."""
        return self._fn_last_insert_rowid(db)

    @always_inline
    def get_autocommit(self, db: Int) -> Bool:
        """True if ``db`` is in autocommit mode (no active transaction)."""
        return self._fn_get_autocommit(db) != 0

    @always_inline
    def interrupt(self, db: Int):
        """Interrupt any pending long-running operation on ``db``."""
        self._fn_interrupt(db)

    def libversion(self) -> String:
        """Return the runtime SQLite library version string."""
        return _ptr_to_string(self._fn_libversion())

    def exec(self, db: Int, sql: StringSpan) raises:
        """Execute one or more semicolon-separated SQL statements with no rows.
        """
        var bytes = sql.as_bytes()
        var n = len(bytes)
        var src = bytes.unsafe_ptr()
        var rc: Int32
        if n < _STACK_CSTR_CAP:
            var stack_buf = Array[UInt8, _STACK_CSTR_CAP](uninitialized=True)
            if n > 0:
                unsafe_memcpy(dest=stack_buf.unsafe_ptr(), src=src, count=n)
            stack_buf[n] = 0
            rc = self._fn_exec(db, Int(stack_buf.unsafe_ptr()), 0, 0, 0)
            keep(stack_buf)
        else:
            var buf = List[UInt8](unsafe_uninit_length=n + 1)
            unsafe_memcpy(dest=buf.unsafe_ptr(), src=src, count=n)
            buf[n] = 0
            rc = self._fn_exec(db, Int(buf.unsafe_ptr()), 0, 0, 0)
            keep(buf)
        if Int(rc) != SQLITE_OK:
            raise sqlite_error(
                Int(rc),
                "sqlite3_exec failed",
                self.errmsg(db),
                self.extended_errcode(db),
                String(sql),
            )

    # -- prepared statements -------------------------------------------------

    def prepare_v2(self, db: Int, sql: StringSpan) raises -> Int:
        """Compile SQL text into a prepared statement via ``sqlite3_prepare_v2``.
        """
        var bytes = sql.as_bytes()
        var stmt_handle: Int = 0
        var rc = self._fn_prepare_v2(
            db,
            Int(bytes.unsafe_ptr()),
            Int32(len(bytes)),
            Int(Pointer(to=stmt_handle)),
            0,
        )
        keep(stmt_handle)
        if Int(rc) != SQLITE_OK:
            raise sqlite_error(
                Int(rc),
                "sqlite3_prepare_v2 failed",
                self.errmsg(db),
                self.extended_errcode(db),
                String(sql),
            )
        if stmt_handle == 0:
            raise sqlite_error(
                SQLITE_MISUSE,
                (
                    "sqlite3_prepare_v2: empty or comment-only SQL contains no"
                    " executable statement"
                ),
                "",
                SQLITE_MISUSE,
                String(sql),
            )
        return stmt_handle

    def prepare_v3(
        self, db: Int, sql: StringSpan, prep_flags: UInt32 = 0
    ) raises -> Int:
        """Compile SQL text with ``sqlite3_prepare_v3`` (e.g. ``SQLITE_PREPARE_PERSISTENT``).
        """
        var bytes = sql.as_bytes()
        var stmt_handle: Int = 0
        var rc = self._fn_prepare_v3(
            db,
            Int(bytes.unsafe_ptr()),
            Int32(len(bytes)),
            prep_flags,
            Int(Pointer(to=stmt_handle)),
            0,
        )
        keep(stmt_handle)
        if Int(rc) != SQLITE_OK:
            raise sqlite_error(
                Int(rc),
                "sqlite3_prepare_v3 failed",
                self.errmsg(db),
                self.extended_errcode(db),
                String(sql),
            )
        if stmt_handle == 0:
            raise sqlite_error(
                SQLITE_MISUSE,
                (
                    "sqlite3_prepare_v3: empty or comment-only SQL contains no"
                    " executable statement"
                ),
                "",
                SQLITE_MISUSE,
                String(sql),
            )
        return stmt_handle

    @always_inline
    def step(self, stmt: Int) -> Int32:
        """Advance a prepared statement by one step."""
        return self._fn_step(stmt)

    @always_inline
    def reset(self, stmt: Int) -> Int32:
        """Reset a prepared statement for re-execution."""
        return self._fn_reset(stmt)

    @always_inline
    def clear_bindings(self, stmt: Int) -> Int32:
        """Reset every bound parameter of a statement to NULL."""
        return self._fn_clear_bindings(stmt)

    @always_inline
    def finalize(self, stmt: Int):
        """Destroy a prepared statement and free its resources."""
        if stmt != 0:
            _ = self._fn_finalize(stmt)

    @always_inline
    def stmt_readonly(self, stmt: Int) -> Bool:
        """Return True if ``stmt`` makes no direct changes to the database file.
        """
        return self._fn_stmt_readonly(stmt) != 0

    # -- parameter binding ---------------------------------------------------

    @always_inline
    def bind_int(self, stmt: Int, idx: Int, val: Int) raises:
        """Bind an integer to 1-based parameter ``idx``."""
        var rc = self._fn_bind_int(stmt, Int32(idx), val)
        if Int(rc) != SQLITE_OK:
            _check(rc, "sqlite3_bind_int64 (idx=" + String(idx) + ") failed")

    @always_inline
    def bind_double(self, stmt: Int, idx: Int, val: Float64) raises:
        """Bind a ``Float64`` to 1-based parameter ``idx``."""
        var rc = self._fn_bind_double(stmt, Int32(idx), val)
        if Int(rc) != SQLITE_OK:
            _check(rc, "sqlite3_bind_double (idx=" + String(idx) + ") failed")

    @always_inline
    def bind_text(self, stmt: Int, idx: Int, val: StringSpan) raises:
        """Bind UTF-8 text to parameter ``idx`` (``SQLITE_TRANSIENT``, zero Mojo copy).
        """
        var bytes = val.as_bytes()
        var ptr = Int(bytes.unsafe_ptr())
        if len(bytes) == 0 and ptr == 0:
            ptr = 1
        var rc = self._fn_bind_text(
            stmt,
            Int32(idx),
            ptr,
            Int32(len(bytes)),
            SQLITE_TRANSIENT,
        )
        if Int(rc) != SQLITE_OK:
            _check(rc, "sqlite3_bind_text (idx=" + String(idx) + ") failed")

    @always_inline
    def bind_text_static(self, stmt: Int, idx: Int, val: StringSpan) raises:
        """Bind UTF-8 text using ``SQLITE_STATIC`` (zero copy on both sides).

        Caller must keep the backing bytes alive until ``step()`` completes and
        bindings are cleared or replaced.
        """
        var bytes = val.as_bytes()
        var ptr = Int(bytes.unsafe_ptr())
        if len(bytes) == 0 and ptr == 0:
            ptr = 1
        var rc = self._fn_bind_text(
            stmt,
            Int32(idx),
            ptr,
            Int32(len(bytes)),
            SQLITE_STATIC,
        )
        if Int(rc) != SQLITE_OK:
            _check(rc, "sqlite3_bind_text (idx=" + String(idx) + ") failed")

    @always_inline
    def bind_blob[
        origin: Origin
    ](self, stmt: Int, idx: Int, val: Span[UInt8, origin]) raises:
        """Bind a BLOB span to parameter ``idx`` (``SQLITE_TRANSIENT``, zero Mojo copy).
        """
        var ptr = Int(val.unsafe_ptr())
        if len(val) == 0 and ptr == 0:
            ptr = 1
        var rc = self._fn_bind_blob(
            stmt,
            Int32(idx),
            ptr,
            Int32(len(val)),
            SQLITE_TRANSIENT,
        )
        if Int(rc) != SQLITE_OK:
            _check(rc, "sqlite3_bind_blob (idx=" + String(idx) + ") failed")

    @always_inline
    def bind_blob_static[
        origin: Origin
    ](self, stmt: Int, idx: Int, val: Span[UInt8, origin]) raises:
        """Bind a BLOB span using ``SQLITE_STATIC`` (zero copy on both sides).
        """
        var ptr = Int(val.unsafe_ptr())
        if len(val) == 0 and ptr == 0:
            ptr = 1
        var rc = self._fn_bind_blob(
            stmt,
            Int32(idx),
            ptr,
            Int32(len(val)),
            SQLITE_STATIC,
        )
        if Int(rc) != SQLITE_OK:
            _check(rc, "sqlite3_bind_blob (idx=" + String(idx) + ") failed")

    @always_inline
    def bind_null(self, stmt: Int, idx: Int):
        """Bind SQL NULL to 1-based parameter ``idx``."""
        _ = self._fn_bind_null(stmt, Int32(idx))

    @always_inline
    def bind_parameter_count(self, stmt: Int) -> Int:
        """Return the index of the largest SQL parameter in ``stmt``."""
        return Int(self._fn_bind_param_count(stmt))

    def bind_parameter_index(self, stmt: Int, name: StringSpan) -> Int:
        """Return the 1-based index for named parameter ``name`` (or 0 if absent).
        """
        var bytes = name.as_bytes()
        var n = len(bytes)
        var src = bytes.unsafe_ptr()
        if n < _STACK_CSTR_CAP:
            var stack_buf = Array[UInt8, _STACK_CSTR_CAP](uninitialized=True)
            if n > 0:
                unsafe_memcpy(dest=stack_buf.unsafe_ptr(), src=src, count=n)
            stack_buf[n] = 0
            var idx = Int(
                self._fn_bind_param_index(stmt, Int(stack_buf.unsafe_ptr()))
            )
            keep(stack_buf)
            return idx
        var buf = List[UInt8](unsafe_uninit_length=n + 1)
        unsafe_memcpy(dest=buf.unsafe_ptr(), src=src, count=n)
        buf[n] = 0
        var idx = Int(self._fn_bind_param_index(stmt, Int(buf.unsafe_ptr())))
        keep(buf)
        return idx

    def bind_parameter_name(self, stmt: Int, idx: Int) -> String:
        """Return the name of 1-based parameter ``idx`` (empty for unnamed ``?``).
        """
        return _ptr_to_string(self._fn_bind_param_name(stmt, Int32(idx)))

    # -- column reading ------------------------------------------------------

    @always_inline
    def column_count(self, stmt: Int) -> Int:
        """Return the number of columns in the current result row."""
        return Int(self._fn_col_count(stmt))

    @always_inline
    def column_type(self, stmt: Int, col: Int) -> Int:
        """Return the SQLite type code of 0-based column ``col``."""
        return Int(self._fn_col_type(stmt, Int32(col)))

    def column_name(self, stmt: Int, col: Int) -> String:
        """Return the column name of 0-based column ``col``."""
        return _ptr_to_string(self._fn_col_name(stmt, Int32(col)))

    @always_inline
    def column_int(self, stmt: Int, col: Int) -> Int:
        """Read a 64-bit integer from 0-based column ``col``."""
        return self._fn_col_int64(stmt, Int32(col))

    @always_inline
    def column_double(self, stmt: Int, col: Int) -> Float64:
        """Read a ``Float64`` from 0-based column ``col``."""
        return self._fn_col_double(stmt, Int32(col))

    @always_inline
    def column_text(self, stmt: Int, col: Int) -> String:
        """Read UTF-8 text from 0-based column ``col`` using exact byte length.

        Calls ``sqlite3_column_text`` followed by ``sqlite3_column_bytes``
        (SQLite's documented order), eliminating ``strlen`` and preserving
        embedded NUL bytes.
        """
        var addr = self._fn_col_text(stmt, Int32(col))
        if addr == 0:
            return String("")
        var n = Int(self._fn_col_bytes(stmt, Int32(col)))
        return _bytes_to_string(addr, n)

    @always_inline
    def column_text_addr(self, stmt: Int, col: Int) -> Int:
        """Raw address of UTF-8 text of column ``col`` (0 for SQL NULL)."""
        return self._fn_col_text(stmt, Int32(col))

    @always_inline
    def column_text_len(self, stmt: Int, col: Int) -> Int:
        """Byte length of column ``col`` (call after ``column_text_addr``)."""
        return Int(self._fn_col_bytes(stmt, Int32(col)))

    @always_inline
    def column_text_span(
        self, stmt: Int, col: Int
    ) -> Span[UInt8, MutUntrackedOrigin]:
        """Borrowed UTF-8 byte span for column ``col`` (valid until next step/reset).
        """
        var addr = self._fn_col_text(stmt, Int32(col))
        var n = Int(self._fn_col_bytes(stmt, Int32(col)))
        if addr == 0 or n <= 0:
            return Span[UInt8, MutUntrackedOrigin](
                unsafe_ptr=Pointer[UInt8, MutUntrackedOrigin](
                    unsafe_from_address=1
                ),
                length=0,
            )
        var p = Pointer[UInt8, MutUntrackedOrigin](unsafe_from_address=addr)
        return Span[UInt8, MutUntrackedOrigin](unsafe_ptr=p, length=n)

    @always_inline
    def column_blob_span(
        self, stmt: Int, col: Int
    ) -> Span[UInt8, MutUntrackedOrigin]:
        """Borrowed BLOB byte span for column ``col`` (valid until next step/reset).
        """
        var addr = self._fn_col_blob(stmt, Int32(col))
        var n = Int(self._fn_col_bytes(stmt, Int32(col)))
        if addr == 0 or n <= 0:
            return Span[UInt8, MutUntrackedOrigin](
                unsafe_ptr=Pointer[UInt8, MutUntrackedOrigin](
                    unsafe_from_address=1
                ),
                length=0,
            )
        var p = Pointer[UInt8, MutUntrackedOrigin](unsafe_from_address=addr)
        return Span[UInt8, MutUntrackedOrigin](unsafe_ptr=p, length=n)

    def column_blob(self, stmt: Int, col: Int) -> List[UInt8]:
        """Read a BLOB column value via a single bulk copy."""
        var addr = self._fn_col_blob(stmt, Int32(col))
        var n = Int(self._fn_col_bytes(stmt, Int32(col)))
        var out = List[UInt8](capacity=n)
        if addr == 0 or n <= 0:
            return out^
        var p = Pointer[UInt8, MutUntrackedOrigin](unsafe_from_address=addr)
        out.extend(Span[UInt8, MutUntrackedOrigin](unsafe_ptr=p, length=n))
        return out^

    # -- online backup API ---------------------------------------------------

    def backup_init(
        self,
        dest_db: Int,
        dest_name: StringSpan,
        src_db: Int,
        src_name: StringSpan,
    ) raises -> Int:
        """Initialize a ``sqlite3_backup`` handle."""
        var dn = dest_name.as_bytes()
        var sn = src_name.as_bytes()
        var d_buf = List[UInt8](unsafe_uninit_length=len(dn) + 1)
        if len(dn) > 0:
            unsafe_memcpy(
                dest=d_buf.unsafe_ptr(), src=dn.unsafe_ptr(), count=len(dn)
            )
        d_buf[len(dn)] = 0
        var s_buf = List[UInt8](unsafe_uninit_length=len(sn) + 1)
        if len(sn) > 0:
            unsafe_memcpy(
                dest=s_buf.unsafe_ptr(), src=sn.unsafe_ptr(), count=len(sn)
            )
        s_buf[len(sn)] = 0
        var handle = self._fn_backup_init(
            dest_db,
            Int(d_buf.unsafe_ptr()),
            src_db,
            Int(s_buf.unsafe_ptr()),
        )
        keep(d_buf)
        keep(s_buf)
        if handle == 0:
            raise sqlite_error(
                self.errcode(dest_db),
                "sqlite3_backup_init failed",
                self.errmsg(dest_db),
                self.extended_errcode(dest_db),
            )
        return handle

    @always_inline
    def backup_step(self, backup: Int, pages: Int) -> Int32:
        """Copy up to ``pages`` pages (or all remaining pages when ``pages < 0``).
        """
        return self._fn_backup_step(backup, Int32(pages))

    @always_inline
    def backup_finish(self, backup: Int) -> Int32:
        """Release the ``sqlite3_backup`` handle and return the final status."""
        if backup == 0:
            return Int32(SQLITE_OK)
        return self._fn_backup_finish(backup)

    @always_inline
    def backup_remaining(self, backup: Int) -> Int:
        """Return pages still remaining to be backed up."""
        return Int(self._fn_backup_remaining(backup))

    @always_inline
    def backup_pagecount(self, backup: Int) -> Int:
        """Return total pages in the source database."""
        return Int(self._fn_backup_pagecount(backup))

    # -- custom SQL functions (UDF) ------------------------------------------

    def create_scalar_function(
        self,
        db: Int,
        name: StringSpan,
        n_args: Int,
        text_rep: Int,
        app_data: Int,
        x_func: Int,
    ) raises:
        """Register a scalar SQL function via ``sqlite3_create_function_v2``."""
        var bytes = name.as_bytes()
        var n = len(bytes)
        var buf = List[UInt8](unsafe_uninit_length=n + 1)
        if n > 0:
            unsafe_memcpy(
                dest=buf.unsafe_ptr(), src=bytes.unsafe_ptr(), count=n
            )
        buf[n] = 0
        var rc = self._fn_create_function_v2(
            db,
            Int(buf.unsafe_ptr()),
            Int32(n_args),
            Int32(text_rep),
            app_data,
            x_func,
            0,
            0,
            0,
        )
        keep(buf)
        if Int(rc) != SQLITE_OK:
            raise sqlite_error(
                Int(rc),
                "sqlite3_create_function_v2('" + String(name) + "') failed",
                self.errmsg(db),
                self.extended_errcode(db),
            )

    @always_inline
    def user_data(self, ctx: Int) -> Int:
        """Return the ``pApp`` pointer stored with a custom SQL function."""
        return self._fn_user_data(ctx)

    @always_inline
    def value_type(self, val: Int) -> Int:
        """Return the SQLite type code of a ``sqlite3_value*``."""
        return Int(self._fn_val_type(val))

    @always_inline
    def value_int(self, val: Int) -> Int:
        """Read an ``Int`` from a ``sqlite3_value*``."""
        return self._fn_val_int64(val)

    @always_inline
    def value_double(self, val: Int) -> Float64:
        """Read a ``Float64`` from a ``sqlite3_value*``."""
        return self._fn_val_double(val)

    @always_inline
    def value_text(self, val: Int) -> String:
        """Read UTF-8 text from a ``sqlite3_value*``."""
        var addr = self._fn_val_text(val)
        if addr == 0:
            return String("")
        var n = Int(self._fn_val_bytes(val))
        return _bytes_to_string(addr, n)

    def value_blob(self, val: Int) -> List[UInt8]:
        """Read BLOB bytes from a ``sqlite3_value*``."""
        var addr = self._fn_val_blob(val)
        var n = Int(self._fn_val_bytes(val))
        var out = List[UInt8](capacity=n)
        if addr == 0 or n <= 0:
            return out^
        var p = Pointer[UInt8, MutUntrackedOrigin](unsafe_from_address=addr)
        out.extend(Span[UInt8, MutUntrackedOrigin](unsafe_ptr=p, length=n))
        return out^

    @always_inline
    def result_int(self, ctx: Int, val: Int):
        """Set an integer return value on a ``sqlite3_context*``."""
        self._fn_res_int64(ctx, val)

    @always_inline
    def result_double(self, ctx: Int, val: Float64):
        """Set a ``Float64`` return value on a ``sqlite3_context*``."""
        self._fn_res_double(ctx, val)

    @always_inline
    def result_text(self, ctx: Int, val: StringSpan):
        """Set a UTF-8 text return value on a ``sqlite3_context*``."""
        var bytes = val.as_bytes()
        var ptr = Int(bytes.unsafe_ptr())
        if len(bytes) == 0 and ptr == 0:
            ptr = 1
        self._fn_res_text(ctx, ptr, Int32(len(bytes)), SQLITE_TRANSIENT)

    @always_inline
    def result_blob[origin: Origin](self, ctx: Int, val: Span[UInt8, origin]):
        """Set a BLOB return value on a ``sqlite3_context*``."""
        var ptr = Int(val.unsafe_ptr())
        if len(val) == 0 and ptr == 0:
            ptr = 1
        self._fn_res_blob(ctx, ptr, Int32(len(val)), SQLITE_TRANSIENT)

    @always_inline
    def result_null(self, ctx: Int):
        """Set SQL NULL as the return value on a ``sqlite3_context*``."""
        self._fn_res_null(ctx)

    @always_inline
    def result_error(self, ctx: Int, msg: StringSpan):
        """Signal an error from a custom SQL function."""
        var bytes = msg.as_bytes()
        self._fn_res_error(ctx, Int(bytes.unsafe_ptr()), Int32(len(bytes)))

    @staticmethod
    def shared_ptr() raises -> Pointer[Sqlite3FFI, ImmUntrackedOrigin]:
        """Return an 8-byte pointer to the process-wide cached ``Sqlite3FFI``.

        Resolves ``libsqlite3`` and all C function pointers once per process
        via ``_get_global`` and avoids copying the 368-byte function table into
        individual statements, connections, or transactions.
        """
        var p = _get_global[
            "sqlite3_ffi_shared_v030",
            _sqlite_ffi_global_init,
            _sqlite_ffi_global_noop,
        ]()
        if not p:
            raise Error("sqlite: failed to initialize shared libsqlite3 FFI")
        return Pointer[Sqlite3FFI, ImmUntrackedOrigin](
            unsafe_from_address=Int(p.value())
        )

    @staticmethod
    def shared() raises -> Sqlite3FFI:
        """Return a copy of the process-wide cached ``Sqlite3FFI`` table."""
        return Sqlite3FFI.shared_ptr()[].copy()


def _sqlite_ffi_global_init() -> (
    Optional[Pointer[NoneType, UntrackedOrigin[mut=True]]]
):
    try:
        var ffi = Sqlite3FFI()
        var cell = alloc(Layout[Sqlite3FFI](length=1)).unsafe_leak()
        cell.unsafe_write(ffi^)
        return Pointer[NoneType, UntrackedOrigin[mut=True]](
            unsafe_from_address=Int(cell)
        )
    except:
        return None


def _sqlite_ffi_global_noop(
    p: Optional[Pointer[NoneType, UntrackedOrigin[mut=True]]]
):
    pass
