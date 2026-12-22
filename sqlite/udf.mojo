"""Custom scalar SQL functions (UDFs) via ``sqlite3_create_function_v2``.

Allows registering pure-Mojo functions callable directly from SQL expressions
with full type safety and exception translation:

```mojo
def double_int(args: UdfArgs, result: UdfResult) raises:
    if args.is_null(0):
        result.set_null()
    else:
        result.set_int(args.int_arg(0) * 2)

db.register_scalar_fn[double_int]("double_int", n_args=1)
var v = db.query_scalar_int("SELECT double_int(21)")  # Some(42)
```

Any Mojo ``Error`` raised inside the callback is caught at the C ABI boundary
and forwarded cleanly to SQLite via ``sqlite3_result_error``.
"""

from std.memory import Pointer

from .error import (
    ColumnType,
    SQLITE_UTF8,
    SQLITE_DETERMINISTIC,
    SQLITE_INTEGER,
    SQLITE_FLOAT,
    SQLITE_TEXT,
    SQLITE_BLOB,
    SQLITE_NULL,
)
from .ffi import Sqlite3FFI
from .value import SqlValue


struct UdfArgs(Copyable, Movable, Sized):
    """Typed read-only view over the SQL arguments passed to a scalar UDF."""

    var _argc: Int
    var _argv: Int  # sqlite3_value** as Int
    var _ffi: Pointer[Sqlite3FFI, ImmUntrackedOrigin]

    def __init__(
        out self,
        argc: Int,
        argv: Int,
        ffi: Pointer[Sqlite3FFI, ImmUntrackedOrigin],
    ):
        self._argc = argc
        self._argv = argv
        self._ffi = ffi

    @always_inline
    def _val_ptr(self, idx: Int) raises -> Int:
        if idx < 0 or idx >= self._argc:
            raise Error(
                "UDF argument index out of range: "
                + String(idx)
                + " (argc="
                + String(self._argc)
                + ")"
            )
        var arr = Pointer[Int, MutUntrackedOrigin](
            unsafe_from_address=self._argv
        )
        return arr[unsafe_offset=idx]

    @always_inline
    def __len__(self) -> Int:
        """Number of arguments passed to this SQL function call."""
        return self._argc

    def arg_type(self, idx: Int) raises -> ColumnType:
        """SQLite storage class of 0-based argument ``idx``."""
        return ColumnType.from_code(self._ffi[].value_type(self._val_ptr(idx)))

    def is_null(self, idx: Int) raises -> Bool:
        """Return ``True`` if 0-based argument ``idx`` is SQL ``NULL``."""
        return self._ffi[].value_type(self._val_ptr(idx)) == SQLITE_NULL

    def int_arg(self, idx: Int) raises -> Int:
        """Read 0-based argument ``idx`` as ``Int``."""
        return self._ffi[].value_int(self._val_ptr(idx))

    def float_arg(self, idx: Int) raises -> Float64:
        """Read 0-based argument ``idx`` as ``Float64``."""
        return self._ffi[].value_double(self._val_ptr(idx))

    def text_arg(self, idx: Int) raises -> String:
        """Read 0-based argument ``idx`` as UTF-8 ``String``."""
        return self._ffi[].value_text(self._val_ptr(idx))

    def blob_arg(self, idx: Int) raises -> List[UInt8]:
        """Read 0-based argument ``idx`` as ``List[UInt8]``."""
        return self._ffi[].value_blob(self._val_ptr(idx))

    def value_arg(self, idx: Int) raises -> SqlValue:
        """Read 0-based argument ``idx`` as a dynamic ``SqlValue``."""
        var vp = self._val_ptr(idx)
        var t = self._ffi[].value_type(vp)
        if t == SQLITE_INTEGER:
            return SqlValue.Integer(self._ffi[].value_int(vp))
        if t == SQLITE_FLOAT:
            return SqlValue.Real(self._ffi[].value_double(vp))
        if t == SQLITE_TEXT:
            return SqlValue.Text(self._ffi[].value_text(vp))
        if t == SQLITE_BLOB:
            return SqlValue.Blob(self._ffi[].value_blob(vp))
        return SqlValue.Null()


struct UdfResult(Copyable, Movable):
    """Typed result sink for a custom scalar SQL function."""

    var _ctx: Int  # sqlite3_context*
    var _ffi: Pointer[Sqlite3FFI, ImmUntrackedOrigin]

    def __init__(
        out self, ctx: Int, ffi: Pointer[Sqlite3FFI, ImmUntrackedOrigin]
    ):
        self._ctx = ctx
        self._ffi = ffi

    @always_inline
    def set_int(self, val: Int):
        """Return an ``INTEGER`` result to SQLite."""
        self._ffi[].result_int(self._ctx, val)

    @always_inline
    def set_bool(self, val: Bool):
        """Return an ``INTEGER`` 0/1 result to SQLite."""
        self._ffi[].result_int(self._ctx, 1 if val else 0)

    @always_inline
    def set_float(self, val: Float64):
        """Return a ``REAL`` result to SQLite."""
        self._ffi[].result_double(self._ctx, val)

    @always_inline
    def set_text(self, val: StringSpan):
        """Return a ``TEXT`` result to SQLite."""
        self._ffi[].result_text(self._ctx, val)

    @always_inline
    def set_blob[origin: Origin](self, val: Span[UInt8, origin]):
        """Return a ``BLOB`` result to SQLite."""
        self._ffi[].result_blob(self._ctx, val)

    @always_inline
    def set_null(self):
        """Return SQL ``NULL`` to SQLite."""
        self._ffi[].result_null(self._ctx)

    def set_value(self, val: SqlValue):
        """Return a dynamic ``SqlValue`` to SQLite."""
        match val:
            case SqlValue.Null():
                self.set_null()
            case SqlValue.Integer(v):
                self.set_int(v)
            case SqlValue.Real(v):
                self.set_float(v)
            case SqlValue.Text(s):
                self.set_text(s)
            case SqlValue.Blob(b):
                self.set_blob(Span(b))

    @always_inline
    def set_error(self, msg: StringSpan):
        """Report an error message back to SQLite."""
        self._ffi[].result_error(self._ctx, msg)


comptime ScalarUdfFn = def(UdfArgs, UdfResult) raises thin -> None


def _scalar_trampoline[
    func: ScalarUdfFn
](ctx: Int, argc: Int32, argv: Int) abi("C"):
    """C-ABI trampoline bridging SQLite's ``xFunc`` callback into Mojo."""
    try:
        var ffi = Sqlite3FFI.shared_ptr()
        var args = UdfArgs(Int(argc), argv, ffi)
        var result = UdfResult(ctx, ffi)
        try:
            func(args, result)
        except e:
            ffi[].result_error(ctx, String(e))
    except:
        pass


def register_scalar_udf[
    func: ScalarUdfFn
](
    db_handle: Int,
    ffi: Pointer[Sqlite3FFI, ImmUntrackedOrigin],
    name: StringSpan,
    n_args: Int = -1,
    deterministic: Bool = True,
) raises:
    """Register Mojo function ``func`` as SQL scalar function ``name``.

    Parameters:
        func: Callback taking ``(UdfArgs, UdfResult)`` and setting the result.

    Args:
        db_handle:     Open ``sqlite3*`` connection handle.
        ffi:           Pointer to loaded ``Sqlite3FFI`` symbol table.
        name:          SQL function name.
        n_args:        Exact argument count, or ``-1`` for variadic.
        deterministic: Mark ``SQLITE_DETERMINISTIC`` (allows index/CTE optimization).
    """
    var cb: def(Int, Int32, Int) thin abi("C") -> None = _scalar_trampoline[
        func
    ]
    var fn_addr = Pointer(to=cb).unsafe_bitcast[Int]()[]
    var text_rep = SQLITE_UTF8 | (SQLITE_DETERMINISTIC if deterministic else 0)
    ffi[].create_scalar_function(db_handle, name, n_args, text_rep, 0, fn_addr)
