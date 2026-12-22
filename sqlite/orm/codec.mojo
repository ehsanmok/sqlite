"""Compile-time struct reflection and SQL type codecs using Mojo 1.3 ``reflect[T]``.

Zero external dependencies (no ``morph`` required) and zero struct boilerplate:
any ``@fieldwise_init`` struct conforming to ``Copyable & Movable`` works out of
the box—no hand-written ``Defaultable`` or copy constructors needed.

Supported field types via ``__extension`` retroactive conformance:

- ``Int``, ``Bool`` -> ``INTEGER``
- All scalar ``SIMD`` integer/unsigned widths (``Int64``, ``Int32``, ``Int16``,
  ``Int8``, ``UInt64``, ``UInt32``, ``UInt16``, ``UInt8``) -> ``INTEGER``
- ``Float64``, ``Float32`` -> ``REAL``
- ``String`` -> ``TEXT``
- ``List[UInt8]`` -> ``BLOB``
- ``Optional[T]`` for any supported or custom ``SqlCodec`` inner type ``T``
- Any user struct implementing the ``SqlCodec`` trait (UUIDs, timestamps, JSON,
  enums, etc.)

Decoding writes directly from ``Statement`` (``step_row()``) into
``MaybeUninit[T]`` with zero intermediate ``Row`` allocation.
"""

from std.builtin.rebind import downcast
from std.collections import List, Optional
from std.memory import MaybeUninit, Pointer

from ..db import Statement

comptime _Base = Deinitable & Movable


# -----------------------------------------------------------------------
# Public extension trait for custom user types
# -----------------------------------------------------------------------


trait SqlCodec(Deinitable, Movable):
    """Implement on custom Mojo types to map them directly to a SQLite column.

    Example::

        @fieldwise_init
        struct Email(Copyable, Movable, SqlCodec):
            var address: String

            @staticmethod
            def sql_column_type() -> StaticString:
                return "TEXT"

            def bind_sql(self, stmt: Statement, idx: Int) raises:
                stmt.bind_text(idx, self.address)

            @staticmethod
            def decode_sql(stmt: Statement, col: Int) raises -> Self:
                return Email(stmt.column_text(col))
    """

    @staticmethod
    def sql_column_type() -> StaticString:
        """SQLite column affinity (``"INTEGER"``, ``"REAL"``, ``"TEXT"``, ``"BLOB"``).
        """
        ...

    def bind_sql(self, stmt: Statement, idx: Int) raises:
        """Bind ``self`` to 1-based parameter ``idx`` on ``stmt``."""
        ...

    @staticmethod
    def decode_sql(stmt: Statement, col: Int) raises -> Self:
        """Decode 0-based column ``col`` from the current ``stmt`` row."""
        ...


# -----------------------------------------------------------------------
# Internal retroactive-conformance traits
# -----------------------------------------------------------------------


trait _SqlTypeInfo:
    @staticmethod
    def _sql_col_type() -> StaticString:
        ...

    @staticmethod
    def _sql_is_nullable() -> Bool:
        ...


trait _SqlBindable:
    def _bind_param(self, stmt: Statement, idx: Int, use_static: Bool) raises:
        ...


trait _SqlReadable:
    @staticmethod
    def _read_into[
        po: MutOrigin
    ](stmt: Statement, col: Int, ptr: Pointer[Self, po]) raises:
        ...


# -- Bool ----------------------------------------------------------------


__extension Bool(_SqlTypeInfo):
    @staticmethod
    def _sql_col_type() -> StaticString:
        return "INTEGER"

    @staticmethod
    def _sql_is_nullable() -> Bool:
        return False


__extension Bool(_SqlBindable):
    @always_inline
    def _bind_param(self, stmt: Statement, idx: Int, use_static: Bool) raises:
        stmt.bind_bool(idx, self)


__extension Bool(_SqlReadable):
    @staticmethod
    @always_inline
    def _read_into[
        po: MutOrigin
    ](stmt: Statement, col: Int, ptr: Pointer[Self, po]) raises:
        ptr.unsafe_write(stmt.column_bool(col))


# -- String --------------------------------------------------------------


__extension String(_SqlTypeInfo):
    @staticmethod
    def _sql_col_type() -> StaticString:
        return "TEXT"

    @staticmethod
    def _sql_is_nullable() -> Bool:
        return False


__extension String(_SqlBindable):
    @always_inline
    def _bind_param(self, stmt: Statement, idx: Int, use_static: Bool) raises:
        if use_static:
            stmt.bind_text_static(idx, self)
        else:
            stmt.bind_text(idx, self)


__extension String(_SqlReadable):
    @staticmethod
    @always_inline
    def _read_into[
        po: MutOrigin
    ](stmt: Statement, col: Int, ptr: Pointer[Self, po]) raises:
        ptr.unsafe_write(stmt.column_text(col))


# -- Scalar SIMD (Int8/16/32/64, UInt8/16/32/64, Float32/64) -------------


__extension SIMD(_SqlTypeInfo):
    @staticmethod
    def _sql_col_type() -> StaticString:
        comptime if Self.length == 1:
            comptime if Self.dtype.is_floating_point():
                return "REAL"
            elif Self.dtype.is_integral():
                return "INTEGER"
            else:
                return ""
        else:
            return ""

    @staticmethod
    def _sql_is_nullable() -> Bool:
        return False


__extension SIMD(_SqlBindable):
    @always_inline
    def _bind_param(self, stmt: Statement, idx: Int, use_static: Bool) raises:
        comptime if Self.length == 1:
            comptime if Self.dtype.is_floating_point():
                stmt.bind_float(idx, Float64(self[0]))
            elif Self.dtype.is_integral():
                stmt.bind_int(idx, Int(self[0]))


__extension SIMD(_SqlReadable):
    @staticmethod
    @always_inline
    def _read_into[
        po: MutOrigin
    ](stmt: Statement, col: Int, ptr: Pointer[Self, po]) raises:
        comptime if Self.length == 1:
            comptime if Self.dtype.is_floating_point():
                ptr.unsafe_write(Self(stmt.column_float(col)))
            elif Self.dtype.is_integral():
                ptr.unsafe_write(Self(stmt.column_int(col)))


# -- List[UInt8] (BLOB) --------------------------------------------------


__extension List(_SqlTypeInfo):
    @staticmethod
    def _sql_col_type() -> StaticString:
        comptime if Self.T == UInt8:
            return "BLOB"
        else:
            return ""

    @staticmethod
    def _sql_is_nullable() -> Bool:
        return False


__extension List(_SqlBindable):
    @always_inline
    def _bind_param(self, stmt: Statement, idx: Int, use_static: Bool) raises:
        comptime if Self.T == UInt8:
            var span = Span[UInt8, ImmUntrackedOrigin](
                unsafe_ptr=self.unsafe_ptr()
                .unsafe_bitcast[UInt8]()
                .unsafe_origin_cast[ImmUntrackedOrigin](),
                length=len(self),
            )
            if use_static:
                stmt.bind_blob_static(idx, span)
            else:
                stmt.bind_blob(idx, span)


__extension List(_SqlReadable):
    @staticmethod
    @always_inline
    def _read_into[
        po: MutOrigin
    ](stmt: Statement, col: Int, ptr: Pointer[Self, po]) raises:
        comptime if Self.T == UInt8:
            ptr.unsafe_bitcast[List[UInt8]]().unsafe_write(
                stmt.column_blob(col)
            )


# -- Optional[T] ---------------------------------------------------------


__extension Optional(_SqlTypeInfo):
    @staticmethod
    def _sql_col_type() -> StaticString:
        return sql_type_for[Self.T]()

    @staticmethod
    def _sql_is_nullable() -> Bool:
        return True


__extension Optional(_SqlBindable):
    @always_inline
    def _bind_param(self, stmt: Statement, idx: Int, use_static: Bool) raises:
        if self:
            _bind_field(stmt, idx, self.value(), use_static)
        else:
            stmt.bind_null(idx)


__extension Optional(_SqlReadable):
    @staticmethod
    @always_inline
    def _read_into[
        po: MutOrigin
    ](stmt: Statement, col: Int, ptr: Pointer[Self, po]) raises:
        comptime E = downcast[Self.T, _Base]
        if stmt.column_is_null(col):
            ptr.unsafe_bitcast[Optional[E]]().unsafe_write(Optional[E](None))
            return
        var slot = MaybeUninit[E]()
        try:
            _read_field_into[E](
                stmt, col, Pointer(to=slot.unsafe_assume_init())
            )
        except e:
            slot^.unsafe_forget()
            raise e
        var val = slot^.unsafe_assume_init()
        ptr.unsafe_bitcast[Optional[E]]().unsafe_write(Optional[E](val^))


# -----------------------------------------------------------------------
# Generic field dispatch
# -----------------------------------------------------------------------


@always_inline
def sql_type_for[T: AnyType]() -> StaticString:
    """Return the SQLite column type string for ``T``, or ``""`` if unsupported.
    """
    comptime if conforms_to(T, SqlCodec):
        return downcast[T, SqlCodec].sql_column_type()
    elif conforms_to(T, _SqlTypeInfo):
        return downcast[T, _SqlTypeInfo]._sql_col_type()
    else:
        return ""


@always_inline
def is_nullable_type[T: AnyType]() -> Bool:
    """Return ``True`` if ``T`` is an ``Optional[...]`` field type."""
    comptime if conforms_to(T, _SqlTypeInfo):
        return downcast[T, _SqlTypeInfo]._sql_is_nullable()
    else:
        return False


@always_inline
def _bind_field[
    T: AnyType
](stmt: Statement, idx: Int, value: T, use_static: Bool) raises:
    comptime if conforms_to(T, SqlCodec):
        rebind[downcast[T, SqlCodec]](value).bind_sql(stmt, idx)
    elif conforms_to(T, _SqlBindable):
        rebind[downcast[T, _SqlBindable]](value)._bind_param(
            stmt, idx, use_static
        )


@always_inline
def _read_field_into[
    T: AnyType, po: MutOrigin
](stmt: Statement, col: Int, ptr: Pointer[T, po]) raises:
    comptime if conforms_to(T, SqlCodec):
        comptime C = downcast[T, SqlCodec]
        var decoded = C.decode_sql(stmt, col)
        ptr.unsafe_bitcast[C]().unsafe_write(decoded^)
    elif conforms_to(T, _SqlReadable):
        comptime R = downcast[T, _SqlReadable]
        R._read_into(stmt, col, ptr.unsafe_bitcast[R]())


# -----------------------------------------------------------------------
# Whole-struct binding & zero-Row direct decoding
# -----------------------------------------------------------------------


@always_inline
def bind_struct_fields[
    T: AnyType
](
    stmt: Statement,
    value: T,
    start_idx: Int = 1,
    use_static: Bool = False,
) raises -> Int:
    """Bind every SQL-mapped field of ``value`` to ``stmt`` starting at ``start_idx``.

    Returns the next unused 1-based parameter index.
    """
    comptime count = reflect[T].field_count()
    comptime types = reflect[T].field_types()
    var param_idx = start_idx

    comptime for idx in range(count):
        comptime field_type = types[idx]
        comptime sql_type = sql_type_for[field_type]()
        comptime if sql_type != "":
            ref field = reflect[T].field_ref[idx](value)
            _bind_field(stmt, param_idx, field, use_static)
            param_idx += 1

    return param_idx


def _deinit_initialized_fields[T: _Base](mut target: T, initialized_up_to: Int):
    """Run destructors on fields ``0..initialized_up_to`` after a partial decode error.
    """
    comptime count = reflect[T].field_count()
    comptime types = reflect[T].field_types()
    comptime for idx in range(count):
        if idx < initialized_up_to:
            comptime field_type = types[idx]
            comptime if conforms_to(field_type, _Base):
                ref field = reflect[T].field_ref[idx](target)
                Pointer(to=field).unsafe_bitcast[
                    downcast[field_type, _Base]
                ]().unsafe_deinit_pointee()


@always_inline
def decode_row_at[T: _Base](stmt: Statement, start_col: Int = 0) raises -> T:
    """Decode struct ``T`` directly from ``stmt``'s current row starting at ``start_col``.

    Writes straight into ``MaybeUninit[T]`` without constructing a ``Row`` or
    requiring ``Defaultable``.
    """
    comptime count = reflect[T].field_count()
    comptime types = reflect[T].field_types()

    var slot = MaybeUninit[T]()
    var col_idx = start_col
    var init_fields = 0

    try:
        comptime for idx in range(count):
            comptime field_type = types[idx]
            comptime sql_type = sql_type_for[field_type]()
            comptime if sql_type != "":
                ref field = reflect[T].field_ref[idx](slot.unsafe_assume_init())
                _read_field_into[field_type](stmt, col_idx, Pointer(to=field))
                col_idx += 1
                init_fields = idx + 1
            else:
                comptime assert conforms_to(field_type, Defaultable & _Base), (
                    "sqlite.orm: skipped non-SQL field must implement"
                    " Defaultable"
                )
                comptime D = downcast[field_type, Defaultable & _Base]
                ref field = reflect[T].field_ref[idx](slot.unsafe_assume_init())
                Pointer(to=field).unsafe_bitcast[D]().unsafe_write(D())
                init_fields = idx + 1
    except e:
        _deinit_initialized_fields(slot.unsafe_assume_init(), init_fields)
        slot^.unsafe_forget()
        raise e

    return slot^.unsafe_assume_init()


@always_inline
def decode_row[T: _Base](stmt: Statement) raises -> T:
    """Decode struct ``T`` directly from column 0 of ``stmt``'s current row."""
    return decode_row_at[T](stmt, 0)
