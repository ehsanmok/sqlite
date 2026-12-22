"""High-speed typed ``Table[T]`` repository for full CRUD, bulk inserts, and upserts.

``Table[T]`` binds a Mojo struct type ``T`` to a SQLite table on a ``Database``,
pre-computing all CRUD SQL templates once at construction time and leveraging
the connection's MRU/LRU statement cache, ``SQLITE_STATIC`` bindings, chunked
multi-row ``VALUES`` batch inserts, and direct ``step_row()`` decoding into
``MaybeUninit[T]``.
"""

from std.memory import ArcPointer

from ..cache import _ConnState
from ..db import Database, Statement
from ..tx import Transaction
from .codec import _Base, bind_struct_fields, decode_row
from .query import ModelIter, Query
from .schema import (
    IndexDef,
    TableOptions,
    build_batch_insert_sql,
    build_create_table_sql,
    build_delete_by_pk_sql,
    build_insert_sql,
    build_select_sql,
    build_update_by_pk_sql,
    build_upsert_sql,
    mapped_column_count,
    quote_ident,
)

# Conservative SQLite variable limit (works on all SQLite versions >= 3.0).
comptime _SQLITE_SAFE_MAX_VARS: Int = 999
comptime _DEFAULT_INSERT_BATCH_ROWS: Int = 128
comptime _DEFAULT_IN_CHUNK_SIZE: Int = 500


struct Table[T: _Base & Copyable](Copyable, Movable):
    """Typed repository binding struct ``T`` to a SQLite table.

    Example::

        @fieldwise_init
        struct User(Copyable, Movable):
            var id: Int
            var name: String
            var active: Bool

        var users = Table[User](db, "users", TableOptions(primary_key="id"))
        users.create()
        _ = users.insert(User(id=1, name="Alice", active=True))
        var alice = users.find_by_id(1)
    """

    var _conn: ArcPointer[_ConnState]
    var _name: String
    var _options: TableOptions
    var _pk_col_name: String
    var _insert_sql: String
    var _select_sql: String
    var _find_by_id_sql: String
    var _update_by_pk_sql: String
    var _delete_by_pk_sql: String
    var _upsert_sql: String
    var _count_sql: String
    var _exists_sql: String

    def __init__(
        out self,
        db: Database,
        name: String,
        options: TableOptions = TableOptions(),
    ):
        """Create a ``Table[T]`` handle targeting ``name`` on ``db``."""
        self._conn = db._conn.copy()
        self._name = name
        self._options = options.copy()
        var pk = (
            options.primary_key if options.primary_key.byte_length()
            > 0 else String("id")
        )
        self._pk_col_name = pk
        var qname = quote_ident(name)
        var qpk = quote_ident(pk)
        self._insert_sql = build_insert_sql[Self.T](name)
        self._select_sql = build_select_sql[Self.T](name)
        self._find_by_id_sql = (
            self._select_sql + " WHERE " + qpk + " = ? LIMIT 1"
        )
        self._update_by_pk_sql = build_update_by_pk_sql[Self.T](name, pk)
        self._delete_by_pk_sql = build_delete_by_pk_sql(name, pk)
        self._upsert_sql = build_upsert_sql[Self.T](name, pk)
        self._count_sql = "SELECT COUNT(*) FROM " + qname
        self._exists_sql = (
            "SELECT 1 FROM " + qname + " WHERE " + qpk + " = ? LIMIT 1"
        )

    def name(self) -> String:
        """Return the SQLite table name."""
        return self._name

    def _pk_col(self) -> String:
        return self._pk_col_name

    # -- DDL -----------------------------------------------------------------

    def create(self) raises:
        """Execute ``CREATE TABLE IF NOT EXISTS`` plus any declared indexes."""
        var ddl = build_create_table_sql[Self.T](self._name, self._options)
        self._conn[].ffi[].exec(self._conn[].handle, ddl)
        for i in range(len(self._options.indexes)):
            self._conn[].ffi[].exec(
                self._conn[].handle,
                self._options.indexes[i].to_sql(self._name),
            )

    def drop(self) raises:
        """Execute ``DROP TABLE IF EXISTS``."""
        self._conn[].ffi[].exec(
            self._conn[].handle,
            "DROP TABLE IF EXISTS " + quote_ident(self._name),
        )

    def create_index(
        self, index_name: String, column: String, unique: Bool = False
    ) raises:
        """Create a single-column index on this table."""
        var cols = List[String]()
        cols.append(column)
        var idx = IndexDef(index_name, cols^, unique=unique)
        self._conn[].ffi[].exec(self._conn[].handle, idx.to_sql(self._name))

    def create_composite_index(
        self,
        index_name: String,
        var columns: List[String],
        unique: Bool = False,
    ) raises:
        """Create a multi-column index on this table."""
        var idx = IndexDef(index_name, columns^, unique=unique)
        self._conn[].ffi[].exec(self._conn[].handle, idx.to_sql(self._name))

    # -- Writes --------------------------------------------------------------

    def insert(self, value: Self.T) raises -> Int:
        """Insert one row using the MRU/LRU statement cache; returns ``last_insert_rowid``.
        """
        var stmt = Statement(
            self._conn,
            self._insert_sql,
            pooled=True,
            clear_on_release=False,
        )
        _ = bind_struct_fields[Self.T](
            stmt, value, start_idx=1, use_static=True
        )
        _ = stmt.step_row()
        return self._conn[].ffi[].last_insert_rowid(self._conn[].handle)

    def _insert_many_inner(self, values: List[Self.T]) raises:
        var n = len(values)
        comptime ncols = mapped_column_count[Self.T]()
        var max_batch = _SQLITE_SAFE_MAX_VARS // ncols if ncols > 0 else 1
        var batch_size = (
            _DEFAULT_INSERT_BATCH_ROWS if max_batch
            >= _DEFAULT_INSERT_BATCH_ROWS else max_batch
        )
        var i = 0
        if batch_size > 1 and n >= batch_size:
            var batch_sql = build_batch_insert_sql[Self.T](
                self._name, batch_size
            )
            var bstmt = Statement(
                self._conn,
                batch_sql,
                pooled=True,
                clear_on_release=False,
            )
            while i + batch_size <= n:
                var param_idx = 1
                for j in range(batch_size):
                    param_idx = bind_struct_fields[Self.T](
                        bstmt,
                        values[i + j],
                        start_idx=param_idx,
                        use_static=True,
                    )
                _ = bstmt.step_row()
                bstmt.reset()
                i += batch_size

        if i < n:
            var stmt = Statement(
                self._conn,
                self._insert_sql,
                pooled=True,
                clear_on_release=False,
            )
            while i < n:
                _ = bind_struct_fields[Self.T](
                    stmt, values[i], start_idx=1, use_static=True
                )
                _ = stmt.step_row()
                stmt.reset()
                i += 1

    def insert_many(self, values: List[Self.T]) raises -> Int:
        """Insert many rows using chunked multi-row ``VALUES`` batches in one transaction.

        If a transaction is already active on the connection, participates in
        it; otherwise wraps the batch in an atomic transaction. Uses
        ``SQLITE_STATIC`` bindings and up to 64 rows per ``sqlite3_step`` call
        to minimize SQLite VM and FFI transition overhead.

        Returns:
            Number of rows inserted.
        """
        var n = len(values)
        if n == 0:
            return 0
        var in_tx = not self._conn[].ffi[].get_autocommit(self._conn[].handle)
        if in_tx:
            self._insert_many_inner(values)
            return n
        with Transaction(self._conn):
            self._insert_many_inner(values)
        return n

    def upsert(self, value: Self.T, conflict_col: String = "") raises -> Int:
        """Insert or update on conflict (``ON CONFLICT(col) DO UPDATE SET``).

        Defaults ``conflict_col`` to the table's configured primary key (or ``"id"``).
        Returns ``last_insert_rowid``.
        """
        var use_default = (
            conflict_col.byte_length() == 0 or conflict_col == self._pk_col_name
        )
        if use_default:
            var stmt = Statement(
                self._conn,
                self._upsert_sql,
                pooled=True,
                clear_on_release=False,
            )
            _ = bind_struct_fields[Self.T](
                stmt, value, start_idx=1, use_static=True
            )
            _ = stmt.step_row()
            return self._conn[].ffi[].last_insert_rowid(self._conn[].handle)
        var sql = build_upsert_sql[Self.T](self._name, conflict_col)
        var stmt = Statement(
            self._conn, sql, pooled=True, clear_on_release=False
        )
        _ = bind_struct_fields[Self.T](
            stmt, value, start_idx=1, use_static=True
        )
        _ = stmt.step_row()
        return self._conn[].ffi[].last_insert_rowid(self._conn[].handle)

    def update_by_id(self, id: Int, value: Self.T) raises -> Int:
        """Update the row whose primary key equals ``id``; returns rows changed.
        """
        var stmt = Statement(
            self._conn,
            self._update_by_pk_sql,
            pooled=True,
            clear_on_release=False,
        )
        var next_idx = bind_struct_fields[Self.T](
            stmt, value, start_idx=1, use_static=True
        )
        stmt.bind_int(next_idx, id)
        return stmt.exec()

    def delete_by_id(self, id: Int) raises -> Int:
        """Delete the row whose primary key equals ``id``; returns rows deleted.
        """
        var stmt = Statement(
            self._conn,
            self._delete_by_pk_sql,
            pooled=True,
            clear_on_release=False,
        )
        stmt.bind_int(1, id)
        return stmt.exec()

    # -- Reads & Queries -----------------------------------------------------

    def select(self) -> Query[Self.T]:
        """Start a fluent parameterized ``Query[T]`` against this table."""
        return Query[Self.T](self._conn, self._name)

    def all(self, capacity_hint: Int = 64) raises -> List[Self.T]:
        """Return every row in the table decoded directly into ``List[T]``.

        Args:
            capacity_hint: Initial ``List[T]`` capacity to minimize reallocations.
        """
        var stmt = Statement(
            self._conn,
            self._select_sql,
            pooled=True,
            clear_on_release=False,
        )
        var cap = capacity_hint if capacity_hint > 0 else 0
        var out = List[Self.T](capacity=cap)
        while stmt.step_row():
            out.append(decode_row[Self.T](stmt))
        return out^

    def iter(self) raises -> ModelIter[Self.T]:
        """Stream every row lazily with zero ``List`` allocation.

        Example::

            for user in users.iter():
                total += user.score
        """
        var stmt = Statement(
            self._conn,
            self._select_sql,
            pooled=True,
            clear_on_release=False,
        )
        return ModelIter[Self.T](stmt^)

    def find_by_id(self, id: Int) raises -> Optional[Self.T]:
        """Look up a single row by integer primary key (``None`` if absent)."""
        var stmt = Statement(
            self._conn,
            self._find_by_id_sql,
            pooled=True,
            clear_on_release=False,
        )
        stmt.bind_int(1, id)
        if stmt.step_row():
            return decode_row[Self.T](stmt)
        return None

    def find_many_by_ids(self, ids: List[Int]) raises -> List[Self.T]:
        """Batch-fetch rows matching any primary key in ``ids`` using ``WHERE pk IN (...)``.

        Automatically chunks large ID lists so queries stay well below SQLite's
        parameter limit while amortizing statement and B-tree overhead.
        """
        var total = len(ids)
        if total == 0:
            return List[Self.T]()
        var out = List[Self.T](capacity=total)
        var qpk = quote_ident(self._pk_col_name)
        var pos = 0
        while pos < total:
            var chunk = total - pos
            if chunk > _DEFAULT_IN_CHUNK_SIZE:
                chunk = _DEFAULT_IN_CHUNK_SIZE
            var sql = self._select_sql + " WHERE " + qpk + " IN ("
            for j in range(chunk):
                if j > 0:
                    sql += ","
                sql += "?"
            sql += ")"
            var stmt = Statement(
                self._conn, sql, pooled=True, clear_on_release=False
            )
            for j in range(chunk):
                stmt.bind_int(j + 1, ids[pos + j])
            while stmt.step_row():
                out.append(decode_row[Self.T](stmt))
            pos += chunk
        return out^

    def count(self) raises -> Int:
        """Return total number of rows in the table."""
        var stmt = Statement(
            self._conn,
            self._count_sql,
            pooled=True,
            clear_on_release=False,
        )
        if stmt.step_row():
            return stmt.column_int(0)
        return 0

    def exists(self, id: Int) raises -> Bool:
        """Return ``True`` if a row with primary key ``id`` exists."""
        var stmt = Statement(
            self._conn,
            self._exists_sql,
            pooled=True,
            clear_on_release=False,
        )
        stmt.bind_int(1, id)
        return stmt.step_row()
