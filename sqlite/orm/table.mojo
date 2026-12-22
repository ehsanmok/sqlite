"""High-speed typed ``Table[T]`` repository for full CRUD, bulk inserts, and upserts.

``Table[T]`` binds a Mojo struct type ``T`` to a SQLite table on a ``Database``,
pre-computing SQL templates and leveraging the connection's LRU statement cache,
``SQLITE_STATIC`` bindings, and direct ``step_row()`` decoding into
``MaybeUninit[T]``.
"""

from std.memory import ArcPointer

from ..cache import _ConnState
from ..db import Database, Statement
from ..tx import Transaction
from .codec import _Base, bind_struct_fields, decode_row
from .query import Query
from .schema import (
    IndexDef,
    TableOptions,
    build_create_table_sql,
    build_delete_by_pk_sql,
    build_insert_sql,
    build_select_sql,
    build_update_by_pk_sql,
    build_upsert_sql,
    quote_ident,
)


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
    var _insert_sql: String
    var _select_sql: String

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
        self._insert_sql = build_insert_sql[Self.T](name)
        self._select_sql = build_select_sql[Self.T](name)

    def name(self) -> String:
        """Return the SQLite table name."""
        return self._name

    def _pk_col(self) -> String:
        return (
            self._options.primary_key if self._options.primary_key.byte_length()
            > 0 else String("id")
        )

    # -- DDL -----------------------------------------------------------------

    def create(self) raises:
        """Execute ``CREATE TABLE IF NOT EXISTS`` plus any declared indexes."""
        var ddl = build_create_table_sql[Self.T](self._name, self._options)
        self._conn[].ffi.exec(self._conn[].handle, ddl)
        for i in range(len(self._options.indexes)):
            self._conn[].ffi.exec(
                self._conn[].handle,
                self._options.indexes[i].to_sql(self._name),
            )

    def drop(self) raises:
        """Execute ``DROP TABLE IF EXISTS``."""
        self._conn[].ffi.exec(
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
        self._conn[].ffi.exec(self._conn[].handle, idx.to_sql(self._name))

    def create_composite_index(
        self,
        index_name: String,
        var columns: List[String],
        unique: Bool = False,
    ) raises:
        """Create a multi-column index on this table."""
        var idx = IndexDef(index_name, columns^, unique=unique)
        self._conn[].ffi.exec(self._conn[].handle, idx.to_sql(self._name))

    # -- Writes --------------------------------------------------------------

    def insert(self, value: Self.T) raises -> Int:
        """Insert one row using the LRU statement cache; returns ``last_insert_rowid``.
        """
        var stmt = Statement(self._conn, self._insert_sql, pooled=True)
        _ = bind_struct_fields[Self.T](
            stmt, value, start_idx=1, use_static=True
        )
        _ = stmt.step_row()
        return self._conn[].ffi.last_insert_rowid(self._conn[].handle)

    def insert_many(self, values: List[Self.T]) raises -> Int:
        """Insert many rows in a single prepared statement and transaction.

        If a transaction is already active on the connection, participates in
        it; otherwise wraps the batch in an atomic transaction. Uses
        ``SQLITE_STATIC`` bindings with zero per-row SQL compilation.

        Returns:
            Number of rows inserted.
        """
        var n = len(values)
        if n == 0:
            return 0
        var in_tx = not self._conn[].ffi.get_autocommit(self._conn[].handle)
        if in_tx:
            var stmt = Statement(self._conn, self._insert_sql, pooled=True)
            for i in range(n):
                _ = bind_struct_fields[Self.T](
                    stmt, values[i], start_idx=1, use_static=True
                )
                _ = stmt.step_row()
                stmt.reset()
            return n
        with Transaction(self._conn):
            var stmt = Statement(self._conn, self._insert_sql, pooled=True)
            for i in range(n):
                _ = bind_struct_fields[Self.T](
                    stmt, values[i], start_idx=1, use_static=True
                )
                _ = stmt.step_row()
                stmt.reset()
        return n

    def upsert(self, value: Self.T, conflict_col: String = "") raises -> Int:
        """Insert or update on conflict (``ON CONFLICT(col) DO UPDATE SET``).

        Defaults ``conflict_col`` to the table's configured primary key (or ``"id"``).
        Returns ``last_insert_rowid``.
        """
        var col = (
            conflict_col if conflict_col.byte_length() > 0 else self._pk_col()
        )
        var sql = build_upsert_sql[Self.T](self._name, col)
        var stmt = Statement(self._conn, sql, pooled=True)
        _ = bind_struct_fields[Self.T](
            stmt, value, start_idx=1, use_static=True
        )
        _ = stmt.step_row()
        return self._conn[].ffi.last_insert_rowid(self._conn[].handle)

    def update_by_id(self, id: Int, value: Self.T) raises -> Int:
        """Update the row whose primary key equals ``id``; returns rows changed.
        """
        var sql = build_update_by_pk_sql[Self.T](self._name, self._pk_col())
        var stmt = Statement(self._conn, sql, pooled=True)
        var next_idx = bind_struct_fields[Self.T](
            stmt, value, start_idx=1, use_static=True
        )
        stmt.bind_int(next_idx, id)
        return stmt.exec()

    def delete_by_id(self, id: Int) raises -> Int:
        """Delete the row whose primary key equals ``id``; returns rows deleted.
        """
        var sql = build_delete_by_pk_sql(self._name, self._pk_col())
        var stmt = Statement(self._conn, sql, pooled=True)
        stmt.bind_int(1, id)
        return stmt.exec()

    # -- Reads & Queries -----------------------------------------------------

    def select(self) -> Query[Self.T]:
        """Start a fluent parameterized ``Query[T]`` against this table."""
        return Query[Self.T](self._conn, self._name)

    def all(self) raises -> List[Self.T]:
        """Return every row in the table decoded directly into ``List[T]``."""
        var stmt = Statement(self._conn, self._select_sql, pooled=True)
        var out = List[Self.T]()
        while stmt.step_row():
            out.append(decode_row[Self.T](stmt))
        return out^

    def find_by_id(self, id: Int) raises -> Optional[Self.T]:
        """Look up a single row by integer primary key (``None`` if absent)."""
        var sql = (
            self._select_sql
            + " WHERE "
            + quote_ident(self._pk_col())
            + " = ? LIMIT 1"
        )
        var stmt = Statement(self._conn, sql, pooled=True)
        stmt.bind_int(1, id)
        if stmt.step_row():
            return decode_row[Self.T](stmt)
        return None

    def count(self) raises -> Int:
        """Return total number of rows in the table."""
        var sql = "SELECT COUNT(*) FROM " + quote_ident(self._name)
        var stmt = Statement(self._conn, sql, pooled=True)
        if stmt.step_row():
            return stmt.column_int(0)
        return 0

    def exists(self, id: Int) raises -> Bool:
        """Return ``True`` if a row with primary key ``id`` exists."""
        var sql = (
            "SELECT 1 FROM "
            + quote_ident(self._name)
            + " WHERE "
            + quote_ident(self._pk_col())
            + " = ? LIMIT 1"
        )
        var stmt = Statement(self._conn, sql, pooled=True)
        stmt.bind_int(1, id)
        return stmt.step_row()
