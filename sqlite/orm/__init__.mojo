"""ORM package -- zero-boilerplate compile-time struct-to-SQL mapping.

Powered directly by Mojo 1.3.0 built-in ``reflect[T]`` and ``__extension``
retroactive conformance (zero external Mojo dependencies):

- ``Table[T]`` -- full CRUD repository (``create``, ``insert``, ``insert_many``,
  ``upsert``, ``find_by_id``, ``update_by_id``, ``delete_by_id``, ``select``,
  ``count``, ``exists``).
- ``Query[T]`` -- fluent, 100% parameterized SQL-injection-safe query builder.
- ``SqlCodec`` -- trait for mapping custom user types to SQLite columns.
- ``TableOptions``, ``ForeignKey``, ``OnDelete``, ``IndexDef`` -- DDL schema
  constraints and indexes.
- ``belongs_to``, ``has_many``, ``preload_has_many``, ``preload_belongs_to``,
  ``inner_join``, ``JoinedRow`` -- relational queries and N+1-free batch
  preloading.
- ``Migrator``, ``Migration`` -- transactional, versioned schema migrations.
- Backward-compatible free functions: ``create_table[T]``, ``insert[T]``,
  ``insert_many[T]``, and ``query[T]``.
"""

from ..db import Database
from .codec import (
    SqlCodec,
    _Base,
    bind_struct_fields,
    decode_row,
    decode_row_at,
    is_nullable_type,
    sql_type_for,
)
from .migrations import Migration, Migrator
from .query import ModelIter, Query
from .relations import (
    JoinedRow,
    belongs_to,
    has_many,
    inner_join,
    preload_belongs_to,
    preload_has_many,
)
from .schema import (
    ForeignKey,
    IndexDef,
    OnDelete,
    TableOptions,
    build_create_table_sql,
    build_insert_sql,
    build_select_sql,
    column_list_sql,
    has_column,
    mapped_column_count,
    quote_ident,
)
from .table import Table


# -----------------------------------------------------------------------
# Ergonomic free-function entry points (v0.2.x compatible + fast path)
# -----------------------------------------------------------------------


def table[
    T: _Base & Copyable
](
    db: Database,
    name: String,
    options: TableOptions = TableOptions(),
) -> Table[
    T
]:
    """Create a typed ``Table[T]`` repository bound to ``db`` and ``name``."""
    return Table[T](db, name, options)


def create_table[
    T: AnyType
](
    db: Database,
    table_name: String,
    options: TableOptions = TableOptions(),
) raises:
    """Create a SQLite table matching struct ``T``'s fields (``IF NOT EXISTS``).
    """
    var ddl = build_create_table_sql[T](table_name, options)
    db.execute(ddl)
    for i in range(len(options.indexes)):
        db.execute(options.indexes[i].to_sql(table_name))


def insert[T: AnyType](db: Database, table_name: String, value: T) raises:
    """Insert one row into ``table_name`` using the LRU statement cache.

    Use ``Table[T](db, table_name).insert(value)`` if you also want the
    returned ``last_insert_rowid()``.
    """
    var sql = build_insert_sql[T](table_name)
    var stmt = db.prepare_cached(sql)
    _ = bind_struct_fields[T](stmt, value, start_idx=1, use_static=True)
    _ = stmt.step_row()


def insert_many[
    T: _Base & Copyable
](db: Database, table_name: String, values: List[T]) raises -> Int:
    """Bulk-insert ``values`` in a single transaction and prepared statement."""
    return Table[T](db, table_name).insert_many(values)


def query[
    T: _Base & Copyable
](db: Database, table_name: String, where_clause: String = "") raises -> List[
    T
]:
    """Execute ``SELECT <cols> FROM table [WHERE ...]`` directly into ``List[T]``.

    Note: For untrusted user input, prefer ``Table[T](db, table).select()``
    with parameterized ``.where_eq(...)`` predicates instead of raw ``where_clause``.
    """
    var sql = build_select_sql[T](table_name)
    if where_clause.byte_length() > 0:
        sql += " WHERE " + where_clause
    var stmt = db.prepare_cached(sql)
    var results = List[T]()
    while stmt.step_row():
        results.append(decode_row[T](stmt))
    return results^
