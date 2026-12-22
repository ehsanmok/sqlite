"""Relational helpers: ``belongs_to``, ``has_many``, N+1-free batch preloading, and typed joins.

Every query uses bound ``?`` parameters and decodes straight from
``Statement.step_row()`` into Mojo structs via ``reflect[T]``.
"""

from std.collections import Dict

from ..db import Database
from ..value import SqlValue
from .codec import _Base, decode_row, decode_row_at
from .schema import column_list_sql, mapped_column_count, quote_ident


struct JoinedRow[A: _Base & Copyable, B: _Base & Copyable](Copyable, Movable):
    """Pair of structs decoded from a single SQL ``JOIN`` result row."""

    var left: Self.A
    var right: Self.B

    def __init__(out self, var left: Self.A, var right: Self.B):
        self.left = left^
        self.right = right^


def belongs_to[
    Parent: _Base & Copyable
](
    db: Database,
    parent_table: String,
    fk_id: Int,
    pk_col: String = "id",
) raises -> Optional[Parent]:
    """Load the parent record referenced by ``fk_id`` (``SELECT ... WHERE pk = ?``).
    """
    var sql = (
        "SELECT "
        + column_list_sql[Parent]()
        + " FROM "
        + quote_ident(parent_table)
        + " WHERE "
        + quote_ident(pk_col)
        + " = ? LIMIT 1"
    )
    var stmt = db.prepare_cached(sql)
    stmt.bind_int(1, fk_id)
    if stmt.step_row():
        return decode_row[Parent](stmt)
    return None


def has_many[
    Child: _Base & Copyable
](
    db: Database,
    child_table: String,
    parent_id: Int,
    fk_col: String,
    order_by: String = "",
) raises -> List[Child]:
    """Load all child records whose ``fk_col`` equals ``parent_id``."""
    var sql = (
        "SELECT "
        + column_list_sql[Child]()
        + " FROM "
        + quote_ident(child_table)
        + " WHERE "
        + quote_ident(fk_col)
        + " = ?"
    )
    if order_by.byte_length() > 0:
        sql += " ORDER BY " + quote_ident(order_by)
    var stmt = db.prepare_cached(sql)
    stmt.bind_int(1, parent_id)
    var out = List[Child]()
    while stmt.step_row():
        out.append(decode_row[Child](stmt))
    return out^


def preload_has_many[
    Child: _Base & Copyable
](
    db: Database,
    child_table: String,
    parent_ids: List[Int],
    fk_col: String,
    order_by: String = "",
) raises -> Dict[Int, List[Child]]:
    """Batch-load all children for ``parent_ids`` in a single ``IN (...)`` query.

    Eliminates the N+1 query problem: fetches all child rows for ``N`` parents
    in one SQL round-trip and groups them into a ``Dict[Int, List[Child]]``
    keyed by parent ID.
    """
    var grouped = Dict[Int, List[Child]]()
    if len(parent_ids) == 0:
        return grouped^

    # Deduplicate parent IDs and pre-populate empty lists so every requested ID
    # has an entry.
    var unique_ids = List[Int](capacity=len(parent_ids))
    for i in range(len(parent_ids)):
        var pid = parent_ids[i]
        if pid not in grouped:
            grouped[pid] = List[Child]()
            unique_ids.append(pid)

    var ph = String("")
    for i in range(len(unique_ids)):
        if i > 0:
            ph += ", "
        ph += "?"

    # Project fk_col first so we can group in O(1) regardless of Child's field layout.
    var sql = (
        "SELECT "
        + quote_ident(fk_col)
        + ", "
        + column_list_sql[Child]()
        + " FROM "
        + quote_ident(child_table)
        + " WHERE "
        + quote_ident(fk_col)
        + " IN ("
        + ph
        + ")"
    )
    if order_by.byte_length() > 0:
        sql += " ORDER BY " + quote_ident(order_by)

    var stmt = db.prepare_cached(sql)
    for i in range(len(unique_ids)):
        stmt.bind_int(i + 1, unique_ids[i])

    while stmt.step_row():
        var fk_val = stmt.column_int(0)
        var child = decode_row_at[Child](stmt, start_col=1)
        if fk_val in grouped:
            grouped[fk_val].append(child^)

    return grouped^


def preload_belongs_to[
    Parent: _Base & Copyable
](
    db: Database,
    parent_table: String,
    fk_ids: List[Int],
    pk_col: String = "id",
) raises -> Dict[Int, Parent]:
    """Batch-load parent records for a list of foreign keys in one ``IN (...)`` query.

    Returns a ``Dict[Int, Parent]`` keyed by ``pk_col`` so callers can resolve
    every child's parent in O(1) with zero N+1 queries.
    """
    var result = Dict[Int, Parent]()
    if len(fk_ids) == 0:
        return result^

    var seen = Dict[Int, Bool]()
    var unique_ids = List[Int](capacity=len(fk_ids))
    for i in range(len(fk_ids)):
        var fid = fk_ids[i]
        if fid not in seen:
            seen[fid] = True
            unique_ids.append(fid)

    var ph = String("")
    for i in range(len(unique_ids)):
        if i > 0:
            ph += ", "
        ph += "?"

    var sql = (
        "SELECT "
        + quote_ident(pk_col)
        + ", "
        + column_list_sql[Parent]()
        + " FROM "
        + quote_ident(parent_table)
        + " WHERE "
        + quote_ident(pk_col)
        + " IN ("
        + ph
        + ")"
    )
    var stmt = db.prepare_cached(sql)
    for i in range(len(unique_ids)):
        stmt.bind_int(i + 1, unique_ids[i])

    while stmt.step_row():
        var pk_val = stmt.column_int(0)
        var parent = decode_row_at[Parent](stmt, start_col=1)
        result[pk_val] = parent^

    return result^


def inner_join[
    A: _Base & Copyable,
    B: _Base & Copyable,
](
    db: Database,
    table_a: String,
    table_b: String,
    left_col: String,
    right_col: String,
    where_clause: String = "",
    params: List[SqlValue] = List[SqlValue](),
    order_by: String = "",
) raises -> List[JoinedRow[A, B]]:
    """Execute a typed ``INNER JOIN`` and decode both structs directly per row.

    Example::

        var pairs = inner_join[User, Order](
            db, "users", "orders", left_col="id", right_col="user_id"
        )
        for i in range(len(pairs)):
            print(pairs[i].left.name, pairs[i].right.total)
    """
    comptime a_cols = mapped_column_count[A]()
    var sql = (
        "SELECT "
        + column_list_sql[A]("a")
        + ", "
        + column_list_sql[B]("b")
        + " FROM "
        + quote_ident(table_a)
        + ' AS "a" INNER JOIN '
        + quote_ident(table_b)
        + ' AS "b" ON "a".'
        + quote_ident(left_col)
        + ' = "b".'
        + quote_ident(right_col)
    )
    if where_clause.byte_length() > 0:
        sql += " WHERE " + where_clause
    if order_by.byte_length() > 0:
        sql += " ORDER BY " + order_by

    var stmt = db.prepare_cached(sql)
    if len(params) > 0:
        stmt.bind_values_static(Span(params))

    var out = List[JoinedRow[A, B]]()
    while stmt.step_row():
        var left = decode_row_at[A](stmt, start_col=0)
        var right = decode_row_at[B](stmt, start_col=a_cols)
        out.append(JoinedRow[A, B](left^, right^))
    return out^
