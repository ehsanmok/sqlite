"""Fluent, SQL-injection-safe parameterized ``Query[T]`` builder.

All predicate values are bound via SQLite ``?`` parameters—never interpolated
into SQL strings—and column/table identifiers are quoted via ``quote_ident``.
Results are decoded directly from ``Statement.step_row()`` into ``T`` with zero
intermediate ``Row`` allocation and full LRU statement-cache reuse.

Example::

    var users = (
        Table[User](db, "users")
        .select()
        .where_eq("active", True)
        .where_gte("age", 21)
        .order_by("name")
        .limit(20)
        .all()
    )
"""

from std.memory import ArcPointer

from ..cache import _ConnState
from ..db import Database, Statement
from ..value import SqlValue
from .codec import _Base, decode_row
from .schema import build_select_sql, quote_ident


struct ModelIter[T: _Base & Copyable](Iterator, Movable):
    """Lazy zero-``List`` streaming iterator decoding ``T`` one row at a time.

    Owns a pooled ``Statement`` and automatically returns it to the connection's
    MRU/LRU statement cache when the loop completes or breaks early.
    """

    comptime Element = Self.T

    var _stmt: Statement
    var _done: Bool

    def __init__(out self, var stmt: Statement):
        self._stmt = stmt^
        self._done = False

    def __iter__(var self) -> Self:
        return self^

    def __next__(mut self) raises StopIteration -> Self.T:
        if self._done:
            raise StopIteration()
        try:
            if not self._stmt.step_row():
                self._done = True
                raise StopIteration()
            return decode_row[Self.T](self._stmt)
        except:
            self._done = True
            raise StopIteration()


struct Query[T: _Base & Copyable](Movable):
    """Fluent, parameterized SQL query builder for struct ``T``."""

    var _conn: ArcPointer[_ConnState]
    var _table: String
    var _predicates: List[String]
    var _params: List[SqlValue]
    var _order_clauses: List[String]
    var _limit: Optional[Int]
    var _offset: Optional[Int]

    def __init__(
        out self,
        conn: ArcPointer[_ConnState],
        table: String,
    ):
        self._conn = conn.copy()
        self._table = table
        self._predicates = List[String]()
        self._params = List[SqlValue]()
        self._order_clauses = List[String]()
        self._limit = None
        self._offset = None

    # -- internal predicate helper -------------------------------------------

    def _add_cmp(var self, col: String, op: String, var val: SqlValue) -> Self:
        self._predicates.append(quote_ident(col) + " " + op + " ?")
        self._params.append(val^)
        return self^

    # -- equality / comparison predicates ------------------------------------

    def where_eq(var self, col: String, val: Int) -> Self:
        """Filter ``col = ?`` with an ``Int`` parameter."""
        return self^._add_cmp(col, "=", SqlValue.Integer(val))

    def where_eq(var self, col: String, val: Float64) -> Self:
        """Filter ``col = ?`` with a ``Float64`` parameter."""
        return self^._add_cmp(col, "=", SqlValue.Real(val))

    def where_eq(var self, col: String, val: Bool) -> Self:
        """Filter ``col = ?`` with a ``Bool`` parameter (1 or 0)."""
        return self^._add_cmp(col, "=", SqlValue.from_bool(val))

    def where_eq(var self, col: String, val: String) -> Self:
        """Filter ``col = ?`` with a ``String`` parameter."""
        return self^._add_cmp(col, "=", SqlValue.Text(val))

    def where_eq(var self, col: String, var val: SqlValue) -> Self:
        """Filter ``col = ?`` with a dynamic ``SqlValue`` parameter."""
        return self^._add_cmp(col, "=", val^)

    def where_ne(var self, col: String, val: Int) -> Self:
        """Filter ``col != ?``."""
        return self^._add_cmp(col, "!=", SqlValue.Integer(val))

    def where_ne(var self, col: String, val: String) -> Self:
        """Filter ``col != ?``."""
        return self^._add_cmp(col, "!=", SqlValue.Text(val))

    def where_ne(var self, col: String, var val: SqlValue) -> Self:
        """Filter ``col != ?``."""
        return self^._add_cmp(col, "!=", val^)

    def where_gt(var self, col: String, val: Int) -> Self:
        """Filter ``col > ?``."""
        return self^._add_cmp(col, ">", SqlValue.Integer(val))

    def where_gt(var self, col: String, val: Float64) -> Self:
        """Filter ``col > ?``."""
        return self^._add_cmp(col, ">", SqlValue.Real(val))

    def where_gt(var self, col: String, val: String) -> Self:
        """Filter ``col > ?``."""
        return self^._add_cmp(col, ">", SqlValue.Text(val))

    def where_gte(var self, col: String, val: Int) -> Self:
        """Filter ``col >= ?``."""
        return self^._add_cmp(col, ">=", SqlValue.Integer(val))

    def where_gte(var self, col: String, val: Float64) -> Self:
        """Filter ``col >= ?``."""
        return self^._add_cmp(col, ">=", SqlValue.Real(val))

    def where_lt(var self, col: String, val: Int) -> Self:
        """Filter ``col < ?``."""
        return self^._add_cmp(col, "<", SqlValue.Integer(val))

    def where_lt(var self, col: String, val: Float64) -> Self:
        """Filter ``col < ?``."""
        return self^._add_cmp(col, "<", SqlValue.Real(val))

    def where_lte(var self, col: String, val: Int) -> Self:
        """Filter ``col <= ?``."""
        return self^._add_cmp(col, "<=", SqlValue.Integer(val))

    def where_lte(var self, col: String, val: Float64) -> Self:
        """Filter ``col <= ?``."""
        return self^._add_cmp(col, "<=", SqlValue.Real(val))

    def where_like(var self, col: String, pattern: String) -> Self:
        """Filter ``col LIKE ?`` with a bound pattern."""
        return self^._add_cmp(col, "LIKE", SqlValue.Text(pattern))

    def where_is_null(var self, col: String) -> Self:
        """Filter ``col IS NULL``."""
        self._predicates.append(quote_ident(col) + " IS NULL")
        return self^

    def where_is_not_null(var self, col: String) -> Self:
        """Filter ``col IS NOT NULL``."""
        self._predicates.append(quote_ident(col) + " IS NOT NULL")
        return self^

    def where_in(var self, col: String, values: List[Int]) -> Self:
        """Filter ``col IN (?, ?, ...)`` for a list of integers."""
        if len(values) == 0:
            self._predicates.append("1 = 0")
            return self^
        var ph = String("")
        for i in range(len(values)):
            if i > 0:
                ph += ", "
            ph += "?"
            self._params.append(SqlValue.Integer(values[i]))
        self._predicates.append(quote_ident(col) + " IN (" + ph + ")")
        return self^

    def where_in_text(var self, col: String, values: List[String]) -> Self:
        """Filter ``col IN (?, ?, ...)`` for a list of strings."""
        if len(values) == 0:
            self._predicates.append("1 = 0")
            return self^
        var ph = String("")
        for i in range(len(values)):
            if i > 0:
                ph += ", "
            ph += "?"
            self._params.append(SqlValue.Text(values[i]))
        self._predicates.append(quote_ident(col) + " IN (" + ph + ")")
        return self^

    def where_in_values(var self, col: String, values: List[SqlValue]) -> Self:
        """Filter ``col IN (?, ?, ...)`` for dynamic ``SqlValue`` items."""
        if len(values) == 0:
            self._predicates.append("1 = 0")
            return self^
        var ph = String("")
        for i in range(len(values)):
            if i > 0:
                ph += ", "
            ph += "?"
            self._params.append(values[i].copy())
        self._predicates.append(quote_ident(col) + " IN (" + ph + ")")
        return self^

    def where_raw(
        var self, clause: String, params: List[SqlValue] = List[SqlValue]()
    ) -> Self:
        """Append a custom parameterized SQL predicate (e.g. ``"(a = ? OR b = ?)"``).
        """
        self._predicates.append("(" + clause + ")")
        for i in range(len(params)):
            self._params.append(params[i].copy())
        return self^

    # -- ordering & pagination -----------------------------------------------

    def order_by(var self, col: String, desc: Bool = False) -> Self:
        """Append an ``ORDER BY "col" [ASC|DESC]`` clause."""
        var dir = " DESC" if desc else " ASC"
        self._order_clauses.append(quote_ident(col) + dir)
        return self^

    def limit(var self, n: Int) -> Self:
        """Set ``LIMIT n``."""
        self._limit = n
        return self^

    def offset(var self, n: Int) -> Self:
        """Set ``OFFSET n``."""
        self._offset = n
        return self^

    # -- SQL assembly --------------------------------------------------------

    def _where_clause(self) -> String:
        if len(self._predicates) == 0:
            return String("")
        var out = String(" WHERE ")
        for i in range(len(self._predicates)):
            if i > 0:
                out += " AND "
            out += self._predicates[i]
        return out^

    def to_sql(self) -> String:
        """Render the complete parameterized ``SELECT`` statement."""
        var sql = build_select_sql[Self.T](self._table) + self._where_clause()
        if len(self._order_clauses) > 0:
            sql += " ORDER BY "
            for i in range(len(self._order_clauses)):
                if i > 0:
                    sql += ", "
                sql += self._order_clauses[i]
        if self._limit:
            sql += " LIMIT " + String(self._limit.value())
        if self._offset:
            if not self._limit:
                sql += " LIMIT -1"
            sql += " OFFSET " + String(self._offset.value())
        return sql^

    # -- execution -----------------------------------------------------------

    def all(self, capacity_hint: Int = 64) raises -> List[Self.T]:
        """Execute the query and decode all matching rows directly into ``List[T]``.
        """
        var sql = self.to_sql()
        var stmt = Statement(
            self._conn, sql, pooled=True, clear_on_release=False
        )
        if len(self._params) > 0:
            stmt.bind_values_static(Span(self._params))
        var cap = capacity_hint if capacity_hint > 0 else 0
        var results = List[Self.T](capacity=cap)
        while stmt.step_row():
            results.append(decode_row[Self.T](stmt))
        return results^

    def iter(self) raises -> ModelIter[Self.T]:
        """Stream all matching rows lazily with zero ``List`` allocation.

        Example::

            for user in users.select().where_eq("active", True).iter():
                total += user.score
        """
        var sql = self.to_sql()
        var stmt = Statement(
            self._conn, sql, pooled=True, clear_on_release=False
        )
        if len(self._params) > 0:
            stmt.bind_values_static(Span(self._params))
        return ModelIter[Self.T](stmt^)

    def first(var self) raises -> Optional[Self.T]:
        """Execute with ``LIMIT 1`` and return the first matching row, if any.
        """
        self._limit = 1
        var sql = self.to_sql()
        var stmt = Statement(
            self._conn, sql, pooled=True, clear_on_release=False
        )
        if len(self._params) > 0:
            stmt.bind_values_static(Span(self._params))
        if stmt.step_row():
            return decode_row[Self.T](stmt)
        return None

    def count(self) raises -> Int:
        """Execute ``SELECT COUNT(*) FROM ...`` matching the current predicates.
        """
        var sql = (
            "SELECT COUNT(*) FROM "
            + quote_ident(self._table)
            + self._where_clause()
        )
        var stmt = Statement(
            self._conn, sql, pooled=True, clear_on_release=False
        )
        if len(self._params) > 0:
            stmt.bind_values_static(Span(self._params))
        if stmt.step_row():
            return stmt.column_int(0)
        return 0

    def exists(self) raises -> Bool:
        """Return ``True`` if at least one row matches the current predicates.
        """
        var sql = (
            "SELECT 1 FROM "
            + quote_ident(self._table)
            + self._where_clause()
            + " LIMIT 1"
        )
        var stmt = Statement(
            self._conn, sql, pooled=True, clear_on_release=False
        )
        if len(self._params) > 0:
            stmt.bind_values_static(Span(self._params))
        return stmt.step_row()

    def delete(self) raises -> Int:
        """Delete all rows matching the current predicates; returns rows deleted.
        """
        var sql = (
            "DELETE FROM " + quote_ident(self._table) + self._where_clause()
        )
        var stmt = Statement(
            self._conn, sql, pooled=True, clear_on_release=False
        )
        if len(self._params) > 0:
            stmt.bind_values_static(Span(self._params))
        return stmt.exec()
