"""Compile-time SQL generation, table constraints, foreign keys, and indexes.

Uses ``reflect[T]`` at compile time to derive column lists, placeholders, and
SQL templates with zero runtime reflection overhead.
"""

from .codec import is_nullable_type, sql_type_for


# -----------------------------------------------------------------------
# Identifier quoting
# -----------------------------------------------------------------------


def quote_ident(name: StringSpan) -> String:
    """Safely double-quote a SQLite table or column identifier."""
    var s = String(name)
    return '"' + s.replace('"', '""') + '"'


# -----------------------------------------------------------------------
# Foreign keys, indexes, and table options
# -----------------------------------------------------------------------


enum OnDelete(Equatable, TrivialRegisterPassable):
    """Referential action for ``FOREIGN KEY ... ON DELETE``."""

    case NoAction
    case Restrict
    case Cascade
    case SetNull
    case SetDefault

    def sql_clause(self) -> StaticString:
        """Return the SQL clause for this ``ON DELETE`` action."""
        if self == OnDelete.Restrict:
            return "RESTRICT"
        if self == OnDelete.Cascade:
            return "CASCADE"
        if self == OnDelete.SetNull:
            return "SET NULL"
        if self == OnDelete.SetDefault:
            return "SET DEFAULT"
        return "NO ACTION"


struct ForeignKey(Copyable, Movable):
    """Foreign key constraint definition for ``TableOptions``."""

    var column: String
    var ref_table: String
    var ref_column: String
    var on_delete: OnDelete

    def __init__(
        out self,
        column: String,
        ref_table: String,
        ref_column: String = "id",
        on_delete: OnDelete = OnDelete.NoAction,
    ):
        self.column = column
        self.ref_table = ref_table
        self.ref_column = ref_column
        self.on_delete = on_delete

    def to_sql(self) -> String:
        """Render the ``FOREIGN KEY (...) REFERENCES ...`` constraint clause."""
        return (
            "FOREIGN KEY ("
            + quote_ident(self.column)
            + ") REFERENCES "
            + quote_ident(self.ref_table)
            + " ("
            + quote_ident(self.ref_column)
            + ") ON DELETE "
            + String(self.on_delete.sql_clause())
        )


struct IndexDef(Copyable, Movable):
    """Index definition created alongside a table."""

    var name: String
    var columns: List[String]
    var unique: Bool

    def __init__(
        out self,
        name: String,
        var columns: List[String],
        unique: Bool = False,
    ):
        self.name = name
        self.columns = columns^
        self.unique = unique

    def to_sql(self, table: String) -> String:
        """Render ``CREATE [UNIQUE] INDEX IF NOT EXISTS ...``."""
        var cols = String("")
        for i in range(len(self.columns)):
            if i > 0:
                cols += ", "
            cols += quote_ident(self.columns[i])
        var prefix = (
            "CREATE UNIQUE INDEX IF NOT EXISTS " if self.unique else "CREATE INDEX IF NOT EXISTS "
        )
        return (
            prefix
            + quote_ident(self.name)
            + " ON "
            + quote_ident(table)
            + " ("
            + cols
            + ")"
        )


struct TableOptions(Copyable, Movable):
    """Schema options for ``Table[T]`` DDL and primary-key CRUD operations.

    Defaults:
    - ``primary_key = ""`` (if empty, ``create_table`` emits plain columns;
      set e.g. ``primary_key="id"`` to emit ``PRIMARY KEY`` and enable
      ``find_by_id`` / ``update_by_id`` / ``delete_by_id``).
    - ``autoincrement = False`` (adds ``AUTOINCREMENT`` to an ``INTEGER PRIMARY KEY``).
    - ``not_null_non_optional = True`` (non-``Optional`` fields get ``NOT NULL``).
    - ``strict = False`` (adds SQLite ``STRICT`` table mode when ``True``).
    """

    var primary_key: String
    var autoincrement: Bool
    var not_null_non_optional: Bool
    var unique_columns: List[String]
    var foreign_keys: List[ForeignKey]
    var indexes: List[IndexDef]
    var strict: Bool

    def __init__(
        out self,
        *,
        primary_key: String = "",
        autoincrement: Bool = False,
        not_null_non_optional: Bool = True,
        strict: Bool = False,
    ):
        self.primary_key = primary_key
        self.autoincrement = autoincrement
        self.not_null_non_optional = not_null_non_optional
        self.unique_columns = List[String]()
        self.foreign_keys = List[ForeignKey]()
        self.indexes = List[IndexDef]()
        self.strict = strict

    def with_unique(var self, column: String) -> Self:
        """Add a ``UNIQUE`` constraint on ``column``."""
        self.unique_columns.append(column)
        return self^

    def with_foreign_key(var self, var fk: ForeignKey) -> Self:
        """Add a ``FOREIGN KEY`` constraint to the table."""
        self.foreign_keys.append(fk^)
        return self^

    def with_index(
        var self, name: String, column: String, unique: Bool = False
    ) -> Self:
        """Add a single-column index created with the table."""
        var cols = List[String]()
        cols.append(column)
        self.indexes.append(IndexDef(name, cols^, unique=unique))
        return self^

    def with_composite_index(
        var self, name: String, var columns: List[String], unique: Bool = False
    ) -> Self:
        """Add a multi-column index created with the table."""
        self.indexes.append(IndexDef(name, columns^, unique=unique))
        return self^


# -----------------------------------------------------------------------
# Compile-time field metadata & SQL builders
# -----------------------------------------------------------------------


def mapped_column_count[T: AnyType]() -> Int:
    """Return the number of SQL-mapped fields on struct ``T`` at compile time.
    """
    comptime count = reflect[T].field_count()
    comptime types = reflect[T].field_types()
    var n = 0
    comptime for idx in range(count):
        comptime if sql_type_for[types[idx]]() != "":
            n += 1
    return n


def has_column[T: AnyType](name: StringSpan) -> Bool:
    """Return ``True`` if struct ``T`` has a SQL-mapped field named ``name``."""
    comptime count = reflect[T].field_count()
    comptime names = reflect[T].field_names()
    comptime types = reflect[T].field_types()
    var target = String(name)
    comptime for idx in range(count):
        comptime if sql_type_for[types[idx]]() != "":
            comptime field_name = names[idx]
            if String(field_name) == target:
                return True
    return False


def column_list_sql[T: AnyType](table_alias: String = "") -> String:
    """Build the quoted column projection list for struct ``T``."""
    comptime count = reflect[T].field_count()
    comptime names = reflect[T].field_names()
    comptime types = reflect[T].field_types()
    var prefix = (
        quote_ident(table_alias) + "."
    ) if table_alias.byte_length() > 0 else String("")
    var out = String("")
    var first = True
    comptime for idx in range(count):
        comptime if sql_type_for[types[idx]]() != "":
            comptime field_name = names[idx]
            if not first:
                out += ", "
            out += prefix + quote_ident(field_name)
            first = False
    return out^


def placeholder_list_sql[T: AnyType]() -> String:
    """Build ``?, ?, ...`` matching ``mapped_column_count[T]()``."""
    comptime n = mapped_column_count[T]()
    var out = String("")
    for i in range(n):
        if i > 0:
            out += ", "
        out += "?"
    return out^


def build_create_table_sql[
    T: AnyType
](table: String, options: TableOptions = TableOptions()) -> String:
    """Generate ``CREATE TABLE IF NOT EXISTS ...`` DDL for struct ``T``."""
    comptime count = reflect[T].field_count()
    comptime names = reflect[T].field_names()
    comptime types = reflect[T].field_types()

    var col_defs = String("")
    var first = True

    comptime for idx in range(count):
        comptime field_name = names[idx]
        comptime field_type = types[idx]
        comptime sql_type = sql_type_for[field_type]()
        comptime nullable = is_nullable_type[field_type]()

        comptime if sql_type != "":
            if not first:
                col_defs += ", "
            var fname = String(field_name)
            col_defs += quote_ident(fname) + " " + String(sql_type)
            if options.primary_key == fname:
                col_defs += " PRIMARY KEY"
                if options.autoincrement and String(sql_type) == "INTEGER":
                    col_defs += " AUTOINCREMENT"
            else:
                if options.not_null_non_optional and not nullable:
                    col_defs += " NOT NULL"
                for u in range(len(options.unique_columns)):
                    if options.unique_columns[u] == fname:
                        col_defs += " UNIQUE"
                        break
            first = False

    for i in range(len(options.foreign_keys)):
        col_defs += ", " + options.foreign_keys[i].to_sql()

    var sql = (
        "CREATE TABLE IF NOT EXISTS "
        + quote_ident(table)
        + " ("
        + col_defs
        + ")"
    )
    if options.strict:
        sql += " STRICT"
    return sql^


def build_insert_sql[T: AnyType](table: String) -> String:
    """Generate ``INSERT INTO "table" ("c1", ...) VALUES (?, ...)``."""
    return (
        "INSERT INTO "
        + quote_ident(table)
        + " ("
        + column_list_sql[T]()
        + ") VALUES ("
        + placeholder_list_sql[T]()
        + ")"
    )


def build_batch_insert_sql[
    T: AnyType
](table: String, batch_size: Int) -> String:
    """Generate a multi-row ``INSERT INTO "table" (...) VALUES (...), (...), ...``.
    """
    var row_ph = "(" + placeholder_list_sql[T]() + ")"
    var sql = (
        "INSERT INTO "
        + quote_ident(table)
        + " ("
        + column_list_sql[T]()
        + ") VALUES "
    )
    for i in range(batch_size):
        if i > 0:
            sql += ","
        sql += row_ph
    return sql^


def build_upsert_sql[T: AnyType](table: String, conflict_col: String) -> String:
    """Generate ``INSERT INTO ... ON CONFLICT("col") DO UPDATE SET ...``."""
    comptime count = reflect[T].field_count()
    comptime names = reflect[T].field_names()
    comptime types = reflect[T].field_types()

    var updates = String("")
    var first = True
    comptime for idx in range(count):
        comptime if sql_type_for[types[idx]]() != "":
            comptime field_name = names[idx]
            var fname = String(field_name)
            if fname != conflict_col:
                if not first:
                    updates += ", "
                var q = quote_ident(fname)
                updates += q + " = excluded." + q
                first = False

    if updates.byte_length() == 0:
        return (
            build_insert_sql[T](table)
            + " ON CONFLICT("
            + quote_ident(conflict_col)
            + ") DO NOTHING"
        )
    return (
        build_insert_sql[T](table)
        + " ON CONFLICT("
        + quote_ident(conflict_col)
        + ") DO UPDATE SET "
        + updates
    )


def build_select_sql[T: AnyType](table: String) -> String:
    """Generate ``SELECT "c1", ... FROM "table"`` with explicit column order."""
    return "SELECT " + column_list_sql[T]() + " FROM " + quote_ident(table)


def build_update_by_pk_sql[T: AnyType](table: String, pk_col: String) -> String:
    """Generate ``UPDATE "table" SET "c1" = ?, ... WHERE "pk" = ?``."""
    comptime count = reflect[T].field_count()
    comptime names = reflect[T].field_names()
    comptime types = reflect[T].field_types()

    var sets = String("")
    var first = True
    comptime for idx in range(count):
        comptime if sql_type_for[types[idx]]() != "":
            comptime field_name = names[idx]
            if not first:
                sets += ", "
            sets += quote_ident(field_name) + " = ?"
            first = False

    return (
        "UPDATE "
        + quote_ident(table)
        + " SET "
        + sets
        + " WHERE "
        + quote_ident(pk_col)
        + " = ?"
    )


def build_delete_by_pk_sql(table: String, pk_col: String) -> String:
    """Generate ``DELETE FROM "table" WHERE "pk" = ?``."""
    return (
        "DELETE FROM "
        + quote_ident(table)
        + " WHERE "
        + quote_ident(pk_col)
        + " = ?"
    )
