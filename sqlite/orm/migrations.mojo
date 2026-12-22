"""Versioned, transactional schema migrations (``Migration`` & ``Migrator``).

Tracks applied migrations in a metadata table (default ``_sqlite_migrations``),
applies pending migrations in ascending version order inside individual atomic
transactions, and supports rolling back the latest migration or rolling back to
any target version.

Example::

    var m = Migrator(db)
    m.add(1, "create_users",
        up_sql="CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
        down_sql="DROP TABLE users",
    )
    m.add(2, "add_email",
        up_sql="ALTER TABLE users ADD COLUMN email TEXT",
        down_sql="ALTER TABLE users DROP COLUMN email",
    )
    var applied = m.migrate()  # applies 1 and 2 atomically
"""

from std.collections import Dict
from std.memory import ArcPointer

from ..cache import _ConnState
from ..db import Database, Statement
from ..tx import Transaction
from .schema import quote_ident


struct Migration(Copyable, Movable):
    """A single versioned forward/backward SQL schema migration."""

    var version: Int
    var name: String
    var up_sql: String
    var down_sql: String

    def __init__(
        out self,
        version: Int,
        name: String,
        up_sql: String,
        down_sql: String = "",
    ):
        self.version = version
        self.name = name
        self.up_sql = up_sql
        self.down_sql = down_sql


struct Migrator(Movable):
    """Transactional schema migration runner backed by ``_sqlite_migrations``.
    """

    var _conn: ArcPointer[_ConnState]
    var _meta_table: String
    var _migrations: List[Migration]

    def __init__(
        out self,
        db: Database,
        meta_table: String = "_sqlite_migrations",
    ):
        """Create a ``Migrator`` bound to ``db``."""
        self._conn = db._conn.copy()
        self._meta_table = meta_table
        self._migrations = List[Migration]()

    def add(
        mut self,
        version: Int,
        name: String,
        up_sql: String,
        down_sql: String = "",
    ):
        """Register a migration (versions are sorted before execution)."""
        self._migrations.append(Migration(version, name, up_sql, down_sql))

    def _ensure_meta_table(self) raises:
        var sql = (
            "CREATE TABLE IF NOT EXISTS "
            + quote_ident(self._meta_table)
            + " ("
            + '"version" INTEGER PRIMARY KEY, '
            + '"name" TEXT NOT NULL, '
            + "\"applied_at\" TEXT NOT NULL DEFAULT (datetime('now'))"
            + ")"
        )
        self._conn[].ffi[].exec(self._conn[].handle, sql)

    def _sorted_indices(self) -> List[Int]:
        """Return indices into ``_migrations`` sorted by ascending ``version``.
        """
        var n = len(self._migrations)
        var order = List[Int](capacity=n)
        for i in range(n):
            order.append(i)
        # Insertion sort (migration lists are small and usually already sorted).
        for i in range(1, n):
            var key = order[i]
            var key_v = self._migrations[key].version
            var j = i - 1
            while j >= 0 and self._migrations[order[j]].version > key_v:
                order[j + 1] = order[j]
                j -= 1
            order[j + 1] = key
        return order^

    def applied_versions(self) raises -> List[Int]:
        """Return all applied migration versions in ascending order."""
        self._ensure_meta_table()
        var sql = (
            'SELECT "version" FROM '
            + quote_ident(self._meta_table)
            + ' ORDER BY "version" ASC'
        )
        var stmt = Statement(self._conn, sql, pooled=True)
        var out = List[Int]()
        while stmt.step_row():
            out.append(stmt.column_int(0))
        return out^

    def current_version(self) raises -> Int:
        """Return the highest applied version, or ``0`` if none applied."""
        var applied = self.applied_versions()
        if len(applied) == 0:
            return 0
        return applied[len(applied) - 1]

    def pending_count(self) raises -> Int:
        """Return how many registered migrations have not yet been applied."""
        var applied = self.applied_versions()
        var applied_set = Dict[Int, Bool]()
        for i in range(len(applied)):
            applied_set[applied[i]] = True
        var pending = 0
        for i in range(len(self._migrations)):
            if self._migrations[i].version not in applied_set:
                pending += 1
        return pending

    def migrate(self) raises -> Int:
        """Apply all pending migrations in version order; returns count applied.
        """
        self._ensure_meta_table()
        var applied = self.applied_versions()
        var applied_set = Dict[Int, Bool]()
        for i in range(len(applied)):
            applied_set[applied[i]] = True

        var order = self._sorted_indices()
        var count = 0
        var insert_meta = (
            "INSERT INTO "
            + quote_ident(self._meta_table)
            + ' ("version", "name") VALUES (?, ?)'
        )

        for i in range(len(order)):
            ref mig = self._migrations[order[i]]
            if mig.version in applied_set:
                continue
            with Transaction(self._conn):
                self._conn[].ffi[].exec(self._conn[].handle, mig.up_sql)
                var stmt = Statement(self._conn, insert_meta, pooled=True)
                stmt.bind_int(1, mig.version)
                stmt.bind_text_static(2, mig.name)
                _ = stmt.step_row()
            applied_set[mig.version] = True
            count += 1
        return count

    def _find_migration(self, version: Int) -> Int:
        for i in range(len(self._migrations)):
            if self._migrations[i].version == version:
                return i
        return -1

    def rollback_last(self) raises -> Bool:
        """Roll back the most recently applied migration; returns ``True`` if one ran.
        """
        var applied = self.applied_versions()
        if len(applied) == 0:
            return False
        var last_v = applied[len(applied) - 1]
        var idx = self._find_migration(last_v)
        if idx < 0:
            raise Error(
                "sqlite.orm.Migrator: no registered migration for version "
                + String(last_v)
            )
        ref mig = self._migrations[idx]
        if mig.down_sql.byte_length() == 0:
            raise Error(
                "sqlite.orm.Migrator: migration "
                + String(last_v)
                + " ("
                + mig.name
                + ") has no down_sql"
            )
        var delete_meta = (
            "DELETE FROM "
            + quote_ident(self._meta_table)
            + ' WHERE "version" = ?'
        )
        with Transaction(self._conn):
            self._conn[].ffi[].exec(self._conn[].handle, mig.down_sql)
            var stmt = Statement(self._conn, delete_meta, pooled=True)
            stmt.bind_int(1, last_v)
            _ = stmt.step_row()
        return True

    def rollback_to(self, target_version: Int) raises -> Int:
        """Roll back all applied migrations with ``version > target_version``.
        """
        var rolled = 0
        while self.current_version() > target_version:
            if not self.rollback_last():
                break
            rolled += 1
        return rolled
