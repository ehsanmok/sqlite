"""Safe, Mojo-idiomatic transactions and nested savepoints.

Provides:

- ``TransactionMode`` enum (``Deferred``, ``Immediate``, ``Exclusive``).
- ``Transaction`` context manager supporting both:
  - ``with db.transaction():`` — auto-commit on clean exit, auto-rollback on error.
  - ``with db.transaction() as tx:`` — returns a ``TxControl`` handle so you
    can call ``tx.rollback()``, ``tx.commit()``, or ``with tx.savepoint("s"):``
    cleanly inside the block without ever needing ``_ = tx^``.
- ``Savepoint`` context manager (``with db.savepoint("sp"):`` or ``as sp:``)
  for composable nested transactions.
"""

from std.memory import ArcPointer, Pointer

from .cache import _ConnState
from .ffi import Sqlite3FFI


# -----------------------------------------------------------------------
# TransactionMode
# -----------------------------------------------------------------------


enum TransactionMode(Equatable, TrivialRegisterPassable):
    """SQLite transaction locking mode for ``BEGIN``."""

    case Deferred
    case Immediate
    case Exclusive

    def begin_sql(self) -> StaticString:
        """Return the ``BEGIN ...`` SQL statement for this mode."""
        if self == TransactionMode.Immediate:
            return "BEGIN IMMEDIATE"
        if self == TransactionMode.Exclusive:
            return "BEGIN EXCLUSIVE"
        return "BEGIN DEFERRED"


def _quote_ident(name: StringSpan) -> String:
    """Safely quote a SQLite identifier (e.g. savepoint name) with double quotes.
    """
    var s = String(name)
    return '"' + s.replace('"', '""') + '"'


# -----------------------------------------------------------------------
# Savepoint
# -----------------------------------------------------------------------


struct SavepointControl[origin: MutOrigin](Copyable, Movable):
    """Control handle bound by ``with db.savepoint("sp") as sp:``.

    Origin-bound to the enclosing ``Savepoint``, so the borrow checker prevents
    ``sp`` from escaping the ``with`` block. Allows early ``sp.release()`` or
    non-raising ``sp.rollback()`` while ``Savepoint.__exit__`` guarantees cleanup.
    """

    var _conn: ArcPointer[_ConnState]
    var _quoted_name: String
    var _done_ptr: Pointer[Bool, Self.origin]

    def __init__(
        out self,
        conn: ArcPointer[_ConnState],
        quoted_name: String,
        done_ptr: Pointer[Bool, Self.origin],
    ):
        self._conn = conn.copy()
        self._quoted_name = quoted_name
        self._done_ptr = done_ptr

    def is_active(self) -> Bool:
        """Return ``True`` if this savepoint has not yet been released or rolled back.
        """
        return not self._done_ptr[]

    def release(self) raises:
        """Release (commit) this savepoint early."""
        if not self._done_ptr[]:
            self._conn[].ffi[].exec(
                self._conn[].handle, "RELEASE SAVEPOINT " + self._quoted_name
            )
            self._done_ptr[] = True

    def rollback(self) raises:
        """Roll back to this savepoint and release it without raising."""
        if not self._done_ptr[]:
            self._conn[].ffi[].exec(
                self._conn[].handle,
                "ROLLBACK TO SAVEPOINT " + self._quoted_name,
            )
            self._conn[].ffi[].exec(
                self._conn[].handle, "RELEASE SAVEPOINT " + self._quoted_name
            )
            self._done_ptr[] = True


struct Savepoint(Movable):
    """RAII / context-manager guard for a SQLite ``SAVEPOINT``.

    Supports arbitrary nesting inside an active ``Transaction`` or standalone::

        with db.transaction():
            db.execute("INSERT INTO log VALUES ('outer')")
            try:
                with db.savepoint("inner"):
                    db.execute("INSERT INTO log VALUES ('inner')")
                    raise Error("abort inner only")
            except:
                pass
            # 'outer' is still intact and commits when the outer block exits!

    You can also roll back a savepoint without raising::

        with db.savepoint("check") as sp:
            db.execute("UPDATE items SET qty = qty - 1 WHERE id = 1")
            if not valid:
                sp.rollback()
    """

    var _conn: ArcPointer[_ConnState]
    var _quoted_name: String
    var _done: Bool

    def __init__(
        out self, conn: ArcPointer[_ConnState], name: StringSpan
    ) raises:
        """Begin a new savepoint ``name`` on ``conn``."""
        self._conn = conn.copy()
        self._quoted_name = _quote_ident(name)
        self._done = False
        self._conn[].ffi[].exec(
            self._conn[].handle, "SAVEPOINT " + self._quoted_name
        )

    def __deinit__(deinit self):
        """Roll back and release if destroyed without explicit release/rollback.
        """
        if not self._done:
            try:
                self._conn[].ffi[].exec(
                    self._conn[].handle,
                    "ROLLBACK TO SAVEPOINT " + self._quoted_name,
                )
                self._conn[].ffi[].exec(
                    self._conn[].handle,
                    "RELEASE SAVEPOINT " + self._quoted_name,
                )
            except:
                pass

    def is_active(self) -> Bool:
        """Return ``True`` if the savepoint is still open."""
        return not self._done

    def release(mut self) raises:
        """Release (commit) this savepoint."""
        if not self._done:
            self._conn[].ffi[].exec(
                self._conn[].handle, "RELEASE SAVEPOINT " + self._quoted_name
            )
            self._done = True

    def rollback(mut self) raises:
        """Roll back changes since this savepoint and pop it from the stack."""
        if not self._done:
            self._conn[].ffi[].exec(
                self._conn[].handle,
                "ROLLBACK TO SAVEPOINT " + self._quoted_name,
            )
            self._conn[].ffi[].exec(
                self._conn[].handle, "RELEASE SAVEPOINT " + self._quoted_name
            )
            self._done = True

    def __enter__(mut self) -> SavepointControl[origin_of(self._done)]:
        """Enter the savepoint block and return an origin-bound ``SavepointControl``.
        """
        return SavepointControl[origin_of(self._done)](
            self._conn, self._quoted_name, Pointer(to=self._done)
        )

    def __exit__(mut self) raises:
        """Release the savepoint on clean exit."""
        self.release()

    def __exit__(mut self, err: Error) -> Bool:
        """Roll back and release the savepoint on error, then re-raise."""
        try:
            self.rollback()
        except:
            pass
        return False


# -----------------------------------------------------------------------
# Transaction
# -----------------------------------------------------------------------


struct TxControl[origin: MutOrigin](Copyable, Movable):
    """Origin-bound control handle returned by ``with db.transaction() as tx:``.

    Lets you roll back conditionally without raising, commit early, or open
    nested savepoints — completely eliminating manual ``_ = tx^`` workarounds::

        with db.transaction() as tx:
            db.execute("UPDATE accounts SET balance = balance - 100 WHERE id = 1")
            if check_failed:
                tx.rollback()
                return
            with tx.savepoint("audit"):
                db.execute("INSERT INTO audit VALUES ('debit')")
    """

    var _conn: ArcPointer[_ConnState]
    var _done_ptr: Pointer[Bool, Self.origin]

    def __init__(
        out self,
        conn: ArcPointer[_ConnState],
        done_ptr: Pointer[Bool, Self.origin],
    ):
        self._conn = conn.copy()
        self._done_ptr = done_ptr

    def is_active(self) -> Bool:
        """Return ``True`` if the transaction has not been committed or rolled back.
        """
        return not self._done_ptr[]

    def commit(self) raises:
        """Commit the transaction immediately (``__exit__`` becomes a no-op)."""
        if not self._done_ptr[]:
            self._conn[].ffi[].exec(self._conn[].handle, "COMMIT")
            self._done_ptr[] = True

    def rollback(self) raises:
        """Roll back the transaction without raising (``__exit__`` becomes a no-op).
        """
        if not self._done_ptr[]:
            self._conn[].ffi[].exec(self._conn[].handle, "ROLLBACK")
            self._done_ptr[] = True

    def savepoint(self, name: StringSpan) raises -> Savepoint:
        """Create a nested ``Savepoint`` inside this transaction."""
        return Savepoint(self._conn, name)


struct Transaction(Movable):
    """RAII / context-manager transaction guard.

    Obtain via ``db.transaction()`` or ``db.transaction(TransactionMode.Immediate)``.

    **Recommended usage (auto-commit / auto-rollback)**::

        with db.transaction():
            db.execute("INSERT INTO orders VALUES (1, 'Alice')")
            db.execute("INSERT INTO line_items VALUES (1, 42, 3)")

    **Conditional rollback or nested savepoints (no ``_ = tx^`` needed)**::

        with db.transaction() as tx:
            db.execute("INSERT INTO orders VALUES (1, 'Alice')")
            if not verify_inventory(db):
                tx.rollback()
    """

    var _conn: ArcPointer[_ConnState]
    var _done: Bool

    def __init__(
        out self,
        conn: ArcPointer[_ConnState],
        mode: TransactionMode = TransactionMode.Deferred,
    ) raises:
        """Issue ``BEGIN [DEFERRED|IMMEDIATE|EXCLUSIVE]`` on ``conn``."""
        self._conn = conn.copy()
        self._done = False
        self._conn[].ffi[].exec(self._conn[].handle, mode.begin_sql())

    def __deinit__(deinit self):
        """Issue ``ROLLBACK`` if neither committed nor rolled back."""
        if not self._done:
            try:
                self._conn[].ffi[].exec(self._conn[].handle, "ROLLBACK")
            except:
                pass

    def is_active(self) -> Bool:
        """Return ``True`` while the transaction is still open."""
        return not self._done

    def commit(mut self) raises:
        """Commit the transaction; subsequent commit/rollback calls are no-ops.
        """
        if not self._done:
            self._conn[].ffi[].exec(self._conn[].handle, "COMMIT")
            self._done = True

    def rollback(mut self) raises:
        """Explicitly roll back the transaction; subsequent calls are no-ops."""
        if not self._done:
            self._conn[].ffi[].exec(self._conn[].handle, "ROLLBACK")
            self._done = True

    def savepoint(self, name: StringSpan) raises -> Savepoint:
        """Open a nested ``Savepoint`` inside this transaction."""
        return Savepoint(self._conn, name)

    # -- context-manager protocol --------------------------------------------

    def __enter__(mut self) -> TxControl[origin_of(self._done)]:
        """Enter the ``with`` block and return an origin-bound ``TxControl``."""
        return TxControl[origin_of(self._done)](
            self._conn, Pointer(to=self._done)
        )

    def __exit__(mut self) raises:
        """Commit on clean exit (no-op if already committed or rolled back)."""
        self.commit()

    def __exit__(mut self, err: Error) -> Bool:
        """Roll back on exception and re-raise the original error."""
        try:
            self.rollback()
        except:
            pass
        return False
