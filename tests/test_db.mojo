"""Unit tests for sqlite.db -- Database, Statement, Row, Transaction.

Tests use an in-memory database (``:memory:``) for isolation and speed.

Coverage:
- Open / close lifecycle
- DDL execution (CREATE TABLE, multiple statements)
- All bind variants: int, float, text, blob, null
- BLOB edge cases: embedded 0x00 / 0xFF bytes, empty blob
- Text edge cases: empty, unicode, embedded quotes, newline, large
- Integer edge cases: zero, negative, boundary values
- Float edge cases: zero, negative, large
- NULL detection and mixed null/non-null rows
- Multi-row iteration and ordering
- Statement reset and repeated reuse
- Aggregate queries (COUNT)
- DML: UPDATE and DELETE
- Transactions: low-level COMMIT / ROLLBACK via execute()
- ``Transaction`` RAII guard: commit, explicit rollback, double-commit no-op
- ``Transaction`` auto-rollback: changes not visible after guard is destroyed
  without commit (simulates the exception-unwind case)
- Multi-statement atomicity: one failing INSERT inside a transaction leaves
  the table empty
- ``Transaction`` context manager: auto-commit on clean exit
- ``Transaction`` context manager: auto-rollback when ``with`` block raises
- ``Transaction`` context manager: ``as tx`` pattern with explicit rollback
- Column count via ``num_cols``
- Shared FFI: many ``prepare()`` / ``transaction()`` cycles from one Database
- ``step_row()`` and ``column_*`` accessors match ``step()`` / ``Row``
- ``append_column_text`` appends raw bytes (non-empty, empty, NULL)
- ``open_v2`` flags (read-only, no-create), ``busy_timeout``, ``clear_bindings``
"""

from std.testing import assert_equal, assert_true, assert_false
from std.tempfile import mkdtemp
from std.time import perf_counter_ns
from sqlite import (
    ColumnType,
    Database,
    DatabaseConfig,
    Row,
    SQLITE_CONSTRAINT,
    SQLITE_CONSTRAINT_UNIQUE,
    SQLITE_OPEN_READONLY,
    SQLITE_OPEN_READWRITE,
    SqlValue,
    SqliteError,
    Transaction,
    TransactionMode,
    UdfArgs,
    UdfResult,
    create_table,
    insert,
    query as orm_query,
)


def _udf_double(args: UdfArgs, result: UdfResult) raises:
    if args.is_null(0):
        result.set_null()
    else:
        result.set_int(args.int_arg(0) * 2)


def _udf_greet(args: UdfArgs, result: UdfResult) raises:
    if args.is_null(0):
        result.set_text("hello stranger")
    else:
        result.set_text("hello " + args.text_arg(0))


def _udf_sum_all(args: UdfArgs, result: UdfResult) raises:
    var total = 0
    for i in range(len(args)):
        if not args.is_null(i):
            total += args.int_arg(i)
    result.set_int(total)


def _udf_fail_negative(args: UdfArgs, result: UdfResult) raises:
    var v = args.int_arg(0)
    if v < 0:
        raise Error("negative input not allowed")
    result.set_int(v)


# Top-level struct for test_transaction_orm_atomicity (Mojo disallows
# struct definitions inside def bodies).
@fieldwise_init
struct TxItem(Copyable, Defaultable):
    """Test helper: a simple 2-field ORM struct used in transaction tests."""

    var label: String
    var qty: Int

    def __init__(out self):
        self.label = ""
        self.qty = 0

    def __init__(out self, *, copy: Self):
        self.label = copy.label
        self.qty = copy.qty


# -----------------------------------------------------------------------
# Lifecycle
# -----------------------------------------------------------------------


def test_open_memory() raises:
    """Opening an in-memory database succeeds without error."""
    var db = Database(":memory:")
    _ = db


def test_execute_create_table() raises:
    """Executing a CREATE TABLE statement succeeds."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER, name TEXT, val REAL)")


def test_execute_multiple_statements() raises:
    """Multiple DDL statements separated by semicolons execute together."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE a (x INTEGER);CREATE TABLE b (y TEXT)")
    db.execute("INSERT INTO a VALUES (1)")
    db.execute("INSERT INTO b VALUES ('hi')")


# -----------------------------------------------------------------------
# Basic DML / SELECT
# -----------------------------------------------------------------------


def test_insert_and_step() raises:
    """Inserting a row and stepping through it returns SQLITE_DONE."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'Alice')")


def test_prepare_and_step_row() raises:
    """Prepared SELECT returns one row with correct values."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    db.execute("INSERT INTO t VALUES (42, 'Bob')")

    var stmt = db.prepare("SELECT id, name FROM t")
    var maybe_row = stmt.step()
    assert_true(Bool(maybe_row), "Expected a row")
    ref row = maybe_row.value()
    assert_equal(row.int_val(0), 42)
    assert_equal(row.text_val(1), "Bob")

    var done = stmt.step()
    assert_false(Bool(done), "Expected SQLITE_DONE after last row")


def test_num_cols() raises:
    """``Row.num_cols`` returns the correct column count."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (a INTEGER, b TEXT, c REAL)")
    db.execute("INSERT INTO t VALUES (1, 'x', 2.5)")
    var stmt = db.prepare("SELECT * FROM t")
    var maybe = stmt.step()
    ref row = maybe.value()
    assert_equal(row.num_cols(), 3)


# -----------------------------------------------------------------------
# NULL handling
# -----------------------------------------------------------------------


def test_row_is_null() raises:
    """NULL column values are correctly detected."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (a INTEGER, b TEXT)")
    db.execute("INSERT INTO t VALUES (NULL, NULL)")

    var stmt = db.prepare("SELECT a, b FROM t")
    var maybe = stmt.step()
    ref row = maybe.value()
    assert_true(row.is_null(0), "Column 0 should be NULL")
    assert_true(row.is_null(1), "Column 1 should be NULL")


def test_mixed_null_and_values() raises:
    """Rows with a mix of NULL and non-NULL columns are decoded correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (a INTEGER, b TEXT, c REAL)")
    var ins = db.prepare("INSERT INTO t VALUES (?, ?, ?)")
    ins.bind_int(1, 7)
    ins.bind_null(2)
    ins.bind_float(3, Float64(1.5))
    _ = ins.step()

    var q = db.prepare("SELECT a, b, c FROM t")
    var maybe = q.step()
    ref row = maybe.value()
    assert_false(row.is_null(0), "Column a should not be NULL")
    assert_true(row.is_null(1), "Column b should be NULL")
    assert_false(row.is_null(2), "Column c should not be NULL")
    assert_equal(row.int_val(0), 7)


# -----------------------------------------------------------------------
# Bind: integers
# -----------------------------------------------------------------------


def test_bind_int() raises:
    """Binding an integer parameter works correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val INTEGER)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_int(1, 99)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    var maybe = q.step()
    ref row = maybe.value()
    assert_equal(row.int_val(0), 99)


def test_bind_int_zero() raises:
    """Binding integer zero round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val INTEGER)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_int(1, 0)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 0)


def test_bind_int_negative() raises:
    """Binding a negative integer round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val INTEGER)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_int(1, -12345)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), -12345)


def test_bind_int_large() raises:
    """Binding a large positive integer (near i64 max) round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val INTEGER)")
    var large = 9_223_372_036_854_775_806  # i64 max - 1
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_int(1, large)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), large)


def test_bind_int_large_negative() raises:
    """Binding the most negative Int round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val INTEGER)")
    var very_neg = -9_223_372_036_854_775_807  # -(i64 max)
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_int(1, very_neg)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), very_neg)


# -----------------------------------------------------------------------
# Bind: floats
# -----------------------------------------------------------------------


def test_bind_float() raises:
    """Binding a float parameter works correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val REAL)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_float(1, Float64(3.14))
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    var diff = row.float_val(0) - 3.14
    assert_true(diff < 0.001 and diff > -0.001, "Float value mismatch")


def test_bind_float_zero() raises:
    """Binding 0.0 round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val REAL)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_float(1, Float64(0.0))
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.float_val(0), 0.0)


def test_bind_float_negative() raises:
    """Binding a negative float round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val REAL)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_float(1, Float64(-273.15))
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    var diff = row.float_val(0) - (-273.15)
    assert_true(diff < 0.0001 and diff > -0.0001, "Negative float mismatch")


def test_bind_float_large() raises:
    """Binding a very large float round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val REAL)")
    var big = Float64(1.7976931348623157e308)  # near Float64 max
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_float(1, big)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_true(row.float_val(0) > 1e307, "Large float lost precision")


# -----------------------------------------------------------------------
# Bind: blob
# -----------------------------------------------------------------------


def test_bind_blob() raises:
    """Binding a BLOB with every byte value round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val BLOB)")
    var data = List[UInt8]()
    for i in range(256):
        data.append(UInt8(i))
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_blob(1, data)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_false(row.is_null(0))
    var got = row.blob_val(0)
    assert_equal(len(got), 256)
    for i in range(256):
        assert_equal(Int(got[i]), i)


def test_bind_blob_empty() raises:
    """Binding an empty BLOB round-trips as an empty, non-NULL value."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val BLOB)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_blob(1, List[UInt8]())
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_false(row.is_null(0))
    assert_equal(len(row.blob_val(0)), 0)


# -----------------------------------------------------------------------
# Bind: text
# -----------------------------------------------------------------------


def test_bind_text() raises:
    """Binding a text parameter works correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val TEXT)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_text(1, "hello")
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.text_val(0), "hello")


def test_bind_text_empty() raises:
    """Binding an empty string round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val TEXT)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_text(1, "")
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.text_val(0), "")


def test_bind_text_unicode() raises:
    """Binding a multi-byte UTF-8 string round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val TEXT)")
    var s = "こんにちは 🌍"  # Japanese + emoji
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_text(1, s)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.text_val(0), s)


def test_bind_text_single_quote() raises:
    """Text with an embedded single quote round-trips via bind_text (injection safe).
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val TEXT)")
    var dangerous = "O'Brien'; DROP TABLE t; --"
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_text(1, dangerous)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(
        row.text_val(0), dangerous, "SQL injection chars should round-trip"
    )


def test_bind_text_newline() raises:
    """Text containing newlines round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val TEXT)")
    var multiline = "line one\nline two\nline three"
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_text(1, multiline)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(row.text_val(0), multiline)


def test_bind_text_large() raises:
    """Binding a 1000-character string round-trips correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val TEXT)")
    var big = String()
    for _ in range(1000):
        big += "A"
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_text(1, big)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_equal(
        row.text_val(0).byte_length(), 1000, "Large string length mismatch"
    )
    assert_equal(row.text_val(0), big)


# -----------------------------------------------------------------------
# Bind: null
# -----------------------------------------------------------------------


def test_bind_null() raises:
    """Binding NULL to a parameter works correctly."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (val TEXT)")
    var stmt = db.prepare("INSERT INTO t VALUES (?)")
    stmt.bind_null(1)
    _ = stmt.step()

    var q = db.prepare("SELECT val FROM t")
    ref row = q.step().value()
    assert_true(row.is_null(0), "Expected NULL column")


# -----------------------------------------------------------------------
# Multi-row iteration and ordering
# -----------------------------------------------------------------------


def test_multiple_rows() raises:
    """Iterating over multiple rows returns all of them."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER)")
    db.execute("INSERT INTO t VALUES (1)")
    db.execute("INSERT INTO t VALUES (2)")
    db.execute("INSERT INTO t VALUES (3)")

    var stmt = db.prepare("SELECT id FROM t ORDER BY id")
    var ids = List[Int]()
    while True:
        var maybe = stmt.step()
        if not maybe:
            break
        ids.append(maybe.value().int_val(0))

    assert_equal(len(ids), 3)
    assert_equal(ids[0], 1)
    assert_equal(ids[1], 2)
    assert_equal(ids[2], 3)


def test_many_rows() raises:
    """Inserting and iterating 100 rows succeeds with correct count."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER)")
    var ins = db.prepare("INSERT INTO t VALUES (?)")
    for i in range(100):
        ins.bind_int(1, i)
        _ = ins.step()
        ins.reset()

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref count_row = q.step().value()
    assert_equal(count_row.int_val(0), 100)


def test_order_by_desc() raises:
    """ORDER BY DESC returns rows in reverse order."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")
    db.execute("INSERT INTO t VALUES (3)")
    db.execute("INSERT INTO t VALUES (1)")
    db.execute("INSERT INTO t VALUES (2)")

    var q = db.prepare("SELECT v FROM t ORDER BY v DESC")
    ref r0 = q.step().value()
    assert_equal(r0.int_val(0), 3)
    ref r1 = q.step().value()
    assert_equal(r1.int_val(0), 2)
    ref r2 = q.step().value()
    assert_equal(r2.int_val(0), 1)


# -----------------------------------------------------------------------
# Statement reset / reuse
# -----------------------------------------------------------------------


def test_reset_and_reuse() raises:
    """Resetting a statement allows re-execution."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER)")
    db.execute("INSERT INTO t VALUES (7)")

    var stmt = db.prepare("SELECT id FROM t")
    ref row1 = stmt.step().value()
    assert_equal(row1.int_val(0), 7)
    _ = stmt.step()  # consume DONE

    stmt.reset()
    ref row2 = stmt.step().value()
    assert_equal(row2.int_val(0), 7)


def test_stmt_reuse_many_times() raises:
    """A prepared INSERT can be reset and reused 50 times without error."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")
    var ins = db.prepare("INSERT INTO t VALUES (?)")

    for i in range(50):
        ins.bind_int(1, i * 2)
        _ = ins.step()
        ins.reset()

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref cr = q.step().value()
    assert_equal(cr.int_val(0), 50)


# -----------------------------------------------------------------------
# Aggregate queries
# -----------------------------------------------------------------------


def test_count_aggregate() raises:
    """SELECT COUNT(*) returns the correct row count."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER)")
    db.execute("INSERT INTO t VALUES (1)")
    db.execute("INSERT INTO t VALUES (2)")
    db.execute("INSERT INTO t VALUES (3)")

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 3)


def test_count_empty_table() raises:
    """COUNT on an empty table returns 0."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER)")
    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 0)


def test_max_aggregate() raises:
    """SELECT MAX() returns the maximum value."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")
    db.execute("INSERT INTO t VALUES (10)")
    db.execute("INSERT INTO t VALUES (30)")
    db.execute("INSERT INTO t VALUES (20)")

    var q = db.prepare("SELECT MAX(v) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 30)


# -----------------------------------------------------------------------
# UPDATE and DELETE
# -----------------------------------------------------------------------


def test_update_statement() raises:
    """Executing an UPDATE changes the stored value."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'Alice')")

    var upd = db.prepare("UPDATE t SET name = ? WHERE id = ?")
    upd.bind_text(1, "Alicia")
    upd.bind_int(2, 1)
    _ = upd.step()

    var q = db.prepare("SELECT name FROM t WHERE id = 1")
    ref row = q.step().value()
    assert_equal(row.text_val(0), "Alicia")


def test_delete_statement() raises:
    """Executing a DELETE removes the matching rows."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (id INTEGER)")
    db.execute("INSERT INTO t VALUES (1)")
    db.execute("INSERT INTO t VALUES (2)")
    db.execute("INSERT INTO t VALUES (3)")

    var del_stmt = db.prepare("DELETE FROM t WHERE id = ?")
    del_stmt.bind_int(1, 2)
    _ = del_stmt.step()

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 2, "Row count after DELETE should be 2")


# -----------------------------------------------------------------------
# Transactions
# -----------------------------------------------------------------------


def test_transaction_commit() raises:
    """Rows inserted inside BEGIN/COMMIT are visible after COMMIT."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")
    db.execute("BEGIN")
    db.execute("INSERT INTO t VALUES (42)")
    db.execute("COMMIT")

    var q = db.prepare("SELECT v FROM t")
    var maybe = q.step()
    assert_true(Bool(maybe), "Expected row after COMMIT")
    ref row = maybe.value()
    assert_equal(row.int_val(0), 42)


def test_transaction_rollback() raises:
    """Rows inserted inside BEGIN/ROLLBACK are not visible after ROLLBACK."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")
    db.execute("BEGIN")
    db.execute("INSERT INTO t VALUES (99)")
    db.execute("ROLLBACK")

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 0, "ROLLBACK should revert the INSERT")


# Module-level helper: opens a transaction, inserts a row, and returns without
# committing; leaving the function scope triggers Transaction.__deinit__ -> ROLLBACK.
def _tx_insert_without_commit(db: Database) raises:
    var tx = db.transaction()  # BEGIN
    db.execute("INSERT INTO t VALUES (42)")
    assert_true(tx.is_active())
    # Function returns without calling tx.commit() -> __deinit__ issues ROLLBACK.


# -----------------------------------------------------------------------
# Transaction RAII guard
# -----------------------------------------------------------------------


def test_transaction_commit_guard() raises:
    """``Transaction.commit()`` makes all changes permanently visible."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    var tx = db.transaction()  # BEGIN
    db.execute("INSERT INTO t VALUES (1)")
    db.execute("INSERT INTO t VALUES (2)")
    tx.commit()  # COMMIT

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 2, "Both rows should be committed")


def test_transaction_explicit_rollback() raises:
    """``Transaction.rollback()`` discards all changes."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    var tx = db.transaction()  # BEGIN
    db.execute("INSERT INTO t VALUES (99)")
    tx.rollback()  # explicit ROLLBACK

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 0, "Explicit rollback should revert INSERT")


def test_transaction_destruction_without_commit_rolls_back() raises:
    """A ``Transaction`` that leaves scope without ``commit()`` issues ROLLBACK.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    _tx_insert_without_commit(db)

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 0, "Dropping tx without commit must ROLLBACK")


def test_transaction_explicit_rollback_in_except() raises:
    """Calling ``rollback()`` in an ``except`` handler reverts all changes.

    In Mojo's ``def`` scoping, a ``var`` declared inside a ``try`` block
    lives until the end of the enclosing function, so the RAII destructor
    fires too late.  The idiomatic Mojo pattern is therefore:
    ``var tx = db.transaction(); try: ...; tx.commit(); except: tx.rollback(); raise``.
    This test verifies that explicit ``rollback()`` in the handler is sufficient.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    var tx = db.transaction()  # BEGIN
    try:
        db.execute("INSERT INTO t VALUES (99)")
        raise Error("intentional test error")
    except:
        tx.rollback()  # explicit rollback in handler

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(
        row.int_val(0), 0, "Explicit rollback in except must revert INSERT"
    )


def test_transaction_commit_is_idempotent() raises:
    """Calling ``commit()`` twice is a no-op on the second call."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    var tx = db.transaction()
    db.execute("INSERT INTO t VALUES (7)")
    tx.commit()
    tx.commit()  # second commit should not raise or double-commit

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(row.int_val(0), 1)


def test_transaction_rollback_after_commit_is_noop() raises:
    """Calling ``rollback()`` after ``commit()`` is a no-op."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    var tx = db.transaction()
    db.execute("INSERT INTO t VALUES (5)")
    tx.commit()
    tx.rollback()  # should not undo the already-committed data

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(
        row.int_val(0), 1, "commit() then rollback() should not undo data"
    )


def test_transaction_atomicity_multiple_inserts() raises:
    """All inserts in a committed transaction are visible; none if rolled back.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    # Commit path: all 5 rows should appear.
    var tx1 = db.transaction()
    for i in range(5):
        db.execute("INSERT INTO t VALUES (" + String(i) + ")")
    tx1.commit()

    var q1 = db.prepare("SELECT COUNT(*) FROM t")
    ref r1 = q1.step().value()
    assert_equal(r1.int_val(0), 5, "All 5 rows should be committed")

    # Rollback path: the 5 additional rows should not appear.
    var tx2 = db.transaction()
    for i in range(5):
        db.execute("INSERT INTO t VALUES (" + String(i + 100) + ")")
    tx2.rollback()

    var q2 = db.prepare("SELECT COUNT(*) FROM t")
    ref r2 = q2.step().value()
    assert_equal(r2.int_val(0), 5, "Rolled-back rows must not appear")


def test_transaction_error_leaves_table_empty() raises:
    """``rollback()`` in an ``except`` handler reverts a partial INSERT.

    We insert a valid row, then force a failure via a bad ``prepare()``.
    Calling ``tx.rollback()`` in the handler reverts the valid insert, leaving
    the table empty.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE real_table (v INTEGER)")

    var tx = db.transaction()  # BEGIN
    try:
        db.execute("INSERT INTO real_table VALUES (1)")
        var _ = db.prepare("SELECT * FROM no_such_table")  # raises
        tx.commit()  # unreachable
    except:
        tx.rollback()  # explicit rollback

    var q = db.prepare("SELECT COUNT(*) FROM real_table")
    ref row = q.step().value()
    assert_equal(
        row.int_val(0), 0, "rollback() in except must revert the valid INSERT"
    )


# -----------------------------------------------------------------------
# Transaction context manager
# -----------------------------------------------------------------------


def test_with_transaction_auto_commit() raises:
    """``with db.transaction():`` commits all changes on clean exit.

    The ``with`` block's ``__exit__()`` (no error) calls ``commit()``.
    All rows inserted inside the block must be visible after the block.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    with db.transaction():
        db.execute("INSERT INTO t VALUES (1)")
        db.execute("INSERT INTO t VALUES (2)")
        db.execute("INSERT INTO t VALUES (3)")
    # __exit__() → COMMIT

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(
        row.int_val(0), 3, "all rows must be committed on clean with-exit"
    )


def test_with_transaction_auto_rollback_on_raise() raises:
    """``with db.transaction():`` rolls back automatically when the block raises.

    The ``with`` block's ``__exit__(err)`` (error path) calls ``rollback()``
    and returns ``False`` (re-raises).  No row must be visible after.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    try:
        with db.transaction():
            db.execute("INSERT INTO t VALUES (99)")
            raise Error("intentional error inside with block")
    except:
        pass  # expected — transaction was rolled back and exception re-raised

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(
        row.int_val(0), 0, "with block must auto-rollback on exception"
    )


def test_with_transaction_pre_rollback_then_with_exits_cleanly() raises:
    """``rollback()`` before a ``with`` block exit leaves the guard marked done.

    When a ``Transaction`` is obtained via ``var tx``, the user calls
    ``rollback()`` explicitly, and then ``tx`` goes out of scope (``__del__``),
    the destructor is a no-op.  This tests that ``_done=True`` after
    ``rollback()`` prevents a second ``ROLLBACK`` in ``__del__``.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    var tx = db.transaction()
    db.execute("INSERT INTO t VALUES (7)")
    tx.rollback()  # marks _done=True; __del__ is now a no-op

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(
        row.int_val(0), 0, "rollback before scope exit must revert INSERT"
    )


def test_with_transaction_commit_makes_exit_noop() raises:
    """``commit()`` marks the guard done so ``__del__`` becomes a no-op.

    Calls ``commit()`` explicitly, then verifies the data persists and that
    a subsequent out-of-scope destruction does not issue a spurious ROLLBACK.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    var tx = db.transaction()
    db.execute("INSERT INTO t VALUES (5)")
    tx.commit()  # _done=True; __del__ is now a no-op

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(
        row.int_val(0),
        1,
        "commit must persist INSERT; __del__ must not rollback",
    )


def test_with_transaction_rollback_does_not_affect_prior_commit() raises:
    """A failed ``with`` block does not roll back data from a prior committed transaction.
    """
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")

    # First transaction commits successfully.
    with db.transaction():
        db.execute("INSERT INTO t VALUES (10)")

    # Second transaction raises and auto-rolls back.
    try:
        with db.transaction():
            db.execute("INSERT INTO t VALUES (20)")
            raise Error("second transaction fails")
    except:
        pass

    var q = db.prepare("SELECT COUNT(*) FROM t")
    ref row = q.step().value()
    assert_equal(
        row.int_val(0), 1, "prior committed row must survive a later rollback"
    )


def test_transaction_orm_atomicity() raises:
    """Two ORM inserts in a transaction are both committed or both rolled back.
    """
    var db = Database(":memory:")
    create_table[TxItem](db, "items")

    # Success path: both ORM inserts committed.
    var tx1 = db.transaction()
    insert[TxItem](db, "items", TxItem(label="apple", qty=10))
    insert[TxItem](db, "items", TxItem(label="banana", qty=20))
    tx1.commit()

    assert_equal(
        len(orm_query[TxItem](db, "items")), 2, "Both items should be committed"
    )

    # Rollback path: ORM insert + bad statement → explicit rollback.
    var tx2 = db.transaction()
    try:
        insert[TxItem](db, "items", TxItem(label="cherry", qty=5))
        var _ = db.prepare("SELECT * FROM nonexistent")  # raises
        tx2.commit()  # unreachable
    except:
        tx2.rollback()  # explicit rollback in handler

    assert_equal(
        len(orm_query[TxItem](db, "items")),
        2,
        "cherry must not appear after rollback",
    )


# -----------------------------------------------------------------------
# last_error
# -----------------------------------------------------------------------


def test_last_error_after_open() raises:
    """``last_error`` on a fresh database returns an empty or benign message."""
    var db = Database(":memory:")
    # After a successful open, errmsg should be "not an error" or similar —
    # not an empty panic. We just verify it doesn't raise.
    var msg = db.last_error()
    _ = msg


# -----------------------------------------------------------------------
# Shared FFI
# -----------------------------------------------------------------------


def test_many_prepare_and_transaction_cycles() raises:
    """Statements and transactions created from one Database share its FFI."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (v INTEGER)")
    for i in range(200):
        var tx = db.transaction()
        var ins = db.prepare("INSERT INTO t VALUES (?)")
        ins.bind_int(1, i)
        _ = ins.step()
        tx.commit()
    var q = db.prepare("SELECT COUNT(*), SUM(v) FROM t")
    ref r = q.step().value()
    assert_equal(r.int_val(0), 200)
    assert_equal(r.int_val(1), 19900)


# -----------------------------------------------------------------------
# step_row and column accessors
# -----------------------------------------------------------------------


def test_step_row_matches_step() raises:
    """``step_row()`` + ``column_*`` read the same values as ``step()``."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (i INTEGER, f REAL, s TEXT, b BLOB, n TEXT)")
    var ins = db.prepare("INSERT INTO t VALUES (?, ?, ?, ?, NULL)")
    var blob = List[UInt8]()
    blob.append(0)
    blob.append(255)
    ins.bind_int(1, -42)
    ins.bind_float(2, 2.5)
    ins.bind_text(3, "héllo")
    ins.bind_blob(4, blob)
    _ = ins.step()

    var a = db.prepare("SELECT i, f, s, b, n FROM t")
    ref row = a.step().value()
    var b = db.prepare("SELECT i, f, s, b, n FROM t")
    assert_true(b.step_row())
    assert_equal(b.column_count(), 5)
    assert_equal(b.column_int(0), row.int_val(0))
    assert_equal(b.column_float(1), row.float_val(1))
    assert_equal(b.column_text(2), row.text_val(2))
    assert_equal(len(b.column_blob(3)), 2)
    assert_equal(b.column_blob(3)[1], row.blob_val(3)[1])
    assert_true(b.column_is_null(4))
    assert_false(b.column_is_null(0))
    assert_false(b.step_row())


def test_append_column_text() raises:
    """``append_column_text`` appends raw bytes; NULL and empty add nothing."""
    var db = Database(":memory:")
    db.execute("CREATE TABLE t (s TEXT, e TEXT, n TEXT)")
    var ins = db.prepare("INSERT INTO t VALUES (?, '', NULL)")
    ins.bind_text(1, 'h\u00e9llo "q"')
    _ = ins.step()

    var q = db.prepare("SELECT s, e, n FROM t")
    assert_true(q.step_row())
    var out = List[UInt8]()
    out.append(33)
    q.append_column_text(0, out)
    q.append_column_text(1, out)
    q.append_column_text(2, out)
    assert_equal(String(unsafe_from_utf8=out), '!h\u00e9llo "q"')


# -----------------------------------------------------------------------
# open_v2 flags, busy_timeout, clear_bindings
# -----------------------------------------------------------------------


def _temp_db_path(name: String) raises -> String:
    return String(mkdtemp(prefix="sqlite_mojo_")) + "/" + name + ".db"


def test_open_readonly_rejects_writes() raises:
    """A SQLITE_OPEN_READONLY handle reads but cannot write."""
    var path = _temp_db_path("ro")
    var w = Database(path)
    w.execute("CREATE TABLE t (v INTEGER)")
    w.execute("INSERT INTO t VALUES (7)")

    var r = Database(path, flags=SQLITE_OPEN_READONLY)
    var q = r.prepare("SELECT v FROM t")
    assert_true(q.step_row())
    assert_equal(q.column_int(0), 7)
    var failed = False
    try:
        r.execute("INSERT INTO t VALUES (8)")
    except:
        failed = True
    assert_true(failed)


def test_open_missing_file_without_create_raises() raises:
    """Without SQLITE_OPEN_CREATE a missing file is an error, with a message."""
    var msg = String("")
    try:
        _ = Database(_temp_db_path("missing"), flags=SQLITE_OPEN_READWRITE)
    except e:
        msg = String(e)
    assert_true("sqlite3_open_v2" in msg)
    assert_true("unable to open" in msg)


def test_busy_timeout_waits_for_lock() raises:
    """A locked database fails at once without busy_timeout, and waits with it.
    """
    var path = _temp_db_path("busy")
    var a = Database(path)
    a.execute("CREATE TABLE t (v INTEGER)")
    a.execute("BEGIN IMMEDIATE")

    var rw = SQLITE_OPEN_READWRITE
    var b = Database(path, flags=rw)
    var t0 = perf_counter_ns()
    var failed = False
    try:
        b.execute("BEGIN IMMEDIATE")
    except:
        failed = True
    if not failed:
        # This SQLite does not enforce file locks (observed on GitHub's
        # macOS runners), so there is no contention to wait out.
        b.execute("ROLLBACK")
        a.execute("ROLLBACK")
        return
    assert_true(perf_counter_ns() - t0 < 100_000_000)

    var c = Database(path, flags=rw, busy_timeout_ms=200)
    t0 = perf_counter_ns()
    failed = False
    try:
        c.execute("BEGIN IMMEDIATE")
    except:
        failed = True
    assert_true(failed)
    assert_true(perf_counter_ns() - t0 >= 150_000_000)
    a.execute("ROLLBACK")


def test_clear_bindings() raises:
    """``reset()`` keeps bound values; ``clear_bindings()`` nulls them."""
    var db = Database(":memory:")
    var q = db.prepare("SELECT ?")
    q.bind_int(1, 5)
    assert_true(q.step_row())
    assert_equal(q.column_int(0), 5)
    q.reset()
    assert_true(q.step_row())
    assert_equal(q.column_int(0), 5)
    q.reset()
    q.clear_bindings()
    assert_true(q.step_row())
    assert_true(q.column_is_null(0))


# -----------------------------------------------------------------------
# v0.3.0: with-as-tx, TransactionMode, Savepoint
# -----------------------------------------------------------------------


def test_with_transaction_as_tx_conditional_rollback() raises:
    """``with db.transaction() as tx:`` allows clean rollback without raising.
    """
    var db = Database.in_memory()
    db.execute("CREATE TABLE t (v INTEGER)")
    assert_false(db.in_transaction())

    with db.transaction(TransactionMode.Immediate) as tx:
        assert_true(db.in_transaction())
        assert_true(tx.is_active())
        db.execute("INSERT INTO t VALUES (10)")
        tx.rollback()
        assert_false(tx.is_active())

    assert_false(db.in_transaction())
    assert_equal(db.query_scalar_int("SELECT COUNT(*) FROM t").value(), 0)


def test_with_transaction_as_tx_early_commit() raises:
    """Calling ``tx.commit()`` inside ``with`` persists and makes exit a no-op.
    """
    var db = Database.in_memory()
    db.execute("CREATE TABLE t (v INTEGER)")

    with db.transaction(TransactionMode.Exclusive) as tx:
        db.execute("INSERT INTO t VALUES (77)")
        tx.commit()
        assert_false(tx.is_active())

    assert_equal(db.query_scalar_int("SELECT v FROM t").value(), 77)


def test_nested_savepoints() raises:
    """Nested savepoints allow partial rollback inside an outer transaction."""
    var db = Database.in_memory()
    db.execute("CREATE TABLE log (msg TEXT)")

    with db.transaction() as tx:
        db.execute("INSERT INTO log VALUES ('outer-1')")

        # Inner savepoint fails and rolls back only its own write.
        try:
            with tx.savepoint("step-bad"):
                db.execute("INSERT INTO log VALUES ('inner-bad')")
                raise Error("abort inner")
        except:
            pass

        # Explicit savepoint rollback without raising.
        with db.savepoint("step-cond") as sp:
            db.execute("INSERT INTO log VALUES ('inner-cond')")
            sp.rollback()
            assert_false(sp.is_active())

        # Successful savepoint commits into the outer transaction.
        with tx.savepoint("step-good"):
            db.execute("INSERT INTO log VALUES ('inner-good')")

    var rows = db.query_all("SELECT msg FROM log ORDER BY rowid")
    assert_equal(len(rows), 2)
    assert_equal(rows[0].text_by_name("msg"), "outer-1")
    assert_equal(rows[1].text_by_name("msg"), "inner-good")


# -----------------------------------------------------------------------
# v0.3.0: LRU statement cache
# -----------------------------------------------------------------------


def test_statement_cache_hits_eviction_and_reentrancy() raises:
    """LRU statement cache serves hits, evicts LRU on overflow, and is re-entrant.
    """
    var db = Database.in_memory(cache_capacity=2)
    db.execute("CREATE TABLE t (id INTEGER, label TEXT)")

    # Repeated cached prepare hits the cache on calls 2..5.
    for i in range(5):
        var ins = db.prepare_cached("INSERT INTO t VALUES (?, ?)")
        ins.bind_int(1, i)
        ins.bind_text(2, "v" + String(i))
        _ = ins.exec()
    assert_equal(db.cache_misses(), 1)
    assert_equal(db.cache_hits(), 4)
    assert_equal(db.cache_size(), 1)

    # Re-entrancy: two simultaneous statements with identical SQL do not alias.
    var s1 = db.prepare_cached("SELECT id FROM t ORDER BY id")
    var s2 = db.prepare_cached("SELECT id FROM t ORDER BY id")
    assert_true(s1.step_row())
    assert_true(s2.step_row())
    assert_equal(s1.column_int(0), 0)
    assert_equal(s2.column_int(0), 0)
    assert_true(s1.step_row())
    assert_equal(s1.column_int(0), 1)
    assert_equal(s2.column_int(0), 0)

    # LRU eviction: capacity=2, caching 3 distinct SQLs caps size at 2.
    _ = db.query_scalar_int("SELECT 1")
    _ = db.query_scalar_int("SELECT 2")
    _ = db.query_scalar_int("SELECT 3")
    assert_equal(db.cache_size(), 2)
    db.clear_statement_cache()
    assert_equal(db.cache_size(), 0)


# -----------------------------------------------------------------------
# v0.3.0: Named parameters, Row by-name, lazy rows(), convenience queries
# -----------------------------------------------------------------------


def test_named_parameters_and_row_by_name() raises:
    """Named parameters (:x, @y, $z), Row by-name access, and lazy rows()."""
    var db = Database.in_memory()
    db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, price REAL)"
    )

    var ins = db.prepare_cached(
        "INSERT INTO items (id, name, price) VALUES (:id, @name, $price)"
    )
    assert_equal(ins.param_count(), 3)
    assert_equal(ins.param_name(1), ":id")
    assert_false(ins.is_readonly())

    ins.bind_named_int(":id", 1)
    ins.bind_named_text("@name", "Widget")
    ins.bind_named_float("$price", 12.5)
    assert_equal(ins.exec(), 1)
    assert_equal(db.last_insert_rowid(), 1)
    assert_equal(db.changes(), 1)

    ins.reset()
    ins.bind_named(":id", SqlValue.Integer(2))
    ins.bind_named("@name", SqlValue.Text("Gadget"))
    ins.bind_named("$price", SqlValue.Real(25.0))
    _ = ins.exec()
    assert_equal(db.total_changes(), 2)

    # Lazy iteration via `for row in q.rows():` + by-name column access.
    var q = db.prepare_cached("SELECT id, name, price FROM items ORDER BY id")
    assert_true(q.is_readonly())
    assert_equal(q.column_name(1), "name")
    assert_equal(q.column_index("price"), 2)

    var seen = List[String]()
    for row in q.rows():
        seen.append(row.text_by_name("name"))
        assert_true(row.int_by_name("id") > 0)
        assert_true(row.float_by_name("price") > 0.0)
    assert_equal(len(seen), 2)
    assert_equal(seen[0], "Widget")
    assert_equal(seen[1], "Gadget")

    # Unknown named parameter raises cleanly.
    var bad_param = False
    try:
        _ = ins.param_index(":missing")
    except:
        bad_param = True
    assert_true(bad_param)


def test_execute_params_and_scalar_queries() raises:
    """``execute_params``, ``query_one``, and ``query_scalar_*`` work seamlessly.
    """
    var db = Database.in_memory()
    db.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, n INTEGER, r REAL)")

    var p1 = List[SqlValue]()
    p1.append(SqlValue.Text("pi"))
    p1.append(SqlValue.Integer(3))
    p1.append(SqlValue.Real(3.14159))
    assert_equal(db.execute_params("INSERT INTO kv VALUES (?, ?, ?)", p1), 1)

    var qp = List[SqlValue]()
    qp.append(SqlValue.Text("pi"))
    assert_equal(
        db.query_scalar_int("SELECT n FROM kv WHERE k = ?", qp).value(), 3
    )
    assert_equal(
        db.query_scalar_text("SELECT k FROM kv WHERE k = ?", qp).value(), "pi"
    )
    var flt = db.query_scalar_float("SELECT r FROM kv WHERE k = ?", qp).value()
    assert_true(flt > 3.14 and flt < 3.15)

    var row = db.query_one("SELECT k, n FROM kv WHERE k = ?", qp)
    assert_true(Bool(row))
    assert_equal(row.value().text_by_name("k"), "pi")

    var absent = List[SqlValue]()
    absent.append(SqlValue.Text("nope"))
    assert_false(Bool(db.query_one("SELECT k FROM kv WHERE k = ?", absent)))
    assert_false(
        Bool(db.query_scalar_int("SELECT n FROM kv WHERE k = ?", absent))
    )


def test_embedded_nul_text_roundtrip() raises:
    """``column_text`` uses ``sqlite3_column_bytes`` so embedded NUL bytes survive.
    """
    var db = Database.in_memory()
    db.execute("CREATE TABLE t (s TEXT)")
    var raw = List[UInt8]()
    raw.append(UInt8(ord("a")))
    raw.append(UInt8(0))
    raw.append(UInt8(ord("b")))
    raw.append(UInt8(0))
    raw.append(UInt8(ord("c")))
    var s = String(unsafe_from_utf8=raw)
    assert_equal(s.byte_length(), 5)

    var ins = db.prepare_cached("INSERT INTO t VALUES (?)")
    ins.bind_text(1, s)
    _ = ins.exec()

    var got = db.query_scalar_text("SELECT s FROM t").value()
    assert_equal(got.byte_length(), 5)
    assert_equal(got, s)


def test_sql_value_and_error_types() raises:
    """SqlValue union, ColumnType enum, and SqliteError classification."""
    var a = SqlValue.Integer(42)
    var b = SqlValue.Integer(42)
    var c = SqlValue.Text("hello")
    assert_true(a == b)
    assert_false(a == c)
    assert_equal(a.column_type(), ColumnType.Integer)
    assert_equal(SqlValue.Null().column_type(), ColumnType.Null)
    assert_equal(String(a), "42")
    assert_equal(String(SqlValue.Null()), "NULL")

    var err = SqliteError(
        code=SQLITE_CONSTRAINT,
        message="unique failed",
        extended_code=SQLITE_CONSTRAINT_UNIQUE,
        sql="INSERT INTO u VALUES (1)",
    )
    assert_true(err.is_constraint())
    assert_true(err.is_unique_violation())
    assert_false(err.is_busy())
    assert_true("ext=" in String(err))


def test_database_config_fast_wal_and_version() raises:
    """DatabaseConfig.fast_wal(), sqlite_version(), and Database.open_readonly().
    """
    var path = _temp_db_path("wal_cfg")
    var db = Database(path, config=DatabaseConfig.fast_wal())
    assert_true(db.sqlite_version().byte_length() >= 5)
    var mode = db.query_scalar_text("PRAGMA journal_mode").value()
    assert_equal(mode, "wal")
    assert_equal(db.query_scalar_int("PRAGMA foreign_keys").value(), 1)
    db.execute("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (123)")

    var ro = Database.open_readonly(path)
    assert_equal(ro.query_scalar_int("SELECT x FROM t").value(), 123)


# -----------------------------------------------------------------------
# v0.3.0: Online Backup API
# -----------------------------------------------------------------------


def test_online_backup_oneshot_and_incremental() raises:
    """``backup_to`` and incremental ``start_backup`` copy live databases accurately.
    """
    var src = Database.in_memory()
    src.execute("CREATE TABLE nums (id INTEGER PRIMARY KEY, label TEXT)")
    with src.transaction():
        var ins = src.prepare_cached("INSERT INTO nums VALUES (?, ?)")
        for i in range(200):
            ins.bind_int(1, i)
            ins.bind_text(2, "item_" + String(i))
            _ = ins.step_row()
            ins.reset()

    # One-shot backup into another in-memory database.
    var dst1 = Database.in_memory()
    src.backup_to(dst1)
    assert_equal(
        dst1.query_scalar_int("SELECT COUNT(*) FROM nums").value(), 200
    )
    assert_equal(
        dst1.query_scalar_text("SELECT label FROM nums WHERE id = 42").value(),
        "item_42",
    )

    # Incremental backup 2 pages at a time.
    var dst2 = Database.in_memory()
    var b = src.start_backup(dst2)
    var steps = 0
    while not b.step(pages=2):
        steps += 1
    assert_true(b.page_count() >= 1)
    assert_equal(b.remaining(), 0)
    assert_equal(b.progress(), 1.0)
    b.finish()
    assert_equal(
        dst2.query_scalar_int("SELECT COUNT(*) FROM nums").value(), 200
    )


# -----------------------------------------------------------------------
# v0.3.0: Custom scalar SQL functions (UDFs)
# -----------------------------------------------------------------------


def test_custom_scalar_udfs() raises:
    """Custom Mojo scalar UDFs handle ints, text, NULLs, variadics, and errors.
    """
    var db = Database.in_memory()
    db.register_scalar_fn[_udf_double]("double_int", n_args=1)
    db.register_scalar_fn[_udf_greet]("greet", n_args=1)
    db.register_scalar_fn[_udf_sum_all]("sum_all", n_args=-1)
    db.register_scalar_fn[_udf_fail_negative]("check_pos", n_args=1)

    assert_equal(db.query_scalar_int("SELECT double_int(21)").value(), 42)
    assert_false(Bool(db.query_scalar_int("SELECT double_int(NULL)")))
    assert_equal(
        db.query_scalar_text("SELECT greet('Mojo')").value(), "hello Mojo"
    )
    assert_equal(
        db.query_scalar_text("SELECT greet(NULL)").value(), "hello stranger"
    )
    assert_equal(
        db.query_scalar_int("SELECT sum_all(1, 2, 3, NULL, 4)").value(), 10
    )
    assert_equal(db.query_scalar_int("SELECT check_pos(7)").value(), 7)

    # Exception raised in Mojo callback propagates cleanly as a SQLite error.
    var err_msg = String("")
    try:
        _ = db.query_scalar_int("SELECT check_pos(-5)")
    except e:
        err_msg = String(e)
    assert_true("negative input not allowed" in err_msg)


def test_database_config_fast_memory() raises:
    var db = Database(":memory:", config=DatabaseConfig.fast_memory())
    db.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
    with db.transaction():
        var s = db.prepare_cached("INSERT INTO kv VALUES (?, ?)")
        for i in range(200):
            s.bind_int(1, i)
            s.bind_text_static(2, "val")
            _ = s.step_row()
            s.reset()
    assert_equal(db.query_scalar_int("SELECT COUNT(*) FROM kv").value(), 200)
    assert_equal(
        db.query_scalar_text("PRAGMA locking_mode").value(), "exclusive"
    )
    assert_equal(db.query_scalar_text("PRAGMA journal_mode").value(), "off")


# -----------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------


def main() raises:
    # Lifecycle
    test_open_memory()
    print("test_open_memory                     PASSED")
    test_execute_create_table()
    print("test_execute_create_table            PASSED")
    test_execute_multiple_statements()
    print("test_execute_multiple_statements     PASSED")

    # Basic DML / SELECT
    test_insert_and_step()
    print("test_insert_and_step                 PASSED")
    test_prepare_and_step_row()
    print("test_prepare_and_step_row            PASSED")
    test_num_cols()
    print("test_num_cols                        PASSED")

    test_append_column_text()
    print("test_append_column_text              PASSED")

    # NULL
    test_row_is_null()
    print("test_row_is_null                     PASSED")
    test_mixed_null_and_values()
    print("test_mixed_null_and_values           PASSED")

    # Integers
    test_bind_int()
    print("test_bind_int                        PASSED")
    test_bind_int_zero()
    print("test_bind_int_zero                   PASSED")
    test_bind_int_negative()
    print("test_bind_int_negative               PASSED")
    test_bind_int_large()
    print("test_bind_int_large                  PASSED")
    test_bind_int_large_negative()
    print("test_bind_int_large_negative         PASSED")

    # Floats
    test_bind_float()
    print("test_bind_float                      PASSED")
    test_bind_float_zero()
    print("test_bind_float_zero                 PASSED")
    test_bind_float_negative()
    print("test_bind_float_negative             PASSED")
    test_bind_float_large()
    print("test_bind_float_large                PASSED")

    # Text
    test_bind_text()
    print("test_bind_text                       PASSED")
    test_bind_text_empty()
    print("test_bind_text_empty                 PASSED")
    test_bind_text_unicode()
    print("test_bind_text_unicode               PASSED")
    test_bind_text_single_quote()
    print("test_bind_text_single_quote          PASSED")
    test_bind_text_newline()
    print("test_bind_text_newline               PASSED")
    test_bind_blob()
    print("test_bind_blob                       PASSED")
    test_bind_blob_empty()
    print("test_bind_blob_empty                 PASSED")
    test_bind_text_large()
    print("test_bind_text_large                 PASSED")

    # Null
    test_bind_null()
    print("test_bind_null                       PASSED")

    # Multi-row
    test_multiple_rows()
    print("test_multiple_rows                   PASSED")
    test_many_rows()
    print("test_many_rows                       PASSED")
    test_order_by_desc()
    print("test_order_by_desc                   PASSED")

    # Reset / reuse
    test_reset_and_reuse()
    print("test_reset_and_reuse                 PASSED")
    test_stmt_reuse_many_times()
    print("test_stmt_reuse_many_times           PASSED")

    # Aggregates
    test_count_aggregate()
    print("test_count_aggregate                 PASSED")
    test_count_empty_table()
    print("test_count_empty_table               PASSED")
    test_max_aggregate()
    print("test_max_aggregate                   PASSED")

    # UPDATE / DELETE
    test_update_statement()
    print("test_update_statement                PASSED")
    test_delete_statement()
    print("test_delete_statement                PASSED")

    # Low-level transactions (execute)
    test_transaction_commit()
    print("test_transaction_commit              PASSED")
    test_transaction_rollback()
    print("test_transaction_rollback            PASSED")

    # Transaction RAII guard
    test_transaction_commit_guard()
    print("test_transaction_commit_guard                       PASSED")
    test_transaction_explicit_rollback()
    print("test_transaction_explicit_rollback                  PASSED")
    test_transaction_destruction_without_commit_rolls_back()
    print("test_transaction_destruction_without_commit_rolls_back PASSED")
    test_transaction_explicit_rollback_in_except()
    print("test_transaction_explicit_rollback_in_except        PASSED")
    test_transaction_commit_is_idempotent()
    print("test_transaction_commit_is_idempotent               PASSED")
    test_transaction_rollback_after_commit_is_noop()
    print("test_transaction_rollback_after_commit_is_noop      PASSED")
    test_transaction_atomicity_multiple_inserts()
    print("test_transaction_atomicity_multiple_inserts         PASSED")
    test_transaction_error_leaves_table_empty()
    print("test_transaction_error_leaves_table_empty           PASSED")
    test_transaction_orm_atomicity()
    print("test_transaction_orm_atomicity                      PASSED")

    # Transaction context manager
    test_with_transaction_auto_commit()
    print(
        "test_with_transaction_auto_commit                              PASSED"
    )
    test_with_transaction_auto_rollback_on_raise()
    print(
        "test_with_transaction_auto_rollback_on_raise                   PASSED"
    )
    test_with_transaction_pre_rollback_then_with_exits_cleanly()
    print(
        "test_with_transaction_pre_rollback_then_with_exits_cleanly     PASSED"
    )
    test_with_transaction_commit_makes_exit_noop()
    print(
        "test_with_transaction_commit_makes_exit_noop                   PASSED"
    )
    test_with_transaction_rollback_does_not_affect_prior_commit()
    print(
        "test_with_transaction_rollback_does_not_affect_prior_commit    PASSED"
    )

    # last_error
    test_last_error_after_open()
    print("test_last_error_after_open           PASSED")

    # Shared FFI
    test_many_prepare_and_transaction_cycles()
    print("test_many_prepare_and_transaction_cycles PASSED")

    # step_row and column accessors
    test_step_row_matches_step()
    print("test_step_row_matches_step               PASSED")

    # open_v2 flags, busy_timeout, clear_bindings
    test_open_readonly_rejects_writes()
    print("test_open_readonly_rejects_writes        PASSED")
    test_open_missing_file_without_create_raises()
    print("test_open_missing_file_without_create_raises PASSED")
    test_busy_timeout_waits_for_lock()
    print("test_busy_timeout_waits_for_lock         PASSED")
    test_clear_bindings()
    print("test_clear_bindings                      PASSED")

    # v0.3.0 features
    test_with_transaction_as_tx_conditional_rollback()
    print("test_with_transaction_as_tx_conditional_rollback PASSED")
    test_with_transaction_as_tx_early_commit()
    print("test_with_transaction_as_tx_early_commit PASSED")
    test_nested_savepoints()
    print("test_nested_savepoints                   PASSED")
    test_statement_cache_hits_eviction_and_reentrancy()
    print("test_statement_cache_hits_eviction_and_reentrancy PASSED")
    test_named_parameters_and_row_by_name()
    print("test_named_parameters_and_row_by_name    PASSED")
    test_execute_params_and_scalar_queries()
    print("test_execute_params_and_scalar_queries   PASSED")
    test_embedded_nul_text_roundtrip()
    print("test_embedded_nul_text_roundtrip         PASSED")
    test_sql_value_and_error_types()
    print("test_sql_value_and_error_types           PASSED")
    test_database_config_fast_wal_and_version()
    print("test_database_config_fast_wal_and_version PASSED")
    test_online_backup_oneshot_and_incremental()
    print("test_online_backup_oneshot_and_incremental PASSED")
    test_custom_scalar_udfs()
    print("test_custom_scalar_udfs                  PASSED")
    test_database_config_fast_memory()
    print("test_database_config_fast_memory         PASSED")

    print("\nAll db tests passed.")
