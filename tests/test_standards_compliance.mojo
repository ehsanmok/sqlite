"""Standards, RFC, and SQLite C-API specification conformance test suite.

Verifies strict compliance with:
- RFC 3986 SQLite URI Filenames (``SQLITE_OPEN_URI``, ``?mode=memory&cache=shared``,
  ``?mode=ro``, percent-encoding ``%20``)
- RFC 3629 UTF-8 (1/2/3/4-byte sequences, BOM, combining marks) & embedded NULs
- IEEE 754 REAL boundaries (``NaN`` -> ``NULL``, ``+Inf``/``-Inf``, subnormals) and
  64-bit signed integer extremes (``INT64_MIN`` / ``INT64_MAX``)
- SQLite empty ``TEXT`` (``''``) vs empty ``BLOB`` (``X''``) vs ``NULL`` semantics
- SQL-92 identifier quoting (reserved keywords, spaces, embedded double quotes)
- SQLite parameter syntax (``?``, ``?NNN``, ``:AAA``, ``@AAA``, ``$AAA``),
  ``SQLITE_RANGE``, unbound ``NULL``, and empty/comment-only SQL rejection
- SQLite extended constraint codes (``PRIMARYKEY``, ``UNIQUE``, ``NOTNULL``,
  ``CHECK``, ``FOREIGNKEY``, and ``STRICT`` table ``DATATYPE``)
- ISO SQL:1999 nested savepoints, special-character savepoint names, and
  ``TransactionMode`` semantics
- SQLite Online Backup API (incremental progress & round-trip restore) and
  multi-connection WAL concurrency
- SQLite ``sqlite3_create_function_v2`` UDF contracts (deterministic index
  expressions, all 5 storage classes, empty TEXT/BLOB, exception forwarding)
"""

from std.math import isinf, isnan
from std.tempfile import mkdtemp
from std.testing import assert_equal, assert_false, assert_true
from sqlite import (
    ColumnType,
    Database,
    DatabaseConfig,
    ForeignKey,
    OnDelete,
    SQLITE_CONSTRAINT_CHECK,
    SQLITE_CONSTRAINT_DATATYPE,
    SQLITE_CONSTRAINT_FOREIGNKEY,
    SQLITE_CONSTRAINT_NOTNULL,
    SQLITE_CONSTRAINT_PRIMARYKEY,
    SQLITE_CONSTRAINT_UNIQUE,
    SQLITE_MISUSE,
    SQLITE_RANGE,
    SqlValue,
    SqliteError,
    Table,
    TableOptions,
    TransactionMode,
    UdfArgs,
    UdfResult,
)


# -----------------------------------------------------------------------
# Helpers & models for conformance tests
# -----------------------------------------------------------------------


@fieldwise_init
struct ReservedModel(Copyable, Movable):
    """Model whose field names are SQL-92 reserved keywords."""

    var select: Int
    var order: String
    var group: Float64
    var from_val: Optional[String]


@fieldwise_init
struct StrictRecord(Copyable, Movable):
    var id: Int
    var label: String
    var weight: Float64


def _udf_echo_value(args: UdfArgs, result: UdfResult) raises:
    result.set_value(args.value_arg(0))


def _udf_type_name(args: UdfArgs, result: UdfResult) raises:
    result.set_text(String(args.arg_type(0)))


def _udf_norm_key(args: UdfArgs, result: UdfResult) raises:
    if args.is_null(0):
        result.set_null()
        return
    result.set_text(args.text_arg(0).lower())


def _udf_empty_blob(args: UdfArgs, result: UdfResult) raises:
    var b = List[UInt8]()
    result.set_blob(Span(b))


def _udf_empty_text(args: UdfArgs, result: UdfResult) raises:
    result.set_text("")


def _udf_oob_arg(args: UdfArgs, result: UdfResult) raises:
    _ = args.int_arg(5)


# -----------------------------------------------------------------------
# 1. RFC 3986 — SQLite URI Filenames
# -----------------------------------------------------------------------


def test_rfc3986_uri_shared_memory_and_readonly() raises:
    # Shared-cache in-memory DB visible across two distinct connections
    var uri = "file:rfc3986_shared_test?mode=memory&cache=shared"
    var c1 = Database.open_uri(uri)
    var c2 = Database.open_uri(uri)

    c1.execute("CREATE TABLE shared_kv (k INTEGER PRIMARY KEY, v TEXT)")
    c1.execute("INSERT INTO shared_kv VALUES (1, 'from_c1')")
    assert_equal(
        c2.query_scalar_text("SELECT v FROM shared_kv WHERE k = 1").value(),
        "from_c1",
    )

    c2.execute("INSERT INTO shared_kv VALUES (2, 'from_c2')")
    assert_equal(
        c1.query_scalar_int("SELECT COUNT(*) FROM shared_kv").value(), 2
    )

    # Percent-encoded path with spaces (%20) + ?mode=ro enforcement
    var tmpdir = mkdtemp()
    var raw_path = tmpdir + "/my uri db.sqlite"
    var writer = Database(raw_path, config=DatabaseConfig.fast_wal())
    writer.execute("CREATE TABLE t (x INTEGER)")
    writer.execute("INSERT INTO t VALUES (42)")

    var encoded_uri = "file:" + tmpdir + "/my%20uri%20db.sqlite?mode=ro"
    var reader = Database.open_uri(encoded_uri, readonly=True)
    assert_equal(reader.query_scalar_int("SELECT x FROM t").value(), 42)

    var ro_rejected = False
    try:
        reader.execute("INSERT INTO t VALUES (99)")
    except e:
        ro_rejected = "readonly" in String(e).lower() or "rc=8" in String(e)
    assert_true(ro_rejected)


# -----------------------------------------------------------------------
# 2. RFC 3629 — Full UTF-8 & Embedded NUL Safety
# -----------------------------------------------------------------------


def test_rfc3629_utf8_and_embedded_nul() raises:
    var db = Database.in_memory()
    db.execute("CREATE TABLE txt (id INTEGER PRIMARY KEY, s TEXT)")

    # 1-byte ASCII, 2-byte Latin/Cyrillic, 3-byte CJK, 4-byte emoji, combining, BOM
    var samples = List[String]()
    samples.append("Hello ASCII 123")
    samples.append("café naïve résumé Привет")
    samples.append("日本語テスト 中文测试 한국어")
    samples.append("Mojo 🔥🚀 SQLite 🦀💎")
    samples.append("e\u0301 combining mark")
    samples.append("\uFEFFleading BOM")

    var ins = db.prepare_cached("INSERT INTO txt VALUES (?, ?)")
    for i in range(len(samples)):
        ins.bind_int(1, i + 1)
        ins.bind_text(2, samples[i])
        _ = ins.step_row()
        ins.reset()

    var sel = db.prepare_cached("SELECT s FROM txt ORDER BY id")
    var idx = 0
    while sel.step_row():
        assert_equal(sel.column_text(0), samples[idx])
        idx += 1
    assert_equal(idx, len(samples))

    # Embedded NUL bytes round-trip losslessly across Statement, Row, and UDF
    var nul_bytes = List[UInt8]()
    nul_bytes.append(UInt8(ord("a")))
    nul_bytes.append(UInt8(0))
    nul_bytes.append(UInt8(ord("b")))
    nul_bytes.append(UInt8(0))
    nul_bytes.append(UInt8(ord("c")))
    var nul_str = String(unsafe_from_utf8=Span(nul_bytes))
    assert_equal(nul_str.byte_length(), 5)

    var s = db.prepare_cached("SELECT ?")
    s.bind_text_static(1, nul_str)
    assert_true(s.step_row())
    assert_equal(s.column_text(0).byte_length(), 5)
    assert_equal(s.column_text(0), nul_str)
    assert_equal(len(s.column_text_span(0)), 5)

    db.register_scalar_fn[_udf_echo_value]("echo_val", n_args=1)
    var su = db.prepare_cached("SELECT echo_val(?)")
    su.bind_text(1, nul_str)
    assert_true(su.step_row())
    assert_equal(su.column_text(0), nul_str)


# -----------------------------------------------------------------------
# 3. IEEE 754 REAL & 64-bit Integer Boundaries
# -----------------------------------------------------------------------


def test_ieee754_and_int64_boundaries() raises:
    var db = Database.in_memory()
    db.execute("CREATE TABLE nums (id INTEGER PRIMARY KEY, i INTEGER, r REAL)")

    # INT64_MAX and INT64_MIN
    var i_max: Int = 9223372036854775807
    var i_min: Int = -9223372036854775807 - 1
    var ins = db.prepare_cached("INSERT INTO nums VALUES (?, ?, ?)")

    ins.bind_int(1, 1)
    ins.bind_int(2, i_max)
    ins.bind_float(3, Float64(1.0) / Float64(0.0))  # +Inf
    _ = ins.step_row()
    ins.reset()

    ins.bind_int(1, 2)
    ins.bind_int(2, i_min)
    ins.bind_float(3, Float64(-1.0) / Float64(0.0))  # -Inf
    _ = ins.step_row()
    ins.reset()

    # SQLite spec: IEEE 754 NaN is converted to SQL NULL
    ins.bind_int(1, 3)
    ins.bind_int(2, 0)
    ins.bind_float(3, Float64(0.0) / Float64(0.0))  # NaN -> NULL
    _ = ins.step_row()
    ins.reset()

    # Small subnormal float
    ins.bind_int(1, 4)
    ins.bind_int(2, -1)
    ins.bind_float(3, 5e-324)
    _ = ins.step_row()

    var q = db.prepare_cached("SELECT id, i, r FROM nums ORDER BY id")
    assert_true(q.step_row())
    assert_equal(q.column_int(1), i_max)
    assert_true(isinf(q.column_float(2)) and q.column_float(2) > 0.0)

    assert_true(q.step_row())
    assert_equal(q.column_int(1), i_min)
    assert_true(isinf(q.column_float(2)) and q.column_float(2) < 0.0)

    assert_true(q.step_row())
    assert_true(q.column_is_null(2))
    assert_equal(q.column_type_enum(2), ColumnType.Null)

    assert_true(q.step_row())
    assert_equal(q.column_float(2), 5e-324)


# -----------------------------------------------------------------------
# 4. Empty TEXT ('') vs Empty BLOB (X'') vs NULL Contract
# -----------------------------------------------------------------------


def test_empty_text_blob_vs_null_contract() raises:
    var db = Database.in_memory()
    var empty_blob = List[UInt8]()

    var s1 = db.prepare("SELECT typeof(?), length(?)")
    s1.bind_text(1, "")
    s1.bind_text_static(2, "")
    assert_true(s1.step_row())
    assert_equal(s1.column_text(0), "text")
    assert_equal(s1.column_int(1), 0)

    var s2 = db.prepare("SELECT typeof(?), typeof(?), length(?)")
    s2.bind_blob(1, empty_blob)
    s2.bind_blob_static(2, Span(empty_blob))
    s2.bind_blob(3, empty_blob)
    assert_true(s2.step_row())
    assert_equal(s2.column_text(0), "blob")
    assert_equal(s2.column_text(1), "blob")
    assert_equal(s2.column_int(2), 0)

    var s3 = db.prepare("SELECT typeof(?)")
    s3.bind_null(1)
    assert_true(s3.step_row())
    assert_equal(s3.column_text(0), "null")

    # UDF returning empty text & empty blob preserve exact storage classes
    db.register_scalar_fn[_udf_empty_blob]("empty_blob", n_args=0)
    db.register_scalar_fn[_udf_empty_text]("empty_text", n_args=0)
    assert_equal(
        db.query_scalar_text("SELECT typeof(empty_blob())").value(), "blob"
    )
    assert_equal(
        db.query_scalar_text("SELECT typeof(empty_text())").value(), "text"
    )


# -----------------------------------------------------------------------
# 5. SQL-92 Identifier Quoting & Reserved Keywords
# -----------------------------------------------------------------------


def test_sql92_reserved_keywords_and_quoted_identifiers() raises:
    var db = Database.in_memory()
    # Table name contains reserved word, space, hyphen, and embedded quote!
    var weird_table = 'select "order"-group table'
    var tbl = Table[ReservedModel](
        db, weird_table, TableOptions(primary_key="select")
    )
    tbl.create()

    _ = tbl.insert(ReservedModel(1, "first", 1.5, Optional[String]("ok")))
    _ = tbl.insert(ReservedModel(2, "second", 2.5, None))

    assert_equal(tbl.count(), 2)
    var found_opt = tbl.find_by_id(1)
    ref found = found_opt.value()
    assert_equal(found.order, "first")
    assert_equal(found.from_val.value(), "ok")

    var filtered = (
        tbl.select()
        .where_eq("order", "second")
        .where_is_null("from_val")
        .order_by("group", desc=True)
        .all()
    )
    assert_equal(len(filtered), 1)
    assert_equal(filtered[0].select, 2)


# -----------------------------------------------------------------------
# 6. SQLite Parameter Syntax, Introspection, SQLITE_RANGE & Empty SQL
# -----------------------------------------------------------------------


def test_sqlite_parameter_syntax_and_empty_sql_guard() raises:
    var db = Database.in_memory()

    # All 5 parameter forms: ?, ?NNN, :AAA, @AAA, $AAA + duplicate :name
    var s = db.prepare("SELECT ?1, ?2, :tag, @label, $amt, :tag")
    assert_equal(s.param_count(), 5)
    assert_true(s.is_readonly())
    assert_equal(s.param_name(3), ":tag")
    assert_equal(s.param_name(4), "@label")
    assert_equal(s.param_name(5), "$amt")

    s.bind_int(1, 10)
    # Leave ?2 unbound -> SQLite spec says unbound parameters evaluate to NULL
    s.bind_named_text(":tag", "alpha")
    s.bind_named_text("@label", "beta")
    s.bind_named_float("$amt", 3.25)

    assert_true(s.step_row())
    assert_equal(s.column_int(0), 10)
    assert_true(s.column_is_null(1))
    assert_equal(s.column_text(2), "alpha")
    assert_equal(s.column_text(3), "beta")
    assert_equal(s.column_float(4), 3.25)
    assert_equal(s.column_text(5), "alpha")

    # SQLite spec: binding without reset() after step() returns SQLITE_MISUSE (rc=21)
    var got_misuse_bind = False
    try:
        s.bind_int(1, 123)
    except e:
        got_misuse_bind = ("rc=" + String(SQLITE_MISUSE)) in String(e)
    assert_true(got_misuse_bind)

    # After reset(), out-of-range parameter index raises SQLITE_RANGE (rc=25)
    s.reset()
    var got_range = False
    try:
        s.bind_int(99, 1)
    except e:
        got_range = ("rc=" + String(SQLITE_RANGE)) in String(e)
    assert_true(got_range)

    # Empty or comment-only SQL raises cleanly at prepare time (no later MISUSE)
    var empty_raised = False
    try:
        _ = db.prepare("   -- only a comment   ")
    except e:
        empty_raised = ("rc=" + String(SQLITE_MISUSE)) in String(e)
    assert_true(empty_raised)

    var cached_empty_raised = False
    try:
        _ = db.prepare_cached("")
    except e:
        cached_empty_raised = ("rc=" + String(SQLITE_MISUSE)) in String(e)
    assert_true(cached_empty_raised)

    # DML statement reports is_readonly() == False
    db.execute("CREATE TABLE w (x INTEGER)")
    var ins = db.prepare("INSERT INTO w VALUES (?)")
    assert_false(ins.is_readonly())


# -----------------------------------------------------------------------
# 7. SQLite Extended Constraint Codes & STRICT Tables
# -----------------------------------------------------------------------


def test_extended_constraint_codes_and_strict_tables() raises:
    var db = Database(":memory:", config=DatabaseConfig(foreign_keys=True))
    db.execute("CREATE TABLE parents (id INTEGER PRIMARY KEY)")
    db.execute("INSERT INTO parents VALUES (1)")
    db.execute(
        "CREATE TABLE child ("
        "id INTEGER PRIMARY KEY, "
        "code TEXT UNIQUE NOT NULL, "
        "qty INTEGER CHECK (qty >= 0), "
        "pid INTEGER REFERENCES parents(id)"
        ")"
    )
    db.execute("INSERT INTO child VALUES (1, 'A', 5, 1)")

    # PRIMARY KEY
    var pk_err = False
    try:
        db.execute("INSERT INTO child VALUES (1, 'B', 5, 1)")
    except e:
        pk_err = ("ext=" + String(SQLITE_CONSTRAINT_PRIMARYKEY)) in String(e)
    assert_true(pk_err)

    # UNIQUE
    var uq_err = False
    try:
        db.execute("INSERT INTO child VALUES (2, 'A', 5, 1)")
    except e:
        uq_err = ("ext=" + String(SQLITE_CONSTRAINT_UNIQUE)) in String(e)
    assert_true(uq_err)

    # NOT NULL
    var nn_err = False
    try:
        db.execute("INSERT INTO child VALUES (3, NULL, 5, 1)")
    except e:
        nn_err = ("ext=" + String(SQLITE_CONSTRAINT_NOTNULL)) in String(e)
    assert_true(nn_err)

    # CHECK
    var ck_err = False
    try:
        db.execute("INSERT INTO child VALUES (4, 'D', -1, 1)")
    except e:
        ck_err = ("ext=" + String(SQLITE_CONSTRAINT_CHECK)) in String(e)
    assert_true(ck_err)

    # FOREIGN KEY
    var fk_err = False
    try:
        db.execute("INSERT INTO child VALUES (5, 'E', 1, 999)")
    except e:
        fk_err = ("ext=" + String(SQLITE_CONSTRAINT_FOREIGNKEY)) in String(e)
    assert_true(fk_err)

    # SQLite STRICT table rejects wrong runtime type with SQLITE_CONSTRAINT_DATATYPE
    var strict_tbl = Table[StrictRecord](
        db,
        "strict_items",
        TableOptions(primary_key="id", strict=True),
    )
    strict_tbl.create()
    _ = strict_tbl.insert(StrictRecord(1, "ok", 2.5))

    var dt_err = False
    try:
        db.execute("INSERT INTO strict_items VALUES (2, 'bad', 'not-a-float')")
    except e:
        dt_err = ("ext=" + String(SQLITE_CONSTRAINT_DATATYPE)) in String(e)
    assert_true(dt_err)

    # SqliteError helper predicates
    var se = SqliteError(
        code=19,
        message="datatype mismatch",
        extended_code=SQLITE_CONSTRAINT_DATATYPE,
    )
    assert_true(se.is_constraint())
    assert_true(se.is_datatype_violation())


# -----------------------------------------------------------------------
# 8. ISO SQL:1999 Savepoints & Transaction Modes
# -----------------------------------------------------------------------


def test_iso_sql1999_savepoints_and_transaction_modes() raises:
    var db = Database.in_memory()
    db.execute("CREATE TABLE log (step TEXT)")

    assert_false(db.in_transaction())

    # 3-level nested savepoints with special characters in savepoint names
    with db.transaction(TransactionMode.Immediate) as tx:
        assert_true(db.in_transaction())
        assert_true(tx.is_active())
        db.execute("INSERT INTO log VALUES ('tx')")

        with tx.savepoint('level 1 "outer"') as sp1:
            db.execute("INSERT INTO log VALUES ('sp1')")

            with db.savepoint("level 2") as sp2:
                db.execute("INSERT INTO log VALUES ('sp2')")

                with db.savepoint("level 3") as sp3:
                    db.execute("INSERT INTO log VALUES ('sp3')")
                    sp3.rollback()

                assert_true(sp2.is_active())
            assert_true(sp1.is_active())

    assert_false(db.in_transaction())
    assert_equal(db.query_scalar_int("SELECT COUNT(*) FROM log").value(), 3)

    # Standalone savepoint (no explicit BEGIN) commits and rolls back cleanly
    with db.savepoint("standalone_ok"):
        db.execute("INSERT INTO log VALUES ('standalone')")
    assert_equal(db.query_scalar_int("SELECT COUNT(*) FROM log").value(), 4)

    with db.savepoint("standalone_abort") as sp:
        db.execute("INSERT INTO log VALUES ('never')")
        sp.rollback()
    assert_equal(db.query_scalar_int("SELECT COUNT(*) FROM log").value(), 4)

    # Exclusive mode succeeds on clean connection
    with db.transaction(TransactionMode.Exclusive):
        db.execute("INSERT INTO log VALUES ('excl')")
    assert_equal(db.query_scalar_int("SELECT COUNT(*) FROM log").value(), 5)


# -----------------------------------------------------------------------
# 9. Online Backup API & Multi-Connection WAL Concurrency
# -----------------------------------------------------------------------


def test_online_backup_roundtrip_and_wal_concurrency() raises:
    var tmpdir = mkdtemp()
    var db_path = tmpdir + "/wal_live.db"

    var src = Database.in_memory()
    src.execute("CREATE TABLE data (id INTEGER PRIMARY KEY, body TEXT)")
    with src.transaction():
        var ins = src.prepare_cached("INSERT INTO data VALUES (?, ?)")
        for i in range(400):
            ins.bind_int(1, i)
            ins.bind_text_static(2, "payload_block_0123456789abcdef")
            _ = ins.step_row()
            ins.reset()

    # Incremental page-by-page backup :memory: -> WAL disk
    var disk = Database(db_path, config=DatabaseConfig.fast_wal())
    var bk = src.start_backup(disk)
    var steps = 0
    while not bk.step(pages=2):
        steps += 1
        assert_true(bk.progress() >= 0.0 and bk.progress() <= 1.0)
    bk.finish()
    assert_true(steps >= 1)
    assert_equal(bk.progress(), 1.0)
    assert_equal(
        disk.query_scalar_int("SELECT COUNT(*) FROM data").value(), 400
    )

    # Concurrent reader sees committed WAL snapshot while writer holds open tx
    var reader = Database.open_readonly(db_path, busy_timeout_ms=5000)
    with disk.transaction(TransactionMode.Immediate):
        disk.execute("INSERT INTO data VALUES (9999, 'uncommitted')")
        # WAL snapshot isolation: reader still sees 400 rows, never blocks!
        assert_equal(
            reader.query_scalar_int("SELECT COUNT(*) FROM data").value(), 400
        )
    # After writer commits, reader immediately sees 401 rows
    assert_equal(
        reader.query_scalar_int("SELECT COUNT(*) FROM data").value(), 401
    )

    # Restore disk -> fresh :memory: database via one-shot backup_to
    var restored = Database.in_memory()
    disk.backup_to(restored)
    assert_equal(
        restored.query_scalar_int("SELECT COUNT(*) FROM data").value(), 401
    )


# -----------------------------------------------------------------------
# 10. SQLite create_function_v2 UDF Contract
# -----------------------------------------------------------------------


def test_udf_all_types_deterministic_index_and_errors() raises:
    var db = Database.in_memory()
    db.register_scalar_fn[_udf_echo_value]("echo_val", n_args=1)
    db.register_scalar_fn[_udf_type_name]("type_name", n_args=1)
    db.register_scalar_fn[_udf_norm_key](
        "norm_key", n_args=1, deterministic=True
    )
    db.register_scalar_fn[_udf_oob_arg]("oob_arg", n_args=1)

    # All 5 storage classes round-trip through value_arg / set_value
    assert_equal(
        db.query_scalar_text("SELECT type_name(42)").value(), "INTEGER"
    )
    assert_equal(db.query_scalar_text("SELECT type_name(3.5)").value(), "REAL")
    assert_equal(db.query_scalar_text("SELECT type_name('hi')").value(), "TEXT")
    assert_equal(
        db.query_scalar_text("SELECT type_name(X'DEADBEEF')").value(), "BLOB"
    )
    assert_equal(db.query_scalar_text("SELECT type_name(NULL)").value(), "NULL")
    assert_equal(db.query_scalar_int("SELECT echo_val(123)").value(), 123)
    assert_equal(db.query_scalar_float("SELECT echo_val(2.5)").value(), 2.5)
    assert_equal(db.query_scalar_text("SELECT echo_val('ok')").value(), "ok")
    assert_false(Bool(db.query_scalar_int("SELECT echo_val(NULL)")))

    # Deterministic UDF works in expression indexes (requires SQLITE_DETERMINISTIC)
    db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)")
    db.execute("CREATE INDEX idx_users_norm ON users (norm_key(email))")
    db.execute("INSERT INTO users VALUES (1, 'Ada@Example.COM')")
    assert_equal(
        db.query_scalar_int(
            "SELECT id FROM users WHERE norm_key(email) = 'ada@example.com'"
        ).value(),
        1,
    )

    # Out-of-range UDF arg index translates Mojo Error -> SQLite error cleanly
    var oob_caught = False
    try:
        _ = db.query_scalar_int("SELECT oob_arg(1)")
    except e:
        oob_caught = "out of range" in String(e)
    assert_true(oob_caught)


def main() raises:
    test_rfc3986_uri_shared_memory_and_readonly()
    print("test_rfc3986_uri_shared_memory_and_readonly      PASSED")
    test_rfc3629_utf8_and_embedded_nul()
    print("test_rfc3629_utf8_and_embedded_nul               PASSED")
    test_ieee754_and_int64_boundaries()
    print("test_ieee754_and_int64_boundaries                PASSED")
    test_empty_text_blob_vs_null_contract()
    print("test_empty_text_blob_vs_null_contract            PASSED")
    test_sql92_reserved_keywords_and_quoted_identifiers()
    print("test_sql92_reserved_keywords_and_quoted_identifiers PASSED")
    test_sqlite_parameter_syntax_and_empty_sql_guard()
    print("test_sqlite_parameter_syntax_and_empty_sql_guard PASSED")
    test_extended_constraint_codes_and_strict_tables()
    print("test_extended_constraint_codes_and_strict_tables PASSED")
    test_iso_sql1999_savepoints_and_transaction_modes()
    print("test_iso_sql1999_savepoints_and_transaction_modes PASSED")
    test_online_backup_roundtrip_and_wal_concurrency()
    print("test_online_backup_roundtrip_and_wal_concurrency PASSED")
    test_udf_all_types_deterministic_index_and_errors()
    print("test_udf_all_types_deterministic_index_and_errors PASSED")
    print("\nAll standards & RFC compliance tests passed.")
