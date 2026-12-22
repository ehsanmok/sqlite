"""Unit tests for sqlite.orm -- create_table, insert, query.

Uses in-memory databases (``:memory:``) and simple ``@fieldwise_init`` structs.

Coverage:
- ``create_table``: basic, idempotent, multiple tables
- ``insert`` / ``query`` round-trips for all supported field types
- String edge cases: empty, unicode, embedded quotes, newline, large
- Integer edge cases: zero, negative, boundary values
- Float edge cases: 0.0, negative, large; Float32 field
- Bool: True and False round-trips
- Optional fields: None (NULL) and Some for Int, String, Float64, Bool
- ``List[UInt8]`` BLOB fields (issue #1), including ``Optional[List[UInt8]]``
- WHERE clause filtering and ORDER BY
- Bulk insert / count invariant (50 rows)
"""

from std.testing import assert_equal, assert_true, assert_false
from sqlite import (
    Database,
    SqlCodec,
    SqlValue,
    Statement,
    Table,
    TableOptions,
    create_table,
    insert,
    insert_many,
    query,
)


# ---------------------------------------------------------------------------
# v0.3.0 zero-boilerplate structs & custom SqlCodec
# ---------------------------------------------------------------------------


@fieldwise_init
struct PlainItem(Copyable, Movable):
    """Zero-boilerplate model: NO Defaultable and NO manual copy constructor!"""

    var id: Int
    var sku: String
    var qty: Int
    var price: Float64
    var note: Optional[String]


@fieldwise_init
struct AllNumericWidths(Copyable, Movable):
    """Exercises all SIMD numeric widths via __extension SIMD: SqlCodec."""

    var i8: Int8
    var i16: Int16
    var i32: Int32
    var i64: Int64
    var u8: UInt8
    var u16: UInt16
    var u32: UInt32
    var f32: Float32
    var f64: Float64


@fieldwise_init
struct Email(Copyable, Equatable, Movable, SqlCodec):
    """Custom user type conforming directly to SqlCodec."""

    var address: String

    @staticmethod
    def sql_column_type() -> StaticString:
        return "TEXT"

    def bind_sql(self, stmt: Statement, idx: Int) raises:
        stmt.bind_text(idx, self.address)

    @staticmethod
    def decode_sql(stmt: Statement, col: Int) raises -> Self:
        return Self(address=stmt.column_text(col))


@fieldwise_init
struct Account(Copyable, Movable):
    var id: Int
    var email: Email
    var backup_email: Optional[Email]


# ---------------------------------------------------------------------------
# Test structs
# ---------------------------------------------------------------------------


@fieldwise_init
struct Person(Copyable, Defaultable):
    """Struct with all primitive field types."""

    var name: String
    var age: Int
    var score: Float64
    var active: Bool

    def __init__(out self):
        self.name = ""
        self.age = 0
        self.score = 0.0
        self.active = False

    def __init__(out self, *, copy: Self):
        self.name = copy.name
        self.age = copy.age
        self.score = copy.score
        self.active = copy.active


@fieldwise_init
struct Record(Copyable, Defaultable):
    """Struct with Optional fields (Integer and String)."""

    var label: String
    var value: Optional[Int]
    var note: Optional[String]

    def __init__(out self):
        self.label = ""
        self.value = None
        self.note = None

    def __init__(out self, *, copy: Self):
        self.label = copy.label
        self.value = copy.value
        self.note = copy.note


@fieldwise_init
struct Metrics(Copyable, Defaultable):
    """Struct with Optional Float64 and Optional Bool fields."""

    var tag: String
    var rating: Optional[Float64]
    var enabled: Optional[Bool]

    def __init__(out self):
        self.tag = ""
        self.rating = None
        self.enabled = None

    def __init__(out self, *, copy: Self):
        self.tag = copy.tag
        self.rating = copy.rating
        self.enabled = copy.enabled


@fieldwise_init
struct Sensor(Copyable, Defaultable):
    """Struct with a Float32 field to verify REAL column mapping."""

    var name: String
    var reading: Float32

    def __init__(out self):
        self.name = ""
        self.reading = Float32(0.0)

    def __init__(out self, *, copy: Self):
        self.name = copy.name
        self.reading = copy.reading


@fieldwise_init
struct Block(Copyable, Defaultable):
    """Struct with ``List[UInt8]`` BLOB fields (regression for issue #1)."""

    var is_transfer: Bool
    var token: List[UInt8]
    var prev_block_hash: List[UInt8]
    var nonce: List[UInt8]

    def __init__(out self):
        self.is_transfer = False
        self.token = List[UInt8]()
        self.prev_block_hash = List[UInt8]()
        self.nonce = List[UInt8]()

    def __init__(out self, *, copy: Self):
        self.is_transfer = copy.is_transfer
        self.token = copy.token.copy()
        self.prev_block_hash = copy.prev_block_hash.copy()
        self.nonce = copy.nonce.copy()


@fieldwise_init
struct Attachment(Copyable, Defaultable):
    """Struct with an ``Optional[List[UInt8]]`` BLOB field."""

    var name: String
    var data: Optional[List[UInt8]]

    def __init__(out self):
        self.name = ""
        self.data = None

    def __init__(out self, *, copy: Self):
        self.name = copy.name
        self.data = copy.data.copy()


# ---------------------------------------------------------------------------
# create_table tests
# ---------------------------------------------------------------------------


def test_create_table_no_error() raises:
    """``create_table`` executes without error."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")


def test_create_table_idempotent() raises:
    """``create_table`` is idempotent (uses IF NOT EXISTS)."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    create_table[Person](db, "persons")  # second call must not fail


def test_multiple_tables() raises:
    """Multiple distinct tables can coexist in the same connection."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    create_table[Record](db, "records")
    create_table[Metrics](db, "metrics")

    insert[Person](
        db, "persons", Person(name="Alice", age=30, score=9.5, active=True)
    )
    insert[Record](
        db, "records", Record(label="r1", value=Optional[Int](1), note=None)
    )
    insert[Metrics](
        db,
        "metrics",
        Metrics(tag="x", rating=None, enabled=Optional[Bool](True)),
    )

    assert_equal(len(query[Person](db, "persons")), 1)
    assert_equal(len(query[Record](db, "records")), 1)
    assert_equal(len(query[Metrics](db, "metrics")), 1)


# ---------------------------------------------------------------------------
# Basic insert / query
# ---------------------------------------------------------------------------


def test_insert_one_row() raises:
    """Inserting one row succeeds without error."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="Alice", age=30, score=9.5, active=True)
    )


def test_query_empty_table() raises:
    """Querying an empty table returns an empty list."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    var rows = query[Person](db, "persons")
    assert_equal(len(rows), 0)


def test_insert_query_roundtrip() raises:
    """Round-trip: inserted values are returned unchanged by query."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="Alice", age=30, score=9.5, active=True)
    )

    var rows = query[Person](db, "persons")
    assert_equal(len(rows), 1)
    assert_equal(rows[0].name, "Alice")
    assert_equal(rows[0].age, 30)
    assert_true(rows[0].active, "active should be True")
    var diff = rows[0].score - 9.5
    assert_true(diff < 0.001 and diff > -0.001, "score mismatch")


def test_insert_multiple_rows() raises:
    """Multiple inserts are all retrievable."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="Alice", age=30, score=9.5, active=True)
    )
    insert[Person](
        db, "persons", Person(name="Bob", age=25, score=7.2, active=False)
    )
    insert[Person](
        db, "persons", Person(name="Carol", age=40, score=8.8, active=True)
    )

    var rows = query[Person](db, "persons")
    assert_equal(len(rows), 3)


# ---------------------------------------------------------------------------
# String edge cases
# ---------------------------------------------------------------------------


def test_empty_string_field() raises:
    """An empty String field round-trips as empty string."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="", age=0, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].name, "")


def test_unicode_string_field() raises:
    """A multi-byte UTF-8 String field round-trips correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    var unicode_name = "Ångström 日本語 🔥"
    insert[Person](
        db, "persons", Person(name=unicode_name, age=1, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].name, unicode_name)


def test_string_with_single_quote() raises:
    """A String containing single-quote characters round-trips (injection safe).
    """
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    var tricky = "O'Brien'; DROP TABLE persons; --"
    insert[Person](
        db, "persons", Person(name=tricky, age=0, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].name, tricky, "SQL injection chars must round-trip")


def test_string_with_newline() raises:
    """A String field containing newlines round-trips correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    var multiline = "first line\nsecond line\nthird line"
    insert[Person](
        db, "persons", Person(name=multiline, age=0, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].name, multiline)


def test_large_string_field() raises:
    """A 2000-character String field round-trips without truncation."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    var big = String()
    for _ in range(2000):
        big += "Z"
    insert[Person](
        db, "persons", Person(name=big, age=0, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].name.byte_length(), 2000)
    assert_equal(rows[0].name, big)


# ---------------------------------------------------------------------------
# Integer edge cases
# ---------------------------------------------------------------------------


def test_zero_int_field() raises:
    """Integer field value 0 round-trips correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="zero", age=0, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].age, 0)


def test_negative_int_field() raises:
    """Negative integer field round-trips correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="neg", age=-42, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].age, -42)


def test_large_positive_int_field() raises:
    """Large positive integer near i64 max round-trips correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    var big_age = 9_223_372_036_854_775_806
    insert[Person](
        db,
        "persons",
        Person(name="bigint", age=big_age, score=0.0, active=False),
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].age, big_age)


def test_large_negative_int_field() raises:
    """Large negative integer round-trips correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    var neg_big = -9_223_372_036_854_775_807
    insert[Person](
        db,
        "persons",
        Person(name="neglarge", age=neg_big, score=0.0, active=False),
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].age, neg_big)


# ---------------------------------------------------------------------------
# Float edge cases
# ---------------------------------------------------------------------------


def test_float_zero_roundtrip() raises:
    """Float64 field value 0.0 round-trips correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="fzero", age=0, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(rows[0].score, 0.0)


def test_float_negative_roundtrip() raises:
    """Negative Float64 field round-trips correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="fneg", age=0, score=-273.15, active=False)
    )

    var rows = query[Person](db, "persons")
    var diff = rows[0].score - (-273.15)
    assert_true(diff < 0.0001 and diff > -0.0001, "Negative float mismatch")


def test_float32_field() raises:
    """Float32 field round-trips correctly through a REAL column."""
    var db = Database(":memory:")
    create_table[Sensor](db, "sensors")
    insert[Sensor](db, "sensors", Sensor(name="s1", reading=Float32(3.14)))

    var rows = query[Sensor](db, "sensors")
    assert_equal(len(rows), 1)
    assert_equal(rows[0].name, "s1")
    # Float32 → Float64 → Float32 loses some precision; use approximate comparison.
    var diff = Float64(rows[0].reading) - Float64(Float32(3.14))
    assert_true(
        diff < 0.001 and diff > -0.001, "Float32 round-trip precision lost"
    )


# ---------------------------------------------------------------------------
# Bool edge cases
# ---------------------------------------------------------------------------


def test_bool_true_roundtrip() raises:
    """Bool=True is stored as 1 and restored as True."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="tr", age=0, score=0.0, active=True)
    )

    var rows = query[Person](db, "persons")
    assert_true(rows[0].active, "active should be True")


def test_bool_false_roundtrip() raises:
    """Bool=False is stored as 0 and restored as False."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="fa", age=0, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_false(rows[0].active, "active should be False")


def test_bool_both_values() raises:
    """Inserting rows with True and False active preserves both values."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="t", age=1, score=0.0, active=True)
    )
    insert[Person](
        db, "persons", Person(name="f", age=2, score=0.0, active=False)
    )

    var rows = query[Person](db, "persons")
    assert_equal(len(rows), 2)
    # Row order matches insert order via rowid.
    assert_true(rows[0].active, "First row should be active=True")
    assert_false(rows[1].active, "Second row should be active=False")


# ---------------------------------------------------------------------------
# Optional field edge cases
# ---------------------------------------------------------------------------


def test_optional_fields_none() raises:
    """Optional fields set to None are stored as NULL and restored as None."""
    var db = Database(":memory:")
    create_table[Record](db, "records")
    insert[Record](db, "records", Record(label="test", value=None, note=None))

    var rows = query[Record](db, "records")
    assert_equal(len(rows), 1)
    assert_equal(rows[0].label, "test")
    assert_false(Bool(rows[0].value), "value should be None")
    assert_false(Bool(rows[0].note), "note should be None")


def test_optional_fields_some() raises:
    """Optional fields with values round-trip correctly."""
    var db = Database(":memory:")
    create_table[Record](db, "records")
    insert[Record](
        db,
        "records",
        Record(label="r", value=Optional[Int](42), note=Optional[String]("hi")),
    )

    var rows = query[Record](db, "records")
    assert_true(Bool(rows[0].value), "value should be Some")
    assert_equal(rows[0].value.value(), 42)
    assert_true(Bool(rows[0].note), "note should be Some")
    assert_equal(rows[0].note.value(), "hi")


def test_optional_int_zero() raises:
    """Optional[Int](0) round-trips as Some(0), not None."""
    var db = Database(":memory:")
    create_table[Record](db, "records")
    insert[Record](
        db, "records", Record(label="z", value=Optional[Int](0), note=None)
    )

    var rows = query[Record](db, "records")
    assert_true(Bool(rows[0].value), "Optional[Int](0) should be Some")
    assert_equal(rows[0].value.value(), 0)


def test_optional_int_negative() raises:
    """Optional[Int](-7) round-trips correctly."""
    var db = Database(":memory:")
    create_table[Record](db, "records")
    insert[Record](
        db, "records", Record(label="n", value=Optional[Int](-7), note=None)
    )

    var rows = query[Record](db, "records")
    assert_equal(rows[0].value.value(), -7)


def test_optional_string_empty() raises:
    """Optional[String]("") round-trips as Some("")."""
    var db = Database(":memory:")
    create_table[Record](db, "records")
    insert[Record](
        db, "records", Record(label="e", value=None, note=Optional[String](""))
    )

    var rows = query[Record](db, "records")
    assert_true(Bool(rows[0].note), "Optional[String]('') should be Some")
    assert_equal(rows[0].note.value(), "")


def test_optional_float_some() raises:
    """Optional[Float64] with a value round-trips correctly."""
    var db = Database(":memory:")
    create_table[Metrics](db, "metrics")
    insert[Metrics](
        db,
        "metrics",
        Metrics(tag="pi", rating=Optional[Float64](3.14159), enabled=None),
    )

    var rows = query[Metrics](db, "metrics")
    assert_true(Bool(rows[0].rating), "rating should be Some")
    var diff = rows[0].rating.value() - 3.14159
    assert_true(
        diff < 0.00001 and diff > -0.00001, "Float64 optional precision lost"
    )


def test_optional_float_none() raises:
    """Optional[Float64] set to None is stored as NULL."""
    var db = Database(":memory:")
    create_table[Metrics](db, "metrics")
    insert[Metrics](
        db, "metrics", Metrics(tag="none", rating=None, enabled=None)
    )

    var rows = query[Metrics](db, "metrics")
    assert_false(Bool(rows[0].rating), "rating should be None")


def test_optional_bool_true() raises:
    """Optional[Bool](True) round-trips as Some(True)."""
    var db = Database(":memory:")
    create_table[Metrics](db, "metrics")
    insert[Metrics](
        db,
        "metrics",
        Metrics(tag="bt", rating=None, enabled=Optional[Bool](True)),
    )

    var rows = query[Metrics](db, "metrics")
    assert_true(Bool(rows[0].enabled), "enabled should be Some")
    assert_true(rows[0].enabled.value(), "enabled value should be True")


def test_optional_bool_false() raises:
    """Optional[Bool](False) round-trips as Some(False)."""
    var db = Database(":memory:")
    create_table[Metrics](db, "metrics")
    insert[Metrics](
        db,
        "metrics",
        Metrics(tag="bf", rating=None, enabled=Optional[Bool](False)),
    )

    var rows = query[Metrics](db, "metrics")
    assert_true(Bool(rows[0].enabled), "enabled should be Some")
    assert_false(rows[0].enabled.value(), "enabled value should be False")


def test_all_optionals_none() raises:
    """A row with every Optional field set to None is retrieved correctly."""
    var db = Database(":memory:")
    create_table[Metrics](db, "metrics")
    insert[Metrics](
        db, "metrics", Metrics(tag="all-none", rating=None, enabled=None)
    )

    var rows = query[Metrics](db, "metrics")
    assert_equal(rows[0].tag, "all-none")
    assert_false(Bool(rows[0].rating))
    assert_false(Bool(rows[0].enabled))


def test_all_optionals_some() raises:
    """A row with every Optional field set to Some is retrieved correctly."""
    var db = Database(":memory:")
    create_table[Metrics](db, "metrics")
    insert[Metrics](
        db,
        "metrics",
        Metrics(
            tag="all-some",
            rating=Optional[Float64](1.0),
            enabled=Optional[Bool](True),
        ),
    )

    var rows = query[Metrics](db, "metrics")
    assert_true(Bool(rows[0].rating))
    assert_true(Bool(rows[0].enabled))
    assert_equal(rows[0].rating.value(), 1.0)
    assert_true(rows[0].enabled.value())


# ---------------------------------------------------------------------------
# BLOB (List[UInt8]) fields
# ---------------------------------------------------------------------------


def test_blob_fields_roundtrip() raises:
    """List[UInt8] fields are stored as BLOBs and read back byte-for-byte."""
    var db = Database(":memory:")
    create_table[Block](db, "block_chain")

    var token = List[UInt8]()
    var prev = List[UInt8]()
    for i in range(32):
        token.append(UInt8(i))
        prev.append(UInt8(255 - i))
    var nonce = List[UInt8]()
    for i in range(8):
        nonce.append(UInt8(i + 1))

    insert[Block](
        db,
        "block_chain",
        Block(
            is_transfer=True,
            token=token.copy(),
            prev_block_hash=prev.copy(),
            nonce=nonce.copy(),
        ),
    )

    var rows = query[Block](db, "block_chain", "1=1")
    assert_equal(len(rows), 1)
    assert_true(rows[0].is_transfer)
    assert_equal(len(rows[0].token), 32)
    assert_equal(len(rows[0].prev_block_hash), 32)
    assert_equal(len(rows[0].nonce), 8)
    assert_true(rows[0].token == token)
    assert_true(rows[0].prev_block_hash == prev)
    assert_true(rows[0].nonce == nonce)


def test_blob_field_empty() raises:
    """An empty List[UInt8] field round-trips as an empty list."""
    var db = Database(":memory:")
    create_table[Block](db, "blocks")
    insert[Block](db, "blocks", Block())
    var rows = query[Block](db, "blocks")
    assert_equal(len(rows), 1)
    assert_equal(len(rows[0].token), 0)
    assert_equal(len(rows[0].nonce), 0)


def test_optional_blob_none() raises:
    """Optional[List[UInt8]] None is stored as NULL and read back as None."""
    var db = Database(":memory:")
    create_table[Attachment](db, "att")
    insert[Attachment](db, "att", Attachment(name="empty", data=None))
    var rows = query[Attachment](db, "att")
    assert_equal(len(rows), 1)
    assert_false(Bool(rows[0].data))


def test_optional_blob_some() raises:
    """Optional[List[UInt8]] Some round-trips its bytes."""
    var db = Database(":memory:")
    create_table[Attachment](db, "att")
    var bytes = List[UInt8]()
    bytes.append(0x00)
    bytes.append(0xFF)
    bytes.append(0x7F)
    insert[Attachment](db, "att", Attachment(name="bin", data=bytes.copy()))
    var rows = query[Attachment](db, "att")
    assert_equal(len(rows), 1)
    assert_true(Bool(rows[0].data))
    assert_true(rows[0].data.value() == bytes)


# ---------------------------------------------------------------------------
# WHERE clause and ordering
# ---------------------------------------------------------------------------


def test_query_where_clause() raises:
    """WHERE clause filters results correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="Alice", age=30, score=9.5, active=True)
    )
    insert[Person](
        db, "persons", Person(name="Bob", age=25, score=7.2, active=False)
    )

    var rows = query[Person](db, "persons", where_clause="age > 28")
    assert_equal(len(rows), 1)
    assert_equal(rows[0].name, "Alice")


def test_query_where_filters_all() raises:
    """WHERE that matches nothing returns an empty list."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="Alice", age=30, score=9.5, active=True)
    )

    var rows = query[Person](db, "persons", where_clause="age > 100")
    assert_equal(len(rows), 0)


def test_query_where_matches_all() raises:
    """WHERE that matches all rows returns the full list."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="Alice", age=30, score=9.5, active=True)
    )
    insert[Person](
        db, "persons", Person(name="Bob", age=25, score=7.2, active=False)
    )

    var rows = query[Person](db, "persons", where_clause="age >= 0")
    assert_equal(len(rows), 2)


def test_query_order_by_name() raises:
    """ORDER BY in the WHERE parameter sorts results correctly."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")
    insert[Person](
        db, "persons", Person(name="Carol", age=40, score=8.8, active=True)
    )
    insert[Person](
        db, "persons", Person(name="Alice", age=30, score=9.5, active=True)
    )
    insert[Person](
        db, "persons", Person(name="Bob", age=25, score=7.2, active=False)
    )

    var rows = query[Person](db, "persons", where_clause="1=1 ORDER BY name")
    assert_equal(rows[0].name, "Alice")
    assert_equal(rows[1].name, "Bob")
    assert_equal(rows[2].name, "Carol")


# ---------------------------------------------------------------------------
# Bulk insert / count invariant
# ---------------------------------------------------------------------------


def test_bulk_insert_50_rows() raises:
    """Inserting 50 rows produces exactly 50 retrievable rows."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")

    for i in range(50):
        insert[Person](
            db,
            "persons",
            Person(
                name="user_" + String(i),
                age=i,
                score=Float64(i) * 0.1,
                active=(i % 2 == 0),
            ),
        )

    var rows = query[Person](db, "persons")
    assert_equal(len(rows), 50)


def test_bulk_insert_count_active() raises:
    """25 of 50 inserted rows have active=True (even indices)."""
    var db = Database(":memory:")
    create_table[Person](db, "persons")

    for i in range(50):
        insert[Person](
            db,
            "persons",
            Person(name=String(i), age=i, score=0.0, active=(i % 2 == 0)),
        )

    var active_rows = query[Person](db, "persons", where_clause="active = 1")
    assert_equal(len(active_rows), 25)


# ---------------------------------------------------------------------------
# v0.3.0 ORM: zero-boilerplate, all widths, custom SqlCodec, Table[T], Query[T]
# ---------------------------------------------------------------------------


def test_zero_boilerplate_struct_and_table_crud() raises:
    """Table[T] works on structs without Defaultable or manual copy ctors."""
    var db = Database.in_memory()
    var items = Table[PlainItem](
        db,
        "items",
        TableOptions(primary_key="id").with_unique("sku"),
    )
    items.create()
    items.create_index("idx_items_qty", "qty")
    var idx_cols = List[String]()
    idx_cols.append("sku")
    idx_cols.append("qty")
    items.create_composite_index("idx_items_sku_qty", idx_cols^)

    var r1 = items.insert(
        PlainItem(
            id=1, sku="A-100", qty=10, price=9.99, note=Optional[String]("ok")
        )
    )
    assert_equal(r1, 1)

    # Batch insert_many inside a single transaction.
    var batch = List[PlainItem]()
    batch.append(PlainItem(id=2, sku="B-200", qty=5, price=19.5, note=None))
    batch.append(
        PlainItem(
            id=3, sku="C-300", qty=20, price=4.25, note=Optional[String]("bulk")
        )
    )
    assert_equal(items.insert_many(batch), 2)
    assert_equal(items.count(), 3)
    assert_true(items.exists(1))
    assert_false(items.exists(999))

    # find_by_id
    var found = items.find_by_id(2)
    assert_true(Bool(found))
    assert_equal(found.value().sku, "B-200")
    assert_false(Bool(found.value().note))

    # update_by_id
    assert_equal(
        items.update_by_id(
            2,
            PlainItem(
                id=2,
                sku="B-200",
                qty=99,
                price=19.5,
                note=Optional[String]("restocked"),
            ),
        ),
        1,
    )
    var updated = items.find_by_id(2).value().copy()
    assert_equal(updated.qty, 99)
    assert_equal(updated.note.value(), "restocked")

    # upsert (updates existing id=1 and inserts new id=4)
    _ = items.upsert(PlainItem(id=1, sku="A-100", qty=50, price=8.0, note=None))
    _ = items.upsert(
        PlainItem(id=4, sku="D-400", qty=1, price=100.0, note=None)
    )
    assert_equal(items.find_by_id(1).value().qty, 50)
    assert_equal(items.count(), 4)

    # delete_by_id
    assert_equal(items.delete_by_id(4), 1)
    assert_false(Bool(items.find_by_id(4)))
    assert_equal(items.count(), 3)

    # insert_many nested inside an existing transaction (uses savepoint).
    with db.transaction():
        var extra = List[PlainItem]()
        extra.append(PlainItem(id=5, sku="E-500", qty=7, price=1.0, note=None))
        assert_equal(items.insert_many(extra), 1)
    assert_equal(items.count(), 4)

    # drop
    items.drop()


def test_all_numeric_widths_roundtrip() raises:
    """All Int8..64, UInt8..32, Float32, Float64 round-trip cleanly."""
    var db = Database.in_memory()
    var tbl = Table[AllNumericWidths](db, "nums")
    tbl.create()
    _ = tbl.insert(
        AllNumericWidths(
            i8=Int8(-120),
            i16=Int16(-32000),
            i32=Int32(-2000000000),
            i64=Int64(9_000_000_000_000),
            u8=UInt8(250),
            u16=UInt16(65000),
            u32=UInt32(4_000_000_000),
            f32=Float32(1.5),
            f64=Float64(2.718281828459),
        )
    )
    var rows = tbl.all()
    assert_equal(len(rows), 1)
    assert_equal(rows[0].i8, Int8(-120))
    assert_equal(rows[0].i16, Int16(-32000))
    assert_equal(rows[0].i32, Int32(-2000000000))
    assert_equal(rows[0].i64, Int64(9_000_000_000_000))
    assert_equal(rows[0].u8, UInt8(250))
    assert_equal(rows[0].u16, UInt16(65000))
    assert_equal(rows[0].u32, UInt32(4_000_000_000))
    assert_equal(rows[0].f32, Float32(1.5))
    assert_true(rows[0].f64 > 2.71828 and rows[0].f64 < 2.71829)


def test_custom_sql_codec_and_optional() raises:
    """Custom SqlCodec types and Optional[CustomCodec] round-trip seamlessly."""
    var db = Database.in_memory()
    var accounts = Table[Account](
        db, "accounts", TableOptions(primary_key="id")
    )
    accounts.create()

    _ = accounts.insert(
        Account(
            id=1,
            email=Email("alice@example.com"),
            backup_email=Optional[Email](Email("alice+bak@example.com")),
        )
    )
    _ = accounts.insert(
        Account(
            id=2,
            email=Email("bob@example.com"),
            backup_email=None,
        )
    )

    var a1 = accounts.find_by_id(1).value().copy()
    assert_equal(a1.email.address, "alice@example.com")
    assert_true(Bool(a1.backup_email))
    assert_equal(a1.backup_email.value().address, "alice+bak@example.com")

    var a2 = accounts.find_by_id(2).value().copy()
    assert_equal(a2.email.address, "bob@example.com")
    assert_false(Bool(a2.backup_email))


def test_fluent_query_builder_and_injection_safety() raises:
    """Query[T] supports parameterized filters, ordering, paging, delete, and is injection-safe.
    """
    var db = Database.in_memory()
    var items = Table[PlainItem](db, "items", TableOptions(primary_key="id"))
    items.create()

    var batch = List[PlainItem]()
    batch.append(
        PlainItem(
            id=1, sku="apple", qty=10, price=1.5, note=Optional[String]("fresh")
        )
    )
    batch.append(PlainItem(id=2, sku="apricot", qty=20, price=2.5, note=None))
    batch.append(
        PlainItem(
            id=3,
            sku="banana",
            qty=30,
            price=0.75,
            note=Optional[String]("ripe"),
        )
    )
    batch.append(PlainItem(id=4, sku="cherry", qty=40, price=5.0, note=None))
    _ = items.insert_many(batch)

    # where_gte + where_lt + order_by desc + limit + offset
    var page = (
        items.select()
        .where_gte("qty", 10)
        .where_lte("qty", 40)
        .where_ne("sku", "banana")
        .order_by("qty", desc=True)
        .limit(2)
        .offset(1)
        .all()
    )
    assert_equal(len(page), 2)
    assert_equal(page[0].sku, "apricot")
    assert_equal(page[1].sku, "apple")

    # where_like + first()
    var starts_ap = items.select().where_like("sku", "ap%").order_by("id").all()
    assert_equal(len(starts_ap), 2)
    assert_equal(
        items.select()
        .where_like("sku", "ap%")
        .order_by("id")
        .first()
        .value()
        .sku,
        "apple",
    )

    # where_is_null / where_is_not_null
    assert_equal(items.select().where_is_null("note").count(), 2)
    assert_equal(items.select().where_is_not_null("note").count(), 2)

    # where_in / where_in_text
    var ids = List[Int]()
    ids.append(1)
    ids.append(3)
    assert_equal(items.select().where_in("id", ids).count(), 2)

    var skus = List[String]()
    skus.append("cherry")
    assert_true(items.select().where_in_text("sku", skus).exists())

    # Empty IN list matches 0 rows cleanly.
    var empty_ids = List[Int]()
    assert_equal(items.select().where_in("id", empty_ids).count(), 0)

    # SQL-injection safety in Query[T] values
    var payload = "' OR 1=1; DROP TABLE items; --"
    assert_equal(items.select().where_eq("sku", payload).count(), 0)
    assert_equal(items.count(), 4)

    # Parameterized bulk delete via Query[T]
    var deleted = items.select().where_gt("qty", 25).delete()
    assert_equal(deleted, 2)
    assert_equal(items.count(), 2)


def test_insert_many_multi_row_batches_and_edge_cases() raises:
    var db = Database.in_memory()
    var tbl = Table[PlainItem](db, "items", TableOptions(primary_key="id"))
    tbl.create()

    # Empty batch is a clean no-op.
    assert_equal(tbl.insert_many(List[PlainItem]()), 0)
    assert_equal(tbl.count(), 0)

    # Exact batch size (128) + multi-batch with non-zero tail (300 total).
    var batch1 = List[PlainItem](capacity=128)
    for i in range(128):
        batch1.append(
            PlainItem(
                id=i + 1,
                sku="s_" + String(i + 1),
                qty=i,
                price=1.5,
                note=None,
            )
        )
    assert_equal(tbl.insert_many(batch1), 128)
    assert_equal(tbl.count(), 128)

    var batch2 = List[PlainItem](capacity=172)
    for i in range(128, 300):
        batch2.append(
            PlainItem(
                id=i + 1,
                sku="s_" + String(i + 1),
                qty=i,
                price=2.5,
                note=String("n_" + String(i)),
            )
        )
    assert_equal(tbl.insert_many(batch2), 172)
    assert_equal(tbl.count(), 300)

    # Verify boundary rows across batch + tail.
    assert_equal(tbl.find_by_id(1).value().sku, "s_1")
    assert_equal(tbl.find_by_id(128).value().sku, "s_128")
    assert_equal(tbl.find_by_id(129).value().note.value(), "n_128")
    assert_equal(tbl.find_by_id(300).value().sku, "s_300")

    # Small batch (<128) inside an active transaction participates cleanly.
    var small = List[PlainItem]()
    small.append(PlainItem(id=301, sku="s_301", qty=300, price=3.0, note=None))
    small.append(PlainItem(id=302, sku="s_302", qty=301, price=3.0, note=None))
    with db.transaction():
        assert_equal(tbl.insert_many(small), 2)
    assert_equal(tbl.count(), 302)


def test_find_many_by_ids_chunked() raises:
    var db = Database.in_memory()
    var tbl = Table[PlainItem](db, "items", TableOptions(primary_key="id"))
    tbl.create()

    var rows = List[PlainItem](capacity=620)
    for i in range(620):
        rows.append(
            PlainItem(
                id=i + 1,
                sku="sku_" + String(i + 1),
                qty=i,
                price=1.0,
                note=None,
            )
        )
    _ = tbl.insert_many(rows)

    # Empty ID list returns empty without error.
    assert_equal(len(tbl.find_many_by_ids(List[Int]())), 0)

    # Request > 500 IDs (forces multi-chunk IN query) plus missing IDs.
    var wanted = List[Int](capacity=555)
    for i in range(550):
        wanted.append(i + 1)
    wanted.append(999999)
    wanted.append(888888)
    var found = tbl.find_many_by_ids(wanted)
    assert_equal(len(found), 550)


def test_streaming_model_iter_and_early_break() raises:
    var db = Database.in_memory()
    var tbl = Table[PlainItem](db, "items", TableOptions(primary_key="id"))
    tbl.create()

    var rows = List[PlainItem](capacity=25)
    for i in range(25):
        rows.append(
            PlainItem(
                id=i + 1,
                sku="item_" + String(i + 1),
                qty=i * 2,
                price=1.0,
                note=None,
            )
        )
    _ = tbl.insert_many(rows)

    # Full zero-List streaming scan via Table.iter()
    var sum_qty = 0
    var count = 0
    for item in tbl.iter():
        sum_qty += item.qty
        count += 1
    assert_equal(count, 25)
    assert_equal(sum_qty, 24 * 25)

    # Early break releases pooled statement cleanly back to cache
    var seen = 0
    for _ in tbl.select().where_gte("qty", 10).order_by("id").iter():
        seen += 1
        if seen == 3:
            break
    assert_equal(seen, 3)

    # Capacity-hinted Table.all() and Query.all()
    assert_equal(len(tbl.all(capacity_hint=25)), 25)
    assert_equal(len(tbl.select().where_lt("qty", 10).all(capacity_hint=8)), 5)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() raises:
    # create_table
    test_create_table_no_error()
    print("test_create_table_no_error           PASSED")
    test_create_table_idempotent()
    print("test_create_table_idempotent         PASSED")
    test_multiple_tables()
    print("test_multiple_tables                 PASSED")

    # Basic insert / query
    test_insert_one_row()
    print("test_insert_one_row                  PASSED")
    test_query_empty_table()
    print("test_query_empty_table               PASSED")
    test_insert_query_roundtrip()
    print("test_insert_query_roundtrip          PASSED")
    test_insert_multiple_rows()
    print("test_insert_multiple_rows            PASSED")

    # String edge cases
    test_empty_string_field()
    print("test_empty_string_field              PASSED")
    test_unicode_string_field()
    print("test_unicode_string_field            PASSED")
    test_string_with_single_quote()
    print("test_string_with_single_quote        PASSED")
    test_string_with_newline()
    print("test_string_with_newline             PASSED")
    test_large_string_field()
    print("test_large_string_field              PASSED")

    # Integer edge cases
    test_zero_int_field()
    print("test_zero_int_field                  PASSED")
    test_negative_int_field()
    print("test_negative_int_field              PASSED")
    test_large_positive_int_field()
    print("test_large_positive_int_field        PASSED")
    test_large_negative_int_field()
    print("test_large_negative_int_field        PASSED")

    # Float edge cases
    test_float_zero_roundtrip()
    print("test_float_zero_roundtrip            PASSED")
    test_float_negative_roundtrip()
    print("test_float_negative_roundtrip        PASSED")
    test_float32_field()
    print("test_float32_field                   PASSED")

    # Bool
    test_bool_true_roundtrip()
    print("test_bool_true_roundtrip             PASSED")
    test_bool_false_roundtrip()
    print("test_bool_false_roundtrip            PASSED")
    test_bool_both_values()
    print("test_bool_both_values                PASSED")

    # Optional
    test_optional_fields_none()
    print("test_optional_fields_none            PASSED")
    test_optional_fields_some()
    print("test_optional_fields_some            PASSED")
    test_optional_int_zero()
    print("test_optional_int_zero               PASSED")
    test_optional_int_negative()
    print("test_optional_int_negative           PASSED")
    test_optional_string_empty()
    print("test_optional_string_empty           PASSED")
    test_optional_float_some()
    print("test_optional_float_some             PASSED")
    test_optional_float_none()
    print("test_optional_float_none             PASSED")
    test_optional_bool_true()
    print("test_optional_bool_true              PASSED")
    test_optional_bool_false()
    print("test_optional_bool_false             PASSED")
    test_all_optionals_none()
    print("test_all_optionals_none              PASSED")
    test_all_optionals_some()
    print("test_all_optionals_some              PASSED")

    # BLOB
    test_blob_fields_roundtrip()
    print("test_blob_fields_roundtrip           PASSED")
    test_blob_field_empty()
    print("test_blob_field_empty                PASSED")
    test_optional_blob_none()
    print("test_optional_blob_none              PASSED")
    test_optional_blob_some()
    print("test_optional_blob_some              PASSED")

    # WHERE and ordering
    test_query_where_clause()
    print("test_query_where_clause              PASSED")
    test_query_where_filters_all()
    print("test_query_where_filters_all         PASSED")
    test_query_where_matches_all()
    print("test_query_where_matches_all         PASSED")
    test_query_order_by_name()
    print("test_query_order_by_name             PASSED")

    # Bulk
    test_bulk_insert_50_rows()
    print("test_bulk_insert_50_rows             PASSED")
    test_bulk_insert_count_active()
    print("test_bulk_insert_count_active        PASSED")

    # v0.3.0 ORM
    test_zero_boilerplate_struct_and_table_crud()
    print("test_zero_boilerplate_struct_and_table_crud PASSED")
    test_all_numeric_widths_roundtrip()
    print("test_all_numeric_widths_roundtrip    PASSED")
    test_custom_sql_codec_and_optional()
    print("test_custom_sql_codec_and_optional   PASSED")
    test_fluent_query_builder_and_injection_safety()
    print("test_fluent_query_builder_and_injection_safety PASSED")
    test_insert_many_multi_row_batches_and_edge_cases()
    print("test_insert_many_multi_row_batches_and_edge_cases PASSED")
    test_find_many_by_ids_chunked()
    print("test_find_many_by_ids_chunked        PASSED")
    test_streaming_model_iter_and_early_break()
    print("test_streaming_model_iter_and_early_break PASSED")

    print("\nAll ORM tests passed.")
