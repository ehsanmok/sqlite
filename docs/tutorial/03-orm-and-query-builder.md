---
title: "3. ORM & Query Builder"
section: Tutorial
order: 3
summary: Zero-boilerplate structs with Mojo built-in reflection, Table[T] CRUD, chunked multi-VALUES insert_many, batch find_many_by_ids, zero-List ModelIter streaming, fluent Query[T], and custom SqlCodec types.
---

# 3. ORM and query builder

Layer 3 uses Mojo 1.3.0's built-in `std.reflection` (`reflect[T]`), `__extension` retroactive trait conformances, and `MaybeUninit[T]` direct row decoding. It has no external Mojo dependencies.

## Defining a model

Any `@fieldwise_init` struct conforming to `(Copyable, Movable)` works directly. You do not need `Defaultable`, manual copy constructors, or a separate schema DSL:

```mojo
from sqlite import Database, Table, TableOptions

@fieldwise_init
struct Product(Copyable, Movable):
    var id: Int
    var sku: String
    var price: Float64
    var in_stock: Bool
    var description: Optional[String]
```

### Built-in type mapping

Every Mojo primitive type has a built-in `SqlCodec` extension:

| Mojo type | SQLite column | Notes |
|---|---|---|
| `Int`, `Int8/16/32/64`, `UInt8/16/32/64` | `INTEGER` | Covered uniformly via `__extension SIMD: SqlCodec` |
| `Float32`, `Float64` | `REAL` | IEEE-754 double precision in SQLite |
| `Bool` | `INTEGER` | Stored as `0` or `1` |
| `String` | `TEXT` | Full RFC 3629 UTF-8 and embedded NUL safe via `column_bytes` |
| `List[UInt8]` | `BLOB` | Bulk `Span` copy and `SQLITE_STATIC` bind |
| `Optional[T]` (for any `T: SqlCodec`) | Nullable column | `None` maps to `SQL NULL`, including custom codecs |

## Schema options (`TableOptions`)

Configure primary keys, `AUTOINCREMENT`, `UNIQUE` constraints, SQLite `STRICT` tables, single or composite indexes, and foreign keys via `TableOptions`:

```mojo
var db = Database.in_memory()
var products = Table[Product](
    db,
    "products",
    TableOptions(primary_key="id", strict=True).with_unique("sku"),
)
products.create()
products.create_index("idx_products_price", "price")
```

Every table and column name is double-quoted and escaped with `quote_ident`, so reserved SQL keywords (`select`, `order`, `group`) and names with spaces or quotes work without error. Passing `strict=True` emits SQLite 3.37+ `STRICT` DDL, rejecting mismatched runtime column types with `SQLITE_CONSTRAINT_DATATYPE` (`3091`).

## `Table[T]` CRUD, multi-row `insert_many`, batch lookup, and streaming

`Table[T]` pre-computes its CRUD SQL templates once at construction and caches compiled statements on the connection:

```mojo
# Single insert (returns last_insert_rowid)
var rowid = products.insert(
    Product(1, "WDG-1", 19.99, True, Optional[String]("Flagship widget"))
)

# Chunked multi-row VALUES bulk insert (up to 128 rows/step, 4.09M rows/s!)
var batch = List[Product]()
batch.append(Product(2, "GDG-2", 49.50, True, None))
batch.append(Product(3, "CAB-3", 9.99, False, Optional[String]("USB-C cable")))
var inserted = products.insert_many(batch)

# Point lookup, batch PK lookup, update, upsert, delete
var item = products.find_by_id(2)
var ids = List[Int]()
ids.append(1)
ids.append(2)
var some_items = products.find_many_by_ids(ids)  # chunked WHERE pk IN (...)

_ = products.update_by_id(2, Product(2, "GDG-2", 44.00, True, Optional[String]("On sale")))
_ = products.upsert(Product(1, "WDG-1", 17.99, True, None))  # updates id=1 on conflict
_ = products.delete_by_id(3)
```

### Zero-`List` streaming (`iter()`) vs `all(capacity_hint=...)`

For large tables, stream decoded structs lazily without allocating a `List[T]` via `Table[T].iter()` (6.39M typed structs/s). `iter()` returns a `ModelIter[T]` that returns its pooled `Statement` to the cache when the loop finishes or breaks early:

```mojo
var total_value = 0.0
for p in products.iter():
    total_value += p.price

# Or pre-size the output List when you need random access:
var all_products = products.all(capacity_hint=10_000)
```

> `insert_many` checks `in_transaction()` automatically. If you are already inside an outer `with db.transaction():`, it joins that transaction; otherwise it opens and commits its own.

## Parameterized `Query[T]` builder

Call `table.select()` to compose parameterized queries. Identifiers are escaped with `quote_ident`, and every predicate value binds through a SQLite `?` placeholder:

```mojo
var results = (
    products.select()
    .where_eq("in_stock", True)
    .where_gte("price", 10.0)
    .where_lte("price", 50.0)
    .where_is_not_null("description")
    .where_in("id", ids)
    .order_by("price", desc=True)
    .limit(10)
    .offset(0)
    .all(capacity_hint=10)
)
```

### Predicate and terminal reference

- Comparison predicates: `where_eq`, `where_ne`, `where_gt`, `where_gte`, `where_lt`, `where_lte`, `where_like`
- Null and set predicates: `where_is_null`, `where_is_not_null`, `where_in` (`List[Int]`), `where_in_text` (`List[String]`), `where_in_values` (`List[SqlValue]`), `where_raw(clause, params)`
- Ordering and pagination: `order_by(col, desc=False)`, `limit(n)`, `offset(n)`, `to_sql()`
- Terminal methods: `.all(capacity_hint=64)` returns `List[T]`, `.iter()` streams via `ModelIter[T]`, `.first()` returns `Optional[T]` with `LIMIT 1`, `.count()` runs `SELECT COUNT(*)`, `.exists()` runs `SELECT 1 ... LIMIT 1`, and `.delete()` runs parameterized `DELETE FROM ... WHERE ...` and returns rows deleted.

## Custom domain types with `SqlCodec`

Implement the 3-method `SqlCodec` trait on any domain struct (validated emails, UUIDs, timestamps, fixed-point decimals, enums) to use it as an ORM field. `Optional[YourType]` works automatically:

```mojo
from sqlite import SqlCodec, Statement

@fieldwise_init
struct Email(Copyable, Movable, SqlCodec, Equatable):
    var address: String

    @staticmethod
    def sql_column_type() -> StaticString:
        return "TEXT"

    def bind_sql(self, stmt: Statement, idx: Int) raises:
        stmt.bind_text(idx, self.address)

    @staticmethod
    def decode_sql(stmt: Statement, col: Int) raises -> Self:
        var raw = stmt.column_text(col)
        if "@" not in raw:
            raise Error("invalid email stored in DB: " + raw)
        return Self(address=raw)
```

If `decode_sql` raises mid-row, `decode_row[T]` destroys every field already initialized in `MaybeUninit[T]` before propagating the error, so partial decodes never leak memory.

## Backward-compatible free functions

Existing v0.2.x code calling `create_table[T](db, "tbl")`, `insert[T](db, "tbl", row)`, `insert_many[T](db, "tbl", rows)`, and `query[T](db, "tbl", "...")` still works unchanged and uses the v0.3.0 statement cache, multi-row batching, and direct `MaybeUninit[T]` decoder.

Next: [4. Relations and migrations](04-relations-and-migrations.md)
