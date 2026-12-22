---
title: "3. ORM & Query Builder"
section: Tutorial
order: 3
summary: Zero-boilerplate structs with Mojo built-in reflection, Table[T] CRUD, chunked multi-VALUES insert_many, batch find_many_by_ids, zero-List ModelIter streaming, fluent Query[T], and custom SqlCodec types.
---

# 3. ORM and query builder

`sqlite`'s Layer 3 ORM uses Mojo 1.3.0's built-in `std.reflection` (`reflect[T]`), `__extension` retroactive trait conformances, and `MaybeUninit[T]` direct row decoding. It has **zero external Mojo dependencies** and requires **zero struct boilerplate**.

## Defining a model

Any `@fieldwise_init` struct conforming to `(Copyable, Movable)` works out of the box — no `Defaultable`, no manual copy constructors, and no external schema DSL:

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

Every Mojo primitive type is retroactively extended with `SqlCodec`:

| Mojo type | SQLite column | Notes |
|---|---|---|
| `Int`, `Int8/16/32/64`, `UInt8/16/32/64` | `INTEGER` | Covered uniformly via `__extension SIMD: SqlCodec` |
| `Float32`, `Float64` | `REAL` | IEEE-754 double precision in SQLite |
| `Bool` | `INTEGER` | Stored as `0` / `1` |
| `String` | `TEXT` | Full RFC 3629 UTF-8 + embedded NUL safe via `column_bytes` |
| `List[UInt8]` | `BLOB` | Bulk `Span` copy / `SQLITE_STATIC` bind |
| `Optional[T]` (for any `T: SqlCodec`) | Nullable column | `None` <-> `SQL NULL`, works with custom codecs automatically |

## Schema options (`TableOptions`)

Configure primary keys, `AUTOINCREMENT`, `UNIQUE` constraints, SQLite `STRICT` tables, single/composite indexes, and foreign keys via `TableOptions`:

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

- **SQL-92 reserved-keyword safety:** Every table and column identifier is automatically double-quoted and escaped (`quote_ident`), so even reserved SQL keywords (`select`, `order`, `group`) or table names with spaces/quotes work safely.
- **`STRICT` tables (`strict=True`):** Emits SQLite 3.37+ `STRICT` DDL, rejecting mismatched runtime column types with `SQLITE_CONSTRAINT_DATATYPE` (`3091`).

## `Table[T]` CRUD, multi-row `insert_many`, batch lookup & streaming

`Table[T]` pre-computes all CRUD SQL templates once at construction time and caches every prepared statement on the connection:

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

For large tables, stream decoded structs lazily without allocating a `List[T]` via `Table[T].iter()` (returns a `ModelIter[T]` that automatically returns its pooled `Statement` on loop completion or early `break` — **6.39M typed structs/s**):

```mojo
var total_value = 0.0
for p in products.iter():
    total_value += p.price

# Or pre-size the output List when you need random access:
var all_products = products.all(capacity_hint=10_000)
```

> `insert_many` checks `in_transaction()` automatically: if you are already inside an outer `with db.transaction():`, it joins your transaction; otherwise it opens and commits its own atomic transaction.

## Fluent parameterized `Query[T]` builder

Call `table.select()` to compose SQL-injection-safe queries. Every column/table identifier is quoted via `quote_ident`, and every predicate value is bound through SQLite `?` parameters:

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

### Complete predicate & terminal reference

- **Comparison predicates:** `where_eq`, `where_ne`, `where_gt`, `where_gte`, `where_lt`, `where_lte`, `where_like`
- **Null & set predicates:** `where_is_null`, `where_is_not_null`, `where_in` (`List[Int]`), `where_in_text` (`List[String]`), `where_in_values` (`List[SqlValue]`), `where_raw(clause, params)`
- **Ordering & pagination:** `order_by(col, desc=False)`, `limit(n)`, `offset(n)`, `to_sql()`
- **Terminal methods:**
  - `.all(capacity_hint=64)` — decode all matching rows directly into `List[T]`
  - `.iter()` — stream matching rows lazily via `ModelIter[T]` (zero `List` allocation)
  - `.first()` — execute with `LIMIT 1` and return `Optional[T]`
  - `.count()` — execute `SELECT COUNT(*) ...`
  - `.exists()` — execute `SELECT 1 ... LIMIT 1` and return `Bool`
  - `.delete()` — execute parameterized `DELETE FROM ... WHERE ...` and return rows deleted

## Custom domain types with `SqlCodec`

Implement the 3-method `SqlCodec` trait on any domain struct (validated emails, UUIDs, timestamps, fixed-point decimals, enums) to use it as a first-class ORM field — including `Optional[YourType]` automatically:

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

If `decode_sql` raises mid-row, `decode_row[T]` automatically destroys every field already initialized in `MaybeUninit[T]` before propagating the error — zero memory leaks.

## Backward-compatible free functions

Existing v0.2.x code using `create_table[T](db, "tbl")`, `insert[T](db, "tbl", row)`, `insert_many[T](db, "tbl", rows)`, and `query[T](db, "tbl", "...")` continues to work unchanged and automatically benefits from v0.3.0's statement cache, multi-row batching, and direct `MaybeUninit[T]` decoder.

**Next:** [4. Relations & Migrations](04-relations-and-migrations.md)
