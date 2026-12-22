---
title: "3. ORM & Query Builder"
section: Tutorial
order: 3
summary: Zero-boilerplate structs with built-in Mojo reflection, Table[T] CRUD, atomic insert_many, upsert, fluent Query[T], and custom SqlCodec types.
---

# 3. ORM and query builder

`sqlite`'s Layer 3 ORM uses Mojo 1.3.0's built-in `std.reflection` (`reflect[T]`), `__extension` retroactive trait conformances, and `MaybeUninit[T]` direct row decoding. It has **zero external Mojo dependencies** and requires **zero struct boilerplate**.

## Defining a model

Any `@fieldwise_init` struct conforming to `(Copyable, Movable)` works out of the box — no `Defaultable`, no manual copy constructors, and no schema DSL:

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

Every primitive type is retroactively extended with `SqlCodec`:

| Mojo type | SQLite column | Notes |
|---|---|---|
| `Int`, `Int8/16/32/64`, `UInt8/16/32/64` | `INTEGER` | Covered uniformly via `__extension SIMD: SqlCodec` |
| `Float32`, `Float64` | `REAL` | IEEE-754 double precision in SQLite |
| `Bool` | `INTEGER` | Stored as `0` / `1` |
| `String` | `TEXT` | Full UTF-8 + embedded NUL safe via `column_bytes` |
| `List[UInt8]` | `BLOB` | Bulk `Span` copy / `SQLITE_STATIC` bind |
| `Optional[T]` (for any `T: SqlCodec`) | Nullable column | `None` <-> `SQL NULL`, works with custom codecs too! |

## `Table[T]` CRUD, bulk insert, and upsert

Configure primary keys, `AUTOINCREMENT`, `UNIQUE` columns, `STRICT` tables, indexes, and foreign keys via `TableOptions`:

```mojo
var db = Database.in_memory()
var products = Table[Product](
    db,
    "products",
    TableOptions(primary_key="id").with_unique("sku"),
)
products.create()
products.create_index("idx_products_price", "price")

# Single insert (returns last_insert_rowid)
var rowid = products.insert(
    Product(1, "WDG-1", 19.99, True, Optional[String]("Flagship widget"))
)

# Atomic bulk insert (single transaction + cached persistent stmt + SQLITE_STATIC)
var batch = List[Product]()
batch.append(Product(2, "GDG-2", 49.50, True, None))
batch.append(Product(3, "CAB-3", 9.99, False, Optional[String]("USB-C cable")))
var inserted = products.insert_many(batch)

# Lookup, update, upsert, delete
var item = products.find_by_id(2)
_ = products.update_by_id(2, Product(2, "GDG-2", 44.00, True, Optional[String]("On sale")))
_ = products.upsert(Product(1, "WDG-1", 17.99, True, None))  # updates id=1 on conflict
_ = products.delete_by_id(3)
```

> `insert_many` checks `in_transaction()` automatically: if you are already inside an outer `with db.transaction():`, it joins your transaction; otherwise it opens and commits its own atomic transaction.

## Fluent parameterized `Query[T]` builder

Call `table.select()` to build composable, SQL-injection-safe queries. Every column/table name is escaped with `quote_ident`, and every predicate value is bound through SQLite `?` parameters:

```mojo
var ids = List[Int]()
ids.append(1)
ids.append(2)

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
    .all()
)
```

Available terminal methods on `Query[T]`:

- `.all()` — decode all matching rows directly into `List[T]`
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
        return Self(address=stmt.column_text(col))
```

## Backward-compatible free functions

Existing v0.2.x code using `create_table[T](db, "tbl")`, `insert[T](db, "tbl", row)`, `insert_many[T](db, "tbl", rows)`, and `query[T](db, "tbl", "...")` continues to work unchanged and automatically benefits from v0.3.0's statement cache and direct `MaybeUninit[T]` decoder.

**Next:** [4. Relations & Migrations](04-relations-and-migrations.md)
