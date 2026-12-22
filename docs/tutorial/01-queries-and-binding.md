---
title: "1. Queries & Binding"
section: Tutorial
order: 1
summary: Prepared statements, LRU caching, positional and named parameters, SqlValue, Row column-name access, and zero-copy streaming.
---

# 1. Queries and binding

This tutorial covers Layer 2's core query APIs: executing statements safely, reusing compiled statements from the LRU cache, working with all five SQLite storage classes, and choosing between ergonomic `Row` iteration and zero-copy streaming.

## Prepared statements and LRU caching

Always bind untrusted values through SQLite parameters (`?`, `:name`, `@name`, `$name`) rather than string interpolation.

Use `db.prepare_cached(sql)` for any query executed more than once. On destruction, the `Statement` resets itself, clears bindings, and returns its compiled `sqlite3_stmt*` handle (prepared with `SQLITE_PREPARE_PERSISTENT`) to `Database`'s MRU/LRU cache in O(1) time:

```mojo
from sqlite import Database, SqlValue

def main() raises:
    var db = Database.in_memory()
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, price REAL)")

    # Named parameters (:id, @name, $price)
    var ins = db.prepare_cached(
        "INSERT INTO items (id, name, price) VALUES (:id, @name, $price)"
    )
    ins.bind_named_int(":id", 1)
    ins.bind_named_text("@name", "Widget")
    ins.bind_named_float("$price", 19.99)
    var affected = ins.exec()  # returns sqlite3_changes() == 1

    # Re-use the same statement in a loop
    ins.reset()
    ins.bind_named_int(":id", 2)
    ins.bind_named_text("@name", "Gadget")
    ins.bind_named_float("$price", 49.50)
    _ = ins.exec()
```

You can inspect cache efficiency at any time via `db.cache_hits()`, `db.cache_misses()`, and `db.cache_size()`, or flush idle entries with `db.clear_statement_cache()`.

> **Re-entrancy guarantee:** Calling `db.prepare_cached(sql)` twice simultaneously for the exact same SQL safely checks out the cached handle for the first statement and compiles an independent handle for the second — two overlapping cursors never alias.

## Convenience one-liners

For single-shot queries and updates, `Database` exposes cached helpers that accept a `List[SqlValue]`:

```mojo
var params = List[SqlValue]()
params.append(SqlValue.Integer(1))

var count = db.query_scalar_int("SELECT COUNT(*) FROM items")
var price = db.query_scalar_float("SELECT price FROM items WHERE id = ?", params)
var maybe_row = db.query_one("SELECT id, name FROM items WHERE id = ?", params)
var all_rows = db.query_all("SELECT id, name, price FROM items ORDER BY id")
```

## Reading rows: ergonomic vs zero-copy

`sqlite` gives you two distinct read APIs depending on whether you optimize for ergonomics or maximum throughput:

### Ergonomic: `for row in stmt.rows():`

`stmt.rows()` returns a lazy `RowIter` that materializes one compact `Row` per step with both positional (`row.int_val(0)`) and by-name (`row.text_by_name("name")`) accessors:

```mojo
var q = db.prepare_cached("SELECT id, name, price FROM items ORDER BY id")
for row in q.rows():
    print(
        row.int_by_name("id"),
        row.text_by_name("name"),
        row.float_by_name("price"),
    )
```

### Zero-copy hot path: `step_row()` + `column_*_span()`

On analytics scans or tight loops, skip `Row` allocation completely by stepping directly on the `Statement`:

```mojo
var q = db.prepare_cached("SELECT id, payload FROM logs")
var total_bytes = 0
while q.step_row():
    var id = q.column_int(0)
    var span = q.column_text_span(1)  # Span[UInt8] directly into SQLite memory!
    total_bytes += len(span)
```

`column_text_span()` and `column_blob_span()` borrow SQLite's internal row buffer with **zero heap allocations** (valid until the next `step_row()`, `reset()`, or statement destruction). All `TEXT` reads use `sqlite3_column_bytes`, so strings with embedded NUL bytes round-trip losslessly.

## Matching on `SqlValue` and `ColumnType`

`SqlValue` is a native Mojo `union` covering all five SQLite storage classes, and `ColumnType` is a native Mojo `enum`:

```mojo
from sqlite import ColumnType, SqlValue

def format_value(val: SqlValue) -> String:
    match val:
        case SqlValue.Null():
            return "NULL"
        case SqlValue.Integer(v):
            return "INT:" + String(v)
        case SqlValue.Real(v):
            return "REAL:" + String(v)
        case SqlValue.Text(s):
            return "TEXT:" + s
        case SqlValue.Blob(b):
            return "BLOB(" + String(len(b)) + "B)"
```

## Structured error handling

Every failing SQLite C call raises an error formatted via `SqliteError`, including both the primary result code (`code`), the extended result code (`extended_code`, e.g. `SQLITE_CONSTRAINT_UNIQUE`), SQLite's `errmsg`, and the failing SQL string when applicable. You can also inspect `db.last_error()` and `db.last_error_code()` on the connection.

**Next:** [2. Transactions & Savepoints](02-transactions-and-savepoints.md)
