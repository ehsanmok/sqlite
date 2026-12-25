---
title: "1. Queries & Binding"
section: Tutorial
order: 1
summary: Opening connections (in-memory, WAL, readonly, RFC 3986 URIs), MRU/LRU prepared statement caching, all 5 SQLite parameter syntaxes, Row vs zero-copy streaming, SqlValue, and structured error handling.
---

# 1. Queries and binding

## Opening a database

Pick the constructor that fits your storage and concurrency setup:

```mojo
from sqlite import Database, DatabaseConfig

# 1. Transient in-memory database (64-slot MRU/LRU cache, SQLITE_OPEN_NOMUTEX)
var mem = Database.in_memory()

# 2. Maximum-throughput in-memory analytics / scratch DB
var scratch = Database(":memory:", config=DatabaseConfig.fast_memory())

# 3. Production file-backed WAL database (WAL, synchronous=NORMAL, FK=ON, 64 MiB cache, 256 MiB mmap)
var app = Database("app.db", config=DatabaseConfig.fast_wal())

# 4. Strict read-only connection (never creates missing files; rejects writes with SQLITE_READONLY)
var ro = Database.open_readonly("app.db", busy_timeout_ms=5000)

# 5. RFC 3986 SQLite URI filename (e.g. shared-cache in-memory DB across two connections)
var c1 = Database.open_uri("file:shared_app?mode=memory&cache=shared")
var c2 = Database.open_uri("file:shared_app?mode=memory&cache=shared")
```

> Mojo's `Database` is single-connection-per-thread (non-`Copyable`), so connections open with `SQLITE_OPEN_NOMUTEX` (SQLite multi-thread mode) by default. Multiple threads can safely open separate `Database` instances pointing to the same WAL file; pass `SQLITE_OPEN_FULLMUTEX` explicitly only if you share a raw handle across threads.

## Prepared statements and MRU/LRU caching

Bind untrusted values through SQLite parameters instead of interpolating them into SQL strings.

Use `db.prepare_cached(sql)` for any query that runs more than once. When the `Statement` goes out of scope, it resets itself and returns its compiled `sqlite3_stmt*` handle (prepared with `SQLITE_PREPARE_PERSISTENT`) to `Database`'s MRU/LRU cache in O(1) time (~7.4 ns overhead on repeat calls):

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

![A cached statement is taken from the cache or compiled, used, then reset and returned when it goes out of scope](../diagrams/statement-cache.excalidraw.svg)

You never return a statement yourself. Going out of scope resets it, clears its bindings and puts it back, so the next `prepare_cached` with the same SQL skips compilation. If that handle is still in use, you get a new one.

### Parameter syntax and introspection

SQLite supports five parameter styles, and `Statement` accepts all of them:

| Syntax | Example | Binding method |
|---|---|---|
| Anonymous positional | `?` | `bind_int(1, ...)`, `bind_text(2, ...)` (1-based) |
| Numbered positional | `?1`, `?2` | `bind_int(1, ...)`, `bind_int(2, ...)` |
| Colon-named | `:tag` | `bind_named_text(":tag", ...)` |
| At-named | `@label` | `bind_named_text("@label", ...)` |
| Dollar-named | `$amt` | `bind_named_float("$amt", ...)` |

A few SQLite parameter rules to keep in mind:

- Unbound parameters default to `NULL`. Calling `stmt.reset()` rewinds the cursor without clearing bindings; call `stmt.clear_bindings()` if you need previously bound slots reset to `NULL`.
- Duplicate named parameters (such as `WHERE a = :tag OR b = :tag`) share one index, so one `bind_named_text(":tag", ...)` binds every occurrence.
- You can inspect compiled statements with `stmt.param_count()`, `stmt.param_name(idx)`, `stmt.param_index(":name")`, and `stmt.is_readonly()`.
- Empty or comment-only SQL (`db.prepare("")`, `db.prepare("-- comment")`) raises `SQLITE_MISUSE` immediately at prepare time instead of returning a null statement handle.
- Inspect cache stats with `db.cache_hits()`, `db.cache_misses()`, and `db.cache_size()`, or drop idle handles with `db.clear_statement_cache()`. Checking out the same SQL twice concurrently is safe because the second call compiles an independent handle, so overlapping cursors never alias.

## Convenience one-liners

For single-shot queries and updates, `Database` has cached helpers that take `List[SqlValue]` or `Span[SqlValue]`:

```mojo
var params = List[SqlValue]()
params.append(SqlValue.Integer(1))

var count = db.query_scalar_int("SELECT COUNT(*) FROM items")
var price = db.query_scalar_float("SELECT price FROM items WHERE id = ?", params)
var maybe_row = db.query_one("SELECT id, name FROM items WHERE id = ?", params)
var all_rows = db.query_all("SELECT id, name, price FROM items ORDER BY id")
```

## Reading rows: `Row` vs zero-copy spans

### Lazy `Row` iteration: `for row in stmt.rows():`

`stmt.rows()` returns a lazy `RowIter` yielding one compact `Row` per step with positional (`row.int_val(0)`) and by-name (`row.text_by_name("name")`) accessors, plus `row.is_null(col)`, `row.col_type(col)`, `row.col_name(col)`, and `row.value(col)`:

```mojo
var q = db.prepare_cached("SELECT id, name, price FROM items ORDER BY id")
for row in q.rows():
    print(
        row.int_by_name("id"),
        row.text_by_name("name"),
        row.float_by_name("price"),
    )
```

### Zero-copy hot path: `step_row()` and `column_*_span()`

On analytics scans or tight loops, skip `Row` allocation by stepping directly on `Statement` (16.87M wide-text rows/s):

```mojo
var q = db.prepare_cached("SELECT id, payload FROM logs")
var total_bytes = 0
while q.step_row():
    var id = q.column_int(0)
    var span = q.column_text_span(1)  # Span[UInt8] directly into SQLite memory!
    total_bytes += len(span)
```

`column_text_span(col)` and `column_blob_span(col)` borrow SQLite's row buffer with zero heap allocation (valid until the next `step_row()`, `reset()`, or statement destruction). If you need owned text in a loop, `append_column_text(col, out_str)` writes directly into a caller-reused `String`. On the write side, `bind_text_static(idx, s)` and `bind_blob_static(idx, span)` pass `SQLITE_STATIC` (`0`) when your Mojo buffer outlives `step_row()`, skipping SQLite's internal copy.

## Storage classes, `SqlValue`, UTF-8, and numeric boundaries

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

Storage-class details handled by Layer 1:

- All `TEXT` reads call `sqlite3_column_text` followed by `sqlite3_column_bytes`, preserving full RFC 3629 UTF-8 (1/2/3/4-byte sequences, BOM, combining marks) and embedded `\0` bytes.
- Binding an empty `String` (`""`) or empty `List[UInt8]` preserves SQL `'text'` and `'blob'` storage classes instead of silently turning 0-length buffers into SQL `'null'`.
- Full signed 64-bit integers (`-9223372036854775808` to `9223372036854775807`), `+Inf`, `-Inf`, and subnormals round-trip intact; per SQLite specification, IEEE 754 `NaN` converts to SQL `NULL`.

## Structured error handling

Any failing SQLite C call raises an error formatted via `SqliteError`, carrying the primary result code (`code`, such as `SQLITE_CONSTRAINT` = `19`), the extended code (`extended_code`, such as `SQLITE_CONSTRAINT_UNIQUE` = `2067`, `SQLITE_CONSTRAINT_FOREIGNKEY` = `787`, or `SQLITE_CONSTRAINT_DATATYPE` = `3091`), SQLite's `errmsg`, and the failing SQL string. You can also read `db.last_error()` and `db.last_error_code()` on the connection.

Next: [2. Transactions and savepoints](02-transactions-and-savepoints.md)
