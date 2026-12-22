---
title: "1. Queries & Binding"
section: Tutorial
order: 1
summary: Opening connections (in-memory, WAL, readonly, RFC 3986 URIs), MRU/LRU prepared statement caching, all 5 SQLite parameter syntaxes, Row vs zero-copy streaming, SqlValue, and structured error handling.
---

# 1. Queries and binding

This chapter covers Layer 2's core driver APIs: opening connections, preparing and caching SQL statements, binding all five SQLite parameter syntaxes, reading results ergonomically or at zero-copy speed, working with every SQLite storage class, and inspecting structured error codes.

## Opening a database

Choose the constructor that matches your workload:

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

> **Thread safety (`SQLITE_OPEN_NOMUTEX`):** Mojo's `Database` is single-connection-per-thread (non-`Copyable`), so connections open in SQLite's multi-thread mode by default. Multiple threads can safely open separate `Database` instances pointing to the same WAL file; pass `SQLITE_OPEN_FULLMUTEX` explicitly only if you share a raw handle across threads.

## Prepared statements and MRU/LRU caching

Always pass user values through SQLite bind parameters — never interpolate values into SQL strings.

Use `db.prepare_cached(sql)` for any statement that runs more than once. On destruction, the `Statement` resets itself and returns its compiled `sqlite3_stmt*` handle (compiled with `SQLITE_PREPARE_PERSISTENT`) to `Database`'s MRU/LRU cache in O(1) time (~7 ns overhead on repeat calls):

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

### Parameter syntax & introspection

SQLite supports five parameter styles, all supported natively by `Statement`:

| Syntax | Example | Binding method |
|---|---|---|
| Anonymous positional | `?` | `bind_int(1, ...)`, `bind_text(2, ...)` (1-based!) |
| Numbered positional | `?1`, `?2` | `bind_int(1, ...)`, `bind_int(2, ...)` |
| Colon-named | `:tag` | `bind_named_text(":tag", ...)` |
| At-named | `@label` | `bind_named_text("@label", ...)` |
| Dollar-named | `$amt` | `bind_named_float("$amt", ...)` |

Key SQLite C-API invariants enforced by `Statement`:

- **Unbound parameters default to `NULL`.** Call `stmt.clear_bindings()` between executions if you need to reset previously bound slots back to `NULL`; `stmt.reset()` rewinds the cursor without clearing bindings.
- **Duplicate named parameters** (e.g. `WHERE a = :tag OR b = :tag`) share one parameter index, so a single `bind_named_text(":tag", ...)` binds all occurrences.
- **Introspection:** Inspect compiled statements via `stmt.param_count()`, `stmt.param_name(idx)`, `stmt.param_index(":name")`, and `stmt.is_readonly()`.
- **Empty / comment-only SQL:** `db.prepare("")` and `db.prepare("-- comment")` raise immediately with `SQLITE_MISUSE` instead of returning a null statement handle.
- **Cache telemetry & re-entrancy:** Inspect `db.cache_hits()`, `db.cache_misses()`, and `db.cache_size()`, or flush idle handles with `db.clear_statement_cache()`. Checking out the same SQL twice concurrently is completely safe — the second call compiles an independent handle so active cursors never alias.

## Convenience one-liners

For single-shot queries and updates, `Database` provides cached helpers accepting `List[SqlValue]` (or `Span[SqlValue]`):

```mojo
var params = List[SqlValue]()
params.append(SqlValue.Integer(1))

var count = db.query_scalar_int("SELECT COUNT(*) FROM items")
var price = db.query_scalar_float("SELECT price FROM items WHERE id = ?", params)
var maybe_row = db.query_one("SELECT id, name FROM items WHERE id = ?", params)
var all_rows = db.query_all("SELECT id, name, price FROM items ORDER BY id")
```

## Reading rows: ergonomic vs zero-copy

Choose the API that fits your loop:

### 1. Ergonomic: `for row in stmt.rows():`

`stmt.rows()` returns a lazy `RowIter` yielding one compact `Row` per step with both positional (`row.int_val(0)`) and by-name (`row.text_by_name("name")`) accessors, plus `row.is_null(col)`, `row.col_type(col)`, `row.col_name(col)`, and `row.value(col)`:

```mojo
var q = db.prepare_cached("SELECT id, name, price FROM items ORDER BY id")
for row in q.rows():
    print(
        row.int_by_name("id"),
        row.text_by_name("name"),
        row.float_by_name("price"),
    )
```

### 2. Zero-copy hot path: `step_row()` + `column_*_span()`

On analytics scans or tight loops, skip `Row` allocation completely by stepping directly on `Statement` (~16.87M wide-text rows/sec):

```mojo
var q = db.prepare_cached("SELECT id, payload FROM logs")
var total_bytes = 0
while q.step_row():
    var id = q.column_int(0)
    var span = q.column_text_span(1)  # Span[UInt8] directly into SQLite memory!
    total_bytes += len(span)
```

- `column_text_span(col)` and `column_blob_span(col)` borrow SQLite's internal row buffer with **zero heap allocations** (valid until the next `step_row()`, `reset()`, or statement destruction).
- `append_column_text(col, out_str)` appends text bytes straight into a caller-reused `String` buffer without intermediate allocations.
- `bind_text_static(idx, s)` and `bind_blob_static(idx, span)` pass `SQLITE_STATIC` (`0`) when your Mojo buffer outlives `step_row()`, eliminating SQLite's internal copy.

## Storage classes, `SqlValue`, UTF-8, and numeric edge cases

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

Standards-compliant storage-class edge cases handled automatically:

- **RFC 3629 UTF-8 & embedded NUL bytes:** All `TEXT` reads call `sqlite3_column_text` followed by `sqlite3_column_bytes`, preserving multi-byte Unicode (1/2/3/4-byte sequences, BOM, combining marks) and embedded `\0` bytes losslessly.
- **Empty `TEXT` (`""`) vs empty `BLOB` (`X''`) vs `NULL`:** Binding an empty `String` or empty `List[UInt8]` always preserves SQL `'text'` / `'blob'` storage class — never silently degrading to SQL `'null'`.
- **IEEE 754 `REAL` & 64-bit `INTEGER`:** Full `Int64` range (`-9223372036854775808` .. `9223372036854775807`), `±Inf`, and subnormals round-trip cleanly; per SQLite specification, IEEE 754 `NaN` converts to SQL `NULL`.

## Structured error handling

Every failing SQLite C call raises an error formatted via `SqliteError`, carrying both primary (`code`, e.g. `SQLITE_CONSTRAINT` = `19`) and extended (`extended_code`, e.g. `SQLITE_CONSTRAINT_UNIQUE` = `2067`, `SQLITE_CONSTRAINT_FOREIGNKEY` = `787`, `SQLITE_CONSTRAINT_DATATYPE` = `3091`) result codes, SQLite's `errmsg`, and the failing SQL string. You can also inspect `db.last_error()` and `db.last_error_code()` directly on the connection.

**Next:** [2. Transactions & Savepoints](02-transactions-and-savepoints.md)
