---
title: "5. Advanced SQLite"
section: Tutorial
order: 5
summary: Production WAL & fast-memory presets, RFC 3986 URI connections, Online Backup API, and pure-Mojo scalar SQL UDFs running at 30.8M calls/sec.
---

# 5. Advanced SQLite

## Production tuning with `DatabaseConfig`

SQLite defaults to rollback journal mode, `synchronous=FULL`, `foreign_keys=OFF`, and a small page cache. `DatabaseConfig` includes three presets, all using `SQLITE_OPEN_NOMUTEX` by default:

```mojo
from sqlite import Database, DatabaseConfig

# 1. Production file-backed WAL preset (1.29M rows/s disk writes):
#    - PRAGMA journal_mode=WAL
#    - PRAGMA synchronous=NORMAL
#    - PRAGMA foreign_keys=ON
#    - PRAGMA temp_store=MEMORY
#    - PRAGMA cache_size=-64000 (64 MiB)
#    - PRAGMA mmap_size=268435456 (256 MiB)
#    - busy_timeout = 5000 ms, MRU/LRU cache = 128 slots
var db = Database("app.db", config=DatabaseConfig.fast_wal())

# 2. Maximum-throughput :memory: analytics / scratch preset:
#    - PRAGMA locking_mode=EXCLUSIVE, journal_mode=OFF, synchronous=OFF, temp_store=MEMORY
var scratch = Database(":memory:", config=DatabaseConfig.fast_memory())

# 3. Strict read-only connection (rejects writes and never creates missing files)
var ro = Database.open_readonly("app.db", busy_timeout_ms=5000)
```

You can override individual fields on `DatabaseConfig(...)`, enable WAL later with `db.enable_wal()`, adjust lock wait times with `db.set_busy_timeout(ms)`, cancel a running query with `db.interrupt()`, query PRAGMAs via `db.pragma("cache_size")`, or read the linked SQLite version via `db.sqlite_version()`.

## RFC 3986 URI filenames (`Database.open_uri`)

SQLite parses RFC 3986 URI filenames when opened with `SQLITE_OPEN_URI`. `Database.open_uri()` exposes that flag for shared-cache in-memory databases, read-only query options, and percent-encoded paths:

```mojo
# Two connections sharing the same named in-memory database:
var c1 = Database.open_uri("file:shared_mem?mode=memory&cache=shared")
var c2 = Database.open_uri("file:shared_mem?mode=memory&cache=shared")

# Percent-encoded path with spaces opened read-only:
var ro_uri = Database.open_uri("file:/tmp/my%20data.db?mode=ro", readonly=True)
```

## Online backup API (`Backup`)

Copying a SQLite file on disk while writers are active can corrupt the copy. SQLite's Online Backup API (`sqlite3_backup_*`) copies pages while readers and writers stay connected, and works between `:memory:` and on-disk databases in either direction.

### One-shot backup

```mojo
var live = Database.in_memory()
# ... populate live ...

var snapshot = Database("/tmp/snapshot.db", config=DatabaseConfig.fast_wal())
live.backup_to(snapshot)
```

### Incremental page-by-page backup

To back up a large database without blocking writers for long stretches, copy a fixed page count per step and check progress:

```mojo
var backup = live.start_backup(snapshot)
while not backup.step(pages=64):
    print("copied:", Int(backup.progress() * 100.0), "% remaining:", backup.remaining())
backup.finish()
```

![Incremental backup loop: step until it returns True, then finish](../diagrams/backup-loop.excalidraw.svg)

The loop has one exit for success. `False` means call `step` again, whether pages remain or the database was busy or locked.

Per SQLite's Online Backup specification, `backup.step()` treats transient `SQLITE_BUSY` and `SQLITE_LOCKED` codes as retryable (`return False`) and raises only on fatal I/O errors. `Backup` retains `ArcPointer[_ConnState]` references to both connections and calls `sqlite3_backup_finish` in `__deinit__` if abandoned early.

## Custom scalar SQL functions (UDFs)

`db.register_scalar_fn[func](name, n_args=..., deterministic=True)` compiles a C-ABI trampoline (`sqlite3_create_function_v2`) backed by `Sqlite3FFI.shared_ptr()` (30.81M calls/s, 32.5 ns/call). SQLite can invoke the Mojo function inside `SELECT`, `WHERE`, `ORDER BY`, generated columns, or expression indexes:

```mojo
from sqlite import Database, UdfArgs, UdfResult

def slugify(args: UdfArgs, result: UdfResult) raises:
    if args.is_null(0):
        result.set_null()
        return
    var text = args.text_arg(0).lower()
    var out = String()
    for ch in text.codepoints():
        var c = String(ch)
        out += "-" if c == " " else c
    result.set_text(out)

def sum_all(args: UdfArgs, result: UdfResult) raises:
    var total = 0
    for i in range(len(args)):
        if not args.is_null(i):
            total += args.int_arg(i)
    result.set_int(total)

def main() raises:
    var db = Database.in_memory()
    db.register_scalar_fn[slugify]("slugify", n_args=1, deterministic=True)
    db.register_scalar_fn[sum_all]("sum_all", n_args=-1)  # variadic

    print(db.query_scalar_text("SELECT slugify('Fast Mojo SQLite')").value())
    print(db.query_scalar_int("SELECT sum_all(10, 20, NULL, 12)").value())
```

### UDF capabilities and safety

- Inspect argument storage classes with `args.arg_type(idx)` (`ColumnType`), or read and return any of SQLite's five storage classes dynamically with `args.value_arg(idx)` and `result.set_value(val)`.
- Passing `deterministic=True` (the default) sets `SQLITE_DETERMINISTIC`, which lets SQLite index expressions such as `CREATE INDEX idx_slug ON posts (slugify(title))`.
- Any Mojo `Error` raised inside the callback (including out-of-range `args` access) is caught at the C-ABI boundary and forwarded to SQLite via `sqlite3_result_error` so exceptions never unwind across C frames.

Next: [6. End-to-end application](06-end-to-end-app.md)
