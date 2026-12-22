---
title: "5. Advanced SQLite"
section: Tutorial
order: 5
summary: Production WAL configuration, read-only connections, online Backup API (one-shot and incremental), and custom Mojo scalar SQL UDFs.
---

# 5. Advanced SQLite

This chapter covers production database tuning, safe online backups (including snapshotting live `:memory:` databases to disk), and extending SQLite's SQL engine with pure-Mojo scalar functions.

## Production tuning with `DatabaseConfig`

SQLite's out-of-the-box defaults are conservative (rollback journal, `synchronous=FULL`, `foreign_keys=OFF`, small page cache). `DatabaseConfig` applies proven production PRAGMAs automatically when opening a file-backed connection:

```mojo
from sqlite import Database, DatabaseConfig

# Recommended preset for read/write production databases:
# - PRAGMA journal_mode=WAL
# - PRAGMA synchronous=NORMAL
# - PRAGMA foreign_keys=ON
# - PRAGMA temp_store=MEMORY
# - PRAGMA cache_size=-65536 (64 MiB)
# - PRAGMA mmap_size=268435456 (256 MiB)
# - busy_timeout = 5000 ms
# - LRU statement cache = 128 slots
var db = Database("app.db", config=DatabaseConfig.fast_wal())

# Strict read-only connection (rejects writes and never creates missing files)
var ro = Database.open_readonly("app.db", busy_timeout_ms=5000)
```

You can also customize individual knobs via `DatabaseConfig(...)`, toggle WAL with `db.enable_wal()`, update timeouts via `db.set_busy_timeout(ms)`, or inspect arbitrary PRAGMAs with `db.pragma("cache_size")`.

## Online Backup API (`Backup`)

Copying a SQLite file directly from disk while writers are active can produce a corrupt snapshot. SQLite's Online Backup API (`sqlite3_backup_*`) copies pages safely while readers and writers stay live — and works identically between `:memory:` and on-disk databases.

### One-shot backup

```mojo
var live = Database.in_memory()
# ... populate live ...

var snapshot = Database("/tmp/snapshot.db", config=DatabaseConfig.fast_wal())
live.backup_to(snapshot)
```

### Incremental page-by-page backup

When backing up a large production database without starving concurrent writers, copy a small number of pages per step and inspect progress:

```mojo
var backup = live.start_backup(snapshot)
while not backup.step(pages=64):
    print("copied:", Int(backup.progress() * 100.0), "% remaining:", backup.remaining())
backup.finish()
```

`Backup` holds `ArcPointer[_ConnState]` references to both source and destination connections and finalizes cleanly in `__deinit__` if abandoned early.

## Custom scalar SQL functions (UDFs)

`db.register_scalar_fn[func](name, n_args=..., deterministic=True)` compiles a zero-overhead C-ABI trampoline (`sqlite3_create_function_v2`) so SQLite can invoke your pure-Mojo function directly inside `SELECT`, `WHERE`, `ORDER BY`, generated columns, or expression indexes:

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
    db.register_scalar_fn[slugify]("slugify", n_args=1)
    db.register_scalar_fn[sum_all]("sum_all", n_args=-1)  # variadic

    print(db.query_scalar_text("SELECT slugify('Fast Mojo SQLite')").value())
    print(db.query_scalar_int("SELECT sum_all(10, 20, NULL, 12)").value())
```

### Exception translation

Any Mojo `Error` raised inside your UDF callback is caught cleanly inside the C-ABI trampoline and forwarded to SQLite via `sqlite3_result_error`, so SQL queries abort cleanly with your Mojo error message instead of unwinding across C frames.

**Continue to:** [Architecture](../architecture.md) · [Performance](../performance.md)
