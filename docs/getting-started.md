---
title: Getting Started
section: Getting Started
order: 1
summary: Install sqlite from mojo-forge, open an in-memory or WAL database, run safe transactions, and store structs with Table[T] in under five minutes.
---

# Getting started

## Install

Add `sqlite` from [mojo-forge](https://prefix.dev/channels/mojo-forge/packages/sqlite) to your project's `pixi.toml`:

```toml
[workspace]
channels = [
  "https://prefix.dev/mojo-forge",
  "https://conda.modular.com/max",
  "conda-forge",
]
platforms = ["linux-64", "osx-arm64"]

[dependencies]
mojo = ">=1.3.0,<2.0.0"
sqlite = ">=0.3.0,<0.4"
```

Then install:

```bash
pixi install
```

> `libsqlite` (`>=3.45`) is installed automatically from `conda-forge`. You do not need system SQLite headers or a C compiler.

To track `main` directly from git, add `preview = ["pixi-build"]` under `[workspace]` and use:

```toml
[dependencies]
sqlite = { git = "https://github.com/ehsanmok/sqlite.git", branch = "main" }
```

## Five-minute tour

### 1. Open a database and run SQL

```mojo
from sqlite import Database, DatabaseConfig

def main() raises:
    # Transient in-memory database (or pass a file path + DatabaseConfig.fast_wal())
    var db = Database.in_memory()

    db.execute("CREATE TABLE greetings (id INTEGER PRIMARY KEY, msg TEXT)")

    var ins = db.prepare_cached("INSERT INTO greetings (id, msg) VALUES (:id, :msg)")
    ins.bind_named_int(":id", 1)
    ins.bind_named_text(":msg", "Hello from Mojo 1.3!")
    _ = ins.exec()

    var q = db.prepare_cached("SELECT id, msg FROM greetings ORDER BY id")
    for row in q.rows():
        print(row.int_by_name("id"), "->", row.text_by_name("msg"))
```

### 2. Persist Mojo structs directly

In `sqlite v0.3.0`, model structs need `@fieldwise_init` and `(Copyable, Movable)`. You do not need `Defaultable` or manual copy constructors:

```mojo
from sqlite import Database, Table, TableOptions

@fieldwise_init
struct User(Copyable, Movable):
    var id: Int
    var name: String
    var email: String
    var active: Bool

def main() raises:
    var db = Database.in_memory()
    var users = Table[User](
        db,
        "users",
        TableOptions(primary_key="id").with_unique("email"),
    )
    users.create()

    var batch = List[User]()
    batch.append(User(1, "Ada", "ada@example.com", True))
    batch.append(User(2, "Grace", "grace@example.com", True))
    batch.append(User(3, "Alan", "alan@example.com", False))
    _ = users.insert_many(batch)

    var active = (
        users.select()
        .where_eq("active", True)
        .order_by("name")
        .all()
    )
    for u in active:
        print(u.id, u.name, "<" + u.email + ">")
```

### 3. File-backed WAL databases

For on-disk databases, `DatabaseConfig.fast_wal()` enables WAL journal mode, `synchronous=NORMAL`, foreign key enforcement, `temp_store=MEMORY`, a 64 MiB page cache, 256 MiB memory-mapped I/O, and a 5-second busy timeout:

```mojo
var db = Database("app.db", config=DatabaseConfig.fast_wal())
```

## Local development commands

If you cloned the `sqlite` repository locally:

```bash
pixi run precompile-check   # verify warning-free compilation (-Werror)
pixi run tests              # run all 5 test suites (146 tests)
pixi run test-standards     # run RFC & SQLite C-API conformance suite
pixi run test-tutorial      # compile and execute all tutorial chapters
pixi run test-fuzz          # run 16,500 property-based fuzz trials
pixi run examples           # execute all 10 runnable examples
pixi run bench              # run compiled throughput benchmarks
pixi run -e dev docs        # serve documentation locally with mojodoc
```

Next: [1. Queries and binding](tutorial/01-queries-and-binding.md)
