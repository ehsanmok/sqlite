---
title: Overview
section: Getting Started
order: 0
summary: Zero-dependency SQLite3 driver and compile-time relational ORM for Mojo with zero-copy FFI, MRU/LRU statement caching, safe nested transactions, and N+1-free relations.
---

# sqlite documentation

`sqlite` is a high-performance SQLite3 driver and compile-time relational ORM for Mojo with **zero external Mojo dependencies** — only Mojo's standard library and `libsqlite3`.

On x86_64 Linux running Mojo 1.3.0, `sqlite v0.3.0` sustains **2.77M point lookups/s** through its MRU/LRU statement cache, **2.75M ORM rows/s** on in-memory bulk inserts (**1.18M rows/s** on file-backed WAL databases — **7,277x** faster than default per-row autocommit), **3.90M rows/s** on direct ORM struct decoding, and **11.89M rows/s** on zero-copy text scans.

![sqlite v0.3.0 three-layer architecture](diagrams/architecture-layers.excalidraw.svg)

## Choose your starting point

| If you want to | Read |
|---|---|
| Install `sqlite` from `mojo-forge` and run your first queries and ORM table | [Getting Started](getting-started.md) |
| Master prepared statements, named params, `Row`, `SqlValue`, and lazy `rows()` | [1. Queries & Binding](tutorial/01-queries-and-binding.md) |
| Write crash-safe transactions, `TransactionMode`, and nested `Savepoint`s | [2. Transactions & Savepoints](tutorial/02-transactions-and-savepoints.md) |
| Build CRUD models with `Table[T]`, `Query[T]`, and custom `SqlCodec` types | [3. ORM & Query Builder](tutorial/03-orm-and-query-builder.md) |
| Model foreign keys, avoid N+1 with batch preloading, run joins and `Migrator` | [4. Relations & Migrations](tutorial/04-relations-and-migrations.md) |
| Tune WAL presets, run online backups, and register Mojo scalar SQL UDFs | [5. Advanced SQLite](tutorial/05-advanced-sqlite.md) |
| Inspect the 3-layer architecture, `ArcPointer[_ConnState]`, and compile-time codecs | [Architecture](architecture.md) |
| Review measured benchmarks and hot-path optimization patterns | [Performance](performance.md) |
| Browse every module, struct, enum, union, and method signature | [API Reference](sqlite/index.html) |

## Three clean layers

| Layer | Modules | What it gives you |
|---|---|---|
| **Layer 3 — Relational ORM** | `sqlite.orm` (`table`, `query`, `relations`, `migrations`, `schema`, `codec`) | Zero-boilerplate `@fieldwise_init` models, `Table[T]` CRUD / `insert_many` / `upsert`, fluent parameterized `Query[T]`, custom `SqlCodec`, foreign keys, `preload_has_many` / `preload_belongs_to`, typed `inner_join[A, B]`, versioned `Migrator` |
| **Layer 2 — Core Driver** | `sqlite.db`, `sqlite.tx`, `sqlite.value`, `sqlite.error`, `sqlite.cache`, `sqlite.backup`, `sqlite.udf` | `Database` & `DatabaseConfig.fast_wal()`, MRU/LRU `StatementCache`, `SqlValue` union, `ColumnType` enum, `SqliteError`, `Row` by-name access, `for row in stmt.rows():`, origin-bound `TxControl` & `Savepoint`, online `Backup`, pure-Mojo scalar SQL UDFs |
| **Layer 1 — Zero-Copy FFI** | `sqlite.ffi` | Process-wide cached `Sqlite3FFI.shared()`, 512-byte stack path/SQL marshaling, `SQLITE_STATIC` zero-copy bindings, O(1) `column_bytes` text/blob reads |
