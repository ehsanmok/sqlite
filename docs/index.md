---
title: Overview
section: Getting Started
order: 0
summary: Zero-dependency SQLite3 driver and compile-time relational ORM for Mojo with zero-copy FFI, MRU/LRU statement caching, safe nested transactions, N+1-free relations, and verified RFC compliance.
---

# sqlite documentation

`sqlite` is a high-performance SQLite3 driver and compile-time relational ORM for Mojo with **zero external Mojo dependencies** — only Mojo's standard library and `libsqlite3`.

On x86_64 Linux running Mojo 1.3.0, `sqlite v0.3.0` sustains **2.90M point lookups/s** through its MRU/LRU statement cache, **4.09M ORM rows/s** on in-memory multi-`VALUES` bulk inserts (**1.29M rows/s** on file-backed WAL databases — **7,565x** faster than default per-row autocommit, and **1.39x faster than raw C `-O3` 1-row prepared inserts**), **6.39M typed structs/s** on zero-`List` ORM streaming, **16.87M rows/s** on zero-copy text scans, and **30.81M calls/s** on pure-Mojo scalar SQL UDFs.

![sqlite v0.3.0 three-layer architecture](diagrams/architecture-layers.excalidraw.svg)

## Choose your starting point

| If you want to | Read |
|---|---|
| Install `sqlite` from `mojo-forge` and run your first queries and ORM table | [Getting Started](getting-started.md) |
| Master prepared statements, RFC 3986 URIs, named params, `Row`, `SqlValue`, and zero-copy spans | [1. Queries & Binding](tutorial/01-queries-and-binding.md) |
| Write crash-safe transactions, `TransactionMode`, and nested ISO SQL:1999 `Savepoint`s | [2. Transactions & Savepoints](tutorial/02-transactions-and-savepoints.md) |
| Build CRUD models with `Table[T]`, `insert_many`, `.iter()`, `Query[T]`, and custom `SqlCodec` | [3. ORM & Query Builder](tutorial/03-orm-and-query-builder.md) |
| Model foreign keys, avoid N+1 with batch preloading, run joins and `Migrator` | [4. Relations & Migrations](tutorial/04-relations-and-migrations.md) |
| Tune WAL & fast-memory presets, run online backups, and register Mojo scalar SQL UDFs | [5. Advanced SQLite](tutorial/05-advanced-sqlite.md) |
| Follow a complete production WAL application tying all three layers together | [6. End-to-End Application](tutorial/06-end-to-end-app.md) |
| Inspect the 3-layer architecture, `ArcPointer[_ConnState]`, and 8-byte `shared_ptr()` FFI | [Architecture](architecture.md) |
| Review measured C `-O3` & Python `sqlite3` benchmarks and hot-path guidelines | [Performance](performance.md) |
| Audit RFC 3986, RFC 3629, IEEE 754, SQL-92, SQL:1999 & SQLite C-API conformance | [Standards & RFC Compliance](standards-and-compliance.md) |
| Browse every module, struct, enum, union, and method signature | [API Reference](sqlite/index.html) |

## Three clean layers

| Layer | Modules | What it gives you |
|---|---|---|
| **Layer 3 — Relational ORM** | `sqlite.orm` (`table`, `query`, `relations`, `migrations`, `schema`, `codec`) | Zero-boilerplate `@fieldwise_init` models, `Table[T]` CRUD / multi-`VALUES` `insert_many` / `find_many_by_ids` / `upsert` / zero-`List` `.iter()` (`ModelIter[T]`), fluent parameterized `Query[T]`, custom `SqlCodec`, foreign keys, `preload_has_many` / `preload_belongs_to`, typed `inner_join[A, B]`, versioned `Migrator` |
| **Layer 2 — Core Driver** | `sqlite.db`, `sqlite.tx`, `sqlite.value`, `sqlite.error`, `sqlite.cache`, `sqlite.backup`, `sqlite.udf` | `Database` & `DatabaseConfig.fast_wal()` / `fast_memory()` / `open_uri()`, MRU/LRU `StatementCache`, `SqlValue` union, `ColumnType` enum, `SqliteError` with extended codes, `Row` by-name access, `for row in stmt.rows():`, origin-bound `TxControl` & `Savepoint`, online `Backup`, pure-Mojo scalar SQL UDFs |
| **Layer 1 — Zero-Copy FFI** | `sqlite.ffi` | 8-byte process-wide `Sqlite3FFI.shared_ptr()`, `SQLITE_OPEN_NOMUTEX` default, 512-byte stack path/SQL marshaling, `SQLITE_STATIC` zero-copy bindings, O(1) `column_bytes` text/blob reads, empty-SQL & non-NULL empty-buffer guards |
