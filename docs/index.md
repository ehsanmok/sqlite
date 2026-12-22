---
title: Overview
section: Getting Started
order: 0
summary: Zero-dependency SQLite3 driver and compile-time relational ORM for Mojo with zero-copy FFI, MRU/LRU statement caching, safe nested transactions, N+1-free relations, and verified RFC compliance.
---

# sqlite documentation

`sqlite` is a SQLite3 driver and compile-time relational ORM for Mojo with no external Mojo dependencies. It depends only on Mojo's standard library and `libsqlite3`.

On x86_64 Linux with Mojo 1.3.0 and SQLite 3.55.0, `sqlite v0.3.0` reaches 2.90M point lookups/s through its MRU/LRU statement cache, 4.09M ORM rows/s on in-memory multi-`VALUES` bulk inserts (1.29M rows/s on file-backed WAL databases, 7,565x faster than default autocommit and 1.39x faster than raw C `-O3` 1-row prepared inserts), 6.39M typed structs/s on zero-`List` ORM streaming, 16.87M rows/s on zero-copy text scans, and 30.81M calls/s on pure-Mojo scalar SQL UDFs.

![sqlite v0.3.0 three-layer architecture](diagrams/architecture-layers.excalidraw.svg)

## Choose a starting point

| If you want to | Read |
|---|---|
| Install `sqlite` from `mojo-forge` and run initial queries and ORM tables | [Getting started](getting-started.md) |
| Work with prepared statements, RFC 3986 URIs, named params, `Row`, `SqlValue`, and zero-copy spans | [1. Queries and binding](tutorial/01-queries-and-binding.md) |
| Write crash-safe transactions, `TransactionMode`, and nested ISO SQL:1999 `Savepoint`s | [2. Transactions and savepoints](tutorial/02-transactions-and-savepoints.md) |
| Build CRUD models with `Table[T]`, `insert_many`, `.iter()`, `Query[T]`, and custom `SqlCodec` | [3. ORM and query builder](tutorial/03-orm-and-query-builder.md) |
| Model foreign keys, batch preload relations, run joins, and manage `Migrator` | [4. Relations and migrations](tutorial/04-relations-and-migrations.md) |
| Tune WAL and in-memory presets, run online backups, and register Mojo scalar SQL UDFs | [5. Advanced SQLite](tutorial/05-advanced-sqlite.md) |
| Follow a complete WAL application combining all three layers | [6. End-to-end application](tutorial/06-end-to-end-app.md) |
| Inspect the three-layer layout, `ArcPointer[_ConnState]`, and 8-byte `shared_ptr()` FFI | [Architecture](architecture.md) |
| Review C `-O3` and Python `sqlite3` benchmarks and hot-path guidelines | [Performance](performance.md) |
| Audit RFC 3986, RFC 3629, IEEE 754, SQL-92, SQL:1999, and SQLite C-API conformance | [Standards and RFC compliance](standards-and-compliance.md) |
| Browse every module, struct, enum, union, and method signature | [API Reference](sqlite/index.html) |

## Three layers

| Layer | Modules | Contents |
|---|---|---|
| Layer 3 (Relational ORM) | `sqlite.orm` (`table`, `query`, `relations`, `migrations`, `schema`, `codec`) | `@fieldwise_init` models, `Table[T]` CRUD, multi-`VALUES` `insert_many`, `find_many_by_ids`, `upsert`, zero-`List` `.iter()` (`ModelIter[T]`), parameterized `Query[T]`, custom `SqlCodec`, foreign keys, `preload_has_many`, `preload_belongs_to`, typed `inner_join[A, B]`, versioned `Migrator` |
| Layer 2 (Core Driver) | `sqlite.db`, `sqlite.tx`, `sqlite.value`, `sqlite.error`, `sqlite.cache`, `sqlite.backup`, `sqlite.udf` | `Database`, `DatabaseConfig.fast_wal()`, `fast_memory()`, `open_uri()`, MRU/LRU `StatementCache`, `SqlValue` union, `ColumnType` enum, `SqliteError` with extended codes, `Row` by-name access, `for row in stmt.rows():`, origin-bound `TxControl` and `Savepoint`, online `Backup`, scalar SQL UDFs |
| Layer 1 (Zero-Copy FFI) | `sqlite.ffi` | 8-byte process-wide `Sqlite3FFI.shared_ptr()`, `SQLITE_OPEN_NOMUTEX` default, 512-byte stack path/SQL marshaling, `SQLITE_STATIC` bindings, O(1) `column_bytes` text/blob reads, empty-SQL and non-NULL empty-buffer guards |
