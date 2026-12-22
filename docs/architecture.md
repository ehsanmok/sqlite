---
title: Architecture
section: Deep Dives
order: 1
summary: Three-layer architecture, ArcPointer[_ConnState] lifetime safety, MRU/LRU statement caching, zero-copy FFI marshaling, and compile-time ORM codegen.
---

# Architecture

`sqlite` is split into three acyclic layers with no external Mojo dependencies. It relies only on Mojo's standard library and `libsqlite3`.

![sqlite v0.3.0 three-layer architecture](diagrams/architecture-layers.excalidraw.svg)

## Module map

| Layer | Module | Responsibility |
|---|---|---|
| Layer 1 (FFI) | `sqlite/error.mojo` | Primary and extended `SQLITE_*` constants, `ColumnType` enum, `SqliteError` |
| Layer 1 (FFI) | `sqlite/ffi.mojo` | 8-byte process-wide `Sqlite3FFI.shared_ptr()` via `_get_global`, `SQLITE_OPEN_NOMUTEX` default, stack `Array` marshaling, `SQLITE_STATIC` bindings, O(1) `column_bytes` reads, backup and UDF C symbols |
| Layer 2 (Driver) | `sqlite/value.mojo` | Native `union SqlValue` (`Null`, `Integer`, `Real`, `Text`, `Blob`) with `Equatable`, `Writable`, typed extractors, and direct bind helpers |
| Layer 2 (Driver) | `sqlite/cache.mojo` | Re-entrant MRU/LRU `StatementCache` (`SQLITE_PREPARE_PERSISTENT`) and shared `_ConnState` RAII owner |
| Layer 2 (Driver) | `sqlite/tx.mojo` | `TransactionMode` enum, origin-bound `TxControl[origin]`, `Transaction`, `SavepointControl[origin]`, `Savepoint` |
| Layer 2 (Driver) | `sqlite/backup.mojo` | RAII `Backup` wrapping `sqlite3_backup_init`/`step`/`remaining`/`pagecount`/`finish` |
| Layer 2 (Driver) | `sqlite/udf.mojo` | `UdfArgs`, `UdfResult`, exception-safe `abi("C")` trampoline, `register_scalar_udf[func]` |
| Layer 2 (Driver) | `sqlite/db.mojo` | `DatabaseConfig`, compact `Row`, lazy `RowIter`, `Statement`, and `Database` |
| Layer 3 (ORM) | `sqlite/orm/codec.mojo` | `SqlCodec` trait, `__extension` conformances (`Bool`, `String`, `SIMD`, `List[UInt8]`, `Optional[T]`), direct `MaybeUninit[T]` row decoder |
| Layer 3 (ORM) | `sqlite/orm/schema.mojo` | `OnDelete`, `ForeignKey`, `IndexDef`, `TableOptions`, `quote_ident`, compile-time SQL builders |
| Layer 3 (ORM) | `sqlite/orm/query.mojo` | Parameterized `Query[T]` builder and lazy zero-`List` `ModelIter[T]` |
| Layer 3 (ORM) | `sqlite/orm/table.mojo` | Typed `Table[T]` repository (DDL, CRUD, multi-`VALUES` `insert_many`, `find_many_by_ids`, `upsert`, indexes) |
| Layer 3 (ORM) | `sqlite/orm/relations.mojo` | `JoinedRow[A, B]`, `belongs_to`, `has_many`, `preload_has_many`, `preload_belongs_to`, typed `inner_join[A, B]` |
| Layer 3 (ORM) | `sqlite/orm/migrations.mojo` | `Migration` and transactional `Migrator` backed by `_sqlite_migrations` |

## Lifetime safety under Mojo's ASAP destruction

Mojo destroys local values immediately after their last lexical use ("as soon as possible"). If `Database` owned the raw `sqlite3*` pointer directly and derived handles only copied the integer address, this code:

```mojo
var db = Database.in_memory()
var users = Table[User](db, "users")
users.create()
```

would destroy `db` right after constructing `users`, closing `sqlite3*` before `users.create()` ran.

To prevent early close, `sqlite v0.3.0` stores `(handle: Int, ffi: Pointer[Sqlite3FFI, ImmUntrackedOrigin], cache: StatementCache)` inside `_ConnState` owned by a single `ArcPointer[_ConnState]`. Every derived handle (`Statement`, `Transaction`, `Savepoint`, `Backup`, `Table[T]`, `Query[T]`, `Migrator`) clones that `ArcPointer[_ConnState]`. The C connection closes via `sqlite3_close_v2` (after flushing the statement cache) only after the last handle using it is destroyed.

## Origin-bound transaction control (`TxControl[origin]`)

In Mojo, `with expr as name:` binds `name` to the return value of `__enter__`, while `__exit__` mutates the original manager (`expr`). Returning `Self` from `__enter__` is illegal for non-copyable RAII guards.

`Transaction` uses Mojo's parametric origins to tie the control handle to the `with` block:

- `Transaction` holds `var _done: Bool` on the stack.
- `Transaction.__enter__(mut self)` returns `TxControl[origin_of(self._done)]`, carrying a `Pointer[Bool, origin]` to `self._done`.
- Mojo's borrow checker stops `TxControl` from escaping the `with` block while allowing `tx.rollback()`, `tx.commit()`, and `with tx.savepoint("..."):` inside it.
- When `tx.rollback()` or `tx.commit()` sets `_done = True`, `Transaction.__exit__` sees it and becomes a no-op.

`Savepoint` and `SavepointControl[origin]` follow the same pattern.

## Zero-copy hot-path dataflow

![Zero-copy query and decode pipeline](diagrams/zero-copy-dataflow.excalidraw.svg)

1. `Sqlite3FFI.shared_ptr()` resolves all 46 `libsqlite3` function pointers once per process via `std.ffi._get_global`, so `dlopen` never runs per `Database`. Passing an 8-byte pointer instead of copying the 368-byte table keeps `Statement` within a single 64-byte L1 cache line and cuts UDF trampoline copies from 1,104 bytes per row down to 8 bytes.
2. C APIs requiring NUL-terminated strings (`sqlite3_open_v2`, `sqlite3_exec`, `sqlite3_bind_parameter_index`, `sqlite3_backup_init`, `sqlite3_create_function_v2`) copy inputs of 511 bytes or fewer into a stack `Array[UInt8, 512]` via `unsafe_memcpy` and `keep()`, avoiding heap allocation on the common path.
3. `StatementCache` prepares statements with `SQLITE_PREPARE_PERSISTENT` and tracks a 1-slot MRU hint (`_last_slot`) plus an `_in_use` array. Repeating the same query hits the MRU slot with zero `String` allocations and zero `Dict` lookups, and releasing flips `_in_use[slot] = False` in O(1).
4. `decode_row[T]` iterates `reflect[T].field_count()` at compile time (`comptime for`), decodes each column directly from `stmt.step_row()` via `SqlCodec.decode_sql` into uninitialized struct field memory (`MaybeUninit[T]`), and tracks initialized fields so any decode exception destroys already-initialized fields before re-raising.
