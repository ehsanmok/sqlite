---
title: Architecture
section: Deep Dives
order: 1
summary: Three-layer architecture, ArcPointer[_ConnState] lifetime safety, MRU/LRU statement caching, zero-copy FFI marshaling, and compile-time ORM codegen.
---

# Architecture

`sqlite` is structured as three strictly layered, acyclic packages with **zero external Mojo dependencies** (only Mojo stdlib + `libsqlite3`).

![sqlite v0.3.0 three-layer architecture](diagrams/architecture-layers.excalidraw.svg)

## Module map

| Layer | Module | Responsibility |
|---|---|---|
| **Layer 1 (FFI)** | `sqlite/error.mojo` | Primary & extended `SQLITE_*` constants, `ColumnType` enum, structured `SqliteError` |
| **Layer 1 (FFI)** | `sqlite/ffi.mojo` | 8-byte process-wide `Sqlite3FFI.shared_ptr()` via `_get_global`, `SQLITE_OPEN_NOMUTEX` default, stack `Array` marshaling, `SQLITE_STATIC` bindings, O(1) `column_bytes` reads, backup & UDF C symbols |
| **Layer 2 (Driver)** | `sqlite/value.mojo` | Native `union SqlValue` (`Null`, `Integer`, `Real`, `Text`, `Blob`) with `Equatable`, `Writable`, typed extractors, and direct bind helpers |
| **Layer 2 (Driver)** | `sqlite/cache.mojo` | Re-entrant MRU/LRU `StatementCache` (`SQLITE_PREPARE_PERSISTENT`) and shared `_ConnState` RAII owner |
| **Layer 2 (Driver)** | `sqlite/tx.mojo` | `TransactionMode` enum, origin-bound `TxControl[origin]`, `Transaction`, `SavepointControl[origin]`, `Savepoint` |
| **Layer 2 (Driver)** | `sqlite/backup.mojo` | RAII `Backup` wrapping `sqlite3_backup_init`/`step`/`remaining`/`pagecount`/`finish` |
| **Layer 2 (Driver)** | `sqlite/udf.mojo` | `UdfArgs`, `UdfResult`, exception-safe `abi("C")` trampoline, `register_scalar_udf[func]` |
| **Layer 2 (Driver)** | `sqlite/db.mojo` | `DatabaseConfig`, compact `Row`, lazy `RowIter`, unified `Statement`, and `Database` |
| **Layer 3 (ORM)** | `sqlite/orm/codec.mojo` | `SqlCodec` trait, `__extension` conformances (`Bool`, `String`, `SIMD`, `List[UInt8]`, `Optional[T]`), direct `MaybeUninit[T]` row decoder |
| **Layer 3 (ORM)** | `sqlite/orm/schema.mojo` | `OnDelete`, `ForeignKey`, `IndexDef`, `TableOptions`, `quote_ident`, compile-time SQL builders |
| **Layer 3 (ORM)** | `sqlite/orm/query.mojo` | Fluent parameterized `Query[T]` builder (`where_*`, `order_by`, `limit`, `offset`, `all`, `first`, `count`, `exists`, `delete`) |
| **Layer 3 (ORM)** | `sqlite/orm/table.mojo` | Typed `Table[T]` repository (DDL, CRUD, `insert_many`, `upsert`, indexes) |
| **Layer 3 (ORM)** | `sqlite/orm/relations.mojo` | `JoinedRow[A, B]`, `belongs_to`, `has_many`, N+1-free `preload_has_many` / `preload_belongs_to`, typed `inner_join[A, B]` |
| **Layer 3 (ORM)** | `sqlite/orm/migrations.mojo` | `Migration` and transactional `Migrator` backed by `_sqlite_migrations` |

## Lifetime safety under Mojo's ASAP destruction

Mojo destroys local values immediately after their last lexical use ("as soon as possible"). If `Database` owned the raw `sqlite3*` pointer directly and derived handles only copied the integer address, code like:

```mojo
var db = Database.in_memory()
var users = Table[User](db, "users")
users.create()
```

would destroy `db` right after constructing `users`, closing `sqlite3*` before `users.create()` even ran.

To eliminate this entire class of bugs with near-zero overhead, `sqlite v0.3.0` encapsulates `(handle: Int, ffi: Pointer[Sqlite3FFI, ImmUntrackedOrigin], cache: StatementCache)` inside `_ConnState` owned by a single `ArcPointer[_ConnState]`. Every derived handle (`Statement`, `Transaction`, `Savepoint`, `Backup`, `Table[T]`, `Query[T]`, `Migrator`) retains a cheap clone of that `ArcPointer[_ConnState]`. The C connection is closed (after flushing the statement cache via `sqlite3_close_v2`) **strictly after the last handle using it is destroyed**.

## Origin-bound transaction control (`TxControl[origin]`)

In Mojo, `with expr as name:` binds `name` to the return value of `__enter__`, while `__exit__` mutates the original manager (`expr`). Returning `Self` from `__enter__` is illegal for non-copyable RAII guards.

`Transaction` solves this cleanly using Mojo's parametric origins:

- `Transaction` holds `var _done: Bool` on the stack.
- `Transaction.__enter__(mut self)` returns `TxControl[origin_of(self._done)]`, carrying a `Pointer[Bool, origin]` directly to `self._done`.
- Mojo's borrow checker statically forbids `TxControl` from escaping the `with` block, while allowing `tx.rollback()`, `tx.commit()`, and `with tx.savepoint("..."):` inside the block.
- When `tx.rollback()` or `tx.commit()` flips `_done = True`, `Transaction.__exit__` observes it and becomes a no-op.

`Savepoint` and `SavepointControl[origin]` follow the identical design.

## Zero-copy hot-path dataflow

![Zero-copy query and decode pipeline](diagrams/zero-copy-dataflow.excalidraw.svg)

1. **8-byte process-wide FFI pointer:** `Sqlite3FFI.shared_ptr()` resolves all 46 `libsqlite3` function pointers once per process via `std.ffi._get_global` (`dlopen` runs once, never per `Database`) and passes an 8-byte pointer instead of copying 368 bytes — keeping `Statement` within a single 64-byte L1 cache line and making UDF trampolines copy 8 bytes instead of 1,104 bytes per row.
2. **Stack marshaling:** C APIs requiring NUL-terminated strings (`sqlite3_open_v2`, `sqlite3_exec`, `sqlite3_bind_parameter_index`, `sqlite3_backup_init`, `sqlite3_create_function_v2`) copy inputs \(\le 511\) bytes into a stack `Array[UInt8, 512]` via `unsafe_memcpy` + `keep()`, avoiding heap allocations on the common path.
3. **MRU/LRU statement cache:** `StatementCache` prepares statements with `SQLITE_PREPARE_PERSISTENT` and tracks a 1-slot MRU hint (`_last_slot`) plus an `_in_use` flag array. Repeating the same query hits the MRU fast path with **0 `String` allocations and 0 `Dict` hash lookups**, and returning the statement flips `_in_use[slot] = False` in O(1).
4. **Direct `MaybeUninit[T]` ORM decoding:** `decode_row[T]` iterates `reflect[T].field_count()` at compile time (`comptime for`), decodes each column directly from `stmt.step_row()` via `SqlCodec.decode_sql` into uninitialized struct field memory (`MaybeUninit[T]`), and tracks initialized fields so any decode exception cleanly destroys already-initialized fields before re-raising.
