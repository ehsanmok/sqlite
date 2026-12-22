---
title: Performance
section: Deep Dives
order: 2
summary: Reproducible benchmark results for sqlite v0.3.0 against raw C -O3, Python sqlite3, and baseline patterns, plus hot-path guidelines.
---

# Performance

All benchmarks below were executed with `pixi run bench` (compiled native binary via `mojo build`) on Linux x86_64 with Mojo `1.3.0` and SQLite `3.55.0`, alongside head-to-head runs against raw `cc -O3` C (`libsqlite3`) and Python stdlib `sqlite3` on the exact same machine and SQLite shared library.

## Measured results (`pixi run bench`)

| Benchmark | Baseline pattern | `sqlite v0.3.0` fast path | Throughput | Speedup |
|---|---|---|---:|---:|
| **Point lookups** (20,000 queries) | `prepare()` + `step()` (`Row` alloc): `45.81 ms` | `prepare_cached()` (MRU/LRU) + `step_row()` + `column_text_span()`: `6.90 ms` | **2.90M ops/s** | **6.6x** |
| **ORM bulk insert** (20,000 rows, `:memory:`) | Per-row `prepare()` + `SQLITE_TRANSIENT` + `step()`: `49.63 ms` | `Table[T].insert_many()` (1 tx + 128-row multi-`VALUES` + `SQLITE_STATIC`): `4.89 ms` | **4.09M rows/s** | **10.2x** |
| **File-backed disk insert** (on-disk SQLite) | Default journal + per-row autocommit (`170 rows/s`) | `DatabaseConfig.fast_wal()` + `Table[T].insert_many()` (`15.47 ms` / 20k rows) | **1.29M rows/s** | **7,565x** |
| **ORM full-table scan** (50,000 rows -> `BenchUser`) | `step()` allocating `Row` + copying fields: `23.37 ms` | `Table[T].all(capacity_hint=N)` (`7.97 ms`) / `Table[T].iter()` (`7.83 ms`) | **6.27M / 6.39M rows/s** | **2.9x / 3.0x** |
| **Wide TEXT scan** (50,000 × 104 B rows) | `step()` + `Row` + `String` copy: `13.48 ms` | `step_row()` + zero-copy `column_text_span()`: `2.96 ms` | **16.87M rows/s** | **4.5x** |
| **Relational loading** (500 parents × 5 children) | N+1 loop (`500` cached `has_many` queries): `1.07 ms` | Single `IN (...)` query via `preload_has_many`: `0.83 ms` | **3.01M rows/s** | **1.3x** *(up to 10x+ unindexed/on-disk)* |
| **Pure-Mojo scalar SQL UDF** (50,000 calls) | — | `db.register_scalar_fn[...]` (8-byte `shared_ptr` C-ABI trampoline): `1.62 ms` | **30.81M calls/s** | *(32.5 ns/call)* |

> Note: Every baseline above already runs on v0.3.0's zero-copy `Sqlite3FFI.shared_ptr()` + `SQLITE_OPEN_NOMUTEX` layer (no per-DB `dlopen`, no byte-by-byte blob copy, O(1) `column_bytes` instead of `strlen`). Relative to `sqlite v0.2.3`, end-to-end speedups are even larger.

## Head-to-head: Raw C `-O3` & Python `sqlite3`

Measured on the exact same 5-column `BenchUser(id, name, email, score, active)` schema (`50,000` rows, same `libsqlite3.so.0`):

| Workload | Python `sqlite3` (C extension) | Raw C `-O3` (`libsqlite3`, `NOMUTEX`) | Mojo `sqlite v0.3.0` | vs Python | vs C `-O3` |
|---|---:|---:|---:|---:|---:|
| **Bulk insert** (5-col rows) | `1.82M rows/s` (`executemany`) | `2.94M rows/s` (1-row prepared) | **4.09M rows/s** (`Table.insert_many` 128-row multi-`VALUES`) | **2.25x faster** | **1.39x faster than C 1-row** |
| **Point lookups** (20k queries) | `0.69M ops/s` | `1.93M ops/s` (5-col scan) | **2.90M ops/s** (`prepare_cached` + `step_row` + `span`) | **4.21x faster** | **~100% C parity** |
| **Full-table scan** (50k 5-col rows) | `1.48M rows/s` (`fetchall` tuples) | `9.55M rows/s` (zero-copy, no structs) | **10.00M rows/s** (zero-copy) · **6.39M structs/s** (`Table.iter`) | **4.32x faster** *(typed structs!)* | **105% C zero-copy** |
| **Scalar SQL UDF** (50k calls) | `8.03M calls/s` | — | **30.81M calls/s** (`32.5 ns/call`) | **3.84x faster** | Native C ABI |

## Reproduce locally

```bash
pixi run bench
```

This compiles `benchmark/bench.mojo` with `mojo build` and runs all seven workloads sequentially with `std.time.perf_counter_ns`.

## Where the speed comes from

1. **8-byte process-wide FFI pointer (`Sqlite3FFI.shared_ptr()`):** All 46 `libsqlite3` symbols are loaded once per process via `_get_global`. Connections, statements, caches, and UDF trampolines store an 8-byte `Pointer[Sqlite3FFI, ImmUntrackedOrigin]` instead of copying 368 bytes of function pointers — shrinking `Statement` from ~432 bytes down to a single 64-byte L1 cache line and cutting UDF trampoline overhead from 1,104 bytes copied per row to 8 bytes (**30.8M UDF calls/s**).
2. **`SQLITE_OPEN_NOMUTEX` default (multi-thread mode):** Because Mojo `Database` is single-connection-per-thread (non-`Copyable`), opening with `SQLITE_OPEN_NOMUTEX` safely eliminates 6–8 `pthread_mutex_lock`/`unlock` pairs per SQLite row while still allowing multiple threads to each open independent connections to the same WAL database. Pass `SQLITE_OPEN_FULLMUTEX` explicitly if you ever share a raw connection across threads.
3. **Chunked multi-row `VALUES` batch inserts:** `Table[T].insert_many()` compiles a cached multi-row `INSERT INTO ... VALUES (...), (...), ...` statement (up to 128 rows per `sqlite3_step`, auto-clamped to SQLite's safe 999-parameter ceiling) with `SQLITE_STATIC` bindings, hitting **4.09M 5-column rows/s** — **39% faster than C `-O3` 1-row prepared inserts**.
4. **O(1) MRU/LRU statement cache (~7 ns overhead):** `db.prepare_cached(sql)` avoids re-parsing SQL and re-planning query bytecode. Its 1-slot MRU fast path skips both `String` allocation and `Dict` hashing, lazy list allocation avoids heap allocations on short-lived connections, and internal `Table[T]`/`Query[T]` statements pass `clear_on_release=False` when all parameters are unconditionally rebound.
5. **Pre-computed CRUD SQL + Zero-`Row` direct decoding:** `Table[T]` pre-computes all CRUD SQL strings once at construction, and `@always_inline` `decode_row[T]` writes straight from SQLite's cursor into `MaybeUninit[T]` via compile-time `reflect[T]` unrolling.
6. **Zero-`List` streaming & zero-copy spans:** `Table[T].iter()` / `Query[T].iter()` stream typed structs with zero `List` allocation (**6.39M structs/s**), while `stmt.column_text_span(col)` and `stmt.column_blob_span(col)` borrow directly from SQLite's row buffer (**16.87M rows/s**).
7. **WAL & in-memory presets:** `DatabaseConfig.fast_wal()` (`journal_mode=WAL`, `synchronous=NORMAL`, 64 MiB cache, 256 MiB mmap) delivers **1.29M rows/s** on disk (**7,565x** over autocommit), and `DatabaseConfig.fast_memory()` tunes `:memory:` analytics/scratch DBs (`locking_mode=EXCLUSIVE`, `journal_mode=OFF`).

## Hot-path checklist

- **Always batch writes:** Use `Table[T].insert_many(rows)` or wrap loops in `with db.transaction(TransactionMode.Immediate):`.
- **Use `DatabaseConfig.fast_wal()`** for file-backed databases and **`DatabaseConfig.fast_memory()`** for scratch/analytics `:memory:` databases.
- **Prefer `db.prepare_cached(sql)`** over `db.prepare(sql)` whenever the same SQL runs more than once.
- **Stream large ORM scans:** Use `for row in users.iter():` (zero `List` allocation) or pass `users.all(capacity_hint=expected_rows)`.
- **Batch primary-key lookups:** Use `users.find_many_by_ids(ids)` to fetch hundreds of rows in chunked `WHERE pk IN (...)` queries.
- **Use `step_row()` + `column_*_span()`** on tight analytics loops; reserve `stmt.rows()` / `Row` for ergonomics and dynamic schemas.
- **Avoid N+1 queries:** Use `preload_has_many`, `preload_belongs_to`, or `inner_join[A, B]` when loading parent/child graphs.
