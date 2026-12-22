---
title: Performance
section: Deep Dives
order: 2
summary: Reproducible benchmark results for sqlite v0.3.0 and concrete guidelines for hitting millions of rows per second.
---

# Performance

All benchmarks below were executed with `pixi run bench` (compiled native binary via `mojo build`) on Linux x86_64 with Mojo `1.3.0` and SQLite `3.55.0`.

## Measured results

| Benchmark | Baseline pattern | `sqlite v0.3.0` fast path | Throughput | Speedup |
|---|---|---|---:|---:|
| **Point lookups** (20,000 queries) | `prepare()` + `step()` (`Row` alloc): `48.18 ms` | `prepare_cached()` (MRU/LRU) + `step_row()` + `column_text_span()`: `7.22 ms` | **2.77M ops/s** | **6.7x** |
| **ORM bulk insert** (20,000 rows, `:memory:`) | Per-row `prepare()` + `SQLITE_TRANSIENT` + `step()`: `50.24 ms` | `Table[T].insert_many()` (1 tx + cached stmt + `SQLITE_STATIC`): `7.29 ms` | **2.75M rows/s** | **6.9x** |
| **File-backed disk insert** (on-disk SQLite) | Default journal + per-row autocommit (`161 rows/s`) | `DatabaseConfig.fast_wal()` + `Table[T].insert_many()` (`16.98 ms` / 20k rows) | **1.18M rows/s** | **7,277x** |
| **ORM full-table scan** (50,000 rows -> `List[T]`) | `step()` allocating `Row` + copying fields: `27.69 ms` | `Table[T].all()` (direct `step_row()` -> `MaybeUninit[T]`): `12.82 ms` | **3.90M rows/s** | **2.2x** |
| **Wide TEXT scan** (50,000 × 104 B rows) | `step()` + `Row` + `String` copy: `16.10 ms` | `step_row()` + zero-copy `column_text_span()`: `4.21 ms` | **11.89M rows/s** | **3.8x** |
| **Relational loading** (500 parents × 5 children) | N+1 loop (`500` cached `has_many` queries): `1.12 ms` | Single `IN (...)` query via `preload_has_many`: `0.98 ms` | **2.55M rows/s** | **1.2x** *(up to 10x+ unindexed/on-disk)* |

> Note: Every baseline above already runs on v0.3.0's zero-copy `Sqlite3FFI.shared()` layer (no per-DB `dlopen`, no byte-by-byte blob copy, O(1) `column_bytes` instead of `strlen`). Relative to `sqlite v0.2.3`, end-to-end speedups are even larger.

## Reproduce locally

```bash
pixi run bench
```

This compiles `benchmark/bench.mojo` with `mojo build` and runs all six workloads sequentially with `std.time.perf_counter_ns`.

## Where the speed comes from

1. **Zero per-connection `dlopen`:** `Sqlite3FFI.shared()` caches all 46 `libsqlite3` symbols once per process via `_get_global`.
2. **O(1) MRU/LRU statement cache:** `db.prepare_cached(sql)` avoids re-parsing SQL and re-planning query bytecode on every call. The 1-slot MRU fast path skips both `String` allocation and `Dict` hashing for repeated queries (~360 ns total per point lookup including SQLite execution).
3. **Zero-copy `SQLITE_STATIC` bindings:** Inside `Table.insert`, `Table.insert_many`, `execute_params`, and `Query[T]`, bound `String`/`List[UInt8]` inputs outlive `step_row()`, so `sqlite` passes `SQLITE_STATIC` (`0`) instead of asking SQLite to `malloc` and `memcpy` every parameter.
4. **Zero-`Row` direct ORM decoding:** `decode_row[T]` reads columns straight from the SQLite cursor into uninitialized struct fields (`MaybeUninit[T]`) using compile-time `reflect[T]` unrolling — skipping intermediate `Row` / `List[SqlValue]` heap allocations completely.
5. **Zero-allocation text & blob spans:** `stmt.column_text_span(col)` and `stmt.column_blob_span(col)` return a `Span[UInt8]` pointing directly into SQLite's row buffer, pushing scans to **11.89M rows/s**.
6. **WAL + batching on disk:** Combining `DatabaseConfig.fast_wal()` (`journal_mode=WAL`, `synchronous=NORMAL`, 64 MiB cache, 256 MiB mmap) with `Table[T].insert_many()` turns 161 rows/s disk-bound autocommit writes into **1.18M rows/s**.

## Hot-path checklist

- **Always batch writes:** Use `Table[T].insert_many(rows)` or wrap loops in `with db.transaction(TransactionMode.Immediate):`.
- **Use `DatabaseConfig.fast_wal()`** for every file-backed database.
- **Prefer `db.prepare_cached(sql)`** over `db.prepare(sql)` whenever the same SQL runs more than once.
- **Use `step_row()` + `column_*_span()`** (or `append_column_text` into a reused `String`) on tight analytics loops; reserve `stmt.rows()` / `Row` for ergonomics and dynamic schemas.
- **Avoid N+1 queries:** Use `preload_has_many`, `preload_belongs_to`, or `inner_join[A, B]` when loading parent/child graphs.
