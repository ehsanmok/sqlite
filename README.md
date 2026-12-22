<p align="center">
  <img src="docs/logo.svg" alt="sqlite logo" width="104" height="104">
</p>

<h1 align="center">sqlite</h1>

<p align="center">
  <a href="https://prefix.dev/channels/mojo-forge/packages/sqlite"><img src="https://img.shields.io/badge/mojo--forge-v0.3.0-0ea5e9?style=flat-square" alt="mojo-forge v0.3.0"></a>
  <a href="https://github.com/ehsanmok/sqlite/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/ehsanmok/sqlite/ci.yml?branch=main&label=CI&style=flat-square" alt="CI"></a>
  <a href="https://ehsanmok.github.io/sqlite/"><img src="https://img.shields.io/github/actions/workflow/status/ehsanmok/sqlite/docs.yaml?branch=main&label=docs&style=flat-square" alt="Docs"></a>
  <a href="docs/standards-and-compliance.md"><img src="https://img.shields.io/badge/RFC-3986%20%C2%B7%203629%20%C2%B7%20SQL--92%20%C2%B7%20SQL%3A1999%20%C2%B7%20IEEE%20754-14b8a6?style=flat-square" alt="RFC 3986, 3629, SQL-92, SQL:1999, IEEE 754"></a>
  <a href="https://www.sqlite.org/"><img src="https://img.shields.io/badge/SQLite-3.45%2B%20%C2%B7%20WAL%20%C2%B7%20UDFs%20%C2%B7%20Backup-6366f1?style=flat-square" alt="SQLite 3.45+, WAL, UDFs, Backup"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-eab308?style=flat-square" alt="License: MIT"></a>
</p>

<p align="center">
  SQLite3 driver and compile-time relational ORM for Mojo with zero external Mojo dependencies.<br>
  Zero-copy FFI, MRU/LRU statement caching, borrow-checked nested transactions, scalar SQL UDFs, online backups, batch preloading, and versioned migrations.<br>
  Guides and API reference at <a href="https://ehsanmok.github.io/sqlite/">ehsanmok.github.io/sqlite</a>.
</p>

```mojo
from sqlite import Database, DatabaseConfig, Table, TableOptions, TransactionMode

@fieldwise_init
struct User(Copyable, Movable):
    var id: Int
    var name: String
    var email: String
    var active: Bool

def main() raises:
    var db = Database.in_memory()  # or Database("app.db", config=DatabaseConfig.fast_wal())
    var users = Table[User](db, "users", TableOptions(primary_key="id").with_unique("email"))
    users.create()

    var batch = List[User]()
    batch.append(User(1, "Ada Lovelace", "ada@example.com", True))
    batch.append(User(2, "Grace Hopper", "grace@example.com", True))
    _ = users.insert_many(batch)                                     # 4.09M rows/s (:memory:), 1.29M rows/s (WAL disk)

    var active = (
        users.select()
        .where_eq("active", True)
        .order_by("name")
        .all()
    )                                                                # 6.27M structs/s (.all), 6.39M structs/s (.iter)

    with db.transaction(TransactionMode.Immediate) as tx:
        _ = users.upsert(User(2, "Grace Hopper", "grace@navy.mil", True))
        with tx.savepoint("optional_audit"):
            db.execute("CREATE TABLE IF NOT EXISTS audit (msg TEXT)")
```

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/architecture-layers.dark.excalidraw.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/diagrams/architecture-layers.excalidraw.svg">
    <img src="docs/diagrams/architecture-layers.excalidraw.svg" alt="sqlite v0.3.0 three-layer architecture" width="100%">
  </picture>
</p>

## What sqlite provides

`sqlite` is written in pure Mojo 1.3.0 calling `libsqlite3` directly, with no external Mojo dependencies. Compile-time reflection uses Mojo's built-in `std.reflection`. Packages build on `linux-64` and `osx-arm64`.

- `sqlite.ffi` resolves all 46 `libsqlite3` symbols once per process via `_get_global` and passes an 8-byte `Pointer[Sqlite3FFI, ImmUntrackedOrigin]` (`Sqlite3FFI.shared_ptr()`). Paths, SQL strings, and parameter names under 512 bytes marshal on the stack, bindings use `SQLITE_STATIC` where lifetimes allow, BLOBs copy in bulk, and `TEXT` reads call `sqlite3_column_bytes` so embedded NUL bytes round-trip intact.
- `Database`, `Statement`, `Row`, `RowIter`, `SqlValue`, `ColumnType`, and `SqliteError` wrap the connection and cursor lifecycle. Every derived handle retains an `ArcPointer[_ConnState]`, preventing Mojo's ASAP destruction from closing `sqlite3*` early. Connections open with `SQLITE_OPEN_NOMUTEX` by default (matching Mojo's single-connection-per-thread ownership) and include a re-entrant MRU/LRU `StatementCache` with ~7.4 ns repeat lookup overhead.
- `Transaction`, `TxControl[origin]`, `Savepoint`, and `SavepointControl[origin]` bind control handles to the enclosing `with` block's origin so you can call `tx.rollback()`, `tx.commit()`, or `with tx.savepoint("..."):` inside `with db.transaction(TransactionMode.Immediate) as tx:` without manual move workarounds.
- `DatabaseConfig.fast_wal()`, `DatabaseConfig.fast_memory()`, `Database.open_readonly()`, `Database.open_uri()` (RFC 3986 URI filenames), `Backup` (one-shot and incremental online backup), and `db.register_scalar_fn[func]` (pure-Mojo scalar SQL UDFs at 30.81M calls/s) cover production SQLite features.
- `sqlite.orm` maps `@fieldwise_init` `(Copyable, Movable)` structs directly onto tables with no `Defaultable` boilerplate. `Table[T]` supports DDL, CRUD, chunked 128-row multi-`VALUES` `insert_many`, `upsert`, chunked `find_many_by_ids`, zero-`List` streaming `.iter()` (`ModelIter[T]`), and `Query[T]` parameterized filtering. `SqlCodec` adds custom domain types, `preload_has_many` / `preload_belongs_to` / `inner_join[A, B]` load relations without N+1 queries, and `Migrator` runs transactional versioned migrations.

## Install

Add `sqlite` from [mojo-forge](https://prefix.dev/channels/mojo-forge/packages/sqlite) to your `pixi.toml`:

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

```bash
pixi install
```

Requires [pixi](https://pixi.sh). `libsqlite` (`>=3.45`) installs automatically from `conda-forge`. To track `main` directly from git, add `preview = ["pixi-build"]` under `[workspace]` and use:

```toml
[dependencies]
sqlite = { git = "https://github.com/ehsanmok/sqlite.git", branch = "main" }
```

## Choosing an API

| Need | API | Notes |
|---|---|---|
| Raw SQL at C speed | `db.prepare_cached()` + `step_row()` + `column_*_span()` | 0-alloc spans into SQLite's row buffer, 16.87M wide-text rows/s |
| Dynamic columns or quick queries | `stmt.rows()`, `db.query_one()`, `db.query_all()`, `db.query_scalar_*()` | Compact `Row` with positional and by-name accessors |
| Typed structs and CRUD | `Table[T]`, `Query[T]`, `SqlCodec` | Compile-time `reflect[T]` + `MaybeUninit[T]`, 4.09M inserts/s, 6.39M streamed structs/s |
| Parent/child graphs | `ForeignKey`, `preload_has_many`, `preload_belongs_to`, `inner_join[A, B]` | Single `IN (...)` batch query or typed two-struct `INNER JOIN` |
| Schema evolution | `Migrator`, `Migration` | Atomic per-version transactions tracked in `_sqlite_migrations` |
| Live snapshots and SQL extensions | `Backup`, `db.register_scalar_fn[func]` | Incremental page backup (`:memory:` or disk) and 30.81M calls/s UDFs |

## Standards and RFC compliance

`tests/test_standards_compliance.mojo` (`pixi run test-standards`) checks behavior directly against the applicable RFCs, ISO SQL specifications, and SQLite C-API contracts.

| Standard | What is verified | Where |
|---|---|---|
| RFC 3986 (SQLite URI filenames) | `SQLITE_OPEN_URI`, `?mode=memory&cache=shared`, `?mode=ro`, percent-encoded paths (`%20`) | `test_rfc3986_uri_shared_memory_and_readonly` |
| RFC 3629 (UTF-8 and embedded NUL) | 1/2/3/4-byte UTF-8, BOM, combining marks, embedded `\0` across statements, `Row`, ORM, and UDFs | `test_rfc3629_utf8_and_embedded_nul` |
| IEEE 754 and 64-bit integers | `INT64_MIN`/`INT64_MAX`, `+Inf`/`-Inf`, subnormals (`5e-324`), SQLite `NaN` to `NULL` rule | `test_ieee754_and_int64_boundaries` |
| SQLite storage-class contract | Empty `TEXT` (`""`) as `'text'`, empty `BLOB` (`X''`) as `'blob'`, `NULL` as `'null'` | `test_empty_text_blob_vs_null_contract` |
| ISO SQL-92 identifiers | Double-quoted reserved keywords (`select`, `order`, `group`), spaces, embedded quotes | `test_sql92_reserved_keywords_and_quoted_identifiers` |
| SQLite parameter syntax and `STRICT` | `?`, `?NNN`, `:AAA`, `@AAA`, `$AAA`, `SQLITE_RANGE`, empty SQL guard, `SQLITE_CONSTRAINT_DATATYPE` | `test_sqlite_parameter_syntax_and_empty_sql_guard`, `test_extended_constraint_codes_and_strict_tables` |
| ISO SQL:1999 savepoints, Backup, UDFs | 3-level nested savepoints, WAL snapshot isolation, incremental backup, deterministic UDF indexes | `test_iso_sql1999_savepoints_and_transaction_modes`, `test_online_backup_roundtrip_and_wal_concurrency`, `test_udf_all_types_deterministic_index_and_errors` |

See [Standards and RFC compliance](docs/standards-and-compliance.md) for the full compliance matrix.

## Benchmarks

Reproduce with `pixi run bench` (compiled with `mojo build`). Head-to-head runs use the same 5-column `BenchUser(id, name, email, score, active)` table and the same `libsqlite3.so.0`.

| Operation | Baseline / comparison | `sqlite v0.3.0` | Throughput | Speedup |
|---|---|---|---:|---:|
| Point lookups (20,000 queries) | `prepare()` + `Row` (45.81 ms) / Python `sqlite3` (29.06 ms) | `prepare_cached()` + `step_row()` + `span` (6.90 ms) | 2.90M ops/s | 6.6x vs baseline, 4.2x vs Python |
| ORM bulk insert (20,000 rows, `:memory:`) | Per-row `prepare()` (49.63 ms) / C `-O3` 1-row (2.94M/s) | `Table[T].insert_many()` multi-`VALUES` (4.89 ms) | 4.09M rows/s | 10.2x vs baseline, 1.39x vs C 1-row |
| File-backed disk insert | Default autocommit (170 rows/s) | `DatabaseConfig.fast_wal()` + `insert_many()` (15.47 ms / 20k) | 1.29M rows/s | 7,565x |
| ORM full-table scan (50,000 rows) | `step()` + `Row` (23.37 ms) / Python `fetchall` (33.82 ms) | `Table[T].all()` (7.97 ms) / `Table[T].iter()` (7.83 ms) | 6.27M / 6.39M rows/s | 3.0x vs baseline, 4.3x vs Python |
| Wide TEXT scan (50,000 x 104 B) | `step()` + `Row` + `String` (13.48 ms) | `step_row()` + zero-copy `column_text_span()` (2.96 ms) | 16.87M rows/s | 4.5x (~100% C `-O3`) |
| Pure-Mojo scalar SQL UDF (50,000 calls) | Python `sqlite3` UDF (6.23 ms, 8.03M calls/s) | `register_scalar_fn` 8B `shared_ptr` trampoline (1.62 ms) | 30.81M calls/s | 3.8x vs Python (32.5 ns/call) |

Test machine: Intel Xeon Platinum 8488C (x86_64, 32 vCPUs), Linux 6.12 (`amzn2023`), Mojo `1.3.0 (421b1046)`, SQLite `3.55.0`, Python `3.15.3`. See [Performance](docs/performance.md) for full tables and tuning guidelines.

## Documentation

| Guide | Topics |
|---|---|
| [Overview](docs/index.md) | Package layout and three-layer summary |
| [Getting started](docs/getting-started.md) | Installation from `mojo-forge`, five-minute tour, local commands |
| [1. Queries and binding](docs/tutorial/01-queries-and-binding.md) | Opening DBs, RFC 3986 URIs, LRU caching, 5 parameter styles, `Row`, zero-copy spans, `SqlValue` |
| [2. Transactions and savepoints](docs/tutorial/02-transactions-and-savepoints.md) | `with db.transaction() as tx:`, `TransactionMode`, nested ISO SQL:1999 savepoints |
| [3. ORM and query builder](docs/tutorial/03-orm-and-query-builder.md) | Zero-boilerplate models, `STRICT` tables, `Table[T]` CRUD, `.iter()`, `Query[T]`, `SqlCodec` |
| [4. Relations and migrations](docs/tutorial/04-relations-and-migrations.md) | Foreign keys, `OnDelete`, `preload_has_many`, `inner_join[A, B]`, `Migrator` |
| [5. Advanced SQLite](docs/tutorial/05-advanced-sqlite.md) | `fast_wal()`, `fast_memory()`, URI filenames, online `Backup`, scalar UDFs |
| [6. End-to-end application](docs/tutorial/06-end-to-end-app.md) | Complete WAL project and task tracker combining all three layers |
| [Architecture](docs/architecture.md) | Three-layer design, `ArcPointer[_ConnState]`, 8-byte `shared_ptr()` FFI, diagrams |
| [Performance](docs/performance.md) | Raw C `-O3` and Python `sqlite3` comparisons and hot-path checklist |
| [Standards and RFC compliance](docs/standards-and-compliance.md) | RFC 3986, RFC 3629, IEEE 754, SQL-92, SQL:1999, and SQLite C-API matrix |

## Examples

Run any example with `pixi run example-01` through `pixi run example-10`, or run all ten with `pixi run examples`:

- `01_hello_sqlite.mojo`: opening a database, executing SQL, lazy `stmt.rows()`
- `02_prepared_statements.mojo`: named parameters (`:name`), LRU cache stats
- `03_all_types.mojo`: all five SQLite storage classes and `match` on `SqlValue`
- `04_orm_basics.mojo`: zero-boilerplate structs and `Table[T]`
- `05_orm_optional.mojo`: `Optional[T]` nullable columns and parameterized `Query[T]`
- `06_contacts_app.mojo`: full CRUD contacts app with `insert_many`, `update_by_id`, `upsert`
- `07_transactions.mojo`: `TransactionMode.Immediate`, `with ... as tx:`, nested savepoints
- `08_query_builder_and_crud.mojo`: custom `SqlCodec` (`Email`), indexes, chained queries
- `09_relations_and_migrations.mojo`: `ForeignKey` cascades, `preload_has_many`, `inner_join`, `Migrator`
- `10_udf_and_backup.mojo`: custom Mojo scalar SQL UDFs and incremental online backup

## Development

```bash
pixi run precompile-check  # verify warning-free compilation with -Werror
pixi run tests             # all 5 suites: db, orm, relations, RFC compliance, tutorial snippets (146 tests)
pixi run test-standards    # RFC 3986, RFC 3629, IEEE 754, SQL-92, SQL:1999 & C-API conformance
pixi run test-tutorial     # compile and execute every tutorial chapter (Getting Started + 01..06)
pixi run test-fuzz         # 16,500 property-based fuzz trials (mozz)
pixi run examples          # run all 10 examples
pixi run bench             # run compiled throughput benchmarks
pixi run -e dev format     # format with mojo format
pixi run -e dev docs       # build and serve local mojodoc site
```

## License

[MIT](LICENSE)
