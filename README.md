<p align="center">
  <img src="docs/logo.svg" alt="sqlite logo" width="104" height="104">
</p>

<h1 align="center">sqlite</h1>

<p align="center">
  <a href="https://prefix.dev/channels/mojo-forge/packages/sqlite"><img src="https://img.shields.io/badge/mojo--forge-v0.3.0-0ea5e9?style=flat-square" alt="mojo-forge v0.3.0"></a>
  <a href="https://github.com/ehsanmok/sqlite/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/ehsanmok/sqlite/ci.yml?branch=main&label=CI&style=flat-square" alt="CI"></a>
  <a href="https://ehsanmok.github.io/sqlite/"><img src="https://img.shields.io/github/actions/workflow/status/ehsanmok/sqlite/docs.yaml?branch=main&label=docs&style=flat-square" alt="Docs"></a>
  <a href="https://www.sqlite.org/"><img src="https://img.shields.io/badge/SQLite-3.45%2B%20%C2%B7%20WAL%20%C2%B7%20UDFs%20%C2%B7%20Backup-6366f1?style=flat-square" alt="SQLite 3.45+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-eab308?style=flat-square" alt="License: MIT"></a>
</p>

<p align="center">
  High-performance SQLite3 driver and compile-time relational ORM for Mojo with zero external Mojo dependencies.<br>
  Zero-copy FFI, MRU/LRU statement caching, borrow-checked nested transactions, custom scalar UDFs, online backups, N+1-free relations, and versioned migrations.<br>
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
    _ = users.insert_many(batch)                                     # 4.09M rows/s (:memory:) · 1.29M rows/s (WAL disk)

    var active = (
        users.select()
        .where_eq("active", True)
        .order_by("name")
        .all()
    )                                                                # 6.27M rows/s direct MaybeUninit[T] decode (6.39M via .iter())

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

## What `sqlite` provides

`sqlite` is written in pure Mojo 1.3.0 calling `libsqlite3` directly — with **zero external Mojo dependencies** and full compile-time reflection via Mojo's built-in `std.reflection`.

- **Zero-copy C FFI (`sqlite.ffi`):** Process-wide cached `Sqlite3FFI.shared()` (`_get_global`, zero per-DB `dlopen`), 512-byte stack `Array` marshaling for paths/SQL/parameter names, `SQLITE_STATIC` zero-copy bindings, bulk `Span` BLOB copies, and O(1) `sqlite3_column_bytes` reads (preserving embedded NUL bytes in `TEXT`).
- **Safe, ergonomic Core Driver (`sqlite.db`, `tx`, `cache`, `value`, `error`, `backup`, `udf`):**
  - `ArcPointer[_ConnState]` shared lifetime prevents Mojo ASAP destruction from ever closing `sqlite3*` while a `Statement`, `Transaction`, `Savepoint`, `Backup`, `Table`, `Query`, or `Migrator` is still in scope.
  - Re-entrant MRU/LRU `StatementCache` (`SQLITE_PREPARE_PERSISTENT`) with 0-alloc MRU hits and O(1) slot return.
  - Native Mojo `union SqlValue`, `enum ColumnType`, `enum TransactionMode`, and structured `SqliteError` with primary + extended SQLite codes.
  - Origin-bound `TxControl[origin]` and `SavepointControl[origin]` for clean `with db.transaction() as tx:` and nested `with tx.savepoint("sp"):` (no `_ = tx^` hacks).
  - Compact `Row` with by-name column access, lazy `for row in stmt.rows():` iteration, named parameters (`:x`, `@y`, `$z`), `DatabaseConfig.fast_wal()` presets, Online Backup API (`backup_to` / `start_backup`), and pure-Mojo scalar SQL UDFs (`register_scalar_fn`).
- **Zero-boilerplate Relational ORM (`sqlite.orm`):**
  - Models only need `@fieldwise_init struct Model(Copyable, Movable):` — no `Defaultable` and no manual copy constructors.
  - Built-in `SqlCodec` extensions cover `Bool`, `String`, all `Int*`/`UInt*`/`Float*` SIMD widths, `List[UInt8]`, and `Optional[T]`, plus custom user `SqlCodec` types.
  - `Table[T]` full CRUD (`create`, `drop`, `create_index`, `insert`, `insert_many`, `upsert`, `find_by_id`, `update_by_id`, `delete_by_id`, `count`, `exists`) and fluent SQL-injection-safe `Query[T]` builder.
  - `ForeignKey` + `OnDelete`, `belongs_to`, `has_many`, N+1-free batch `preload_has_many` / `preload_belongs_to`, typed `inner_join[A, B]`, and transactional versioned `Migrator`.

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

Requires [pixi](https://pixi.sh). `libsqlite` is resolved automatically from `conda-forge`.

## Benchmarks

Measured with `pixi run bench` (compiled via `mojo build`, x86_64 Linux, Mojo `1.3.0`, SQLite `3.55.0`):

| Operation | Baseline pattern | `sqlite v0.3.0` fast path | Throughput | Speedup |
|---|---|---|---:|---:|
| **Point lookups** (20,000 queries) | `prepare()` + `Row` (`45.81 ms`) | `prepare_cached()` + `step_row()` + `span` (`6.90 ms`) | **2.90M ops/s** | **6.6x** |
| **ORM bulk insert** (20,000 rows, `:memory:`) | Per-row `prepare()` + `step()` (`49.63 ms`) | `Table[T].insert_many()` multi-`VALUES` (`4.89 ms`) | **4.09M rows/s** | **10.2x** *(1.39x C `-O3` 1-row!)* |
| **File-backed disk insert** | Default autocommit (`170 rows/s`) | `DatabaseConfig.fast_wal()` + `insert_many()` (`15.47 ms` / 20k) | **1.29M rows/s** | **7,565x** |
| **ORM full-table scan** (50,000 rows) | `step()` + `Row` alloc (`23.37 ms`) | `Table[T].all()` (`7.97 ms`) / `Table[T].iter()` (`7.83 ms`) | **6.27M / 6.39M rows/s** | **2.9x / 3.0x** *(4.3x Python)* |
| **Wide TEXT scan** (50,000 × 104 B) | `step()` + `Row` + `String` (`13.48 ms`) | `step_row()` + zero-copy `column_text_span()` (`2.96 ms`) | **16.87M rows/s** | **4.5x** *(~100% C `-O3`)* |
| **Pure-Mojo scalar SQL UDF** (50,000 calls) | Python `sqlite3` UDF (`8.03M calls/s`) | `register_scalar_fn` 8B `shared_ptr` trampoline (`1.62 ms`) | **30.81M calls/s** | **3.8x Python** *(32.5 ns/call)* |

See [Performance](docs/performance.md) for head-to-head raw C `-O3` & Python `sqlite3` comparisons and hot-path guidelines.

## Documentation

| Guide | Topics |
|---|---|
| [Overview](docs/index.md) | Package layout and three-layer summary |
| [Getting Started](docs/getting-started.md) | Installation from `mojo-forge`, five-minute tour, and local commands |
| [1. Queries & Binding](docs/tutorial/01-queries-and-binding.md) | LRU caching, named parameters, `SqlValue`, `Row`, and zero-copy spans |
| [2. Transactions & Savepoints](docs/tutorial/02-transactions-and-savepoints.md) | `with db.transaction() as tx:`, `TransactionMode`, and nested savepoints |
| [3. ORM & Query Builder](docs/tutorial/03-orm-and-query-builder.md) | Zero-boilerplate models, `Table[T]`, `Query[T]`, and custom `SqlCodec` |
| [4. Relations & Migrations](docs/tutorial/04-relations-and-migrations.md) | Foreign keys, N+1-free preloading, typed `inner_join[A, B]`, and `Migrator` |
| [5. Advanced SQLite](docs/tutorial/05-advanced-sqlite.md) | `DatabaseConfig.fast_wal()` / `fast_memory()`, RFC 3986 URIs, Online Backup, and scalar UDFs |
| [6. End-to-End Application](docs/tutorial/06-end-to-end-app.md) | Complete WAL project/task tracker tying every layer together |
| [Architecture](docs/architecture.md) | Three-layer design, `ArcPointer[_ConnState]`, and Excalidraw diagrams |
| [Performance](docs/performance.md) | Measured C `-O3` & Python `sqlite3` throughput tables and hot-path checklist |
| [Standards & RFC Compliance](docs/standards-and-compliance.md) | RFC 3986, RFC 3629, IEEE 754, SQL-92, SQL:1999 & SQLite C-API matrix |

## Examples

Run any of the 10 self-contained examples via `pixi run example-01` .. `pixi run example-10` (or `pixi run examples`):

- `01_hello_sqlite.mojo` — Opening a database, executing SQL, lazy `stmt.rows()`
- `02_prepared_statements.mojo` — Named parameters (`:name`), LRU cache stats
- `03_all_types.mojo` — All five SQLite storage classes + `match` on `SqlValue`
- `04_orm_basics.mojo` — Zero-boilerplate structs and `Table[T]`
- `05_orm_optional.mojo` — `Optional[T]` nullable columns and parameterized `Query[T]`
- `06_contacts_app.mojo` — Full CRUD contacts app with `insert_many`, `update_by_id`, `upsert`
- `07_transactions.mojo` — `TransactionMode.Immediate`, `with ... as tx:`, nested savepoints
- `08_query_builder_and_crud.mojo` — Custom `SqlCodec` (`Email`), indexes, chained queries
- `09_relations_and_migrations.mojo` — `ForeignKey` cascades, `preload_has_many`, `inner_join`, `Migrator`
- `10_udf_and_backup.mojo` — Custom Mojo scalar SQL UDFs and incremental Online Backup

## Development

```bash
pixi run precompile-check  # verify warning-free compilation with -Werror
pixi run tests             # run all 5 suites: db, orm, relations, RFC compliance & tutorial snippets (146 tests)
pixi run test-fuzz         # run 16,500 property-based fuzz trials (mozz)
pixi run examples          # run all 10 examples
pixi run bench             # run compiled throughput benchmarks
pixi run -e dev format     # format with mojo format
pixi run -e dev docs       # build + serve local mojodoc site
```

## License

[MIT](LICENSE)
