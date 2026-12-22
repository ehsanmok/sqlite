---
title: Standards & RFC Compliance
section: Deep Dives
order: 3
summary: Verification matrix documenting sqlite v0.3.0 compliance with RFC 3986, RFC 3629, IEEE 754, ISO SQL-92, ISO SQL:1999, and SQLite C-API specifications.
---

# Standards and RFC compliance

`sqlite v0.3.0` is tested against the applicable IETF RFCs, ISO SQL standards, IEEE 754 floating-point rules, and SQLite C-API contracts. Every row in the matrix below runs in CI via `tests/test_standards_compliance.mojo` and `tests/test_fuzz.mojo`.

## Compliance matrix

| Standard or specification | Requirements verified | Implementation | Verified by |
|---|---|---|---|
| RFC 3986 (SQLite URI filenames) | `SQLITE_OPEN_URI` query params (`?mode=memory&cache=shared`, `?mode=ro`, `?immutable=1`), shared-cache visibility across connections, percent-encoded paths (`%20`) | `Database.open_uri()`, `SQLITE_OPEN_URI` in `sqlite/db.mojo` and `sqlite/error.mojo` | `test_rfc3986_uri_shared_memory_and_readonly` |
| RFC 3629 (UTF-8 and embedded NUL) | Lossless 1/2/3/4-byte UTF-8 sequences (ASCII, Latin, Cyrillic, CJK, astral emoji), BOM (`U+FEFF`), combining marks, and embedded `\0` bytes in `TEXT` across statements, `Row`, ORM, and UDFs | `sqlite3_column_text` followed by `sqlite3_column_bytes` (no `strlen`), exact `byte_length()` binds in `sqlite/ffi.mojo` | `test_rfc3629_utf8_and_embedded_nul`, `test_embedded_nul_text_roundtrip`, `test_fuzz_bind_text_roundtrip` |
| IEEE 754 binary64 and 64-bit integers | Signed `Int64` boundaries (`INT64_MIN`, `INT64_MAX`), `+Inf`, `-Inf`, subnormals (`5e-324`), and SQLite's `NaN` to `SQL NULL` conversion | `sqlite3_bind_int64`, `sqlite3_bind_double`, `sqlite3_column_int64`, `sqlite3_column_double` | `test_ieee754_and_int64_boundaries`, `test_all_numeric_widths_roundtrip`, `test_fuzz_bind_int_roundtrip` |
| SQLite storage-class contract | Empty `TEXT` (`""`) binds and returns as `'text'` (`length=0`), empty `BLOB` (`X''`) as `'blob'` (`length=0`), and `NULL` as `'null'` without silently degrading 0-length buffers into `SQL NULL` | Non-NULL pointer sentinel on 0-length `bind_text`, `bind_text_static`, `bind_blob`, `bind_blob_static`, `result_text`, `result_blob` in `sqlite/ffi.mojo` | `test_empty_text_blob_vs_null_contract` |
| ISO SQL-92 identifier quoting | Double-quoted identifiers with embedded `"` escaped as `""`; reserved keywords (`select`, `order`, `group`, `from`, `table`), spaces, and hyphens work as table and column names | `quote_ident` in `sqlite/orm/schema.mojo` and `_quote_ident` in `sqlite/tx.mojo` | `test_sql92_reserved_keywords_and_quoted_identifiers`, `test_fuzz_sql_injection_safety` |
| SQLite parameter binding spec | All 5 parameter forms (`?`, `?NNN`, `:AAA`, `@AAA`, `$AAA`), duplicate named parameters, unbound defaults to `NULL`, `param_count`/`param_name`/`param_index`, `SQLITE_MISUSE` on unreset bind, `SQLITE_RANGE` on out-of-range index, immediate rejection of empty or comment-only SQL | `Statement` in `sqlite/db.mojo` and null-handle guards in `prepare_v2`/`prepare_v3` in `sqlite/ffi.mojo` | `test_sqlite_parameter_syntax_and_empty_sql_guard`, `test_named_parameters_and_row_by_name` |
| SQLite extended result codes and `STRICT` tables | Primary and extended codes (`SQLITE_CONSTRAINT_PRIMARYKEY`, `UNIQUE`, `NOTNULL`, `CHECK`, `FOREIGNKEY`, and SQLite 3.37+ `STRICT` table `SQLITE_CONSTRAINT_DATATYPE` = `3091`) | `SqliteError`, `sqlite3_extended_errcode`, `TableOptions(strict=True)` | `test_extended_constraint_codes_and_strict_tables`, `test_sql_value_and_error_types` |
| ISO SQL:1999 savepoints and ACID transactions | `BEGIN DEFERRED`, `IMMEDIATE`, and `EXCLUSIVE`, arbitrary savepoint nesting, `ROLLBACK TO SAVEPOINT` followed by `RELEASE SAVEPOINT` cleanup, standalone savepoints, quoted savepoint names, RAII auto-rollback | `Transaction`, `TxControl[origin]`, `Savepoint`, `SavepointControl[origin]` in `sqlite/tx.mojo` | `test_iso_sql1999_savepoints_and_transaction_modes`, `test_nested_savepoints` |
| SQLite threading contract (`SQLITE_OPEN_NOMUTEX`) | Multi-thread mode: independent connections per thread accessing the same WAL database safely with no per-call mutex contention; `SQLITE_OPEN_FULLMUTEX` remains available opt-in | Default `SQLITE_OPEN_NOMUTEX` on non-`Copyable` `Database` | `test_online_backup_roundtrip_and_wal_concurrency` |
| SQLite Online Backup API spec | Non-fatal retry handling for transient `SQLITE_BUSY` and `SQLITE_LOCKED` in `sqlite3_backup_step`, `remaining()`/`page_count()`/`progress()`, `:memory:` and WAL disk round-trips, RAII `sqlite3_backup_finish` | `Backup` in `sqlite/backup.mojo` | `test_online_backup_roundtrip_and_wal_concurrency`, `test_online_backup_oneshot_and_incremental` |
| SQLite `create_function_v2` UDF spec | `SQLITE_UTF8 | SQLITE_DETERMINISTIC` registration (allowing expression indexes), variadic `n_args=-1`, all 5 `sqlite3_value` and `sqlite3_result` storage classes, Mojo `Error` forwarding to `sqlite3_result_error` | `UdfArgs`, `UdfResult`, `_scalar_trampoline` in `sqlite/udf.mojo` | `test_udf_all_types_deterministic_index_and_errors`, `test_custom_scalar_udfs` |

## Run the conformance suites locally

```bash
pixi run test-standards  # RFC 3986, RFC 3629, IEEE 754, SQL-92, SQL:1999 & SQLite C-API conformance
pixi run test-tutorial   # Executable verification of every tutorial chapter (Getting Started + 01..06)
pixi run test-fuzz       # 16,500 property-based fuzz trials via mozz
pixi run tests           # Full suite: db + orm + relations/migrations + standards + tutorial
```
