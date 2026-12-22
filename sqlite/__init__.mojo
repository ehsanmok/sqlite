"""High-performance SQLite bindings and relational ORM for Mojo.

``sqlite`` v0.3.0 provides three cleanly separated layers over ``libsqlite3``
with **zero external Mojo dependencies**:

- **Layer 1, Zero-Copy FFI** (``sqlite.ffi``, ``sqlite.error``): runtime-loaded
  ``libsqlite3`` symbol table cached once per process, zero-copy ``StringSpan``
  / ``Span[UInt8]`` bindings, ``SQLITE_STATIC`` fast paths, O(1)
  ``column_bytes`` text decoding, and structured ``SqliteError`` codes.
- **Layer 2, Safe Core API** (``sqlite.db``, ``sqlite.tx``, ``sqlite.value``,
  ``sqlite.cache``, ``sqlite.backup``, ``sqlite.udf``): ``Database`` with an
  integrated re-entrant LRU statement cache, ``DatabaseConfig`` WAL presets,
  native ``union SqlValue``, ``Statement`` with named parameters and lazy
  ``rows()`` iteration, origin-bound ``with db.transaction() as tx:`` +
  nested ``Savepoint``s, online ``Backup``, and custom scalar SQL UDFs.
- **Layer 3, Relational ORM** (``sqlite.orm``): zero-boilerplate compile-time
  reflection via Mojo 1.3 ``reflect[T]`` + ``__extension`` (``Table[T]``,
  fluent parameterized ``Query[T]``, ``insert_many``, ``upsert``, ``SqlCodec``
  custom types, N+1-free ``preload_has_many`` / ``preload_belongs_to`` /
  ``inner_join``, and transactional versioned ``Migrator``).

## Quick Start

```mojo
from sqlite import Database, Table, TableOptions

@fieldwise_init
struct User(Copyable, Movable):
    var id: Int
    var name: String
    var age: Int

def main() raises:
    var db = Database.in_memory()
    var users = Table[User](db, "users", TableOptions(primary_key="id"))
    users.create()

    with db.transaction():
        _ = users.insert(User(id=1, name="Alice", age=30))
        _ = users.insert(User(id=2, name="Bob", age=25))

    var adults = users.select().where_gte("age", 28).order_by("name").all()
    for i in range(len(adults)):
        print(adults[i].name, adults[i].age)
```
"""

from .backup import Backup
from .cache import StatementCache
from .db import Database, DatabaseConfig, Row, RowIter, Statement
from .error import (
    ColumnType,
    SqliteError,
    SQLITE_OK,
    SQLITE_ERROR,
    SQLITE_BUSY,
    SQLITE_BUSY_RECOVERY,
    SQLITE_BUSY_SNAPSHOT,
    SQLITE_LOCKED,
    SQLITE_READONLY,
    SQLITE_IOERR,
    SQLITE_CORRUPT,
    SQLITE_FULL,
    SQLITE_CANTOPEN,
    SQLITE_CONSTRAINT,
    SQLITE_CONSTRAINT_CHECK,
    SQLITE_CONSTRAINT_DATATYPE,
    SQLITE_CONSTRAINT_FOREIGNKEY,
    SQLITE_CONSTRAINT_NOTNULL,
    SQLITE_CONSTRAINT_PRIMARYKEY,
    SQLITE_CONSTRAINT_ROWID,
    SQLITE_CONSTRAINT_TRIGGER,
    SQLITE_CONSTRAINT_UNIQUE,
    SQLITE_MISMATCH,
    SQLITE_MISUSE,
    SQLITE_RANGE,
    SQLITE_ROW,
    SQLITE_DONE,
    SQLITE_OPEN_READONLY,
    SQLITE_OPEN_READWRITE,
    SQLITE_OPEN_CREATE,
    SQLITE_OPEN_URI,
    SQLITE_OPEN_MEMORY,
    SQLITE_OPEN_NOMUTEX,
    SQLITE_OPEN_FULLMUTEX,
    SQLITE_OPEN_SHAREDCACHE,
    SQLITE_OPEN_PRIVATECACHE,
    SQLITE_OPEN_NOFOLLOW,
    SQLITE_PREPARE_PERSISTENT,
    SQLITE_INTEGER,
    SQLITE_FLOAT,
    SQLITE_TEXT,
    SQLITE_BLOB,
    SQLITE_NULL,
)
from .orm import (
    ForeignKey,
    IndexDef,
    JoinedRow,
    Migration,
    Migrator,
    ModelIter,
    OnDelete,
    Query,
    SqlCodec,
    Table,
    TableOptions,
    belongs_to,
    create_table,
    has_many,
    inner_join,
    insert,
    insert_many,
    preload_belongs_to,
    preload_has_many,
    query,
    table,
)
from .tx import (
    Savepoint,
    SavepointControl,
    Transaction,
    TransactionMode,
    TxControl,
)
from .udf import ScalarUdfFn, UdfArgs, UdfResult
from .value import SqlValue
