---
title: "4. Relations & Migrations"
section: Tutorial
order: 4
summary: Foreign keys with ON DELETE actions, belongs_to/has_many, N+1-free batch preloading, typed inner_join[A, B], and versioned transactional migrations.
---

# 4. Relations and migrations

`sqlite.orm` enforces relational integrity through SQLite `FOREIGN KEY` constraints, loads related structs in batches to avoid N+1 loops, joins two structs into typed pairs, and evolves schemas through transactional versioned migrations.

![Batch preloading and typed INNER JOIN](../diagrams/orm-relations-preload.excalidraw.svg)

## Foreign keys and `OnDelete` actions

SQLite disables foreign key enforcement by default on each connection. Enable it via `DatabaseConfig(foreign_keys=True)`, `DatabaseConfig.fast_wal()`, or `db.enable_foreign_keys()`, then attach `ForeignKey` definitions to `TableOptions`:

```mojo
from sqlite import (
    Database,
    DatabaseConfig,
    ForeignKey,
    OnDelete,
    Table,
    TableOptions,
)

@fieldwise_init
struct Author(Copyable, Movable):
    var id: Int
    var name: String

@fieldwise_init
struct Post(Copyable, Movable):
    var id: Int
    var author_id: Int
    var title: String

var db = Database(":memory:", config=DatabaseConfig(foreign_keys=True))
var authors = Table[Author](db, "authors", TableOptions(primary_key="id"))
var posts = Table[Post](
    db,
    "posts",
    TableOptions(primary_key="id").with_foreign_key(
        ForeignKey("author_id", "authors", "id", OnDelete.Cascade)
    ),
)
authors.create()
posts.create()
posts.create_index("idx_posts_author_id", "author_id")
```

All five SQLite `ON DELETE` actions map to the `OnDelete` enum:

| Variant | SQL clause | Behavior when parent row is deleted |
|---|---|---|
| `OnDelete.NoAction` | `ON DELETE NO ACTION` | Reject delete if any child still references the parent |
| `OnDelete.Restrict` | `ON DELETE RESTRICT` | Immediately forbid deletion while children exist |
| `OnDelete.Cascade` | `ON DELETE CASCADE` | Delete all referencing child rows |
| `OnDelete.SetNull` | `ON DELETE SET NULL` | Set the child's nullable FK column to `NULL` |
| `OnDelete.SetDefault` | `ON DELETE SET DEFAULT` | Reset the child's FK column to its default value |

Violating a foreign-key constraint raises `SqliteError` with `extended_code == SQLITE_CONSTRAINT_FOREIGNKEY` (`787`).

## Single-entity loaders: `belongs_to` and `has_many`

When you already have one parent or child record:

```mojo
from sqlite import belongs_to, has_many

var author = belongs_to[Author](db, "authors", post.author_id)  # Optional[Author]
var their_posts = has_many[Post](db, "posts", author_id=1, fk_col="author_id")
```

## Batch preloading without N+1 queries

Loading children inside a loop over `N` parents runs `N` separate queries. Passing all parent IDs at once to `preload_has_many` or `preload_belongs_to` executes one parameterized `IN (?, ?, ...)` query and groups the decoded structs into a `Dict`:

```mojo
from sqlite import preload_belongs_to, preload_has_many

var author_ids = List[Int]()
author_ids.append(1)
author_ids.append(2)

# 1 SQL query loads all posts for all requested authors!
var posts_by_author = preload_has_many[Post](
    db, "posts", author_ids, fk_col="author_id", order_by='"id" ASC'
)

for aid in author_ids:
    ref author_posts = posts_by_author[aid]
    print("Author", aid, "has", len(author_posts), "posts")

# Reverse direction: batch-load unique parents for a list of child foreign keys
var parents_by_id = preload_belongs_to[Author](db, "authors", fk_ids)
```

> Index foreign-key columns (such as `posts.create_index("idx_posts_author_id", "author_id")`) so `IN (...)` preload queries do B-tree index lookups instead of scanning the table.

## Typed two-struct joins: `inner_join[A, B]`

`inner_join[A, B]` projects every field of `A` followed by every field of `B` in a single `INNER JOIN` scan and decodes each row into `JoinedRow[A, B]` (`pair.left: A`, `pair.right: B`) without allocating an intermediate `Row`:

```mojo
from sqlite import inner_join

var pairs = inner_join[Post, Author](
    db,
    "posts",
    "authors",
    left_col="author_id",
    right_col="id",
    order_by='"a"."id" ASC',
)
for pair in pairs:
    print(pair.left.title, "by", pair.right.name)
```

> Inside `where_clause` and `order_by` of `inner_join`, the left table alias is `"a"` and the right table alias is `"b"`.

## Versioned transactional migrations with `Migrator`

`Migrator` records applied versions in `_sqlite_migrations` (configurable via `meta_table`). Each migration runs in its own atomic transaction, so a failing DDL statement rolls back without recording a partial version:

```mojo
from sqlite import Migrator

var migrator = Migrator(db)
migrator.add(
    1,
    "create_authors",
    'CREATE TABLE "authors" ("id" INTEGER PRIMARY KEY, "name" TEXT NOT NULL)',
    'DROP TABLE "authors"',
)
migrator.add(
    2,
    "add_authors_bio",
    'ALTER TABLE "authors" ADD COLUMN "bio" TEXT',
    'ALTER TABLE "authors" DROP COLUMN "bio"',
)

print("Pending:", migrator.pending_count())
var applied = migrator.migrate()        # idempotent: only runs pending versions
print("Current schema version:", migrator.current_version())

_ = migrator.rollback_last()            # rolls back version 2 atomically (returns Bool)
_ = migrator.rollback_to(0)             # rolls back all remaining versions > 0 (returns Int)
```

Next: [5. Advanced SQLite](05-advanced-sqlite.md)
