---
title: "4. Relations & Migrations"
section: Tutorial
order: 4
summary: Foreign keys with ON DELETE actions, belongs_to/has_many, N+1-free batch preloading, typed inner_join[A, B], and versioned transactional migrations.
---

# 4. Relations and migrations

Real applications rarely have a single table. `sqlite.orm` models relational integrity directly in SQLite (with real `FOREIGN KEY` constraints) and gives you fast, type-safe ways to load associated records without N+1 queries and evolve schemas safely over time.

![Batch preloading and typed INNER JOIN](../diagrams/orm-relations-preload.excalidraw.svg)

## Foreign keys and `OnDelete` actions

Always enable foreign key enforcement on the connection — either via `DatabaseConfig(foreign_keys=True)` / `DatabaseConfig.fast_wal()` or `db.enable_foreign_keys()`. Then declare `ForeignKey` constraints on `TableOptions`:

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

All five SQLite `ON DELETE` referential actions are represented as the `OnDelete` enum:

| Variant | SQL clause | Behavior when parent row is deleted |
|---|---|---|
| `OnDelete.NoAction` | `ON DELETE NO ACTION` | Reject delete if any child still references the parent |
| `OnDelete.Restrict` | `ON DELETE RESTRICT` | Immediately forbid deletion while children exist |
| `OnDelete.Cascade` | `ON DELETE CASCADE` | Automatically delete all referencing child rows |
| `OnDelete.SetNull` | `ON DELETE SET NULL` | Set the child's nullable FK column to `NULL` |
| `OnDelete.SetDefault` | `ON DELETE SET DEFAULT` | Reset the child's FK column to its default value |

Violating a foreign-key constraint raises `SqliteError` with `extended_code == SQLITE_CONSTRAINT_FOREIGNKEY` (`787`).

## Single-entity loaders: `belongs_to` & `has_many`

When you already have a single parent or child in hand:

```mojo
from sqlite import belongs_to, has_many

var author = belongs_to[Author](db, "authors", post.author_id)  # Optional[Author]
var their_posts = has_many[Post](db, "posts", author_id=1, fk_col="author_id")
```

## Eliminating N+1 queries with batch preloading

Loading children inside a loop over `N` parents issues `N` separate queries. Instead, pass all parent IDs once to `preload_has_many` or `preload_belongs_to`, which executes a single parameterized `IN (?, ?, ...)` query and groups the decoded structs into a `Dict`:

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

> Always index foreign-key columns (e.g. `posts.create_index("idx_posts_author_id", "author_id")`) so `IN (...)` preload queries perform fast B-tree index probes instead of table scans.

## Typed two-struct joins: `inner_join[A, B]`

When you want both sides of a relationship in a single SQL `INNER JOIN` scan, `inner_join[A, B]` projects all fields of `A` followed by all fields of `B` and decodes each row directly into `JoinedRow[A, B]` (`pair.left: A`, `pair.right: B`) with zero intermediate `Row` allocation:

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

> Inside `where_clause` and `order_by` of `inner_join`, the left table is aliased as `"a"` and the right table as `"b"`.

## Versioned transactional migrations with `Migrator`

`Migrator` tracks applied versions in `_sqlite_migrations` (configurable via `meta_table`), executes each migration inside its own atomic transaction (so a failing DDL statement rolls back cleanly without recording a partial version), and supports deterministic rollbacks:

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

**Next:** [5. Advanced SQLite](05-advanced-sqlite.md)
