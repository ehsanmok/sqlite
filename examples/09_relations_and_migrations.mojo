"""Example 9 — Foreign keys, N+1-free preloading, typed joins, and ``Migrator``.

Demonstrates:
- Versioned transactional schema migrations with ``Migrator`` (up & rollback)
- ``ForeignKey`` with ``OnDelete.Cascade``
- ``belongs_to`` & ``has_many`` single-entity loaders
- N+1-free batch ``preload_has_many`` & ``preload_belongs_to``
- Typed ``inner_join[Post, Author]`` returning ``List[JoinedRow[Post, Author]]``
"""

from sqlite import (
    Database,
    DatabaseConfig,
    ForeignKey,
    Migrator,
    OnDelete,
    Table,
    TableOptions,
    belongs_to,
    has_many,
    inner_join,
    preload_belongs_to,
    preload_has_many,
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


def main() raises:
    var db = Database(":memory:", config=DatabaseConfig(foreign_keys=True))

    # 1. Run versioned transactional migrations.
    var migrator = Migrator(db)
    migrator.add(
        1,
        "create_authors",
        (
            'CREATE TABLE "authors" ("id" INTEGER PRIMARY KEY, "name" TEXT NOT'
            " NULL)"
        ),
        'DROP TABLE "authors"',
    )
    migrator.add(
        2,
        "create_posts",
        (
            'CREATE TABLE "posts" ("id" INTEGER PRIMARY KEY, "author_id"'
            ' INTEGER NOT NULL REFERENCES "authors"("id") ON DELETE CASCADE,'
            ' "title" TEXT NOT NULL)'
        ),
        'DROP TABLE "posts"',
    )
    var applied = migrator.migrate()
    print(
        "Applied",
        applied,
        "migrations (current version:",
        String(migrator.current_version()) + ")",
    )

    # 2. Seed relational data via Table[T].
    var authors = Table[Author](db, "authors", TableOptions(primary_key="id"))
    var posts = Table[Post](
        db,
        "posts",
        TableOptions(primary_key="id").with_foreign_key(
            ForeignKey("author_id", "authors", "id", OnDelete.Cascade)
        ),
    )

    _ = authors.insert(Author(1, "Ada"))
    _ = authors.insert(Author(2, "Grace"))

    var post_batch = List[Post]()
    post_batch.append(Post(10, 1, "Notes on the Analytical Engine"))
    post_batch.append(Post(11, 1, "Poetical Science"))
    post_batch.append(Post(20, 2, "FLOW-MATIC and Compilers"))
    _ = posts.insert_many(post_batch)

    # 3. N+1-free batch preload: 1 query loads all posts for all authors!
    var author_ids = List[Int]()
    author_ids.append(1)
    author_ids.append(2)
    var posts_by_author = preload_has_many[Post](
        db, "posts", author_ids, "author_id"
    )
    print("\nBatch-preloaded posts by author (single IN query):")
    for a in authors.select().order_by("id").all():
        var theirs = posts_by_author[a.id].copy()
        print(" •", a.name, "has", len(theirs), "post(s):")
        for p in theirs:
            print("    -", p.title)

    # 4. Typed INNER JOIN decoding both structs directly.
    var joined = inner_join[Post, Author](
        db,
        "posts",
        "authors",
        left_col="author_id",
        right_col="id",
        order_by='"a"."id" ASC',
    )
    print("\nTyped inner_join[Post, Author]:")
    for row in joined:
        print(" •", row.left.title, "by", row.right.name)

    # 5. Cascade delete: removing Ada automatically deletes her posts.
    _ = authors.delete_by_id(1)
    print(
        "\nAfter deleting Ada (ON DELETE CASCADE), remaining posts:",
        posts.count(),
    )
    print("Done.")
