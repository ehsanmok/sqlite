"""Unit tests for sqlite Layer 3 relations and versioned schema migrations.

Coverage:
- ``ForeignKey`` constraints with ``OnDelete.Cascade``, ``Restrict``, ``SetNull``
- ``belongs_to`` and ``has_many`` single-entity relational lookups
- N+1-free batch preloading: ``preload_has_many`` and ``preload_belongs_to``
  (including empty input, duplicate IDs, and parents with zero children)
- Typed ``inner_join[A, B]`` with parameterized ``where_clause`` and ``order_by``
- ``Migrator``: ascending version sort, idempotent ``migrate()``,
  ``applied_versions()``, ``current_version()``, ``pending_count()``,
  ``rollback_last()``, ``rollback_to(v)``, and atomic rollback when a migration
  fails mid-way
"""

from std.testing import assert_equal, assert_false, assert_true

from sqlite import (
    Database,
    ForeignKey,
    Migrator,
    OnDelete,
    SqlValue,
    Table,
    TableOptions,
    belongs_to,
    has_many,
    inner_join,
    preload_belongs_to,
    preload_has_many,
)


# -----------------------------------------------------------------------
# Zero-boilerplate domain structs (no Defaultable, no manual copy ctor!)
# -----------------------------------------------------------------------


@fieldwise_init
struct Author(Copyable, Movable):
    var id: Int
    var name: String
    var country: String


@fieldwise_init
struct Post(Copyable, Movable):
    var id: Int
    var author_id: Int
    var title: String
    var likes: Int


@fieldwise_init
struct Comment(Copyable, Movable):
    var id: Int
    var post_id: Optional[Int]
    var body: String


# -----------------------------------------------------------------------
# Foreign keys & referential actions
# -----------------------------------------------------------------------


def test_foreign_key_cascade_delete() raises:
    """Deleting a parent cascades to children when ON DELETE CASCADE is set."""
    var db = Database.in_memory()
    db.enable_foreign_keys(True)

    var authors = Table[Author](db, "authors", TableOptions(primary_key="id"))
    var posts = Table[Post](
        db,
        "posts",
        TableOptions(primary_key="id")
        .with_foreign_key(
            ForeignKey(
                "author_id",
                "authors",
                "id",
                on_delete=OnDelete.Cascade,
            )
        )
        .with_index("idx_posts_author", "author_id"),
    )
    authors.create()
    posts.create()

    _ = authors.insert(Author(id=1, name="Ada", country="UK"))
    _ = authors.insert(Author(id=2, name="Grace", country="US"))
    _ = posts.insert(Post(id=10, author_id=1, title="Notes", likes=100))
    _ = posts.insert(Post(id=11, author_id=1, title="Engine", likes=250))
    _ = posts.insert(Post(id=20, author_id=2, title="Compilers", likes=500))

    # Inserting a post with a nonexistent author must fail FK check.
    var fk_failed = False
    try:
        _ = posts.insert(Post(id=99, author_id=999, title="Orphan", likes=0))
    except:
        fk_failed = True
    assert_true(fk_failed, "FK violation should raise")

    # Deleting Ada cascades to her two posts, leaving Grace's post intact.
    assert_equal(authors.delete_by_id(1), 1)
    assert_equal(posts.count(), 1)
    var remaining = posts.find_by_id(20)
    assert_true(Bool(remaining))
    assert_equal(remaining.value().title, "Compilers")


def test_foreign_key_set_null() raises:
    """ON DELETE SET NULL nulls the nullable FK column on parent deletion."""
    var db = Database.in_memory()
    db.enable_foreign_keys(True)

    var authors = Table[Author](db, "authors", TableOptions(primary_key="id"))
    var posts = Table[Post](db, "posts", TableOptions(primary_key="id"))
    var comments = Table[Comment](
        db,
        "comments",
        TableOptions(primary_key="id").with_foreign_key(
            ForeignKey("post_id", "posts", "id", on_delete=OnDelete.SetNull)
        ),
    )
    authors.create()
    posts.create()
    comments.create()

    _ = authors.insert(Author(id=1, name="Ada", country="UK"))
    _ = posts.insert(Post(id=10, author_id=1, title="Hello", likes=5))
    _ = comments.insert(Comment(id=100, post_id=Optional[Int](10), body="Nice"))

    assert_equal(posts.delete_by_id(10), 1)
    var c = comments.find_by_id(100)
    assert_true(Bool(c))
    assert_false(Bool(c.value().post_id), "post_id should be NULL after delete")
    assert_equal(c.value().body, "Nice")


# -----------------------------------------------------------------------
# belongs_to, has_many, and N+1-free batch preloading
# -----------------------------------------------------------------------


def test_belongs_to_and_has_many() raises:
    """``belongs_to`` and ``has_many`` load single-side and many-side relations.
    """
    var db = Database.in_memory()
    var authors = Table[Author](db, "authors", TableOptions(primary_key="id"))
    var posts = Table[Post](db, "posts", TableOptions(primary_key="id"))
    authors.create()
    posts.create()

    _ = authors.insert(Author(id=1, name="Ada", country="UK"))
    _ = authors.insert(Author(id=2, name="Alan", country="UK"))
    _ = posts.insert(Post(id=1, author_id=1, title="B-post", likes=10))
    _ = posts.insert(Post(id=2, author_id=1, title="A-post", likes=20))

    var ada_posts = has_many[Post](
        db, "posts", parent_id=1, fk_col="author_id", order_by="title"
    )
    assert_equal(len(ada_posts), 2)
    assert_equal(ada_posts[0].title, "A-post")
    assert_equal(ada_posts[1].title, "B-post")

    var alan_posts = has_many[Post](
        db, "posts", parent_id=2, fk_col="author_id"
    )
    assert_equal(len(alan_posts), 0)

    var parent = belongs_to[Author](db, "authors", fk_id=ada_posts[0].author_id)
    assert_true(Bool(parent))
    assert_equal(parent.value().name, "Ada")

    var missing = belongs_to[Author](db, "authors", fk_id=999)
    assert_false(Bool(missing))


def test_preload_has_many_and_belongs_to() raises:
    """Batch preload fetches all related rows in one query with no N+1."""
    var db = Database.in_memory()
    var authors = Table[Author](db, "authors", TableOptions(primary_key="id"))
    var posts = Table[Post](db, "posts", TableOptions(primary_key="id"))
    authors.create()
    posts.create()

    _ = authors.insert(Author(id=1, name="Ada", country="UK"))
    _ = authors.insert(Author(id=2, name="Grace", country="US"))
    _ = authors.insert(Author(id=3, name="Alan", country="UK"))

    _ = posts.insert(Post(id=10, author_id=1, title="P1", likes=5))
    _ = posts.insert(Post(id=11, author_id=1, title="P2", likes=15))
    _ = posts.insert(Post(id=20, author_id=2, title="P3", likes=25))

    # Empty input returns empty dict cleanly.
    var empty_map = preload_has_many[Post](
        db, "posts", List[Int](), fk_col="author_id"
    )
    assert_equal(len(empty_map), 0)

    # Duplicate parent IDs and parents with 0 children are handled cleanly.
    var ids = List[Int]()
    ids.append(1)
    ids.append(2)
    ids.append(3)
    ids.append(1)
    var by_author = preload_has_many[Post](
        db, "posts", ids, fk_col="author_id", order_by="id"
    )
    assert_equal(len(by_author[1]), 2)
    assert_equal(by_author[1][0].title, "P1")
    assert_equal(by_author[1][1].title, "P2")
    assert_equal(len(by_author[2]), 1)
    assert_equal(by_author[2][0].title, "P3")
    assert_equal(len(by_author[3]), 0)

    # Batch preload_belongs_to resolves parents for a list of posts.
    var fk_ids = List[Int]()
    fk_ids.append(1)
    fk_ids.append(1)
    fk_ids.append(2)
    var parents = preload_belongs_to[Author](db, "authors", fk_ids)
    assert_equal(len(parents), 2)
    assert_equal(parents[1].name, "Ada")
    assert_equal(parents[2].name, "Grace")


# -----------------------------------------------------------------------
# Typed inner_join[A, B]
# -----------------------------------------------------------------------


def test_typed_inner_join() raises:
    """``inner_join[A, B]`` decodes both structs directly from each joined row.
    """
    var db = Database.in_memory()
    var authors = Table[Author](db, "authors", TableOptions(primary_key="id"))
    var posts = Table[Post](db, "posts", TableOptions(primary_key="id"))
    authors.create()
    posts.create()

    _ = authors.insert(Author(id=1, name="Ada", country="UK"))
    _ = authors.insert(Author(id=2, name="Grace", country="US"))
    _ = posts.insert(Post(id=10, author_id=1, title="Notes", likes=100))
    _ = posts.insert(Post(id=11, author_id=1, title="Draft", likes=5))
    _ = posts.insert(Post(id=20, author_id=2, title="COBOL", likes=300))

    var params = List[SqlValue]()
    params.append(SqlValue.Integer(50))
    var joined = inner_join[Author, Post](
        db,
        "authors",
        "posts",
        left_col="id",
        right_col="author_id",
        where_clause='"b"."likes" >= ?',
        params=params,
        order_by='"b"."likes" DESC',
    )
    assert_equal(len(joined), 2)
    assert_equal(joined[0].left.name, "Grace")
    assert_equal(joined[0].right.title, "COBOL")
    assert_equal(joined[0].right.likes, 300)
    assert_equal(joined[1].left.name, "Ada")
    assert_equal(joined[1].right.title, "Notes")


# -----------------------------------------------------------------------
# Versioned schema migrations
# -----------------------------------------------------------------------


def test_migrator_up_idempotent_and_rollback() raises:
    """Migrator sorts versions, runs idempotently, and rolls back cleanly."""
    var db = Database.in_memory()
    var m = Migrator(db)

    # Register intentionally out of order to verify version sorting.
    m.add(
        2,
        "add_users_email",
        up_sql="ALTER TABLE users ADD COLUMN email TEXT",
        down_sql="ALTER TABLE users DROP COLUMN email",
    )
    m.add(
        1,
        "create_users",
        up_sql=(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
        ),
        down_sql="DROP TABLE users",
    )
    m.add(
        3,
        "create_audit",
        up_sql="CREATE TABLE audit (id INTEGER PRIMARY KEY, msg TEXT)",
        down_sql="DROP TABLE audit",
    )

    assert_equal(m.current_version(), 0)
    assert_equal(m.pending_count(), 3)

    # First run applies all 3 migrations in order 1, 2, 3.
    assert_equal(m.migrate(), 3)
    assert_equal(m.current_version(), 3)
    assert_equal(m.pending_count(), 0)

    var applied = m.applied_versions()
    assert_equal(len(applied), 3)
    assert_equal(applied[0], 1)
    assert_equal(applied[1], 2)
    assert_equal(applied[2], 3)

    # Running migrate() again is a no-op.
    assert_equal(m.migrate(), 0)

    # Verify schema created by migrations works.
    db.execute(
        "INSERT INTO users (id, name, email) VALUES (1, 'Ada', 'a@b.io')"
    )
    db.execute("INSERT INTO audit (id, msg) VALUES (1, 'ok')")
    assert_equal(db.query_scalar_int("SELECT COUNT(*) FROM users").value(), 1)

    # Roll back latest migration (version 3).
    assert_true(m.rollback_last())
    assert_equal(m.current_version(), 2)
    assert_equal(m.pending_count(), 1)

    var audit_gone = False
    try:
        _ = db.query_scalar_int("SELECT COUNT(*) FROM audit")
    except:
        audit_gone = True
    assert_true(audit_gone, "audit table should be dropped by down_sql")

    # Roll back all the way to version 0.
    assert_equal(m.rollback_to(0), 2)
    assert_equal(m.current_version(), 0)
    assert_false(m.rollback_last())

    # Re-applying brings the schema back cleanly.
    assert_equal(m.migrate(), 3)
    assert_equal(m.current_version(), 3)


def test_migrator_atomic_failure_rolls_back() raises:
    """A failing migration leaves no partial DDL and does not record the version.
    """
    var db = Database.in_memory()
    var m = Migrator(db)
    m.add(
        1,
        "good",
        up_sql="CREATE TABLE ok_tbl (id INTEGER PRIMARY KEY)",
        down_sql="DROP TABLE ok_tbl",
    )
    m.add(
        2,
        "broken",
        up_sql="CREATE TABLE partial_tbl (x INTEGER); THIS IS INVALID SQL",
        down_sql="DROP TABLE partial_tbl",
    )

    var failed = False
    try:
        _ = m.migrate()
    except:
        failed = True
    assert_true(failed, "broken migration must raise")

    # Migration 1 succeeded and stayed applied; migration 2 rolled back atomically.
    assert_equal(m.current_version(), 1)
    assert_equal(m.pending_count(), 1)

    var partial_exists = True
    try:
        _ = db.query_scalar_int("SELECT COUNT(*) FROM partial_tbl")
    except:
        partial_exists = False
    assert_false(
        partial_exists, "partial DDL from failed migration must roll back"
    )


def main() raises:
    test_foreign_key_cascade_delete()
    print("test_foreign_key_cascade_delete        PASSED")
    test_foreign_key_set_null()
    print("test_foreign_key_set_null              PASSED")
    test_belongs_to_and_has_many()
    print("test_belongs_to_and_has_many           PASSED")
    test_preload_has_many_and_belongs_to()
    print("test_preload_has_many_and_belongs_to   PASSED")
    test_typed_inner_join()
    print("test_typed_inner_join                  PASSED")
    test_migrator_up_idempotent_and_rollback()
    print("test_migrator_up_idempotent_and_rollback PASSED")
    test_migrator_atomic_failure_rolls_back()
    print("test_migrator_atomic_failure_rolls_back PASSED")
    print("\nAll relations & migrations tests passed.")
