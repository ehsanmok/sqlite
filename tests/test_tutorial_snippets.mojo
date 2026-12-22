"""Executable verification of every tutorial chapter in ``docs/tutorial/``.

Guarantees that every snippet and end-to-end workflow documented in:
- Getting Started (``docs/getting-started.md``)
- Tutorial 1: Queries & Binding (``docs/tutorial/01-queries-and-binding.md``)
- Tutorial 2: Transactions & Savepoints (``docs/tutorial/02-transactions-and-savepoints.md``)
- Tutorial 3: ORM & Query Builder (``docs/tutorial/03-orm-and-query-builder.md``)
- Tutorial 4: Relations & Migrations (``docs/tutorial/04-relations-and-migrations.md``)
- Tutorial 5: Advanced SQLite (``docs/tutorial/05-advanced-sqlite.md``)
- Tutorial 6: End-to-End Application (``docs/tutorial/06-end-to-end-app.md``)

actually compiles with Mojo 1.3.0 and passes runtime assertions.
"""

from std.tempfile import mkdtemp
from std.testing import assert_equal, assert_false, assert_true
from sqlite import (
    ColumnType,
    Database,
    DatabaseConfig,
    ForeignKey,
    Migrator,
    OnDelete,
    SqlCodec,
    SqlValue,
    Statement,
    Table,
    TableOptions,
    TransactionMode,
    UdfArgs,
    UdfResult,
    belongs_to,
    has_many,
    inner_join,
    preload_belongs_to,
    preload_has_many,
)


# -- Models used across tutorial chapters --------------------------------


@fieldwise_init
struct TutUser(Copyable, Movable):
    var id: Int
    var name: String
    var email: String
    var active: Bool


@fieldwise_init
struct Email(Copyable, Equatable, Movable, SqlCodec):
    var address: String

    @staticmethod
    def sql_column_type() -> StaticString:
        return "TEXT"

    def bind_sql(self, stmt: Statement, idx: Int) raises:
        stmt.bind_text(idx, self.address)

    @staticmethod
    def decode_sql(stmt: Statement, col: Int) raises -> Self:
        var raw = stmt.column_text(col)
        if "@" not in raw:
            raise Error("invalid email stored in DB: " + raw)
        return Self(address=raw)


@fieldwise_init
struct Product(Copyable, Movable):
    var id: Int
    var sku: String
    var price: Float64
    var in_stock: Bool
    var description: Optional[String]


@fieldwise_init
struct Member(Copyable, Movable):
    var id: Int
    var email: Email
    var backup_email: Optional[Email]


@fieldwise_init
struct Author(Copyable, Movable):
    var id: Int
    var name: String


@fieldwise_init
struct Post(Copyable, Movable):
    var id: Int
    var author_id: Int
    var title: String


@fieldwise_init
struct Project(Copyable, Movable):
    var id: Int
    var name: String
    var owner_email: Email


@fieldwise_init
struct Task(Copyable, Movable):
    var id: Int
    var project_id: Int
    var title: String
    var priority: Int
    var done: Bool
    var note: Optional[String]


def _format_value(val: SqlValue) -> String:
    match val:
        case SqlValue.Null():
            return "NULL"
        case SqlValue.Integer(v):
            return "INT:" + String(v)
        case SqlValue.Real(v):
            return "REAL:" + String(v)
        case SqlValue.Text(s):
            return "TEXT:" + s
        case SqlValue.Blob(b):
            return "BLOB(" + String(len(b)) + "B)"


def _slugify(args: UdfArgs, result: UdfResult) raises:
    if args.is_null(0):
        result.set_null()
        return
    var text = args.text_arg(0).lower()
    var out = String()
    for ch in text.codepoints():
        var c = String(ch)
        out += "-" if c == " " else c
    result.set_text(out)


def _priority_label(args: UdfArgs, result: UdfResult) raises:
    if args.is_null(0):
        result.set_text("none")
        return
    var p = args.int_arg(0)
    if p >= 3:
        result.set_text("critical")
    elif p == 2:
        result.set_text("high")
    else:
        result.set_text("normal")


# -- Chapter verifiers ---------------------------------------------------


def test_getting_started_snippets() raises:
    var db = Database.in_memory()
    db.execute("CREATE TABLE greetings (id INTEGER PRIMARY KEY, msg TEXT)")

    var ins = db.prepare_cached(
        "INSERT INTO greetings (id, msg) VALUES (:id, :msg)"
    )
    ins.bind_named_int(":id", 1)
    ins.bind_named_text(":msg", "Hello from Mojo 1.3!")
    assert_equal(ins.exec(), 1)

    var q = db.prepare_cached("SELECT id, msg FROM greetings ORDER BY id")
    var seen = 0
    for row in q.rows():
        assert_equal(row.int_by_name("id"), 1)
        assert_equal(row.text_by_name("msg"), "Hello from Mojo 1.3!")
        seen += 1
    assert_equal(seen, 1)

    var users = Table[TutUser](
        db, "users", TableOptions(primary_key="id").with_unique("email")
    )
    users.create()
    var batch = List[TutUser]()
    batch.append(TutUser(1, "Ada", "ada@example.com", True))
    batch.append(TutUser(2, "Grace", "grace@example.com", True))
    batch.append(TutUser(3, "Alan", "alan@example.com", False))
    assert_equal(users.insert_many(batch), 3)

    var active = users.select().where_eq("active", True).order_by("name").all()
    assert_equal(len(active), 2)
    assert_equal(active[0].name, "Ada")
    assert_equal(active[1].name, "Grace")


def test_tutorial_01_queries_and_binding() raises:
    var db = Database.in_memory()
    db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, price REAL)"
    )

    var ins = db.prepare_cached(
        "INSERT INTO items (id, name, price) VALUES (:id, @name, $price)"
    )
    ins.bind_named_int(":id", 1)
    ins.bind_named_text("@name", "Widget")
    ins.bind_named_float("$price", 19.99)
    assert_equal(ins.exec(), 1)

    ins.reset()
    ins.bind_named_int(":id", 2)
    ins.bind_named_text("@name", "Gadget")
    ins.bind_named_float("$price", 49.50)
    assert_equal(ins.exec(), 1)

    var params = List[SqlValue]()
    params.append(SqlValue.Integer(1))
    assert_equal(db.query_scalar_int("SELECT COUNT(*) FROM items").value(), 2)
    assert_equal(
        db.query_scalar_float(
            "SELECT price FROM items WHERE id = ?", params
        ).value(),
        19.99,
    )
    var one = db.query_one("SELECT id, name FROM items WHERE id = ?", params)
    assert_equal(one.value().text_by_name("name"), "Widget")
    assert_equal(len(db.query_all("SELECT id, name FROM items")), 2)

    # Zero-copy span scan
    var q = db.prepare_cached("SELECT id, name FROM items ORDER BY id")
    var total_bytes = 0
    while q.step_row():
        total_bytes += len(q.column_text_span(1))
    assert_equal(total_bytes, 12)  # "Widget" (6) + "Gadget" (6)

    # SqlValue match
    assert_equal(_format_value(SqlValue.Null()), "NULL")
    assert_equal(_format_value(SqlValue.Integer(7)), "INT:7")
    assert_equal(_format_value(SqlValue.Text("hi")), "TEXT:hi")


def test_tutorial_02_transactions_and_savepoints() raises:
    var db = Database.in_memory()
    db.execute(
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER)"
    )
    db.execute("INSERT INTO accounts VALUES (1, 100), (2, 50)")

    with db.transaction(TransactionMode.Immediate):
        var debit = List[SqlValue]()
        debit.append(SqlValue.Integer(30))
        debit.append(SqlValue.Integer(1))
        _ = db.execute_params(
            "UPDATE accounts SET balance = balance - ? WHERE id = ?", debit
        )
        var credit = List[SqlValue]()
        credit.append(SqlValue.Integer(30))
        credit.append(SqlValue.Integer(2))
        _ = db.execute_params(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?", credit
        )

    assert_equal(
        db.query_scalar_int(
            "SELECT balance FROM accounts WHERE id = 1"
        ).value(),
        70,
    )
    assert_equal(
        db.query_scalar_int(
            "SELECT balance FROM accounts WHERE id = 2"
        ).value(),
        80,
    )

    # Conditional rollback + nested savepoints
    with db.transaction() as tx:
        db.execute("UPDATE accounts SET balance = 999 WHERE id = 1")
        tx.rollback()
    assert_equal(
        db.query_scalar_int(
            "SELECT balance FROM accounts WHERE id = 1"
        ).value(),
        70,
    )

    with db.transaction() as tx:
        db.execute("UPDATE accounts SET balance = 75 WHERE id = 1")
        try:
            with tx.savepoint("coupon"):
                db.execute("UPDATE accounts SET balance = 0 WHERE id = 1")
                raise Error("expired")
        except:
            pass
        with tx.savepoint("loyalty") as sp:
            db.execute("UPDATE accounts SET balance = 1000 WHERE id = 2")
            sp.rollback()

    assert_equal(
        db.query_scalar_int(
            "SELECT balance FROM accounts WHERE id = 1"
        ).value(),
        75,
    )
    assert_equal(
        db.query_scalar_int(
            "SELECT balance FROM accounts WHERE id = 2"
        ).value(),
        80,
    )


def test_tutorial_03_orm_and_query_builder() raises:
    var db = Database.in_memory()
    var products = Table[Product](
        db, "products", TableOptions(primary_key="id").with_unique("sku")
    )
    products.create()
    products.create_index("idx_products_price", "price")

    _ = products.insert(
        Product(1, "WDG-1", 19.99, True, Optional[String]("Flagship widget"))
    )
    var batch = List[Product]()
    batch.append(Product(2, "GDG-2", 49.50, True, None))
    batch.append(
        Product(3, "CAB-3", 9.99, False, Optional[String]("USB-C cable"))
    )
    assert_equal(products.insert_many(batch), 2)

    _ = products.update_by_id(
        2, Product(2, "GDG-2", 44.00, True, Optional[String]("On sale"))
    )
    _ = products.upsert(
        Product(1, "WDG-1", 17.99, True, Optional[String]("Updated"))
    )
    assert_equal(products.delete_by_id(3), 1)

    var ids = List[Int]()
    ids.append(1)
    ids.append(2)
    assert_equal(len(products.find_many_by_ids(ids)), 2)

    var results = (
        products.select()
        .where_eq("in_stock", True)
        .where_gte("price", 10.0)
        .where_lte("price", 50.0)
        .where_is_not_null("description")
        .where_in("id", ids)
        .order_by("price", desc=True)
        .limit(10)
        .offset(0)
        .all(capacity_hint=10)
    )
    assert_equal(len(results), 2)
    assert_equal(results[0].sku, "GDG-2")

    # Zero-List streaming via .iter()
    var total_price = 0.0
    for p in products.iter():
        total_price += p.price
    assert_true(total_price > 61.0 and total_price < 62.5)

    # Custom SqlCodec + Optional[Email]
    var members = Table[Member](db, "members", TableOptions(primary_key="id"))
    members.create()
    _ = members.insert(
        Member(1, Email("ada@example.com"), Optional[Email](Email("a@b.io")))
    )
    _ = members.insert(Member(2, Email("grace@navy.mil"), None))
    assert_true(
        members.find_by_id(1).value().backup_email.value() == Email("a@b.io")
    )
    assert_false(Bool(members.find_by_id(2).value().backup_email))


def test_tutorial_04_relations_and_migrations() raises:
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

    _ = authors.insert(Author(1, "Ada"))
    _ = authors.insert(Author(2, "Grace"))
    _ = posts.insert(Post(10, 1, "Analytical Engine"))
    _ = posts.insert(Post(11, 1, "Notes on G"))
    _ = posts.insert(Post(12, 2, "Compilers"))

    assert_equal(belongs_to[Author](db, "authors", 1).value().name, "Ada")
    assert_equal(len(has_many[Post](db, "posts", 1, "author_id")), 2)

    var aids = List[Int]()
    aids.append(1)
    aids.append(2)
    var grouped = preload_has_many[Post](
        db, "posts", aids, fk_col="author_id", order_by='"id" ASC'
    )
    assert_equal(len(grouped[1]), 2)
    assert_equal(len(grouped[2]), 1)

    var parents = preload_belongs_to[Author](db, "authors", aids)
    assert_equal(parents[2].name, "Grace")

    var joined = inner_join[Post, Author](
        db, "posts", "authors", left_col="author_id", right_col="id"
    )
    assert_equal(len(joined), 3)

    # Cascade delete removes Ada's posts automatically
    _ = authors.delete_by_id(1)
    assert_equal(posts.count(), 1)

    # Migrator
    var mdb = Database.in_memory()
    var migrator = Migrator(mdb)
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
        "add_authors_bio",
        'ALTER TABLE "authors" ADD COLUMN "bio" TEXT',
        'ALTER TABLE "authors" DROP COLUMN "bio"',
    )
    assert_equal(migrator.migrate(), 2)
    assert_equal(migrator.current_version(), 2)
    assert_equal(migrator.migrate(), 0)  # idempotent
    assert_true(migrator.rollback_last())
    assert_equal(migrator.current_version(), 1)
    assert_equal(migrator.rollback_to(0), 1)
    assert_equal(migrator.current_version(), 0)


def test_tutorial_05_advanced_sqlite() raises:
    var tmpdir = mkdtemp()
    var path = tmpdir + "/adv.db"
    var snap_path = tmpdir + "/snap.db"

    var db = Database(path, config=DatabaseConfig.fast_wal())
    db.register_scalar_fn[_slugify]("slugify", n_args=1)
    assert_equal(
        db.query_scalar_text("SELECT slugify('Fast Mojo SQLite')").value(),
        "fast-mojo-sqlite",
    )

    db.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
    db.execute("INSERT INTO notes VALUES (1, 'hello')")

    var snap = Database(snap_path, config=DatabaseConfig.fast_wal())
    db.backup_to(snap)
    assert_equal(
        snap.query_scalar_text("SELECT body FROM notes WHERE id = 1").value(),
        "hello",
    )

    var ro = Database.open_readonly(snap_path)
    assert_equal(ro.query_scalar_int("SELECT COUNT(*) FROM notes").value(), 1)


def test_tutorial_06_end_to_end_tracker_app() raises:
    var tmpdir = mkdtemp()
    var app_path = tmpdir + "/tracker.db"
    var backup_path = tmpdir + "/tracker_backup.db"

    # 1. Production WAL DB + Migrator
    var db = Database(app_path, config=DatabaseConfig.fast_wal())
    var migrator = Migrator(db)
    migrator.add(
        1,
        "create_projects_and_tasks",
        (
            'CREATE TABLE "projects" ("id" INTEGER PRIMARY KEY, "name" TEXT NOT'
            ' NULL UNIQUE, "owner_email" TEXT NOT NULL);CREATE TABLE "tasks"'
            ' ("id" INTEGER PRIMARY KEY, "project_id" INTEGER NOT NULL'
            ' REFERENCES "projects"("id") ON DELETE CASCADE, "title" TEXT NOT'
            ' NULL, "priority" INTEGER NOT NULL, "done" INTEGER NOT NULL,'
            ' "note" TEXT);CREATE INDEX "idx_tasks_project" ON "tasks"'
            ' ("project_id");'
        ),
        'DROP TABLE "tasks"; DROP TABLE "projects";',
    )
    assert_equal(migrator.migrate(), 1)

    # 2. Register domain scalar UDF
    db.register_scalar_fn[_priority_label]("priority_label", n_args=1)

    # 3. Typed Table[T] repositories with custom SqlCodec (Email)
    var projects = Table[Project](
        db, "projects", TableOptions(primary_key="id").with_unique("name")
    )
    var tasks = Table[Task](db, "tasks", TableOptions(primary_key="id"))

    with db.transaction(TransactionMode.Immediate) as tx:
        _ = projects.insert(Project(1, "Core Engine", Email("ada@core.dev")))
        _ = projects.insert(Project(2, "Docs Portal", Email("grace@docs.dev")))

        var seed = List[Task]()
        seed.append(Task(1, 1, "Zero-copy spans", 3, True, None))
        seed.append(
            Task(2, 1, "Multi-VALUES batch", 3, False, Optional[String]("P0"))
        )
        seed.append(Task(3, 2, "Write tutorial", 2, False, None))
        _ = tasks.insert_many(seed)

        # Optional sub-step rolled back cleanly via savepoint
        with tx.savepoint("experimental_task") as sp:
            _ = tasks.insert(Task(99, 1, "Speculative", 1, False, None))
            sp.rollback()

    # 4. Query builder, streaming iter, batch preload, typed join, and UDF
    var open_high = (
        tasks.select()
        .where_eq("done", False)
        .where_gte("priority", 2)
        .order_by("priority", desc=True)
        .all()
    )
    assert_equal(len(open_high), 2)

    var open_count = 0
    for _ in tasks.select().where_eq("done", False).iter():
        open_count += 1
    assert_equal(open_count, 2)

    var pids = List[Int]()
    pids.append(1)
    pids.append(2)
    var tasks_by_proj = preload_has_many[Task](
        db, "tasks", pids, fk_col="project_id"
    )
    assert_equal(len(tasks_by_proj[1]), 2)
    assert_equal(len(tasks_by_proj[2]), 1)

    var joined = inner_join[Task, Project](
        db, "tasks", "projects", left_col="project_id", right_col="id"
    )
    assert_equal(len(joined), 3)

    assert_equal(
        db.query_scalar_text(
            "SELECT priority_label(priority) FROM tasks WHERE id = 2"
        ).value(),
        "critical",
    )

    # 5. Live online backup snapshot
    var snap = Database(backup_path, config=DatabaseConfig.fast_wal())
    db.backup_to(snap)
    assert_equal(snap.query_scalar_int("SELECT COUNT(*) FROM tasks").value(), 3)


def main() raises:
    test_getting_started_snippets()
    print("test_getting_started_snippets          PASSED")
    test_tutorial_01_queries_and_binding()
    print("test_tutorial_01_queries_and_binding   PASSED")
    test_tutorial_02_transactions_and_savepoints()
    print("test_tutorial_02_transactions_and_savepoints PASSED")
    test_tutorial_03_orm_and_query_builder()
    print("test_tutorial_03_orm_and_query_builder PASSED")
    test_tutorial_04_relations_and_migrations()
    print("test_tutorial_04_relations_and_migrations PASSED")
    test_tutorial_05_advanced_sqlite()
    print("test_tutorial_05_advanced_sqlite       PASSED")
    test_tutorial_06_end_to_end_tracker_app()
    print("test_tutorial_06_end_to_end_tracker_app PASSED")
    print("\nAll tutorial snippet tests passed.")
