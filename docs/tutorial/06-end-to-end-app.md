---
title: "6. End-to-End Application"
section: Tutorial
order: 6
summary: Complete walkthrough of a production WAL-backed task tracker combining Migrator, custom SqlCodec, Table[T] CRUD & streaming, Query[T], N+1-free preloading, inner_join, nested savepoints, scalar UDFs, and Online Backup.
---

# 6. End-to-end application

This capstone chapter combines every layer of `sqlite v0.3.0` into one cohesive, production-style application: a WAL-backed **Project & Task Tracker** with versioned schema migrations, validated custom types (`SqlCodec`), atomic bulk writes, nested savepoints, N+1-free relation preloading, typed joins, a pure-Mojo SQL UDF, and a live online backup snapshot.

*(This entire program is continuously compiled and executed as part of `tests/test_tutorial_snippets.mojo`.)*

## 1. Define domain types and models

Start with a validated `Email` domain type implementing `SqlCodec`, plus two zero-boilerplate `@fieldwise_init` models:

```mojo
from std.tempfile import mkdtemp
from sqlite import (
    Database,
    DatabaseConfig,
    Migrator,
    SqlCodec,
    Statement,
    Table,
    TableOptions,
    TransactionMode,
    UdfArgs,
    UdfResult,
    inner_join,
    preload_has_many,
)

@fieldwise_init
struct Email(Copyable, Movable, SqlCodec, Equatable):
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
```

## 2. Register a custom scalar SQL UDF

Define a pure-Mojo helper function callable directly inside SQL queries:

```mojo
def priority_label(args: UdfArgs, result: UdfResult) raises:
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
```

## 3. Open WAL database, run versioned migrations, and seed data

Open the file-backed database with `DatabaseConfig.fast_wal()`, apply versioned DDL migrations atomically with `Migrator`, seed projects & tasks inside an `IMMEDIATE` transaction, and demonstrate an explicit nested `Savepoint` rollback:

```mojo
def main() raises:
    var tmpdir = mkdtemp()
    var db = Database(tmpdir + "/tracker.db", config=DatabaseConfig.fast_wal())

    # Versioned transactional schema migration
    var migrator = Migrator(db)
    migrator.add(
        1,
        "create_projects_and_tasks",
        'CREATE TABLE "projects" ('
        '"id" INTEGER PRIMARY KEY, '
        '"name" TEXT NOT NULL UNIQUE, '
        '"owner_email" TEXT NOT NULL);'
        'CREATE TABLE "tasks" ('
        '"id" INTEGER PRIMARY KEY, '
        '"project_id" INTEGER NOT NULL REFERENCES "projects"("id") ON DELETE CASCADE, '
        '"title" TEXT NOT NULL, '
        '"priority" INTEGER NOT NULL, '
        '"done" INTEGER NOT NULL, '
        '"note" TEXT);'
        'CREATE INDEX "idx_tasks_project" ON "tasks" ("project_id");',
        'DROP TABLE "tasks"; DROP TABLE "projects";',
    )
    _ = migrator.migrate()

    db.register_scalar_fn[priority_label]("priority_label", n_args=1)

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

        # Speculative work aborted cleanly without affecting the outer transaction
        with tx.savepoint("experimental_task") as sp:
            _ = tasks.insert(Task(99, 1, "Speculative", 1, False, None))
            sp.rollback()
```

## 4. Query, stream, preload, join, invoke UDF, and snapshot

```mojo
    # Parameterized fluent Query[T]
    var open_high = (
        tasks.select()
        .where_eq("done", False)
        .where_gte("priority", 2)
        .order_by("priority", desc=True)
        .all()
    )
    print("Open high-priority tasks:", len(open_high))

    # Zero-List streaming iteration via ModelIter[T]
    for task in tasks.select().where_eq("done", False).iter():
        print("  [open]", task.title)

    # N+1-free batch preload (1 SQL query for all projects)
    var pids = List[Int]()
    pids.append(1)
    pids.append(2)
    var tasks_by_proj = preload_has_many[Task](
        db, "tasks", pids, fk_col="project_id"
    )
    print("Project 1 tasks:", len(tasks_by_proj[1]))

    # Typed two-struct INNER JOIN
    var joined = inner_join[Task, Project](
        db, "tasks", "projects", left_col="project_id", right_col="id"
    )
    for pair in joined:
        print(pair.right.name, "->", pair.left.title)

    # Invoke pure-Mojo scalar SQL UDF
    var lbl = db.query_scalar_text(
        "SELECT priority_label(priority) FROM tasks WHERE id = 2"
    ).value()
    print("Task 2 severity:", lbl)  # "critical"

    # Live crash-safe Online Backup snapshot
    var snap = Database(tmpdir + "/tracker_backup.db", config=DatabaseConfig.fast_wal())
    db.backup_to(snap)
    print("Backed up tasks:", snap.query_scalar_int("SELECT COUNT(*) FROM tasks").value())
```

**Continue to:** [Architecture](../architecture.md) · [Performance](../performance.md) · [Standards & RFC Compliance](../standards-and-compliance.md)
