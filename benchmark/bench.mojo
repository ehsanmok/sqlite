"""Benchmark suite measuring v0.3.0 performance vs v0.2.3-style baselines.

Run via:
    pixi run bench
    # or:
    pixi run mojo -I . benchmark/bench.mojo

All timings are measured in-process using ``std.time.perf_counter_ns`` after
warm-up so numbers are reproducible and free of cold-start noise.
"""

from std.tempfile import mkdtemp
from std.time import perf_counter_ns
from sqlite import (
    Database,
    DatabaseConfig,
    Table,
    TableOptions,
    UdfArgs,
    UdfResult,
    has_many,
    preload_has_many,
)


def _udf_double(args: UdfArgs, result: UdfResult) raises:
    result.set_int(args.int_arg(0) * 2)


@fieldwise_init
struct BenchUser(Copyable, Movable):
    var id: Int
    var name: String
    var email: String
    var score: Float64
    var active: Bool


@fieldwise_init
struct BenchOrder(Copyable, Movable):
    var id: Int
    var user_id: Int
    var amount: Float64
    var status: String


def _ms(ns: Int) -> Float64:
    return Float64(ns) / 1_000_000.0


def _fmt_ratio(base_ns: Int, fast_ns: Int) -> String:
    if fast_ns == 0:
        return "inf"
    var ratio = Float64(base_ns) / Float64(fast_ns)
    var tenths = Int(ratio * 10.0 + 0.5)
    return String(tenths // 10) + "." + String(tenths % 10) + "x"


def _fmt_ms(ns: Int) -> String:
    var ms = _ms(ns)
    var hundredths = Int(ms * 100.0 + 0.5)
    var whole = hundredths // 100
    var frac = hundredths % 100
    var frac_s = ("0" + String(frac)) if frac < 10 else String(frac)
    return String(whole) + "." + frac_s + " ms"


def _fmt_ops(count: Int, ns: Int) -> String:
    if ns == 0:
        return "inf"
    var ops = Int(Float64(count) * 1_000_000_000.0 / Float64(ns))
    return String(ops) + " ops/s"


def bench_point_lookups() raises:
    """1. Point lookups: uncached prepare + Row vs LRU cached + step_row."""
    comptime N = 20_000
    var db = Database.in_memory()
    var users = Table[BenchUser](db, "users", TableOptions(primary_key="id"))
    users.create()

    var batch = List[BenchUser](capacity=1000)
    for i in range(1000):
        batch.append(
            BenchUser(
                id=i,
                name="user_" + String(i),
                email="user_" + String(i) + "@example.com",
                score=Float64(i) * 0.5,
                active=(i % 2 == 0),
            )
        )
    _ = users.insert_many(batch)

    var sql = "SELECT id, name, score FROM users WHERE id = ?"

    # Baseline (v0.2.3 style): prepare() per query + step() allocating Row
    var t0 = perf_counter_ns()
    var sink_base = 0
    for i in range(N):
        var q = db.prepare(sql)
        q.bind_int(1, i % 1000)
        var maybe = q.step()
        if maybe:
            ref row = maybe.value()
            sink_base += row.int_val(0) + row.text_val(1).byte_length()
    var base_ns = perf_counter_ns() - t0

    # v0.3.0: prepare_cached() (LRU) + step_row() + zero-copy column_text_span()
    # Warm cache once.
    _ = db.prepare_cached(sql)
    var t1 = perf_counter_ns()
    var sink_fast = 0
    for i in range(N):
        var q = db.prepare_cached(sql)
        q.bind_int(1, i % 1000)
        if q.step_row():
            sink_fast += q.column_int(0) + len(q.column_text_span(1))
    var fast_ns = perf_counter_ns() - t1

    assert sink_base == sink_fast
    print(
        "[1] Point lookups ("
        + String(N)
        + " queries):\n    v0.2.3 (prepare + Row):          "
        + _fmt_ms(base_ns)
        + "  ("
        + _fmt_ops(N, base_ns)
        + ")\n    v0.3.0 (LRU + step_row + span):  "
        + _fmt_ms(fast_ns)
        + "  ("
        + _fmt_ops(N, fast_ns)
        + ")\n    Speedup:                         "
        + _fmt_ratio(base_ns, fast_ns)
    )


def bench_bulk_insert_orm() raises:
    """2. ORM Bulk Insert: per-row autocommit prepare vs Table.insert_many."""
    comptime N = 20_000
    var batch = List[BenchUser](capacity=N)
    for i in range(N):
        batch.append(
            BenchUser(
                id=i,
                name="user_" + String(i),
                email="u" + String(i) + "@example.com",
                score=Float64(i) * 1.25,
                active=(i % 2 == 0),
            )
        )

    # Baseline (v0.2.3 style): uncached prepare + SQLITE_TRANSIENT per row, autocommit
    var db_base = Database.in_memory()
    var tbl_base = Table[BenchUser](
        db_base, "users", TableOptions(primary_key="id")
    )
    tbl_base.create()
    var insert_sql = (
        'INSERT INTO "users" ("id", "name", "email", "score", "active")'
        " VALUES (?, ?, ?, ?, ?)"
    )

    var t0 = perf_counter_ns()
    for i in range(N):
        var s = db_base.prepare(insert_sql)
        s.bind_int(1, batch[i].id)
        s.bind_text(2, batch[i].name)
        s.bind_text(3, batch[i].email)
        s.bind_float(4, batch[i].score)
        s.bind_bool(5, batch[i].active)
        _ = s.step()
    var base_ns = perf_counter_ns() - t0

    # v0.3.0: Table[T].insert_many (single tx + cached persistent stmt + SQLITE_STATIC)
    var db_fast = Database.in_memory()
    var tbl_fast = Table[BenchUser](
        db_fast, "users", TableOptions(primary_key="id")
    )
    tbl_fast.create()

    var t1 = perf_counter_ns()
    _ = tbl_fast.insert_many(batch)
    var fast_ns = perf_counter_ns() - t1

    assert tbl_base.count() == N
    assert tbl_fast.count() == N
    print(
        "\n[2] ORM bulk insert ("
        + String(N)
        + " rows, :memory:):\n    v0.2.3 (per-row prepare + step): "
        + _fmt_ms(base_ns)
        + "  ("
        + _fmt_ops(N, base_ns)
        + ")\n    v0.3.0 (Table.insert_many):      "
        + _fmt_ms(fast_ns)
        + "  ("
        + _fmt_ops(N, fast_ns)
        + ")\n    Speedup:                         "
        + _fmt_ratio(base_ns, fast_ns)
    )


def bench_orm_scan() raises:
    """3. ORM Full-Table Scan: Row-backed decode vs direct step_row -> MaybeUninit[T].
    """
    comptime N = 50_000
    var db = Database.in_memory()
    var users = Table[BenchUser](db, "users", TableOptions(primary_key="id"))
    users.create()

    var batch = List[BenchUser](capacity=N)
    for i in range(N):
        batch.append(
            BenchUser(
                id=i,
                name="user_" + String(i),
                email="u" + String(i) + "@example.com",
                score=Float64(i) * 0.25,
                active=(i % 3 == 0),
            )
        )
    _ = users.insert_many(batch)

    var select_sql = (
        'SELECT "id", "name", "email", "score", "active" FROM "users"'
    )

    # Baseline (v0.2.3 style): prepare() + step() materializing Row per row + struct build
    var t0 = perf_counter_ns()
    var q_base = db.prepare(select_sql)
    var rows_base = List[BenchUser]()
    while True:
        var maybe = q_base.step()
        if not maybe:
            break
        ref r = maybe.value()
        rows_base.append(
            BenchUser(
                id=r.int_val(0),
                name=r.text_val(1),
                email=r.text_val(2),
                score=r.float_val(3),
                active=r.bool_val(4),
            )
        )
    var base_ns = perf_counter_ns() - t0

    # v0.3.0: Table[T].all(capacity_hint=N) & Table[T].iter() streaming
    var t1 = perf_counter_ns()
    var rows_fast = users.all(capacity_hint=N)
    var fast_ns = perf_counter_ns() - t1

    var t2 = perf_counter_ns()
    var stream_sum = 0
    for u in users.iter():
        stream_sum += u.id
    var stream_ns = perf_counter_ns() - t2

    assert len(rows_base) == N
    assert len(rows_fast) == N
    assert stream_sum == N * (N - 1) // 2
    print(
        "\n[3] ORM full-table scan ("
        + String(N)
        + " rows -> BenchUser):\n    v0.2.3 (step() + Row alloc):     "
        + _fmt_ms(base_ns)
        + "  ("
        + _fmt_ops(N, base_ns)
        + ")\n    v0.3.0 (Table.all direct decode):"
        + _fmt_ms(fast_ns)
        + "  ("
        + _fmt_ops(N, fast_ns)
        + ")\n    v0.3.0 (Table.iter zero-List):   "
        + _fmt_ms(stream_ns)
        + "  ("
        + _fmt_ops(N, stream_ns)
        + ")\n    Speedup (all / iter):            "
        + _fmt_ratio(base_ns, fast_ns)
        + " / "
        + _fmt_ratio(base_ns, stream_ns)
    )


def bench_zero_copy_text_scan() raises:
    """4. Wide TEXT scan: Row materialization vs zero-copy column_text_span."""
    comptime N = 50_000
    var db = Database.in_memory()
    db.execute("CREATE TABLE logs (id INTEGER PRIMARY KEY, payload TEXT)")
    var payload = String(
        "2026-12-21T12:00:00Z INFO request_id=abc123def456 "
        "method=GET path=/api/v3/items status=200 latency_us=42"
    )
    with db.transaction():
        var ins = db.prepare_cached("INSERT INTO logs VALUES (?, ?)")
        for i in range(N):
            ins.bind_int(1, i)
            ins.bind_text_static(2, payload)
            _ = ins.step_row()
            ins.reset()

    var sql = "SELECT id, payload FROM logs"

    # Baseline: step() allocating Row + copying String per row
    var t0 = perf_counter_ns()
    var q0 = db.prepare(sql)
    var total0 = 0
    while True:
        var maybe = q0.step()
        if not maybe:
            break
        ref r = maybe.value()
        total0 += r.text_val(1).byte_length()
    var base_ns = perf_counter_ns() - t0

    # v0.3.0: step_row() + zero-copy column_text_span() (0 heap allocations!)
    var t1 = perf_counter_ns()
    var q1 = db.prepare_cached(sql)
    var total1 = 0
    while q1.step_row():
        total1 += len(q1.column_text_span(1))
    var fast_ns = perf_counter_ns() - t1

    assert total0 == total1
    print(
        "\n[4] Wide TEXT scan ("
        + String(N)
        + " x 104B rows):\n    v0.2.3 (step() + Row + String):  "
        + _fmt_ms(base_ns)
        + "  ("
        + _fmt_ops(N, base_ns)
        + ")\n    v0.3.0 (step_row + text_span):   "
        + _fmt_ms(fast_ns)
        + "  ("
        + _fmt_ops(N, fast_ns)
        + ")\n    Speedup:                         "
        + _fmt_ratio(base_ns, fast_ns)
    )


def bench_relations_n_plus_1_vs_preload() raises:
    """5. Relational loading: N+1 has_many vs single-query preload_has_many."""
    comptime PARENTS = 500
    comptime CHILDREN_PER_PARENT = 5
    var db = Database.in_memory()
    var orders = Table[BenchOrder](db, "orders", TableOptions(primary_key="id"))
    orders.create()
    orders.create_index("idx_orders_user_id", "user_id")

    var batch = List[BenchOrder](capacity=PARENTS * CHILDREN_PER_PARENT)
    var oid = 1
    for u in range(1, PARENTS + 1):
        for _ in range(CHILDREN_PER_PARENT):
            batch.append(BenchOrder(oid, u, Float64(oid) * 1.5, "paid"))
            oid += 1
    _ = orders.insert_many(batch)

    var parent_ids = List[Int](capacity=PARENTS)
    for u in range(1, PARENTS + 1):
        parent_ids.append(u)

    # Baseline: N+1 queries (500 separate has_many queries)
    var t0 = perf_counter_ns()
    var total_n1 = 0
    for i in range(len(parent_ids)):
        var rows = has_many[BenchOrder](db, "orders", parent_ids[i], "user_id")
        total_n1 += len(rows)
    var base_ns = perf_counter_ns() - t0

    # v0.3.0: 1 batch IN (...) query via preload_has_many
    var t1 = perf_counter_ns()
    var grouped = preload_has_many[BenchOrder](
        db, "orders", parent_ids, "user_id"
    )
    var total_pre = 0
    for i in range(len(parent_ids)):
        total_pre += len(grouped[parent_ids[i]])
    var fast_ns = perf_counter_ns() - t1

    assert total_n1 == PARENTS * CHILDREN_PER_PARENT
    assert total_pre == PARENTS * CHILDREN_PER_PARENT
    print(
        "\n[5] Relational loading ("
        + String(PARENTS)
        + " parents x "
        + String(CHILDREN_PER_PARENT)
        + " children):\n    N+1 (500 has_many queries):      "
        + _fmt_ms(base_ns)
        + "\n    v0.3.0 (1 preload_has_many):     "
        + _fmt_ms(fast_ns)
        + "\n    Speedup:                         "
        + _fmt_ratio(base_ns, fast_ns)
    )


def bench_disk_wal_bulk_insert() raises:
    """6. File-backed DB: default autocommit vs DatabaseConfig.fast_wal() + insert_many.
    """
    comptime N_BASE = 200
    comptime N_FAST = 20_000
    var tmpdir = mkdtemp()
    var base_path = tmpdir + "/base.db"
    var fast_path = tmpdir + "/fast.db"

    var base_batch = List[BenchUser](capacity=N_BASE)
    for i in range(N_BASE):
        base_batch.append(
            BenchUser(
                i, "user_" + String(i), "u" + String(i) + "@ex.com", 1.0, True
            )
        )
    var fast_batch = List[BenchUser](capacity=N_FAST)
    for i in range(N_FAST):
        fast_batch.append(
            BenchUser(
                i, "user_" + String(i), "u" + String(i) + "@ex.com", 1.0, True
            )
        )

    # Baseline: default journal + per-row autocommit insert (fsync per row)
    var db_base = Database(base_path)
    var tbl_base = Table[BenchUser](
        db_base, "users", TableOptions(primary_key="id")
    )
    tbl_base.create()
    var t0 = perf_counter_ns()
    for i in range(N_BASE):
        _ = tbl_base.insert(base_batch[i])
    var base_ns = perf_counter_ns() - t0

    # v0.3.0: DatabaseConfig.fast_wal() + Table.insert_many (single tx + WAL + SQLITE_STATIC)
    var db_fast = Database(fast_path, config=DatabaseConfig.fast_wal())
    var tbl_fast = Table[BenchUser](
        db_fast, "users", TableOptions(primary_key="id")
    )
    tbl_fast.create()
    var t1 = perf_counter_ns()
    _ = tbl_fast.insert_many(fast_batch)
    var fast_ns = perf_counter_ns() - t1

    # Compare per-row throughput (ops/s).
    var base_ns_per_row = Float64(base_ns) / Float64(N_BASE)
    var fast_ns_per_row = Float64(fast_ns) / Float64(N_FAST)
    var speedup = Int(base_ns_per_row / fast_ns_per_row + 0.5)

    print(
        "\n[6] File-backed disk insert (default autocommit vs fast_wal +"
        " insert_many):\n    Default autocommit ("
        + String(N_BASE)
        + " rows):     "
        + _fmt_ms(base_ns)
        + "  ("
        + _fmt_ops(N_BASE, base_ns)
        + ")\n    v0.3.0 fast_wal + insert_many ("
        + String(N_FAST)
        + "): "
        + _fmt_ms(fast_ns)
        + "  ("
        + _fmt_ops(N_FAST, fast_ns)
        + ")\n    Throughput speedup:              "
        + String(speedup)
        + "x"
    )


def bench_scalar_udf() raises:
    """7. Pure-Mojo scalar SQL UDF invoked 50,000 times inside SQLite."""
    comptime N = 50_000
    var db = Database(":memory:", config=DatabaseConfig.fast_memory())
    db.execute("CREATE TABLE nums (v INTEGER PRIMARY KEY)")
    with db.transaction():
        var ins = db.prepare_cached("INSERT INTO nums VALUES (?)")
        for i in range(N):
            ins.bind_int(1, i)
            _ = ins.step_row()
            ins.reset()
    db.register_scalar_fn[_udf_double]("double_int", n_args=1)

    var s = db.prepare("SELECT SUM(double_int(v)) FROM nums")
    var t0 = perf_counter_ns()
    var res = 0
    if s.step_row():
        res = s.column_int(0)
    var ns = perf_counter_ns() - t0

    assert res == N * (N - 1)
    print(
        "\n[7] Pure-Mojo scalar SQL UDF ("
        + String(N)
        + " calls):\n    v0.3.0 (8B shared_ptr trampoline):"
        + _fmt_ms(ns)
        + "  ("
        + _fmt_ops(N, ns)
        + ")"
    )


def main() raises:
    print("================================================================")
    print("  sqlite v0.3.0 Performance Benchmark Suite")
    print("================================================================\n")
    bench_point_lookups()
    bench_bulk_insert_orm()
    bench_orm_scan()
    bench_zero_copy_text_scan()
    bench_relations_n_plus_1_vs_preload()
    bench_disk_wal_bulk_insert()
    bench_scalar_udf()
    print("\n================================================================")
