"""Example 2 — Prepared statements, named parameters, and LRU caching.

Demonstrates:

- ``db.prepare_cached`` to reuse compiled statements from the LRU cache.
- Positional (1-based) and named (``:name``, ``@name``, ``$name``) parameter binding.
- ``stmt.reset()`` to re-execute the same statement across a batch.
- ``for row in stmt.rows():`` lazy iteration with column-name access.
"""

from sqlite import Database, SqlValue


def main() raises:
    var db = Database.in_memory()
    db.execute(
        "CREATE TABLE products ("
        "  id    INTEGER PRIMARY KEY,"
        "  name  TEXT NOT NULL,"
        "  price REAL NOT NULL,"
        "  sku   TEXT"
        ")"
    )

    # Named parameters for clarity.
    var named_ins = db.prepare_cached(
        "INSERT INTO products (id, name, price, sku) VALUES (:id, :name,"
        " :price, :sku)"
    )
    named_ins.bind_named_int(":id", 1)
    named_ins.bind_named_text(":name", "Widget")
    named_ins.bind_named_float(":price", 9.99)
    named_ins.bind_named_text(":sku", "WDG-001")
    _ = named_ins.exec()

    named_ins.reset()
    named_ins.bind_named_int(":id", 2)
    named_ins.bind_named_text(":name", "Gadget")
    named_ins.bind_named_float(":price", 24.50)
    named_ins.bind_named(":sku", SqlValue.Null())
    _ = named_ins.exec()

    # Positional parameters in a loop inside a transaction.
    var names = List[String]()
    names.append("Alpha")
    names.append("Beta")
    names.append("Gamma")

    with db.transaction():
        var ins = db.prepare_cached("INSERT INTO products VALUES (?, ?, ?, ?)")
        for i in range(len(names)):
            ins.bind_int(1, i + 3)
            ins.bind_text_static(2, names[i])
            ins.bind_float(3, Float64(i + 1) * 5.0)
            ins.bind_null(4)
            _ = ins.step_row()
            ins.reset()

    var q = db.prepare_cached(
        "SELECT id, name, price, sku FROM products ORDER BY id"
    )
    print("id | name   | price | sku")
    print("---+--------+-------+--------")
    for row in q.rows():
        var sku = "NULL" if row.is_null_by_name("sku") else row.text_by_name(
            "sku"
        )
        print(
            row.int_by_name("id"),
            "|",
            row.text_by_name("name"),
            "|",
            row.float_by_name("price"),
            "|",
            sku,
        )

    print(
        "Cache stats -> hits:",
        db.cache_hits(),
        "misses:",
        db.cache_misses(),
        "size:",
        db.cache_size(),
    )
    print("Done.")
