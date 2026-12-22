---
title: "2. Transactions & Savepoints"
section: Tutorial
order: 2
summary: Automatic RAII transactions, TransactionMode lock semantics, origin-bound TxControl, and arbitrarily nested savepoints.
---

# 2. Transactions and savepoints

Grouping writes into transactions is essential both for **ACID atomicity** and for **throughput** (avoiding a disk `fsync` per row). `sqlite v0.3.0` provides borrow-checked RAII guards for both transactions and nested savepoints.

![Transaction and nested savepoint RAII lifecycle](../diagrams/transaction-lifecycle.excalidraw.svg)

## Auto-commit and auto-rollback

For the common case, wrap your statements in `with db.transaction():`. Exiting the block cleanly issues `COMMIT`; raising any exception automatically issues `ROLLBACK` and re-raises the original error:

```mojo
from sqlite import Database, SqlValue

def transfer(db: Database, from_id: Int, to_id: Int, amount: Int) raises:
    with db.transaction():
        var debit = List[SqlValue]()
        debit.append(SqlValue.Integer(amount))
        debit.append(SqlValue.Integer(from_id))
        _ = db.execute_params(
            "UPDATE accounts SET balance = balance - ? WHERE id = ?", debit
        )

        var credit = List[SqlValue]()
        credit.append(SqlValue.Integer(amount))
        credit.append(SqlValue.Integer(to_id))
        _ = db.execute_params(
            "UPDATE accounts SET balance = balance + ? WHERE id = ?", credit
        )
```

## Choosing a `TransactionMode`

SQLite supports three locking modes when starting a transaction, exposed as the `TransactionMode` enum:

| Mode | SQL | When to use |
|---|---|---|
| `TransactionMode.Deferred` | `BEGIN DEFERRED` | Default. Acquires no lock until the first read or write. Ideal for read-mostly transactions. |
| `TransactionMode.Immediate` | `BEGIN IMMEDIATE` | Acquires a `RESERVED` write lock immediately. **Recommended for write transactions under WAL concurrency** because it avoids mid-transaction read-to-write upgrade deadlocks (`SQLITE_BUSY`). |
| `TransactionMode.Exclusive` | `BEGIN EXCLUSIVE` | Acquires an `EXCLUSIVE` lock immediately, blocking readers in rollback-journal mode. |

```mojo
from sqlite import TransactionMode

with db.transaction(TransactionMode.Immediate):
    ...
```

## Conditional rollback with `with ... as tx:`

`Transaction.__enter__` returns an origin-bound `TxControl[origin]` tied to the enclosing `Transaction`'s lifetime. That lets you call `tx.rollback()` or `tx.commit()` early without raising an exception and without any manual `_ = tx^` destruction hacks:

```mojo
with db.transaction(TransactionMode.Immediate) as tx:
    db.execute("UPDATE inventory SET qty = qty - 1 WHERE sku = 'A-100'")
    if not payment_authorized():
        tx.rollback()  # rolls back cleanly; __exit__ becomes a no-op
```

## Nested savepoints

SQLite does not support nested `BEGIN` statements, but it supports arbitrarily nested `SAVEPOINT`s. Open a savepoint either from `tx.savepoint("name")` inside a transaction or directly from `db.savepoint("name")`:

```mojo
with db.transaction() as tx:
    db.execute("INSERT INTO orders (id, status) VALUES (1, 'confirmed')")

    # Optional sub-step: if it fails, only the savepoint rolls back!
    try:
        with tx.savepoint("apply_coupon"):
            db.execute("INSERT INTO discounts (order_id, pct) VALUES (1, 20)")
            raise Error("coupon expired")
    except:
        pass  # outer transaction remains active and healthy

    # You can also roll back a savepoint explicitly without raising:
    with tx.savepoint("loyalty_check") as sp:
        db.execute("UPDATE accounts SET points = points + 100 WHERE id = 1")
        if not eligible:
            sp.rollback()
# Outer transaction commits 'confirmed' order cleanly!
```

## Checking transaction state

Call `db.in_transaction()` (backed by `sqlite3_get_autocommit`) to check whether a transaction is currently open on a connection — useful when writing reusable helpers that compose cleanly inside larger caller transactions.

**Next:** [3. ORM & Query Builder](03-orm-and-query-builder.md)
