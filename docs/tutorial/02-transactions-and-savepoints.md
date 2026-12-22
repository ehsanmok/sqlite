---
title: "2. Transactions & Savepoints"
section: Tutorial
order: 2
summary: Automatic RAII transactions, TransactionMode lock semantics, origin-bound TxControl, arbitrarily nested ISO SQL:1999 savepoints, and composable transaction helpers.
---

# 2. Transactions and savepoints

Grouping writes into transactions is essential both for **ACID atomicity** and for **throughput** (turning 170 rows/s per-row disk `fsync` writes into **1.29M rows/s** under WAL). `sqlite v0.3.0` provides borrow-checked RAII guards for both transactions and nested savepoints.

![Transaction and nested savepoint RAII lifecycle](../diagrams/transaction-lifecycle.excalidraw.svg)

## Auto-commit and auto-rollback

For the common case, wrap your statements in `with db.transaction():`. Exiting the block cleanly issues `COMMIT`; raising any exception automatically issues `ROLLBACK` and re-raises the original error:

```mojo
from sqlite import Database, SqlValue, TransactionMode

def transfer(db: Database, from_id: Int, to_id: Int, amount: Int) raises:
    with db.transaction(TransactionMode.Immediate):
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

## Conditional rollback and early commit with `with ... as tx:`

`Transaction.__enter__` returns an origin-bound `TxControl[origin]` tied to the enclosing `Transaction`'s stack lifetime. Mojo's borrow checker statically forbids `tx` from escaping the `with` block, while letting you call `tx.rollback()`, `tx.commit()`, or `tx.is_active()` cleanly without raising an exception and without any `_ = tx^` hacks:

```mojo
with db.transaction(TransactionMode.Immediate) as tx:
    db.execute("UPDATE inventory SET qty = qty - 1 WHERE sku = 'A-100'")
    if not payment_authorized():
        tx.rollback()  # rolls back cleanly; __exit__ becomes a no-op
```

## Nested ISO SQL:1999 savepoints

SQLite does not support nested `BEGIN` statements, but it supports arbitrarily nested `SAVEPOINT`s. Open a savepoint from `tx.savepoint("name")` inside a transaction — or standalone via `db.savepoint("name")` outside a transaction:

```mojo
with db.transaction() as tx:
    db.execute("INSERT INTO orders (id, status) VALUES (1, 'confirmed')")

    # Optional sub-step: if it raises, only the savepoint rolls back!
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

### Savepoint guarantees

- **Proper `ROLLBACK TO` + `RELEASE` cleanup:** Per ISO SQL:1999 and SQLite's savepoint specification, `ROLLBACK TO SAVEPOINT sp` rewinds state *without* popping `sp` off the savepoint stack. `Savepoint.rollback()` and `SavepointControl.rollback()` always execute both `ROLLBACK TO SAVEPOINT` and `RELEASE SAVEPOINT` so no leaked savepoint remains active.
- **SQL-92 identifier quoting:** Savepoint names are automatically double-quoted and escaped (`"` -> `""`), so names with spaces or quotes work safely.
- **Arbitrary nesting depth:** You can nest savepoints 2, 3, or N levels deep (`sp1` -> `sp2` -> `sp3`); rolling back `sp3` leaves `sp2`, `sp1`, and the outer transaction intact.

## Writing composable transaction helpers

Use `db.in_transaction()` (backed by `sqlite3_get_autocommit`) to detect whether a caller already opened a transaction. This is the exact pattern `Table[T].insert_many()` uses internally:

```mojo
def write_audit_batch(db: Database, entries: List[String]) raises:
    if db.in_transaction():
        # Already inside caller's transaction: use a savepoint for local atomicity
        with db.savepoint("audit_batch"):
            ...
    else:
        with db.transaction(TransactionMode.Immediate):
            ...
```

**Next:** [3. ORM & Query Builder](03-orm-and-query-builder.md)
