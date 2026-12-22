---
title: "2. Transactions & Savepoints"
section: Tutorial
order: 2
summary: Automatic RAII transactions, TransactionMode lock semantics, origin-bound TxControl, arbitrarily nested ISO SQL:1999 savepoints, and composable transaction helpers.
---

# 2. Transactions and savepoints

Grouping writes into transactions gives you ACID atomicity and removes per-row disk `fsync` overhead (moving file-backed writes from 170 rows/s up to 1.29M rows/s under WAL). `sqlite` provides borrow-checked RAII guards for both transactions and nested savepoints.

![Transaction and nested savepoint RAII lifecycle](../diagrams/transaction-lifecycle.excalidraw.svg)

## Auto-commit and auto-rollback

Wrap related writes in `with db.transaction():`. Exiting the block normally issues `COMMIT`; raising an exception issues `ROLLBACK` and re-raises the original error:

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

SQLite has three locking modes for `BEGIN`, exposed as the `TransactionMode` enum:

| Mode | SQL | When to use |
|---|---|---|
| `TransactionMode.Deferred` | `BEGIN DEFERRED` | Default. Acquires no lock until the first read or write. Good for read-mostly transactions. |
| `TransactionMode.Immediate` | `BEGIN IMMEDIATE` | Acquires a `RESERVED` write lock right away. Use this for write transactions under WAL concurrency to avoid mid-transaction read-to-write upgrade deadlocks (`SQLITE_BUSY`). |
| `TransactionMode.Exclusive` | `BEGIN EXCLUSIVE` | Acquires an `EXCLUSIVE` lock immediately, blocking readers in rollback-journal mode. |

```mojo
from sqlite import TransactionMode

with db.transaction(TransactionMode.Immediate):
    ...
```

## Conditional rollback and early commit with `with ... as tx:`

`Transaction.__enter__` returns an origin-bound `TxControl[origin]` tied to the enclosing `Transaction`'s stack lifetime. Mojo's borrow checker stops `tx` from escaping the `with` block, while letting you call `tx.rollback()`, `tx.commit()`, or `tx.is_active()` without raising an exception or writing `_ = tx^` moves:

```mojo
with db.transaction(TransactionMode.Immediate) as tx:
    db.execute("UPDATE inventory SET qty = qty - 1 WHERE sku = 'A-100'")
    if not payment_authorized():
        tx.rollback()  # rolls back cleanly; __exit__ becomes a no-op
```

## Nested ISO SQL:1999 savepoints

SQLite forbids nested `BEGIN` statements, but it allows arbitrarily nested `SAVEPOINT`s. Open a savepoint via `tx.savepoint("name")` inside a transaction, or standalone via `db.savepoint("name")` outside a transaction:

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

### Savepoint behavior

- Per ISO SQL:1999 and SQLite's savepoint specification, `ROLLBACK TO SAVEPOINT sp` rewinds changes without popping `sp` off the savepoint stack. `Savepoint.rollback()` and `SavepointControl.rollback()` execute both `ROLLBACK TO SAVEPOINT` and `RELEASE SAVEPOINT` so no savepoint leaks.
- Savepoint names are double-quoted and escaped (`"` becomes `""`), so names with spaces or quotes are safe.
- Savepoints nest to arbitrary depth (`sp1`, `sp2`, `sp3`); rolling back `sp3` leaves `sp2`, `sp1`, and the outer transaction open.

## Composable transaction helpers

Call `db.in_transaction()` (wrapping `sqlite3_get_autocommit`) to check whether a caller already opened a transaction. `Table[T].insert_many()` uses this pattern internally:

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

Next: [3. ORM and query builder](03-orm-and-query-builder.md)
