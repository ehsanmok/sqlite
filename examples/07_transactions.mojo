"""Example 7 — Transactions, ``TransactionMode``, and nested ``Savepoint``s.

Demonstrates:
- ``with db.transaction():`` — auto-commit on clean exit, auto-rollback on error
- ``with db.transaction(TransactionMode.Immediate) as tx:`` — conditional rollback
  without raising (origin-bound ``TxControl``; no ``_ = tx^`` needed!)
- ``with tx.savepoint("name"):`` — nested partial rollback inside a transaction
"""

from sqlite import Database, SqlValue, TransactionMode


def setup_accounts(db: Database) raises:
    """Create and seed an ``accounts`` table."""
    db.execute(
        """
        CREATE TABLE accounts (
            id      INTEGER PRIMARY KEY,
            name    TEXT    NOT NULL,
            balance INTEGER NOT NULL
        );
        INSERT INTO accounts VALUES (1, 'Alice', 1000);
        INSERT INTO accounts VALUES (2, 'Bob',    500);
        """
    )


def show_balances(db: Database) raises:
    """Print every account balance."""
    var q = db.prepare_cached(
        "SELECT id, name, balance FROM accounts ORDER BY id"
    )
    for row in q.rows():
        print(
            "  id="
            + String(row.int_by_name("id"))
            + "  name="
            + row.text_by_name("name")
            + "  balance="
            + String(row.int_by_name("balance"))
        )


def get_balance(db: Database, account_id: Int) raises -> Int:
    """Return the current balance for ``account_id``."""
    var params = List[SqlValue]()
    params.append(SqlValue.Integer(account_id))
    var res = db.query_scalar_int(
        "SELECT balance FROM accounts WHERE id = ?", params
    )
    if not res:
        raise Error("account " + String(account_id) + " not found")
    return res.value()


def transfer(db: Database, from_id: Int, to_id: Int, amount: Int) raises:
    """Transfer ``amount`` atomically using ``TransactionMode.Immediate``."""
    if amount <= 0:
        raise Error("transfer amount must be positive")

    with db.transaction(TransactionMode.Immediate):
        if get_balance(db, from_id) < amount:
            raise Error("insufficient funds")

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


def main() raises:
    var db = Database.in_memory()
    setup_accounts(db)

    print("=== Initial balances ===")
    show_balances(db)

    # 1. Auto-commit on success
    print("\n--- 1. Auto-commit ($200 Alice -> Bob) ---")
    transfer(db, from_id=1, to_id=2, amount=200)
    show_balances(db)

    # 2. Auto-rollback on exception
    print("\n--- 2. Auto-rollback on overdraft ---")
    try:
        transfer(db, from_id=1, to_id=2, amount=1000)
    except e:
        print("Transfer rejected:", String(e))
    show_balances(db)

    # 3. Conditional rollback via `with db.transaction() as tx:` (no raise!)
    print("\n--- 3. Conditional rollback via `with ... as tx:` ---")
    with db.transaction() as tx:
        db.execute("UPDATE accounts SET balance = 9999 WHERE id = 1")
        var risk_check_failed = True
        if risk_check_failed:
            tx.rollback()
    print("Alice after conditional rollback:", get_balance(db, 1))

    # 4. Nested savepoint inside an active transaction
    print("\n--- 4. Nested savepoint partial rollback ---")
    with db.transaction() as tx:
        # Outer work: transfer $100 Bob -> Alice
        db.execute("UPDATE accounts SET balance = balance - 100 WHERE id = 2")
        db.execute("UPDATE accounts SET balance = balance + 100 WHERE id = 1")

        # Optional bonus step fails inside a savepoint and rolls back only itself
        try:
            with tx.savepoint("optional_bonus"):
                db.execute(
                    "UPDATE accounts SET balance = balance + 50 WHERE id = 1"
                )
                raise Error("bonus budget exhausted")
        except e:
            print("Savepoint rolled back:", String(e))
        # Outer transfer still commits cleanly!

    print("\n=== Final balances ===")
    show_balances(db)

    var alice = get_balance(db, 1)
    var bob = get_balance(db, 2)
    assert alice == 900
    assert bob == 600
    assert alice + bob == 1500
    print("\nAll assertions passed — total balance conserved:", alice + bob)
