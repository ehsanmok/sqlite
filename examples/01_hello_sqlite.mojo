"""Example 1 — Hello, SQLite.

The simplest possible sqlite program:

1. Open an in-memory database.
2. Create a table.
3. Insert a row.
4. Read the row back with ``for row in stmt.rows():`` and column-name access.
"""

from sqlite import Database


def main() raises:
    var db = Database.in_memory()

    db.execute("CREATE TABLE greetings (id INTEGER, message TEXT)")
    db.execute("INSERT INTO greetings VALUES (1, 'Hello, SQLite!')")

    var stmt = db.prepare_cached("SELECT id, message FROM greetings")
    for row in stmt.rows():
        print(
            "id:",
            row.int_by_name("id"),
            "| message:",
            row.text_by_name("message"),
        )

    print("SQLite version:", db.sqlite_version())
    print("Done.")
