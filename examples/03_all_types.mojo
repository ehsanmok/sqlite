"""Example 3 — All five SQLite storage classes (INTEGER, REAL, TEXT, BLOB, NULL).

Demonstrates binding and reading every SQLite storage class, inspecting column
types via the ``ColumnType`` enum, and matching on the ``SqlValue`` union.
"""

from sqlite import Database, Row, SqlValue


def _describe(val: SqlValue) -> String:
    match val:
        case SqlValue.Null():
            return "NULL"
        case SqlValue.Integer(v):
            return "INT(" + String(v) + ")"
        case SqlValue.Real(v):
            return "REAL(" + String(v) + ")"
        case SqlValue.Text(s):
            return "TEXT(" + s + ")"
        case SqlValue.Blob(b):
            return "BLOB(" + String(len(b)) + " bytes)"


def _print_row(row_num: Int, row: Row) raises:
    print(
        "row",
        row_num,
        "->",
        "id=" + _describe(row.get("id")),
        "flag=" + _describe(row.get("flag")),
        "value=" + _describe(row.get("value")),
        "label=" + _describe(row.get("label")),
        "payload=" + _describe(row.get("payload")),
    )


def main() raises:
    var db = Database.in_memory()
    db.execute(
        "CREATE TABLE samples ("
        "  id      INTEGER,"
        "  flag    INTEGER,"
        "  value   REAL,"
        "  label   TEXT,"
        "  payload BLOB"
        ")"
    )

    var payload = List[UInt8]()
    payload.append(0xDE)
    payload.append(0xAD)
    payload.append(0xBE)
    payload.append(0xEF)

    var ins = db.prepare_cached("INSERT INTO samples VALUES (?, ?, ?, ?, ?)")
    ins.bind_int(1, 42)
    ins.bind_bool(2, True)
    ins.bind_float(3, 2.718281828)
    ins.bind_text(4, "Euler's number")
    ins.bind_blob(5, payload)
    _ = ins.exec()

    ins.reset()
    ins.clear_bindings()  # sets all 5 parameters to NULL
    _ = ins.exec()

    var q = db.prepare_cached(
        "SELECT id, flag, value, label, payload FROM samples"
    )
    var row_num = 1
    for row in q.rows():
        _print_row(row_num, row)
        row_num += 1

    print("Done.")
