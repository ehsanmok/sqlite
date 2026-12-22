"""Example 5 — Optional fields and fluent parameterized ``Query[T]`` filtering.

``Optional[T]`` fields map directly to nullable SQLite columns:

- ``None``    → SQL ``NULL``
- ``Some(v)`` → inner value bound via ``SqlCodec``

All ``Query[T]`` filters bind values as SQLite parameters (100% SQL-injection safe).
"""

from sqlite import Database, Table


@fieldwise_init
struct Employee(Copyable, Movable):
    """A company employee with optional salary, manager, and remote flag."""

    var name: String
    var department: String
    var salary: Optional[Float64]
    var manager: Optional[String]
    var remote: Optional[Bool]


def _opt_float_str(v: Optional[Float64]) -> String:
    return String(v.value()) if v else "NULL"


def _opt_str(v: Optional[String]) -> String:
    return v.value() if v else "NULL"


def _opt_bool_str(v: Optional[Bool]) -> String:
    if not v:
        return "NULL"
    return "true" if v.value() else "false"


def _print_employee(e: Employee):
    print(
        " •",
        e.name,
        "| dept:",
        e.department,
        "| salary:",
        _opt_float_str(e.salary),
        "| manager:",
        _opt_str(e.manager),
        "| remote:",
        _opt_bool_str(e.remote),
    )


def main() raises:
    var db = Database.in_memory()
    var employees = Table[Employee](db, "employees")
    employees.create()

    var staff = List[Employee]()
    staff.append(
        Employee(
            name="Dana",
            department="Executive",
            salary=Optional[Float64](250_000.0),
            manager=None,
            remote=None,
        )
    )
    staff.append(
        Employee(
            name="Alice",
            department="Engineering",
            salary=Optional[Float64](120_000.0),
            manager=Optional[String]("Dana"),
            remote=Optional[Bool](True),
        )
    )
    staff.append(
        Employee(
            name="Bob",
            department="Engineering",
            salary=None,
            manager=Optional[String]("Alice"),
            remote=Optional[Bool](False),
        )
    )
    staff.append(
        Employee(
            name="Carol",
            department="Design",
            salary=Optional[Float64](95_000.0),
            manager=Optional[String]("Dana"),
            remote=Optional[Bool](False),
        )
    )
    _ = employees.insert_many(staff)

    print("All employees:")
    for e in employees.all():
        _print_employee(e)
    print()

    print("Engineering team (parameterized where_eq):")
    for e in (
        employees.select()
        .where_eq("department", "Engineering")
        .order_by("name")
        .all()
    ):
        _print_employee(e)
    print()

    print("Salaried employees (where_is_not_null):")
    for e in (
        employees.select()
        .where_is_not_null("salary")
        .order_by("salary", desc=True)
        .all()
    ):
        _print_employee(e)
    print()
    print("Done.")
