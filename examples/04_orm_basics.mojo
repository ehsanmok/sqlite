"""Example 4 — ORM basics: zero-boilerplate structs with ``Table[T]``.

The v0.3.0 ORM uses Mojo's built-in ``std.reflection`` and ``SqlCodec``
extensions to derive SQL at compile time. Structs only need
``@fieldwise_init`` + ``(Copyable, Movable)`` — no ``Defaultable`` and no
manual copy constructors required!
"""

from sqlite import Database, Table, TableOptions


@fieldwise_init
struct Book(Copyable, Movable):
    """A book in a library catalogue — zero ORM boilerplate."""

    var id: Int
    var title: String
    var author: String
    var year: Int
    var rating: Float64
    var in_stock: Bool


def main() raises:
    var db = Database.in_memory()
    var books = Table[Book](db, "books", TableOptions(primary_key="id"))
    books.create()

    var initial = List[Book]()
    initial.append(
        Book(
            id=1,
            title="The Pragmatic Programmer",
            author="Hunt & Thomas",
            year=1999,
            rating=4.8,
            in_stock=True,
        )
    )
    initial.append(
        Book(
            id=2,
            title="Clean Code",
            author="Robert C. Martin",
            year=2008,
            rating=4.3,
            in_stock=False,
        )
    )
    initial.append(
        Book(
            id=3,
            title="Structure and Interpretation of Computer Programs",
            author="Abelson & Sussman",
            year=1996,
            rating=4.9,
            in_stock=True,
        )
    )
    _ = books.insert_many(initial)

    var all_books = books.select().order_by("year").all()
    print("Library catalogue (" + String(len(all_books)) + " books):")
    print()

    for i in range(len(all_books)):
        ref b = all_books[i]
        var stock = "in stock" if b.in_stock else "out of stock"
        print(" •", b.title)
        print("   Author:", b.author, "| Year:", b.year)
        print("   Rating:", b.rating, "| Status:", stock)
        print()

    print("Done.")
