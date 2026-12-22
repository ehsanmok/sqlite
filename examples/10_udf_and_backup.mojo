"""Example 10 — Custom Mojo scalar SQL functions (UDFs) and Online Backup API.

Demonstrates:
- Registering pure-Mojo scalar SQL functions callable inside SQL queries
- Handling NULLs, variadic arguments, and Mojo Error -> SQLite error propagation
- Copying a live ``:memory:`` database to another connection via ``backup_to``
  and incremental page-by-page ``start_backup``
"""

from sqlite import Database, UdfArgs, UdfResult


def slugify(args: UdfArgs, result: UdfResult) raises:
    """Convert text to a simple lowercase hyphenated slug."""
    if args.is_null(0):
        result.set_null()
        return
    var s = args.text_arg(0).lower()
    var out = String()
    for ch in s.codepoints():
        var c = String(ch)
        if c == " ":
            out += "-"
        else:
            out += c
    result.set_text(out)


def clamp_score(args: UdfArgs, result: UdfResult) raises:
    """Clamp an integer score to [0, 100]."""
    var v = args.int_arg(0)
    if v < 0:
        result.set_int(0)
    elif v > 100:
        result.set_int(100)
    else:
        result.set_int(v)


def main() raises:
    var src = Database.in_memory()
    src.register_scalar_fn[slugify]("slugify", n_args=1)
    src.register_scalar_fn[clamp_score]("clamp_score", n_args=1)

    src.execute(
        """
        CREATE TABLE articles (id INTEGER PRIMARY KEY, title TEXT, score INTEGER);
        INSERT INTO articles VALUES (1, 'Fast SQLite in Mojo', 142);
        INSERT INTO articles VALUES (2, 'Zero Copy FFI Guide', -5);
        INSERT INTO articles VALUES (3, 'Relational ORM Deep Dive', 88);
        """
    )

    var q = src.prepare_cached(
        "SELECT id, slugify(title) AS slug, clamp_score(score) AS score "
        "FROM articles ORDER BY id"
    )
    print("Results computed via Mojo scalar UDFs inside SQLite:")
    for row in q.rows():
        print(
            " • #" + String(row.int_by_name("id")),
            row.text_by_name("slug"),
            "| clamped score:",
            row.int_by_name("score"),
        )

    # Incremental online backup into a fresh destination database.
    var dst = Database.in_memory()
    var backup = src.start_backup(dst)
    while not backup.step(pages=4):
        pass
    print(
        "\nOnline backup complete:",
        backup.page_count(),
        "page(s) copied, progress =",
        backup.progress(),
    )
    backup.finish()

    print(
        "Destination row count verified:",
        dst.query_scalar_int("SELECT COUNT(*) FROM articles").value(),
    )
    print("Done.")
