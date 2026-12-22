"""Example 8 — Custom ``SqlCodec``, ``Table[T]`` CRUD, and fluent ``Query[T]``.

Demonstrates:
- Implementing ``SqlCodec`` for custom domain types (including ``Optional[Email]``)
- ``TableOptions`` with primary keys, unique constraints, and indexes
- ``insert_many``, ``upsert``, ``update_by_id``, ``delete_by_id``
- Parameterized ``Query[T]`` chaining (``where_gte``, ``where_like``, ``where_in``,
  ``order_by``, ``limit``, ``offset``, ``count``, ``delete``)
"""

from sqlite import Database, SqlCodec, Statement, Table, TableOptions


@fieldwise_init
struct Email(Copyable, Equatable, Movable, SqlCodec):
    """Custom domain type stored seamlessly as SQLite TEXT."""

    var address: String

    @staticmethod
    def sql_column_type() -> StaticString:
        return "TEXT"

    def bind_sql(self, stmt: Statement, idx: Int) raises:
        stmt.bind_text(idx, self.address)

    @staticmethod
    def decode_sql(stmt: Statement, col: Int) raises -> Self:
        return Self(address=stmt.column_text(col))


@fieldwise_init
struct Customer(Copyable, Movable):
    var id: Int
    var name: String
    var email: Email
    var tier: String
    var spend: Float64


def main() raises:
    var db = Database.in_memory()
    var customers = Table[Customer](
        db,
        "customers",
        TableOptions(primary_key="id").with_unique("email"),
    )
    customers.create()
    customers.create_index("idx_customers_tier", "tier")

    var batch = List[Customer]()
    batch.append(
        Customer(1, "Ada Lovelace", Email("ada@compute.io"), "gold", 1250.0)
    )
    batch.append(
        Customer(2, "Grace Hopper", Email("grace@navy.mil"), "gold", 2400.0)
    )
    batch.append(
        Customer(3, "Alan Turing", Email("alan@bletchley.uk"), "silver", 680.0)
    )
    batch.append(
        Customer(
            4, "Katherine Johnson", Email("kj@nasa.gov"), "platinum", 5100.0
        )
    )
    _ = customers.insert_many(batch)

    # Upsert upgrades Alan to gold and inserts Margaret.
    _ = customers.upsert(
        Customer(3, "Alan Turing", Email("alan@bletchley.uk"), "gold", 1100.0)
    )
    _ = customers.upsert(
        Customer(
            5, "Margaret Hamilton", Email("mh@apollo.org"), "platinum", 4200.0
        )
    )

    # Fluent parameterized query.
    var tiers = List[String]()
    tiers.append("gold")
    tiers.append("platinum")

    var top_customers = (
        customers.select()
        .where_in_text("tier", tiers)
        .where_gte("spend", 1200.0)
        .order_by("spend", desc=True)
        .limit(3)
        .all()
    )

    print("Top 3 gold/platinum customers (spend >= 1200):")
    for c in top_customers:
        print(
            " •",
            c.name,
            "<" + c.email.address + ">",
            "|",
            c.tier,
            "| $" + String(c.spend),
        )

    print("Total customers:", customers.count())
    print("Done.")
