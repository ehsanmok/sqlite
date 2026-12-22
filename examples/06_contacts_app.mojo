"""Example 6 — Contacts mini-application using ``Table[Contact]`` & ``Query[Contact]``.

A self-contained CRUD demo showing:

- Zero-boilerplate ``@fieldwise_init struct Contact(Copyable, Movable)``
- ``Table[Contact]`` with primary key & unique email constraint
- Atomic bulk seeding via ``insert_many``
- ``find_by_id``, ``update_by_id``, ``upsert``, and fluent ``Query[Contact]``
"""

from sqlite import Database, Table, TableOptions


@fieldwise_init
struct Contact(Copyable, Movable):
    """One entry in a contacts directory."""

    var id: Int
    var name: String
    var email: String
    var phone: Optional[String]
    var active: Bool


def _print_contact(c: Contact):
    var phone = c.phone.value() if c.phone else "(none)"
    var status = "active" if c.active else "inactive"
    print(
        "  [" + String(c.id) + "]",
        c.name,
        "<" + c.email + ">",
        "| phone:",
        phone,
        "| status:",
        status,
    )


def main() raises:
    var db = Database.in_memory()
    var contacts = Table[Contact](
        db,
        "contacts",
        TableOptions(primary_key="id").with_unique("email"),
    )
    contacts.create()

    # 1. Seed initial data atomically in one transaction.
    var seed = List[Contact]()
    seed.append(
        Contact(
            id=1,
            name="Alice Nguyen",
            email="alice@example.com",
            phone=Optional[String]("+1-415-555-0101"),
            active=True,
        )
    )
    seed.append(
        Contact(
            id=2,
            name="Bob Martínez",
            email="bob@example.com",
            phone=None,
            active=True,
        )
    )
    seed.append(
        Contact(
            id=3,
            name="Carol Smith",
            email="carol@example.com",
            phone=Optional[String]("+44-20-7946-0958"),
            active=True,
        )
    )
    seed.append(
        Contact(
            id=4,
            name="Dave Kim",
            email="dave@example.com",
            phone=Optional[String]("+82-2-555-0199"),
            active=True,
        )
    )
    _ = contacts.insert_many(seed)

    print("After seeding:")
    for c in contacts.select().order_by("id").all():
        _print_contact(c)
    print()

    # 2. Update Bob's phone number via update_by_id.
    var bob = contacts.find_by_id(2).value().copy()
    bob.phone = Optional[String]("+1-212-555-0188")
    _ = contacts.update_by_id(2, bob)
    print("After updating Bob's phone:")
    _print_contact(contacts.find_by_id(2).value())
    print()

    # 3. Soft-delete Dave via upsert.
    var dave = contacts.find_by_id(4).value().copy()
    dave.active = False
    _ = contacts.upsert(dave)
    print(
        "After deactivating Dave -> active count:",
        contacts.select().where_eq("active", True).count(),
    )
    print()

    # 4. Active contacts only.
    print("Active contacts:")
    for c in contacts.select().where_eq("active", True).order_by("name").all():
        _print_contact(c)
    print()

    # 5. Active contacts without a phone number.
    var no_phone = (
        contacts.select().where_eq("active", True).where_is_null("phone").all()
    )
    print("Active contacts without a phone:", len(no_phone))
    print("Done.")
