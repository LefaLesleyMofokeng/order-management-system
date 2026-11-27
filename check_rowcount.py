from sqlalchemy import delete
from sqlalchemy.dialects.postgresql import insert as pg_insert

from database import SessionLocal
from models import IdempotencyKey

KEY = "rowcount-check"
table = IdempotencyKey.__table__


def clean(db):
    db.execute(delete(table).where(table.c.key == KEY))
    db.commit()


with SessionLocal() as db:
    clean(db)

    # Style 1: through the ORM class (what payments.py does now)
    stmt = (
        pg_insert(IdempotencyKey)
        .values(key=KEY, request_hash="x", state="in_progress")
        .on_conflict_do_nothing(index_elements=["key"])
    )
    first = db.execute(stmt).rowcount
    second = db.execute(stmt).rowcount
    print("ORM class, rowcounts (first, second):", first, second)
    clean(db)

    # Style 2: through the plain table, asking for the key back
    stmt = (
        pg_insert(table)
        .values(key=KEY, request_hash="x", state="in_progress")
        .on_conflict_do_nothing(index_elements=["key"])
        .returning(table.c.key)
    )
    first = db.execute(stmt).scalar_one_or_none()
    second = db.execute(stmt).scalar_one_or_none()
    print("Plain table, keys returned (first, second):", first, second)
    clean(db)