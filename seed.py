import sys

from sqlalchemy import delete, func, select, update

from database import SessionLocal, engine
from models import (
    Base,
    IdempotencyKey,
    Notification,
    Order,
    OrderEvent,
    OrderItem,
    OutboxEvent,
    Payment,
    ProcessedEvent,
    Product,
    Shipment,
    ShipmentUpdate,
)

PRODUCTS = [
    ("MOUSE-001", "Wireless Mouse", 24999, 10),
    ("KEYB-001", "USB Keyboard", 34999, 8),
    ("HDMI-001", "HDMI Cable 2m", 8999, 25),
    ("LAMP-001", "Desk Lamp", 19999, 5),
    ("MUG-001", "Limited Edition Mug", 14999, 3),
]


def seed():
    Base.metadata.create_all(bind=engine)
    with SessionLocal() as db:
        count = db.scalar(select(func.count()).select_from(Product))
        if count == 0:
            for sku, name, price_cents, stock in PRODUCTS:
                db.add(Product(sku=sku, name=name, price_cents=price_cents, stock=stock))
            db.commit()
            print("Added", len(PRODUCTS), "products")
        else:
            print("Products already exist, nothing added")


def reset():
    """Delete all orders and put every product back to its starting stock."""
    seed()  # makes sure the tables and products exist first
    with SessionLocal() as db:
        db.execute(delete(ShipmentUpdate))
        db.execute(delete(Shipment))
        db.execute(delete(Notification))
        db.execute(delete(ProcessedEvent))
        db.execute(delete(OutboxEvent))
        db.execute(delete(IdempotencyKey))
        db.execute(delete(Payment))
        db.execute(delete(OrderEvent))
        db.execute(delete(OrderItem))
        db.execute(delete(Order))
        for sku, name, price_cents, stock in PRODUCTS:
            db.execute(update(Product).where(Product.sku == sku).values(stock=stock))
        db.commit()
    print("Reset: all orders deleted, stock restored")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "reset":
        reset()
    else:
        seed()
        