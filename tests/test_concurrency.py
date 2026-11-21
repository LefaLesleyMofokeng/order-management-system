import threading
from concurrent.futures import ThreadPoolExecutor

from fastapi import HTTPException
from sqlalchemy import func, select

import main
from database import SessionLocal
from models import Order, OrderItem, Product


def place_order(items, barrier):
    """Call the real create_order function, with its own database session."""
    order_in = main.OrderIn(customer_email="buyer@example.com", items=items)
    barrier.wait()  # every buyer waits here, then they all go at the same moment
    with SessionLocal() as db:
        try:
            main.create_order(order_in, db)
            return 201
        except HTTPException as error:
            return error.status_code


def stock_of(sku):
    with SessionLocal() as db:
        return db.scalar(select(Product.stock).where(Product.sku == sku))


def test_twenty_buyers_cannot_oversell_three_mugs(monkeypatch):
    monkeypatch.setattr(main, "DEMO_DELAY_SECONDS", 0.05)  # widen the race window
    buyers = 20
    barrier = threading.Barrier(buyers)
    mug = [{"sku": "MUG-001", "quantity": 1}]

    with ThreadPoolExecutor(max_workers=buyers) as pool:
        codes = list(pool.map(lambda n: place_order(mug, barrier), range(buyers)))

    assert codes.count(201) == 3
    assert codes.count(409) == 17
    assert stock_of("MUG-001") == 0

    with SessionLocal() as db:
        assert db.scalar(select(func.count()).select_from(Order)) == 3
        assert db.scalar(select(func.sum(OrderItem.quantity))) == 3


def test_orders_with_items_in_opposite_order_do_not_deadlock(monkeypatch):
    monkeypatch.setattr(main, "DEMO_DELAY_SECONDS", 0.02)
    buyers = 10
    barrier = threading.Barrier(buyers)
    mouse = {"sku": "MOUSE-001", "quantity": 1}
    lamp = {"sku": "LAMP-001", "quantity": 1}

    def buyer(n):
        # Half the buyers list the mouse first, half list the lamp first
        items = [mouse, lamp] if n % 2 == 0 else [lamp, mouse]
        return place_order(items, barrier)

    with ThreadPoolExecutor(max_workers=buyers) as pool:
        codes = list(pool.map(buyer, range(buyers)))

    # Only 5 lamps exist, so exactly 5 orders can succeed. A deadlock would
    # raise a database error here instead of returning 201 or 409.
    assert codes.count(201) == 5
    assert codes.count(409) == 5
    assert stock_of("LAMP-001") == 0
    assert stock_of("MOUSE-001") == 5