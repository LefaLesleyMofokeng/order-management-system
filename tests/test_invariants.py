import uuid

from sqlalchemy import text

from conftest import STARTING_PRODUCTS
from database import SessionLocal
from invariants import check_invariants
from models import Payment

INITIAL = {sku: stock for sku, _, _, stock in STARTING_PRODUCTS}


def new_order(client, sku="MUG-001"):
    body = {"customer_email": "lesley@example.com", "items": [{"sku": sku, "quantity": 1}]}
    return client.post("/orders", json=body).json()["id"]


def pay(client, order_id):
    return client.post(
        f"/orders/{order_id}/pay",
        json={"payment_token": "tok_ok"},
        headers={"Idempotency-Key": uuid.uuid4().hex},
    )


def problems(quiescent):
    with SessionLocal() as db:
        return check_invariants(db, INITIAL, quiescent=quiescent)


def test_a_healthy_system_has_no_problems(client):
    order_id = new_order(client)
    pay(client, order_id)
    assert problems(quiescent=False) == []


def test_unfinished_background_work_is_reported_once_things_should_have_settled(client):
    order_id = new_order(client)
    pay(client, order_id)
    # Nothing has published or processed the events yet
    assert any("never published" in p for p in problems(quiescent=True))


def test_the_checker_notices_stock_that_does_not_add_up(client):
    new_order(client)
    with SessionLocal() as db:
        db.execute(text("UPDATE products SET stock = stock + 1 WHERE sku = 'MUG-001'"))
        db.commit()
    assert any("stock mismatch" in p for p in problems(quiescent=False))


def test_the_checker_notices_a_lost_event(client):
    new_order(client)
    with SessionLocal() as db:
        db.execute(text("DELETE FROM outbox_events"))
        db.commit()
    assert any("outbox does not match" in p for p in problems(quiescent=False))


def test_the_checker_notices_money_kept_for_a_cancelled_order(client):
    order_id = new_order(client)
    client.post(f"/orders/{order_id}/cancel")
    with SessionLocal() as db:
        db.add(Payment(order_id=order_id, amount_cents=100, status="succeeded"))
        db.commit()
    assert any("cancelled but has a succeeded payment" in p for p in problems(quiescent=False))