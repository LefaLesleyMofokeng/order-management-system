import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import select

import main
import order_logic
from database import SessionLocal
from models import Order, Product
from order_logic import InvalidTransition, cancel_order, change_status, lock_order


@pytest.fixture(autouse=True)
def enable_dev_endpoint(monkeypatch):
    monkeypatch.setattr(main, "DEV_ENDPOINTS", True)


def stock_of(sku):
    with SessionLocal() as db:
        return db.scalar(select(Product.stock).where(Product.sku == sku))


def new_order(client, sku="MUG-001", quantity=1):
    body = {
        "customer_email": "lesley@example.com",
        "items": [{"sku": sku, "quantity": quantity}],
    }
    return client.post("/orders", json=body).json()["id"]


def set_status(client, order_id, status):
    if status == "paid":
        # 'paid' can only be reached by really paying
        return client.post(
            f"/orders/{order_id}/pay",
            json={"payment_token": "tok_ok"},
            headers={"Idempotency-Key": uuid.uuid4().hex},
        )
    return client.post(f"/dev/orders/{order_id}/status", json={"status": status})


def test_a_new_order_starts_pending_with_a_creation_event(client):
    order_id = new_order(client)
    events = client.get(f"/orders/{order_id}/events").json()
    assert len(events) == 1
    assert events[0]["from"] is None
    assert events[0]["to"] == "pending"


def test_cancelling_puts_the_stock_back_and_records_an_event(client):
    order_id = new_order(client, "MUG-001", 2)
    assert stock_of("MUG-001") == 1

    response = client.post(f"/orders/{order_id}/cancel")
    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"
    assert stock_of("MUG-001") == 3

    events = client.get(f"/orders/{order_id}/events").json()
    assert [(e["from"], e["to"]) for e in events] == [(None, "pending"), ("pending", "cancelled")]


def test_cancelling_twice_releases_the_stock_only_once(client):
    order_id = new_order(client, "MUG-001", 2)
    assert client.post(f"/orders/{order_id}/cancel").status_code == 200
    assert client.post(f"/orders/{order_id}/cancel").status_code == 200
    assert stock_of("MUG-001") == 3  # not 5
    assert len(client.get(f"/orders/{order_id}/events").json()) == 2


def test_cancelling_an_unknown_order_returns_404(client):
    assert client.post("/orders/999/cancel").status_code == 404


def test_an_order_can_move_through_the_whole_happy_path(client):
    order_id = new_order(client)
    for status in ["paid", "shipped", "delivered"]:
        assert set_status(client, order_id, status).status_code == 200
        assert client.get(f"/orders/{order_id}").json()["status"] == status
    assert len(client.get(f"/orders/{order_id}/events").json()) == 4


@pytest.mark.parametrize("illegal", ["shipped", "delivered"])
def test_a_pending_order_cannot_skip_ahead(client, illegal):
    order_id = new_order(client)
    assert set_status(client, order_id, illegal).status_code == 409
    assert client.get(f"/orders/{order_id}").json()["status"] == "pending"


def test_a_shipped_order_cannot_be_cancelled(client):
    order_id = new_order(client, "MUG-001", 1)
    set_status(client, order_id, "paid")
    set_status(client, order_id, "shipped")

    assert client.post(f"/orders/{order_id}/cancel").status_code == 409
    assert stock_of("MUG-001") == 2  # nothing was given back


def test_a_cancelled_order_cannot_be_paid(client):
    order_id = new_order(client)
    client.post(f"/orders/{order_id}/cancel")
    assert set_status(client, order_id, "paid").status_code == 409


def test_the_dev_endpoint_is_off_unless_enabled(client, monkeypatch):
    monkeypatch.setattr(main, "DEV_ENDPOINTS", False)
    order_id = new_order(client)
    assert set_status(client, order_id, "shipped").status_code == 404


def test_simultaneous_cancels_release_stock_only_once(client, monkeypatch):
    monkeypatch.setattr(order_logic, "DEMO_DELAY_SECONDS", 0.05)  # widen the race window
    order_id = new_order(client, "MUG-001", 2)
    cancellers = 10
    barrier = threading.Barrier(cancellers)

    def canceller(_):
        barrier.wait()
        with SessionLocal() as db:
            return cancel_order(db, order_id).status

    with ThreadPoolExecutor(max_workers=cancellers) as pool:
        results = list(pool.map(canceller, range(cancellers)))

    assert results == ["cancelled"] * cancellers
    assert stock_of("MUG-001") == 3  # given back once, not ten times
    assert len(client.get(f"/orders/{order_id}/events").json()) == 2


def test_a_cancel_and_a_shipment_cannot_both_win(client, monkeypatch):
    monkeypatch.setattr(order_logic, "DEMO_DELAY_SECONDS", 0.05)
    order_id = new_order(client, "MUG-001", 1)
    set_status(client, order_id, "paid")
    barrier = threading.Barrier(2)

    def try_cancel():
        barrier.wait()
        with SessionLocal() as db:
            try:
                cancel_order(db, order_id)
                return "cancelled"
            except InvalidTransition:
                return "rejected"

    def try_ship():
        barrier.wait()
        with SessionLocal() as db:
            try:
                order = lock_order(db, order_id)
                change_status(db, order, "shipped")
                db.commit()
                return "shipped"
            except InvalidTransition:
                return "rejected"

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(try_cancel), pool.submit(try_ship)]
        results = [future.result() for future in futures]

    # Exactly one of the two may win
    assert sorted(results) in (["cancelled", "rejected"], ["rejected", "shipped"])

    with SessionLocal() as db:
        status = db.scalar(select(Order.status).where(Order.id == order_id))
    if status == "cancelled":
        assert stock_of("MUG-001") == 3
    else:
        assert status == "shipped"
        assert stock_of("MUG-001") == 2