import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from database import SessionLocal
from models import Product


def stock_of(sku):
    with SessionLocal() as db:
        return db.scalar(select(Product.stock).where(Product.sku == sku))


def order_body(*items, email="lesley@example.com"):
    return {
        "customer_email": email,
        "items": [{"sku": sku, "quantity": quantity} for sku, quantity in items],
    }


def test_health(client):
    assert client.get("/health").json() == {"status": "ok"}


def test_products_are_listed(client):
    products = client.get("/products").json()
    assert [p["sku"] for p in products] == ["MOUSE-001", "LAMP-001", "MUG-001"]
    assert products[0]["stock"] == 10


def test_creating_an_order_reduces_stock(client):
    response = client.post("/orders", json=order_body(("MOUSE-001", 2)))
    assert response.status_code == 201
    body = response.json()
    assert body["status"] == "pending"
    assert body["total_cents"] == 2 * 24999
    assert stock_of("MOUSE-001") == 8


def test_order_keeps_the_price_it_was_bought_at(client):
    order_id = client.post("/orders", json=order_body(("MOUSE-001", 1))).json()["id"]
    with SessionLocal() as db:
        db.execute(text("UPDATE products SET price_cents = 99999 WHERE sku = 'MOUSE-001'"))
        db.commit()
    item = client.get(f"/orders/{order_id}").json()["items"][0]
    assert item["unit_price_cents"] == 24999


def test_not_enough_stock_returns_409_and_changes_nothing(client):
    response = client.post("/orders", json=order_body(("LAMP-001", 100)))
    assert response.status_code == 409
    assert stock_of("LAMP-001") == 5
    assert client.get("/orders").json() == []


def test_unknown_product_returns_404(client):
    response = client.post("/orders", json=order_body(("NOPE-999", 1)))
    assert response.status_code == 404


def test_a_failed_order_changes_nothing_at_all(client):
    # The mouse is fine, but the second line fails. Neither stock may change.
    response = client.post("/orders", json=order_body(("MOUSE-001", 1), ("LAMP-001", 99)))
    assert response.status_code == 409
    assert stock_of("MOUSE-001") == 10
    assert stock_of("LAMP-001") == 5


def test_repeated_products_are_merged_into_one_line(client):
    response = client.post("/orders", json=order_body(("MOUSE-001", 1), ("MOUSE-001", 2)))
    assert response.status_code == 201
    items = response.json()["items"]
    assert len(items) == 1
    assert items[0]["quantity"] == 3
    assert stock_of("MOUSE-001") == 7


@pytest.mark.parametrize(
    "body",
    [
        {"customer_email": "not-an-email", "items": [{"sku": "MOUSE-001", "quantity": 1}]},
        {"customer_email": "lesley@example.com", "items": []},
        {"customer_email": "lesley@example.com", "items": [{"sku": "MOUSE-001", "quantity": 0}]},
        {"customer_email": "lesley@example.com", "items": [{"sku": "MOUSE-001", "quantity": 101}]},
    ],
)
def test_invalid_orders_are_rejected_with_422(client, body):
    assert client.post("/orders", json=body).status_code == 422


def test_an_order_can_be_fetched_by_id(client):
    order_id = client.post("/orders", json=order_body(("MUG-001", 1))).json()["id"]
    body = client.get(f"/orders/{order_id}").json()
    assert body["items"][0]["sku"] == "MUG-001"
    assert body["customer_email"] == "lesley@example.com"


def test_unknown_order_returns_404(client):
    assert client.get("/orders/999").status_code == 404


def test_orders_are_listed_newest_first_and_limited(client):
    for _ in range(3):
        client.post("/orders", json=order_body(("MOUSE-001", 1)))
    listing = client.get("/orders", params={"limit": 2}).json()
    assert [order["id"] for order in listing] == [3, 2]


def test_the_database_itself_refuses_negative_stock():
    with SessionLocal() as db:
        with pytest.raises(IntegrityError):
            db.execute(text("UPDATE products SET stock = -1 WHERE sku = 'MUG-001'"))
            db.commit()