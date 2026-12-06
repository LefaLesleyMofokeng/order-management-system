import os
import threading
import time
from types import SimpleNamespace

import pytest
import requests
from dotenv import load_dotenv

load_dotenv()

TEST_URL = os.getenv("TEST_DATABASE_URL")
if not TEST_URL:
    raise RuntimeError("TEST_DATABASE_URL is not set. Add it to your .env file.")
if not TEST_URL.rsplit("/", 1)[-1].endswith("_test"):
    raise RuntimeError("Refusing to run: the test database name must end with _test")

# Point the application at the TEST database BEFORE it is imported
os.environ["DATABASE_URL"] = TEST_URL

from fastapi.testclient import TestClient
from sqlalchemy import text

import main
import payments
from database import SessionLocal, engine
from models import Base, Product

STARTING_PRODUCTS = [
    ("MOUSE-001", "Wireless Mouse", 24999, 10),
    ("LAMP-001", "Desk Lamp", 19999, 5),
    ("MUG-001", "Limited Edition Mug", 14999, 3),
]


class FakeProvider:
    """Stands in for the payment provider. It remembers charges and refunds by key."""

    def __init__(self):
        self.lock = threading.Lock()
        self.charges = {}
        self.refunds = {}
        self.calls = 0          # charge requests
        self.refund_calls = 0   # refund requests
        self.delay = 0.0
        self.mode = "ok"        # "ok", or "timeout" (charges, then never answers in time)
        self.fail_refunds = 0   # the next N refund requests fail with a 503
        self.offline = False    # True: every call fails, as if the provider were down

    def post(self, url, json=None, headers=None, timeout=None):
        if self.offline:
            raise requests.ConnectionError("provider offline")
        key = headers["Idempotency-Key"]
        if url.endswith("/refunds"):
            return self._refund(key, json)
        return self._charge(key, json)

    def _charge(self, key, json):
        with self.lock:
            self.calls += 1
            if key not in self.charges:
                declined = json["token"] == "tok_declined"
                self.charges[key] = {
                    "id": f"ch_{len(self.charges) + 1}",
                    "status": "declined" if declined else "succeeded",
                    "reason": "card_declined" if declined else None,
                    "amount_cents": json["amount_cents"],
                }
            result = self.charges[key]
        time.sleep(self.delay)
        if self.mode == "timeout":
            raise requests.Timeout("simulated timeout")
        return SimpleNamespace(status_code=200, json=lambda: result)

    def _refund(self, key, json):
        with self.lock:
            self.refund_calls += 1
            if self.fail_refunds > 0:
                self.fail_refunds -= 1
                return SimpleNamespace(status_code=503, json=lambda: {"detail": "unavailable"})
            if key not in self.refunds:
                self.refunds[key] = {
                    "id": f"re_{len(self.refunds) + 1}",
                    "status": "refunded",
                    "charge_id": json["charge_id"],
                    "amount_cents": json["amount_cents"],
                }
            result = self.refunds[key]
        return SimpleNamespace(status_code=200, json=lambda: result)

    def get(self, url, headers=None, timeout=None):
        if self.offline:
            raise requests.ConnectionError("provider offline")
        key = url.rsplit("/", 1)[-1]
        charge = self.charges.get(key)
        if charge is None:
            return SimpleNamespace(status_code=404, json=lambda: {"detail": "No charge for that key"})
        return SimpleNamespace(status_code=200, json=lambda: charge)

    def succeeded_count(self):
        return sum(1 for charge in self.charges.values() if charge["status"] == "succeeded")


@pytest.fixture(scope="session", autouse=True)
def create_schema():
    """Once per test run: build the tables from scratch in the test database."""
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield
    engine.dispose()


@pytest.fixture(autouse=True)
def fresh_data(create_schema):
    """Before every test: empty the tables and insert the same three products."""
    with engine.begin() as conn:
        conn.execute(
            text(
                "TRUNCATE shipment_updates, shipments, notifications, processed_events, "
                "outbox_events, idempotency_keys, payments, order_events, order_items, "
                "orders, products RESTART IDENTITY CASCADE"
            )
        )
            
        
    with SessionLocal() as db:
        for sku, name, price_cents, stock in STARTING_PRODUCTS:
            db.add(Product(sku=sku, name=name, price_cents=price_cents, stock=stock))
        db.commit()


@pytest.fixture(autouse=True)
def fake_provider(monkeypatch):
    """Every test talks to a fake provider, never to the network."""
    fake = FakeProvider()
    monkeypatch.setattr(payments, "_post", fake.post)
    monkeypatch.setattr(payments, "_get", fake.get)
    return fake


@pytest.fixture
def client():
    return TestClient(main.app)

