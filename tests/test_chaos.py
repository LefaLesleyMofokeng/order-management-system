import hashlib
import hmac
import json
import random
import threading
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import requests
from sqlalchemy import func, select, update

import consumers
import main
import relay
import shipping
from conftest import STARTING_PRODUCTS
from database import SessionLocal
from invariants import check_invariants
from models import OutboxEvent, Payment, Shipment
from payments import reconcile as reconcile_payments

PRODUCT_SKUS = [sku for sku, _, _, _ in STARTING_PRODUCTS]
STATUSES = ["picked_up", "in_transit", "out_for_delivery", "delivered"]
MAX_ORDERS = 25


class FakeCourier:
    """Stands in for the courier's pickup API. It remembers pickups by idempotency key."""

    def __init__(self):
        self.lock = threading.Lock()
        self.pickups = {}
        self.fail_next = 0

    def post(self, url, json=None, headers=None, timeout=None):
        with self.lock:
            if self.fail_next > 0:
                self.fail_next -= 1
                raise requests.ConnectionError("courier offline")
            key = headers["Idempotency-Key"]
            if key not in self.pickups:
                self.pickups[key] = {
                    "tracking_number": f"TRK{len(self.pickups) + 1:04d}",
                    "order_id": json["order_id"],
                }
            info = self.pickups[key]
        return SimpleNamespace(status_code=200, json=lambda: info)


def signed(update_payload):
    body = json.dumps(update_payload).encode()
    key = main.COURIER_WEBHOOK_SECRET.encode()
    signature = "sha256=" + hmac.new(key, body, hashlib.sha256).hexdigest()
    return {"content": body, "headers": {"X-Signature": signature, "Content-Type": "application/json"}}


class Chaos:
    """Random actions against the whole system, with faults switched on and off along the way."""

    ACTIONS = [
        ("create_order", 10),
        ("pay", 14),
        ("cancel", 4),
        ("shake_provider", 4),
        ("shake_courier", 3),
        ("shake_broker", 4),
        ("relay_pass", 14),
        ("reconcile", 6),
        ("courier_update", 8),
        ("forget_published_marks", 2),
    ]

    def __init__(self, seed, client, provider, courier):
        self.rng = random.Random(seed)
        self.client = client
        self.provider = provider
        self.courier = courier
        self.broker_down = False
        self.lossy = False
        self.consumer_crash_rate = 0.0
        self.orders = []
        self.keys = {}
        self.sent_updates = {}

    # ---- the message broker, with faults ----
    def deliver(self, event):
        if self.broker_down:
            raise ConnectionError("broker down")
        if self.lossy:
            return  # the broker "accepts" the message and then loses it
        message = relay.event_message(event)
        with SessionLocal() as db:
            consumers.process_event(db, message)
        if self.rng.random() < self.consumer_crash_rate:
            raise RuntimeError("consumer crashed")
        with SessionLocal() as db:
            shipping.process_event(db, message)

    # ---- actions ----
    def create_order(self):
        if len(self.orders) >= MAX_ORDERS:
            return
        body = {
            "customer_email": "chaos@example.com",
            "items": [{"sku": self.rng.choice(PRODUCT_SKUS), "quantity": self.rng.randint(1, 2)}],
        }
        response = self.client.post("/orders", json=body)
        if response.status_code == 201:
            self.orders.append(response.json()["id"])

    def pay(self):
        if not self.orders:
            return
        order_id = self.rng.choice(self.orders)
        used = self.keys.setdefault(order_id, [])
        if used and self.rng.random() < 0.4:
            key = self.rng.choice(used)  # a client retrying with the same key
        else:
            key = uuid.uuid4().hex
            used.append(key)
        token = self.rng.choice(["tok_ok", "tok_ok", "tok_ok", "tok_declined"])
        self.client.post(
            f"/orders/{order_id}/pay",
            json={"payment_token": token},
            headers={"Idempotency-Key": key},
        )

    def cancel(self):
        if self.orders:
            self.client.post(f"/orders/{self.rng.choice(self.orders)}/cancel")

    def shake_provider(self):
        self.provider.mode = self.rng.choice(["ok", "ok", "timeout"])
        self.provider.offline = self.rng.random() < 0.25
        self.provider.fail_refunds = self.rng.choice([0, 0, 1, 2])

    def shake_courier(self):
        self.courier.fail_next = self.rng.choice([0, 0, 1, 2])

    def shake_broker(self):
        self.broker_down = self.rng.random() < 0.3
        self.lossy = self.rng.random() < 0.3
        self.consumer_crash_rate = self.rng.choice([0.0, 0.0, 0.3])

    def relay_pass(self):
        relay.publish_pending()

    def reconcile(self):
        with SessionLocal() as db:
            reconcile_payments(db, 0)
        with SessionLocal() as db:
            shipping.retry_pickups(db, 0)

    def courier_update(self):
        with SessionLocal() as db:
            trackings = list(
                db.scalars(select(Shipment.tracking_number).where(Shipment.tracking_number.is_not(None)))
            )
        if not trackings:
            return
        if self.sent_updates and self.rng.random() < 0.3:
            event_id, (tracking, status) = self.rng.choice(list(self.sent_updates.items()))  # a repeat
        else:
            tracking = self.rng.choice(trackings)
            status = self.rng.choice(STATUSES)
            event_id = uuid.uuid4().hex
            self.sent_updates[event_id] = (tracking, status)
        payload = {
            "event_id": event_id,
            "tracking_number": tracking,
            "status": status,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
        }
        self.client.post("/webhooks/courier", **signed(payload))

    def forget_published_marks(self):
        """As if the relay crashed after publishing, before it could record that."""
        with SessionLocal() as db:
            ids = list(db.scalars(select(OutboxEvent.id).where(OutboxEvent.published_at.is_not(None))))
            for event_id in self.rng.sample(ids, min(len(ids), self.rng.randint(1, 3))):
                db.execute(update(OutboxEvent).where(OutboxEvent.id == event_id).values(published_at=None))
            db.commit()

    # ---- running ----
    def run(self, steps):
        names = [name for name, _ in self.ACTIONS]
        weights = [weight for _, weight in self.ACTIONS]
        for _ in range(steps):
            getattr(self, self.rng.choices(names, weights)[0])()

    def quiesce(self):
        """Switch every fault off and let the background work finish."""
        self.provider.mode = "ok"
        self.provider.offline = False
        self.provider.fail_refunds = 0
        self.courier.fail_next = 0
        self.broker_down = False
        self.lossy = False
        self.consumer_crash_rate = 0.0
        for _ in range(30):
            with SessionLocal() as db:
                summary = reconcile_payments(db, 0)
            with SessionLocal() as db:
                pickups = shipping.retry_pickups(db, 0)
            redriven = relay.redrive_unprocessed(0)
            published, error = relay.publish_pending(limit=1000)
            assert error is None, error
            if sum(summary.values()) + pickups + redriven + published == 0:
                return
        pytest.fail("the system never settled")


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_random_failures_never_lose_or_duplicate_anything(client, fake_provider, monkeypatch, seed):
    courier = FakeCourier()
    monkeypatch.setattr(shipping, "_post", courier.post)
    chaos = Chaos(seed, client, fake_provider, courier)
    monkeypatch.setattr(relay, "send_to_broker", chaos.deliver)

    chaos.run(steps=200)
    chaos.quiesce()

    # The test must really have done something
    assert len(chaos.orders) >= 5
    assert fake_provider.succeeded_count() >= 2

    initial = {sku: stock for sku, _, _, stock in STARTING_PRODUCTS}
    with SessionLocal() as db:
        problems = check_invariants(db, initial, quiescent=True)
        # Money: what the provider really charged and refunded must match our records
        charged_in_our_books = db.scalar(
            select(func.count())
            .select_from(Payment)
            .where(Payment.status.in_(("succeeded", "refund_pending", "refunded")))
        )
        refunded_in_our_books = db.scalar(
            select(func.count()).select_from(Payment).where(Payment.status == "refunded")
        )
    if fake_provider.succeeded_count() != charged_in_our_books:
        problems.append(
            f"provider charged {fake_provider.succeeded_count()} cards, our books say {charged_in_our_books}"
        )
    if len(fake_provider.refunds) != refunded_in_our_books:
        problems.append(
            f"provider refunded {len(fake_provider.refunds)}, our books say {refunded_in_our_books}"
        )

    assert problems == [], f"seed {seed}:\n" + "\n".join(problems)