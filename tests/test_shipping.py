import hashlib
import hmac
import json
import random
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import requests
from sqlalchemy import select

import consumers
import main
import relay
import shipping
from database import SessionLocal
from models import OutboxEvent, Shipment

STATUSES = ["picked_up", "in_transit", "out_for_delivery", "delivered"]
FULL_STORY = [(None, "pending"), ("pending", "paid"), ("paid", "shipped"), ("shipped", "delivered")]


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


@pytest.fixture
def courier(monkeypatch):
    fake = FakeCourier()
    monkeypatch.setattr(shipping, "_post", fake.post)
    return fake


def new_order(client):
    body = {
        "customer_email": "lesley@example.com",
        "items": [{"sku": "MOUSE-001", "quantity": 1}],
    }
    return client.post("/orders", json=body).json()["id"]


def pay(client, order_id):
    return client.post(
        f"/orders/{order_id}/pay",
        json={"payment_token": "tok_ok"},
        headers={"Idempotency-Key": uuid.uuid4().hex},
    )


def paid_event(order_id):
    with SessionLocal() as db:
        event = db.scalar(
            select(OutboxEvent).where(
                OutboxEvent.order_id == order_id, OutboxEvent.event_type == "order.paid"
            )
        )
        return relay.event_message(event)


def paid_order_with_shipment(client):
    order_id = new_order(client)
    pay(client, order_id)
    with SessionLocal() as db:
        shipping.process_event(db, paid_event(order_id))
    tracking = client.get(f"/orders/{order_id}/shipment").json()["tracking_number"]
    return order_id, tracking


def signed(update, secret=None):
    body = json.dumps(update).encode()
    key = (secret or main.COURIER_WEBHOOK_SECRET).encode()
    signature = "sha256=" + hmac.new(key, body, hashlib.sha256).hexdigest()
    return {"content": body, "headers": {"X-Signature": signature, "Content-Type": "application/json"}}


def update_for(tracking, status, event_id=None):
    return {
        "event_id": event_id or uuid.uuid4().hex,
        "tracking_number": tracking,
        "status": status,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }


def send(client, tracking, status, event_id=None):
    return client.post("/webhooks/courier", **signed(update_for(tracking, status, event_id)))


def order_status(client, order_id):
    return client.get(f"/orders/{order_id}").json()["status"]


def order_history(client, order_id):
    events = client.get(f"/orders/{order_id}/events").json()
    return [(e["from"], e["to"]) for e in events]


def test_a_paid_event_creates_a_shipment_and_requests_a_pickup(client, courier):
    order_id = new_order(client)
    pay(client, order_id)
    with SessionLocal() as db:
        assert shipping.process_event(db, paid_event(order_id)) == "created"

    shipment = client.get(f"/orders/{order_id}/shipment").json()
    assert shipment["status"] == "created"
    assert shipment["tracking_number"] == "TRK0001"
    assert len(courier.pickups) == 1


def test_processing_the_paid_event_twice_creates_one_shipment(client, courier):
    order_id = new_order(client)
    pay(client, order_id)
    event = paid_event(order_id)
    with SessionLocal() as db:
        assert shipping.process_event(db, event) == "created"
    with SessionLocal() as db:
        assert shipping.process_event(db, event) == "exists"
    assert len(courier.pickups) == 1


def test_a_paid_event_for_a_cancelled_order_creates_no_shipment(client, courier):
    order_id = new_order(client)
    pay(client, order_id)
    assert client.post(f"/orders/{order_id}/cancel").status_code == 200

    with SessionLocal() as db:
        assert shipping.process_event(db, paid_event(order_id)) == "skipped"
    assert client.get(f"/orders/{order_id}/shipment").status_code == 404
    assert len(courier.pickups) == 0


def test_cancelling_is_refused_once_a_shipment_exists(client, courier):
    order_id, _ = paid_order_with_shipment(client)
    assert client.post(f"/orders/{order_id}/cancel").status_code == 409
    assert order_status(client, order_id) == "paid"


def test_a_failed_pickup_request_is_retried(client, courier):
    order_id = new_order(client)
    pay(client, order_id)
    courier.fail_next = 1
    with SessionLocal() as db:
        with pytest.raises(requests.ConnectionError):
            shipping.process_event(db, paid_event(order_id))

    assert client.get(f"/orders/{order_id}/shipment").json()["tracking_number"] is None
    with SessionLocal() as db:
        assert shipping.retry_pickups(db, min_age_seconds=0) == 1
    assert client.get(f"/orders/{order_id}/shipment").json()["tracking_number"] == "TRK0001"


def test_a_bad_or_missing_signature_is_rejected(client, courier):
    order_id, tracking = paid_order_with_shipment(client)
    wrong = client.post("/webhooks/courier", **signed(update_for(tracking, "picked_up"), secret="wrong"))
    assert wrong.status_code == 401
    unsigned = client.post(
        "/webhooks/courier", content=json.dumps(update_for(tracking, "picked_up")).encode()
    )
    assert unsigned.status_code == 401
    assert order_status(client, order_id) == "paid"  # nothing changed


def test_an_update_for_an_unknown_tracking_number_is_refused(client):
    assert send(client, "TRK-NOPE", "picked_up").status_code == 404


def test_updates_move_the_order_forward(client, courier):
    order_id, tracking = paid_order_with_shipment(client)

    assert send(client, tracking, "picked_up").json() == {"result": "applied"}
    assert order_status(client, order_id) == "shipped"
    assert send(client, tracking, "in_transit").json() == {"result": "applied"}
    assert send(client, tracking, "delivered").json() == {"result": "applied"}

    assert order_status(client, order_id) == "delivered"
    assert client.get(f"/orders/{order_id}/shipment").json()["status"] == "delivered"


def test_a_duplicate_update_is_ignored(client, courier):
    order_id, tracking = paid_order_with_shipment(client)

    first = send(client, tracking, "picked_up", event_id="evt-1")
    second = send(client, tracking, "picked_up", event_id="evt-1")

    assert first.json()["result"] == "applied"
    assert second.json()["result"] == "duplicate"
    assert order_history(client, order_id).count(("paid", "shipped")) == 1
    assert len(client.get(f"/orders/{order_id}/shipment").json()["updates"]) == 1


def test_delivered_arriving_first_still_ends_in_the_right_state(client, courier):
    order_id, tracking = paid_order_with_shipment(client)

    results = [send(client, tracking, status).json()["result"] for status in reversed(STATUSES)]

    assert results == ["applied", "stale", "stale", "stale"]
    assert order_status(client, order_id) == "delivered"
    assert order_history(client, order_id) == FULL_STORY


@pytest.mark.parametrize("seed", range(5))
def test_any_arrival_order_ends_in_the_right_state(client, courier, seed):
    order_id, tracking = paid_order_with_shipment(client)
    updates = STATUSES[:]
    random.Random(seed).shuffle(updates)

    for status in updates:
        assert send(client, tracking, status).status_code == 200

    assert order_status(client, order_id) == "delivered"
    assert client.get(f"/orders/{order_id}/shipment").json()["status"] == "delivered"
    assert order_history(client, order_id) == FULL_STORY


def test_the_same_update_sent_six_times_at_once_is_applied_once(client, courier):
    order_id, tracking = paid_order_with_shipment(client)
    copies = 6
    barrier = threading.Barrier(copies)

    def deliver(_):
        barrier.wait()
        with SessionLocal() as db:
            return shipping.apply_courier_update(
                db, "evt-same", tracking, "picked_up", datetime.now(timezone.utc)
            )

    with ThreadPoolExecutor(max_workers=copies) as pool:
        results = list(pool.map(deliver, range(copies)))

    assert results.count("applied") == 1
    assert results.count("duplicate") == copies - 1
    assert order_history(client, order_id).count(("paid", "shipped")) == 1


def test_all_four_updates_at_once_cannot_corrupt_the_order(client, courier):
    order_id, tracking = paid_order_with_shipment(client)
    barrier = threading.Barrier(len(STATUSES))

    def deliver(status):
        barrier.wait()
        with SessionLocal() as db:
            return shipping.apply_courier_update(
                db, f"evt-{status}", tracking, status, datetime.now(timezone.utc)
            )

    with ThreadPoolExecutor(max_workers=len(STATUSES)) as pool:
        results = list(pool.map(deliver, STATUSES))

    assert set(results) <= {"applied", "stale"}
    assert "applied" in results
    assert order_status(client, order_id) == "delivered"
    assert order_history(client, order_id) == FULL_STORY


def test_the_whole_story_sends_each_email_once(client, courier, monkeypatch):
    def deliver_to_all_consumers(event):
        message = relay.event_message(event)
        with SessionLocal() as db:
            consumers.process_event(db, message)
        with SessionLocal() as db:
            shipping.process_event(db, message)

    monkeypatch.setattr(relay, "send_to_broker", deliver_to_all_consumers)

    order_id = new_order(client)
    pay(client, order_id)
    relay.publish_pending()  # created + paid: the shipping consumer makes the shipment

    tracking = client.get(f"/orders/{order_id}/shipment").json()["tracking_number"]
    for status in STATUSES:
        send(client, tracking, status)
    relay.publish_pending()  # shipped + delivered
    relay.publish_pending()  # a second pass must change nothing

    kinds = [n["kind"] for n in client.get(f"/orders/{order_id}/notifications").json()]
    assert kinds == ["order.created", "order.paid", "order.shipped", "order.delivered"]


def test_the_shipment_endpoint_shows_which_updates_were_applied(client, courier):
    order_id = new_order(client)
    assert client.get(f"/orders/{order_id}/shipment").status_code == 404

    order_id, tracking = paid_order_with_shipment(client)
    send(client, tracking, "delivered")
    send(client, tracking, "picked_up")  # arrives late

    updates = client.get(f"/orders/{order_id}/shipment").json()["updates"]
    assert [(u["status"], u["applied"]) for u in updates] == [("delivered", True), ("picked_up", False)]