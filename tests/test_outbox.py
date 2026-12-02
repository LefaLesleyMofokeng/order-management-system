import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import func, select, update

import consumers
import main
import relay
from database import SessionLocal
from models import Notification, OutboxEvent, ProcessedEvent


class FakeBroker:
    """Stands in for Redis and Celery. It can fail, and it can hand events to the consumer."""

    def __init__(self):
        self.lock = threading.Lock()
        self.sent = []
        self.fail_next = 0
        self.deliver = False  # True: also run the consumer, like a real worker would

    def __call__(self, event):
        with self.lock:
            if self.fail_next > 0:
                self.fail_next -= 1
                raise ConnectionError("broker down")
            message = relay.event_message(event)
            self.sent.append(message)
        if self.deliver:
            with SessionLocal() as db:
                consumers.process_event(db, message)


@pytest.fixture
def broker(monkeypatch):
    fake = FakeBroker()
    monkeypatch.setattr(relay, "send_to_broker", fake)
    return fake


def new_order(client, sku="MOUSE-001", quantity=1):
    body = {
        "customer_email": "lesley@example.com",
        "items": [{"sku": sku, "quantity": quantity}],
    }
    return client.post("/orders", json=body).json()["id"]


def pay(client, order_id):
    return client.post(
        f"/orders/{order_id}/pay",
        json={"payment_token": "tok_ok"},
        headers={"Idempotency-Key": uuid.uuid4().hex},
    )


def outbox_types():
    with SessionLocal() as db:
        return list(db.scalars(select(OutboxEvent.event_type).order_by(OutboxEvent.id)))


def count(model):
    with SessionLocal() as db:
        return db.scalar(select(func.count()).select_from(model))


def first_event_message():
    with SessionLocal() as db:
        event = db.scalar(select(OutboxEvent).order_by(OutboxEvent.id))
        return relay.event_message(event)


def test_creating_an_order_writes_an_order_created_event(client):
    order_id = new_order(client)
    with SessionLocal() as db:
        event = db.scalar(select(OutboxEvent))
    assert event.event_type == "order.created"
    assert event.order_id == order_id
    assert event.payload["customer_email"] == "lesley@example.com"
    assert event.payload["status"] == "pending"
    assert event.published_at is None


def test_paying_adds_an_order_paid_event(client):
    order_id = new_order(client)
    pay(client, order_id)
    assert outbox_types() == ["order.created", "order.paid"]


def test_a_failed_order_writes_no_event(client):
    body = {
        "customer_email": "lesley@example.com",
        "items": [{"sku": "LAMP-001", "quantity": 100}],
    }
    assert client.post("/orders", json=body).status_code == 409
    assert outbox_types() == []


def test_an_illegal_status_change_writes_no_event(client, monkeypatch):
    monkeypatch.setattr(main, "DEV_ENDPOINTS", True)
    order_id = new_order(client)
    response = client.post(f"/dev/orders/{order_id}/status", json={"status": "shipped"})
    assert response.status_code == 409
    assert outbox_types() == ["order.created"]


def test_the_relay_publishes_events_in_order_and_marks_them(client, broker):
    order_id = new_order(client)
    pay(client, order_id)

    published, error = relay.publish_pending()

    assert (published, error) == (2, None)
    assert [m["type"] for m in broker.sent] == ["order.created", "order.paid"]
    assert relay.publish_pending() == (0, None)  # nothing is published twice
    with SessionLocal() as db:
        events = db.scalars(select(OutboxEvent).order_by(OutboxEvent.id)).all()
    assert all(e.published_at is not None for e in events)
    assert [e.attempts for e in events] == [1, 1]


def test_a_broker_outage_keeps_the_events_and_the_relay_retries(client, broker):
    order_id = new_order(client)
    pay(client, order_id)
    broker.fail_next = 1

    published, error = relay.publish_pending()

    assert published == 0
    assert "broker down" in error
    with SessionLocal() as db:
        events = db.scalars(select(OutboxEvent).order_by(OutboxEvent.id)).all()
    assert all(e.published_at is None for e in events)
    assert [e.attempts for e in events] == [1, 0]  # it stopped at the first failure
    assert "broker down" in events[0].last_error

    assert relay.publish_pending() == (2, None)  # the broker is back: nothing was lost
    assert [m["type"] for m in broker.sent] == ["order.created", "order.paid"]


def test_the_api_keeps_working_while_the_broker_is_down(client, broker):
    broker.fail_next = 1000
    order_id = new_order(client)

    assert pay(client, order_id).status_code == 200
    assert client.get(f"/orders/{order_id}").json()["status"] == "paid"
    relay.publish_pending()  # fails, harmlessly
    assert client.get("/outbox/stats").json()["pending"] == 2


def test_two_relays_at_once_publish_each_event_once(client, broker):
    for _ in range(10):
        new_order(client)
    relays = 4
    barrier = threading.Barrier(relays)

    def run_relay(_):
        barrier.wait()
        return relay.publish_pending()

    with ThreadPoolExecutor(max_workers=relays) as pool:
        list(pool.map(run_relay, range(relays)))

    ids = [m["id"] for m in broker.sent]
    assert len(ids) == 10
    assert len(set(ids)) == 10  # no event was published twice


def test_a_consumer_sends_the_notification(client, broker):
    broker.deliver = True
    order_id = new_order(client)
    relay.publish_pending()

    notes = client.get(f"/orders/{order_id}/notifications").json()
    assert [n["subject"] for n in notes] == [f"We received your order #{order_id}"]
    assert notes[0]["to"] == "lesley@example.com"


def test_the_same_event_delivered_twice_sends_one_email(client, broker):
    broker.deliver = True
    order_id = new_order(client)
    pay(client, order_id)
    relay.publish_pending()

    # Pretend the relay crashed after publishing, before it could mark the events
    with SessionLocal() as db:
        db.execute(update(OutboxEvent).values(published_at=None))
        db.commit()
    relay.publish_pending()

    assert len(broker.sent) == 4  # every event went out twice
    assert count(Notification) == 2  # but each email was created once


def test_five_copies_of_one_event_at_once_send_one_email(client):
    new_order(client)
    event = first_event_message()
    copies = 5
    barrier = threading.Barrier(copies)

    def deliver(_):
        barrier.wait()
        with SessionLocal() as db:
            return consumers.process_event(db, event)

    with ThreadPoolExecutor(max_workers=copies) as pool:
        results = list(pool.map(deliver, range(copies)))

    assert results.count("processed") == 1
    assert results.count("duplicate") == copies - 1
    assert count(Notification) == 1


def test_a_consumer_failure_rolls_back_the_claim_so_a_retry_works(client, monkeypatch):
    new_order(client)
    event = first_event_message()
    real = consumers.build_notification
    calls = {"n": 0}

    def flaky(message):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")
        return real(message)

    monkeypatch.setattr(consumers, "build_notification", flaky)

    with SessionLocal() as db:
        with pytest.raises(RuntimeError):
            consumers.process_event(db, event)
    assert count(ProcessedEvent) == 0  # the claim was rolled back with the failed work

    with SessionLocal() as db:
        assert consumers.process_event(db, event) == "processed"  # the retry succeeds
    assert count(Notification) == 1


def test_the_whole_order_story_sends_each_email_once(client, broker, monkeypatch):
    monkeypatch.setattr(main, "DEV_ENDPOINTS", True)
    broker.deliver = True
    order_id = new_order(client)
    pay(client, order_id)
    client.post(f"/dev/orders/{order_id}/status", json={"status": "shipped"})
    client.post(f"/dev/orders/{order_id}/status", json={"status": "delivered"})

    relay.publish_pending()
    relay.publish_pending()  # a second pass must not change anything

    kinds = [n["kind"] for n in client.get(f"/orders/{order_id}/notifications").json()]
    assert kinds == ["order.created", "order.paid", "order.shipped", "order.delivered"]


def test_outbox_stats_and_notification_endpoints(client, broker):
    order_id = new_order(client)
    assert client.get("/outbox/stats").json()["pending"] == 1

    broker.deliver = True
    relay.publish_pending()

    stats = client.get("/outbox/stats").json()
    assert stats["pending"] == 0
    assert stats["published"] == 1
    notes = client.get(f"/orders/{order_id}/notifications").json()
    assert [n["kind"] for n in notes] == ["order.created"]
    assert client.get("/orders/999/notifications").status_code == 404