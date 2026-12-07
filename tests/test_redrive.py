import consumers
import relay
import shipping
from database import SessionLocal


class LossyBroker:
    """Accepts every message and then loses it."""

    def __init__(self):
        self.sent = []

    def __call__(self, event):
        self.sent.append(relay.event_message(event))


def deliver_to_everyone(event):
    message = relay.event_message(event)
    with SessionLocal() as db:
        consumers.process_event(db, message)
    with SessionLocal() as db:
        shipping.process_event(db, message)


def new_order(client):
    body = {
        "customer_email": "lesley@example.com",
        "items": [{"sku": "MOUSE-001", "quantity": 1}],
    }
    return client.post("/orders", json=body).json()["id"]


def test_an_event_the_broker_lost_is_republished(client, monkeypatch):
    order_id = new_order(client)
    monkeypatch.setattr(relay, "send_to_broker", LossyBroker())
    assert relay.publish_pending() == (1, None)  # "published", but nobody ever handled it
    assert client.get(f"/orders/{order_id}/notifications").json() == []

    assert relay.redrive_unprocessed(older_than_seconds=0) == 1
    monkeypatch.setattr(relay, "send_to_broker", deliver_to_everyone)
    assert relay.publish_pending() == (1, None)

    notes = client.get(f"/orders/{order_id}/notifications").json()
    assert [n["kind"] for n in notes] == ["order.created"]
    assert relay.redrive_unprocessed(older_than_seconds=0) == 0  # handled now: nothing to do


def test_young_events_are_given_time_to_be_processed(client, monkeypatch):
    new_order(client)
    monkeypatch.setattr(relay, "send_to_broker", LossyBroker())
    relay.publish_pending()
    assert relay.redrive_unprocessed(older_than_seconds=3600) == 0


def test_an_event_missing_one_consumer_is_republished(client, monkeypatch):
    new_order(client)

    def only_notifications(event):
        with SessionLocal() as db:
            consumers.process_event(db, relay.event_message(event))

    monkeypatch.setattr(relay, "send_to_broker", only_notifications)
    relay.publish_pending()
    assert relay.redrive_unprocessed(older_than_seconds=0) == 1  # shipping never finished