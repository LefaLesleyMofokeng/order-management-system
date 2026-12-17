import json
import logging
import re
import uuid

from sqlalchemy import select

import celery_app
import main
import relay
from database import SessionLocal
from logging_setup import JsonFormatter
from models import OutboxEvent


def new_order(client, headers=None):
    body = {
        "customer_email": "lesley@example.com",
        "items": [{"sku": "MOUSE-001", "quantity": 1}],
    }
    return client.post("/orders", json=body, headers=headers or {}).json()["id"]


def database_down():
    raise ConnectionError("database down")


def test_ready_reports_ready_when_the_database_answers(client):
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_ready_reports_unavailable_when_the_database_is_down(client, monkeypatch):
    monkeypatch.setattr(main, "check_database", database_down)
    assert client.get("/ready").status_code == 503


def test_health_does_not_depend_on_the_database(client, monkeypatch):
    monkeypatch.setattr(main, "check_database", database_down)
    assert client.get("/health").status_code == 200


def test_a_request_id_sent_by_the_caller_is_echoed_back(client):
    response = client.get("/health", headers={"X-Request-ID": "trace-42"})
    assert response.headers["x-request-id"] == "trace-42"


def test_a_request_id_is_made_up_when_none_is_sent(client):
    response = client.get("/health")
    assert re.fullmatch(r"[0-9a-f]{12}", response.headers["x-request-id"])


def test_an_unsafe_request_id_is_replaced(client):
    response = client.get("/health", headers={"X-Request-ID": "bad id with spaces"})
    returned = response.headers["x-request-id"]
    assert returned != "bad id with spaces"
    assert re.fullmatch(r"[A-Za-z0-9._-]{1,64}", returned)


def test_the_request_id_travels_with_the_events(client):
    order_id = new_order(client, headers={"X-Request-ID": "trace-create-1"})
    client.post(
        f"/orders/{order_id}/pay",
        json={"payment_token": "tok_ok"},
        headers={"Idempotency-Key": uuid.uuid4().hex, "X-Request-ID": "trace-pay-1"},
    )
    with SessionLocal() as db:
        ids = {e.event_type: e.payload["request_id"] for e in db.scalars(select(OutboxEvent))}
    assert ids == {"order.created": "trace-create-1", "order.paid": "trace-pay-1"}


def test_the_worker_logs_the_request_id_carried_by_the_event(client, caplog):
    new_order(client, headers={"X-Request-ID": "trace-worker-1"})
    with SessionLocal() as db:
        event = relay.event_message(db.scalar(select(OutboxEvent)))

    with caplog.at_level(logging.INFO, logger="events"):
        celery_app.handle_event.run(event)

    lines = [record for record in caplog.records if record.name == "events"]
    assert len(lines) == 2  # "handling event" and "handled event"
    assert all(getattr(record, "request_id", None) == "trace-worker-1" for record in lines)


def test_json_log_lines_contain_the_fields_we_search_by():
    record = logging.LogRecord("events", logging.INFO, __file__, 1, "handled event", None, None)
    record.request_id = "abc"
    record.order_id = 7
    data = json.loads(JsonFormatter("worker").format(record))
    assert data["service"] == "worker"
    assert data["message"] == "handled event"
    assert data["request_id"] == "abc"
    assert data["order_id"] == 7

    