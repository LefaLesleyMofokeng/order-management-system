import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy.exc import IntegrityError

import pytest

from database import SessionLocal
from models import Payment
from payments import pay_order


def new_order(client, sku="MOUSE-001", quantity=1):
    body = {
        "customer_email": "lesley@example.com",
        "items": [{"sku": sku, "quantity": quantity}],
    }
    return client.post("/orders", json=body).json()["id"]


def pay(client, order_id, token="tok_ok", key=None):
    return client.post(
        f"/orders/{order_id}/pay",
        json={"payment_token": token},
        headers={"Idempotency-Key": key or uuid.uuid4().hex},
    )


def order_status(client, order_id):
    return client.get(f"/orders/{order_id}").json()["status"]


def test_a_successful_payment_marks_the_order_paid(client, fake_provider):
    order_id = new_order(client, "MUG-001", 2)
    response = pay(client, order_id)
    assert response.status_code == 200
    body = response.json()
    assert body["payment_status"] == "succeeded"
    assert body["order_status"] == "paid"
    assert body["amount_cents"] == 2 * 14999
    assert order_status(client, order_id) == "paid"
    assert fake_provider.succeeded_count() == 1
    events = client.get(f"/orders/{order_id}/events").json()
    assert [(e["from"], e["to"]) for e in events] == [(None, "pending"), ("pending", "paid")]


def test_a_declined_card_leaves_the_order_pending_and_can_be_retried(client, fake_provider):
    order_id = new_order(client)
    declined = pay(client, order_id, token="tok_declined", key="declined-key-1")
    assert declined.status_code == 402
    assert declined.json()["payment_status"] == "failed"
    assert order_status(client, order_id) == "pending"

    retry = pay(client, order_id, token="tok_ok", key="retry-key-0001")
    assert retry.status_code == 200
    assert order_status(client, order_id) == "paid"


def test_retrying_with_the_same_key_replays_the_answer(client, fake_provider):
    order_id = new_order(client)
    first = pay(client, order_id, key="same-key-0001")
    second = pay(client, order_id, key="same-key-0001")

    assert first.status_code == 200
    assert second.status_code == 200
    assert second.json() == first.json()
    assert second.headers["idempotent-replay"] == "true"
    assert fake_provider.calls == 1  # the provider was asked only once
    assert fake_provider.succeeded_count() == 1


def test_the_same_key_with_a_different_request_is_refused(client):
    order_id = new_order(client)
    assert pay(client, order_id, token="tok_ok", key="reused-key-01").status_code == 200
    assert pay(client, order_id, token="tok_declined", key="reused-key-01").status_code == 422


def test_a_missing_or_too_short_key_is_rejected(client):
    order_id = new_order(client)
    no_header = client.post(f"/orders/{order_id}/pay", json={"payment_token": "tok_ok"})
    assert no_header.status_code == 422
    assert pay(client, order_id, key="abc").status_code == 422


def test_an_already_paid_order_cannot_be_paid_again(client, fake_provider):
    order_id = new_order(client)
    assert pay(client, order_id).status_code == 200
    assert pay(client, order_id).status_code == 409
    assert fake_provider.succeeded_count() == 1


def test_a_cancelled_order_cannot_be_paid(client, fake_provider):
    order_id = new_order(client)
    client.post(f"/orders/{order_id}/cancel")
    assert pay(client, order_id).status_code == 409
    assert fake_provider.calls == 0  # the provider was never contacted


def test_a_failed_precondition_does_not_use_up_the_key(client):
    key = "shared-key-0001"
    assert pay(client, 999, key=key).status_code == 404  # no such order
    order_id = new_order(client)
    assert pay(client, order_id, key=key).status_code == 200  # the same key still works


def test_a_provider_timeout_leaves_the_payment_unknown_not_failed(client, fake_provider):
    fake_provider.mode = "timeout"
    order_id = new_order(client)

    first = pay(client, order_id, key="timeout-key-1")
    assert first.status_code == 202
    assert first.json()["payment_status"] == "unknown"
    assert order_status(client, order_id) == "pending"
    # The card WAS charged: the provider simply did not answer in time
    assert fake_provider.succeeded_count() == 1

    replay = pay(client, order_id, key="timeout-key-1")
    assert replay.status_code == 202
    assert replay.headers["idempotent-replay"] == "true"
    # A new key is refused while the payment is unsettled, so we cannot charge twice
    assert pay(client, order_id, key="timeout-key-2").status_code == 409
    assert fake_provider.succeeded_count() == 1


def test_a_double_click_with_the_same_key_charges_once(client, fake_provider):
    fake_provider.delay = 0.1  # keeps the first payment "in flight" while the others arrive
    order_id = new_order(client)
    clicks = 10
    barrier = threading.Barrier(clicks)

    def click(_):
        barrier.wait()
        with SessionLocal() as db:
            status, body, replayed = pay_order(db, order_id, "double-click-key", "tok_ok")
        return status

    with ThreadPoolExecutor(max_workers=clicks) as pool:
        codes = list(pool.map(click, range(clicks)))

    assert codes.count(200) >= 1
    assert set(codes) <= {200, 409}
    assert fake_provider.calls == 1
    assert fake_provider.succeeded_count() == 1
    assert order_status(client, order_id) == "paid"


def test_many_tabs_with_different_keys_still_charge_once(client, fake_provider):
    fake_provider.delay = 0.1
    order_id = new_order(client)
    tabs = 10
    barrier = threading.Barrier(tabs)

    def click(n):
        barrier.wait()
        with SessionLocal() as db:
            status, body, replayed = pay_order(db, order_id, f"tab-key-{n:04d}", "tok_ok")
        return status

    with ThreadPoolExecutor(max_workers=tabs) as pool:
        codes = list(pool.map(click, range(tabs)))

    assert codes.count(200) == 1
    assert set(codes) <= {200, 409}
    assert fake_provider.succeeded_count() == 1


def test_the_database_refuses_two_active_payments_for_one_order(client):
    order_id = new_order(client)
    with SessionLocal() as db:
        db.add(Payment(order_id=order_id, amount_cents=100, status="pending"))
        db.add(Payment(order_id=order_id, amount_cents=100, status="succeeded"))
        with pytest.raises(IntegrityError):
            db.commit()