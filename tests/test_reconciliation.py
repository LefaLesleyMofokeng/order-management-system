import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import select

from database import SessionLocal
from models import Payment
from payments import process_refund, reconcile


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


def run_reconciler(min_age=0):
    with SessionLocal() as db:
        return reconcile(db, min_age)


def payment_statuses(client, order_id):
    return [p["status"] for p in client.get(f"/orders/{order_id}/payments").json()]


def order_status(client, order_id):
    return client.get(f"/orders/{order_id}").json()["status"]


def stock_of(client, sku):
    products = client.get("/products").json()
    return next(p["stock"] for p in products if p["sku"] == sku)


def test_reconciler_settles_a_timeout_where_the_card_was_charged(client, fake_provider):
    fake_provider.mode = "timeout"
    order_id = new_order(client)
    assert pay(client, order_id).status_code == 202
    assert payment_statuses(client, order_id) == ["unknown"]

    fake_provider.mode = "ok"  # the provider is reachable again
    summary = run_reconciler()

    assert summary["settled_succeeded"] == 1
    assert order_status(client, order_id) == "paid"
    assert payment_statuses(client, order_id) == ["succeeded"]
    assert fake_provider.succeeded_count() == 1  # charged once, settled once

    payment = client.get(f"/orders/{order_id}/payments").json()[0]
    assert payment["failure_reason"] is None  # the old timeout note must not linger


def test_reconciler_settles_a_payment_the_provider_never_received(client, fake_provider):
    fake_provider.offline = True
    order_id = new_order(client)
    assert pay(client, order_id).status_code == 202  # we could not reach the provider

    fake_provider.offline = False
    summary = run_reconciler()

    assert summary["settled_failed"] == 1
    assert order_status(client, order_id) == "pending"
    assert payment_statuses(client, order_id) == ["failed"]
    assert fake_provider.succeeded_count() == 0  # no money moved

    assert pay(client, order_id).status_code == 200  # the customer can simply pay again
    assert order_status(client, order_id) == "paid"


def test_reconciler_leaves_young_payments_alone(client, fake_provider):
    fake_provider.mode = "timeout"
    order_id = new_order(client)
    pay(client, order_id)
    fake_provider.mode = "ok"

    summary = run_reconciler(min_age=3600)  # nothing is an hour old
    assert sum(summary.values()) == 0
    assert payment_statuses(client, order_id) == ["unknown"]


def test_reconciler_waits_while_the_provider_is_still_unreachable(client, fake_provider):
    fake_provider.mode = "timeout"
    order_id = new_order(client)
    pay(client, order_id)

    fake_provider.offline = True
    assert run_reconciler()["still_unknown"] == 1
    assert payment_statuses(client, order_id) == ["unknown"]

    fake_provider.offline = False
    fake_provider.mode = "ok"
    assert run_reconciler()["settled_succeeded"] == 1
    assert order_status(client, order_id) == "paid"


def test_running_the_reconciler_twice_changes_nothing_the_second_time(client, fake_provider):
    fake_provider.mode = "timeout"
    order_id = new_order(client)
    pay(client, order_id)
    fake_provider.mode = "ok"

    run_reconciler()
    second = run_reconciler()

    assert sum(second.values()) == 0
    assert len(client.get(f"/orders/{order_id}/events").json()) == 2  # created, paid


def test_cancelling_a_paid_order_refunds_the_customer(client, fake_provider):
    order_id = new_order(client, "MUG-001", 1)
    assert pay(client, order_id).status_code == 200
    assert stock_of(client, "MUG-001") == 2

    response = client.post(f"/orders/{order_id}/cancel")

    assert response.status_code == 200
    assert order_status(client, order_id) == "cancelled"
    assert stock_of(client, "MUG-001") == 3
    assert payment_statuses(client, order_id) == ["refunded"]
    assert len(fake_provider.refunds) == 1


def test_a_failed_refund_is_retried_by_the_reconciler(client, fake_provider):
    order_id = new_order(client, "MUG-001", 1)
    pay(client, order_id)
    fake_provider.fail_refunds = 1

    assert client.post(f"/orders/{order_id}/cancel").status_code == 200
    assert payment_statuses(client, order_id) == ["refund_pending"]  # money still owed
    assert stock_of(client, "MUG-001") == 3

    summary = run_reconciler()
    assert summary["refunded"] == 1
    assert payment_statuses(client, order_id) == ["refunded"]
    assert len(fake_provider.refunds) == 1


def test_a_refund_never_happens_twice(client, fake_provider):
    order_id = new_order(client, "MUG-001", 1)
    pay(client, order_id)
    client.post(f"/orders/{order_id}/cancel")
    client.post(f"/orders/{order_id}/cancel")  # a repeated cancel
    run_reconciler()

    assert payment_statuses(client, order_id) == ["refunded"]
    assert len(fake_provider.refunds) == 1
    assert stock_of(client, "MUG-001") == 3  # stock given back once


def test_cancelling_is_refused_while_a_payment_is_unsettled(client, fake_provider):
    fake_provider.mode = "timeout"
    order_id = new_order(client, "MUG-001", 1)
    pay(client, order_id)

    assert client.post(f"/orders/{order_id}/cancel").status_code == 409
    assert order_status(client, order_id) == "pending"
    assert stock_of(client, "MUG-001") == 2  # nothing was released

    fake_provider.mode = "ok"
    run_reconciler()  # settles the payment: the order is paid
    assert client.post(f"/orders/{order_id}/cancel").status_code == 200
    assert payment_statuses(client, order_id) == ["refunded"]
    assert stock_of(client, "MUG-001") == 3


def test_a_charge_found_for_a_cancelled_order_is_refunded(client, fake_provider):
    order_id = new_order(client)
    client.post(f"/orders/{order_id}/cancel")
    with SessionLocal() as db:
        payment = Payment(order_id=order_id, amount_cents=24999, status="unknown")
        db.add(payment)
        db.commit()
        payment_id = payment.id
    # The provider DID charge the card, though the order is already cancelled
    fake_provider.charges[f"order-{order_id}-payment-{payment_id}"] = {
        "id": "ch_late",
        "status": "succeeded",
        "reason": None,
        "amount_cents": 24999,
    }

    summary = run_reconciler()

    assert summary["settled_succeeded"] == 1
    assert summary["refunded"] == 1
    assert payment_statuses(client, order_id) == ["refunded"]
    assert order_status(client, order_id) == "cancelled"


def test_two_reconcilers_at_once_settle_a_payment_only_once(client, fake_provider):
    fake_provider.mode = "timeout"
    order_id = new_order(client)
    pay(client, order_id)
    fake_provider.mode = "ok"

    runners = 5
    barrier = threading.Barrier(runners)

    def runner(_):
        barrier.wait()
        return run_reconciler()

    with ThreadPoolExecutor(max_workers=runners) as pool:
        summaries = list(pool.map(runner, range(runners)))

    assert sum(s["settled_succeeded"] for s in summaries) == 1
    assert order_status(client, order_id) == "paid"
    assert len(client.get(f"/orders/{order_id}/events").json()) == 2


def test_two_refund_runs_at_once_refund_only_once(client, fake_provider):
    order_id = new_order(client, "MUG-001", 1)
    pay(client, order_id)
    fake_provider.fail_refunds = 1
    client.post(f"/orders/{order_id}/cancel")  # the first refund attempt fails
    with SessionLocal() as db:
        payment_id = db.scalar(select(Payment.id).where(Payment.order_id == order_id))

    runners = 5
    barrier = threading.Barrier(runners)

    def runner(_):
        barrier.wait()
        with SessionLocal() as db:
            return process_refund(db, payment_id)

    with ThreadPoolExecutor(max_workers=runners) as pool:
        results = list(pool.map(runner, range(runners)))

    assert set(results) == {"refunded"}
    assert len(fake_provider.refunds) == 1  # one refund, however many tried
    assert payment_statuses(client, order_id) == ["refunded"]