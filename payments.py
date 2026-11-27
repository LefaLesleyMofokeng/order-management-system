import hashlib
import os
from datetime import datetime, timedelta, timezone

import requests
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from models import IdempotencyKey, Payment
from order_logic import InvalidTransition, OrderNotFound, change_status, lock_order

PROVIDER_URL = os.getenv("PAYMENT_PROVIDER_URL", "http://127.0.0.1:9000")
PROVIDER_TIMEOUT_SECONDS = float(os.getenv("PAYMENT_TIMEOUT_SECONDS", "3"))

# A payment in one of these states "occupies" the order: no second payment may start
ACTIVE_PAYMENT_STATES = ("pending", "unknown", "succeeded")

# The function that makes the HTTP call. Tests replace it with a fake.
_post = requests.post
_get = requests.get


class ProviderUnreachable(Exception):
    """The provider did not answer in time. We do NOT know if the card was charged."""


def charge_provider(amount_cents: int, token: str, provider_key: str) -> dict:
    try:
        response = _post(
            f"{PROVIDER_URL}/charges",
            json={"amount_cents": amount_cents, "token": token},
            headers={"Idempotency-Key": provider_key},
            timeout=PROVIDER_TIMEOUT_SECONDS,
        )
    except requests.RequestException as error:
        raise ProviderUnreachable(str(error)) from error
    if response.status_code >= 500:
        raise ProviderUnreachable(f"provider error {response.status_code}")
    return response.json()


def _hash_request(order_id: int, token: str) -> str:
    return hashlib.sha256(f"{order_id}:{token}".encode()).hexdigest()


def _stored_response(db: Session, idem_key: str, request_hash: str):
    """The key already exists: replay the saved answer, or explain the conflict."""
    record = db.scalar(
        select(IdempotencyKey)
        .where(IdempotencyKey.key == idem_key)
        .execution_options(populate_existing=True)
    )
    if record is None:
        return 409, {"detail": "Please retry this request"}, False
    if record.request_hash != request_hash:
        return 422, {"detail": "This Idempotency-Key was already used for a different request"}, False
    if record.state == "completed":
        return record.response_status, record.response_body, True
    return 409, {"detail": "A request with this Idempotency-Key is still being processed. Retry shortly."}, False


def pay_order(db: Session, order_id: int, idem_key: str, token: str):
    """Pay for an order. Returns (http_status, body, replayed)."""
    request_hash = _hash_request(order_id, token)

    # ---------- Phase 1: claim the key, check the order, record a pending payment ----------

    keys_table = IdempotencyKey.__table__
    claimed = db.execute(
        pg_insert(keys_table)
        .values(key=idem_key, request_hash=request_hash, state="in_progress")
        .on_conflict_do_nothing(index_elements=["key"])
        .returning(keys_table.c.key)
    ).scalar_one_or_none()
    if claimed is None:  # nothing was inserted: someone already used this key
        db.rollback()
        return _stored_response(db, idem_key, request_hash)

    try:
        order = lock_order(db, order_id)
    except OrderNotFound:
        db.rollback()  # also gives the key back: it was never really used
        return 404, {"detail": "Order not found"}, False

    if order.status != "pending":
        db.rollback()
        return 409, {"detail": f"Order is '{order.status}'; only pending orders can be paid"}, False

    active = db.scalar(
        select(Payment.id).where(
            Payment.order_id == order.id,
            Payment.status.in_(ACTIVE_PAYMENT_STATES),
        )
    )
    if active is not None:
        db.rollback()
        return 409, {"detail": "A payment for this order is already in progress or complete"}, False

    payment = Payment(order_id=order.id, amount_cents=order.total_cents, status="pending")
    db.add(payment)
    db.flush()  # gives the payment its id
    amount = order.total_cents
    payment_id = payment.id
    db.commit()  # saves the key, the pending payment, and releases the order lock

    # ---------- Phase 2: call the provider (no database transaction is open) ----------
    provider_key = f"order-{order_id}-payment-{payment_id}"
    try:
        result = charge_provider(amount, token, provider_key)
        if result.get("status") == "succeeded":
            outcome, reference, reason = "succeeded", result.get("id"), None
        else:
            outcome, reference = "failed", result.get("id")
            reason = result.get("reason") or "provider rejected the request"
    except ProviderUnreachable as error:
        outcome, reference, reason = "unknown", None, str(error)[:200]


    # ---------- Phase 3: record the outcome and save the answer under the key ----------
    order = lock_order(db, order_id)
    payment = db.scalar(
        select(Payment)
        .where(Payment.id == payment_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )

    if payment.status == "pending":  # the normal case: we are the first to settle it
        payment.status = outcome
        payment.provider_reference = reference
        payment.failure_reason = reason
        if outcome == "succeeded":
            try:
                change_status(db, order, "paid", note=f"payment {payment_id} succeeded")
            except InvalidTransition:
                # Charged, but the order can no longer be paid: compensate by refunding
                payment.status = "refund_pending"
                payment.failure_reason = f"order was '{order.status}' when the payment arrived"
    # else: the reconciler already settled this payment while we waited. Keep its result.

    if payment.status == "succeeded":
        http_status, detail = 200, "payment succeeded"
    elif payment.status == "failed":
        http_status, detail = 402, f"payment declined: {payment.failure_reason}"
    elif payment.status in ("refund_pending", "refunded"):
        http_status, detail = 409, "the payment arrived too late for this order and is being refunded"
    else:
        http_status = 202
        detail = "the provider did not answer in time; the payment status is unknown and will be checked"

    body = {
        "payment_id": payment_id,
        "payment_status": payment.status,
        "order_id": order_id,
        "order_status": order.status,
        "amount_cents": amount,
        "detail": detail,
    }

    record = db.scalar(select(IdempotencyKey).where(IdempotencyKey.key == idem_key))
    record.state = "completed"
    record.response_status = http_status
    record.response_body = body
    db.commit()
    return http_status, body, False

def lookup_charge(provider_key: str):
    """Ask the provider what happened to a payment. Returns None if it has no record."""
    try:
        response = _get(
            f"{PROVIDER_URL}/charges/by-key/{provider_key}",
            timeout=PROVIDER_TIMEOUT_SECONDS,
        )
    except requests.RequestException as error:
        raise ProviderUnreachable(str(error)) from error
    if response.status_code == 404:
        return None
    if response.status_code >= 500:
        raise ProviderUnreachable(f"provider error {response.status_code}")
    return response.json()


def refund_provider(charge_id: str, amount_cents: int, provider_key: str) -> dict:
    try:
        response = _post(
            f"{PROVIDER_URL}/refunds",
            json={"charge_id": charge_id, "amount_cents": amount_cents},
            headers={"Idempotency-Key": provider_key},
            timeout=PROVIDER_TIMEOUT_SECONDS,
        )
    except requests.RequestException as error:
        raise ProviderUnreachable(str(error)) from error
    if response.status_code >= 500:
        raise ProviderUnreachable(f"provider error {response.status_code}")
    return response.json()


def process_refund(db: Session, payment_id: int) -> str:
    """Try to refund one payment. Returns its status afterwards.

    Safe to run many times, even at the same moment: the provider key is stable,
    so the provider can never refund the same payment twice.
    """
    payment = db.scalar(
        select(Payment).where(Payment.id == payment_id).execution_options(populate_existing=True)
    )
    if payment is None or payment.status != "refund_pending":
        status = payment.status if payment else "missing"
        db.rollback()
        return status
    charge_id = payment.provider_reference
    amount = payment.amount_cents
    refund_key = f"refund-payment-{payment_id}"
    db.rollback()  # no lock or transaction is held while we talk to the provider

    try:
        result = refund_provider(charge_id, amount, refund_key)
    except ProviderUnreachable:
        return "refund_pending"  # the reconciler will try again later
    if result.get("status") != "refunded":
        return "refund_pending"

    payment = db.scalar(
        select(Payment)
        .where(Payment.id == payment_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if payment.status == "refund_pending":
        payment.status = "refunded"
    status = payment.status
    db.commit()
    return status


def process_refunds_for_order(db: Session, order_id: int) -> None:
    """Try to refund every refund_pending payment of one order (best effort)."""
    ids = db.scalars(
        select(Payment.id).where(Payment.order_id == order_id, Payment.status == "refund_pending")
    ).all()
    db.rollback()
    for payment_id in ids:
        process_refund(db, payment_id)


def _settle_stuck_payment(db: Session, payment_id: int, order_id: int) -> str:
    """Ask the provider about one stuck payment and settle it. Returns what happened."""
    provider_key = f"order-{order_id}-payment-{payment_id}"
    try:
        charge = lookup_charge(provider_key)
    except ProviderUnreachable:
        return "still_unknown"  # try again on the next pass

    order = lock_order(db, order_id)
    payment = db.scalar(
        select(Payment)
        .where(Payment.id == payment_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if payment.status not in ("pending", "unknown"):
        db.rollback()  # someone else settled it first
        return "already_settled"

    if charge is not None and charge.get("status") == "succeeded":
        payment.status = "succeeded"
        payment.provider_reference = charge["id"]
        payment.failure_reason = None  # the earlier timeout note no longer applies
        try:
            change_status(db, order, "paid", note=f"payment {payment_id} settled by reconciler")
        except InvalidTransition:
            payment.status = "refund_pending"
            payment.failure_reason = f"order was '{order.status}' when the charge was found"
        outcome = "settled_succeeded"
    else:
        payment.status = "failed"
        payment.failure_reason = (charge or {}).get("reason") or "the provider has no record of this payment"
        outcome = "settled_failed"
    db.commit()
    return outcome


def reconcile(db: Session, min_age_seconds: float = 10) -> dict:
    """Settle stuck payments and finish refunds that did not complete.

    min_age_seconds keeps us from touching a payment whose request may still be running.
    """
    summary = {
        "settled_succeeded": 0,
        "settled_failed": 0,
        "still_unknown": 0,
        "already_settled": 0,
        "refunded": 0,
        "refunds_pending": 0,
    }
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=min_age_seconds)

    stuck = db.execute(
        select(Payment.id, Payment.order_id).where(
            Payment.status.in_(("pending", "unknown")),
            Payment.created_at <= cutoff,
        )
    ).all()
    db.rollback()
    for payment_id, order_id in stuck:
        summary[_settle_stuck_payment(db, payment_id, order_id)] += 1

    owed = db.scalars(select(Payment.id).where(Payment.status == "refund_pending")).all()
    db.rollback()
    for payment_id in owed:
        status = process_refund(db, payment_id)
        summary["refunded" if status == "refunded" else "refunds_pending"] += 1

    return summary

