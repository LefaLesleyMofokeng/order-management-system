import os
import time

from sqlalchemy import select
from sqlalchemy.orm import Session

from models import Order, OrderEvent, Payment, Product, Shipment
from outbox import add_outbox_event

# Demo only: a pause that makes races easy to reproduce in tests
DEMO_DELAY_SECONDS = float(os.getenv("DEMO_DELAY_SECONDS", "0"))

# The state machine: for each status, the statuses it may move to
ALLOWED_TRANSITIONS = {
    "pending": {"paid", "cancelled"},
    "paid": {"shipped", "cancelled"},
    "shipped": {"delivered"},
    "delivered": set(),
    "cancelled": set(),
}


class OrderNotFound(Exception):
    pass


class InvalidTransition(Exception):
    def __init__(self, current, wanted):
        super().__init__(f"Cannot change an order from '{current}' to '{wanted}'")
        self.current = current
        self.wanted = wanted


class PaymentInProgress(Exception):
    """A payment for this order has not been settled yet."""


class ShipmentInProgress(Exception):
    """The order has already been handed to shipping."""


def lock_order(db: Session, order_id: int) -> Order:
    """Load an order and lock its row until the transaction ends."""
    order = db.scalar(
        select(Order)
        .where(Order.id == order_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if order is None:
        raise OrderNotFound(order_id)
    return order


def change_status(db: Session, order: Order, new_status: str, note: str | None = None):
    """Move an order to a new status if the state machine allows it.

    Records an event. The caller must hold the order lock and commit afterwards.
    """
    if new_status not in ALLOWED_TRANSITIONS.get(order.status, set()):
        raise InvalidTransition(order.status, new_status)
    db.add(
        OrderEvent(
            order_id=order.id,
            from_status=order.status,
            to_status=new_status,
            note=note,
        )
    )
    order.status = new_status
    add_outbox_event(db, f"order.{new_status}", order)  # saved together with the status change


def cancel_order(db: Session, order_id: int) -> Order:
    """Cancel an order, put its stock back, and mark any payment for refund.

    Safe to call twice.
    """
    order = lock_order(db, order_id)

    if order.status == "cancelled":
        return order  # already done: change nothing, and never release stock twice

    # A payment that is still being settled could succeed at any moment: wait for it
    in_flight = db.scalar(
        select(Payment.id).where(
            Payment.order_id == order.id,
            Payment.status.in_(("pending", "unknown")),
        )
    )
    if in_flight is not None:
        raise PaymentInProgress(order.id)
    
    # Once a shipment exists, cancelling would need the courier to stop the parcel
    has_shipment = db.scalar(select(Shipment.id).where(Shipment.order_id == order.id))
    if has_shipment is not None:
        raise ShipmentInProgress(order.id)

    change_status(db, order, "cancelled", note="cancelled by customer")
    time.sleep(DEMO_DELAY_SECONDS)  # demo only

    # Lock the products in a fixed order (by id), then give the stock back
    product_ids = sorted({item.product_id for item in order.items})
    products = db.scalars(
        select(Product)
        .where(Product.id.in_(product_ids))
        .order_by(Product.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    ).all()
    by_id = {product.id: product for product in products}
    for item in order.items:
        by_id[item.product_id].stock += item.quantity

    # Compensation: if the customer already paid, the money must go back.
    # We record that in the SAME transaction as the cancellation, so a crash can
    # never leave an order cancelled with no refund planned.
    paid = db.scalar(
        select(Payment)
        .where(Payment.order_id == order.id, Payment.status == "succeeded")
        .with_for_update()
    )
    if paid is not None:
        paid.status = "refund_pending"

    db.commit()
    db.refresh(order)
    return order