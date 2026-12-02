from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from models import Notification, ProcessedEvent

CONSUMER = "notifications"

SUBJECTS = {
    "order.created": "We received your order #{order_id}",
    "order.paid": "Payment received for order #{order_id}",
    "order.shipped": "Your order #{order_id} has shipped",
    "order.delivered": "Your order #{order_id} was delivered",
    "order.cancelled": "Your order #{order_id} was cancelled",
}


def build_notification(event: dict):
    template = SUBJECTS.get(event["type"])
    if template is None:
        return None  # an event type this consumer does not care about
    return Notification(
        order_id=event["order_id"],
        customer_email=event["payload"]["customer_email"],
        kind=event["type"],
        subject=template.format(order_id=event["order_id"]),
    )


def process_event(db: Session, event: dict) -> str:
    """Handle one event. Safe to call many times with the same event."""
    table = ProcessedEvent.__table__

    # Step 1: claim the event. If another delivery already claimed it, do nothing.
    claimed = db.execute(
        pg_insert(table)
        .values(event_id=event["id"], consumer=CONSUMER)
        .on_conflict_do_nothing(index_elements=["event_id", "consumer"])
        .returning(table.c.event_id)
    ).scalar_one_or_none()
    if claimed is None:
        db.rollback()
        return "duplicate"

    # Step 2: do the work in the SAME transaction as the claim.
    # If the work fails, the claim is rolled back too, so a retry starts fresh.
    notification = build_notification(event)
    if notification is not None:
        db.add(notification)
    db.commit()
    return "processed"