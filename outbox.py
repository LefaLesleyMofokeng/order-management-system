from sqlalchemy.orm import Session

from models import Order, OutboxEvent

from logging_setup import request_id_var


def add_outbox_event(db: Session, event_type: str, order: Order) -> None:
    """Record an event in the SAME transaction as the change that caused it."""
    db.add(
        OutboxEvent(
            event_type=event_type,
            order_id=order.id,
            payload={
                "order_id": order.id,
                "status": order.status,
                "customer_email": order.customer_email,
                "total_cents": order.total_cents,
                "request_id": request_id_var.get(),
            },
        )
    )

    