from collections import Counter, defaultdict

from sqlalchemy import select
from sqlalchemy.orm import Session

from models import (
    IdempotencyKey,
    Notification,
    Order,
    OrderEvent,
    OrderItem,
    OutboxEvent,
    Payment,
    ProcessedEvent,
    Product,
    Shipment,
    ShipmentUpdate,
)
from shipping import RANK

PAID_STATUSES = ("paid", "shipped", "delivered")
CONSUMERS = ("notifications", "shipping")

# The order status that each shipment status implies
ORDER_STATUS_FOR_SHIPMENT = {
    "created": "paid",
    "picked_up": "shipped",
    "in_transit": "shipped",
    "out_for_delivery": "shipped",
    "delivered": "delivered",
}


def check_invariants(db: Session, initial_stock: dict, quiescent: bool = True) -> list:
    """Return a list of broken promises (empty means the system is consistent).

    Some promises hold at every moment. Others only hold once all the background work
    has finished: those are checked only when quiescent is True.
    """
    problems = []
    orders = {order.id: order for order in db.scalars(select(Order))}

    # 1. Stock: what is on the shelf plus what is reserved must equal what we started with
    products = db.scalars(select(Product)).all()
    sku_by_id = {product.id: product.sku for product in products}
    reserved = Counter()
    for item in db.scalars(select(OrderItem)):
        if orders[item.order_id].status != "cancelled":
            reserved[sku_by_id[item.product_id]] += item.quantity
    for product in products:
        expected = initial_stock.get(product.sku)
        if expected is not None and product.stock + reserved[product.sku] != expected:
            problems.append(
                f"stock mismatch for {product.sku}: on the shelf {product.stock} + "
                f"reserved {reserved[product.sku]} != started with {expected}"
            )

    # 2. Payments
    payments_by_order = defaultdict(list)
    for payment in db.scalars(select(Payment)):
        payments_by_order[payment.order_id].append(payment)
        if quiescent and payment.status in ("pending", "unknown", "refund_pending"):
            problems.append(f"payment {payment.id} is still {payment.status}")
    for order in orders.values():
        succeeded = sum(1 for p in payments_by_order[order.id] if p.status == "succeeded")
        if succeeded > 1:
            problems.append(f"order {order.id} was charged {succeeded} times")
        if order.status in PAID_STATUSES and succeeded != 1:
            problems.append(f"order {order.id} is {order.status} but has {succeeded} succeeded payments")
        if order.status == "cancelled" and succeeded:
            problems.append(f"order {order.id} is cancelled but has a succeeded payment")
        if order.status == "pending" and succeeded:
            problems.append(f"order {order.id} is pending but has a succeeded payment")

    # 3. Every status change must have exactly one outbox event
    outbox = db.scalars(select(OutboxEvent)).all()
    expected_events = Counter()
    for event in db.scalars(select(OrderEvent)):
        # The very first history row (no "from" status) is announced as order.created
        event_type = "order.created" if event.from_status is None else f"order.{event.to_status}"
        expected_events[(event.order_id, event_type)] += 1
    actual_events = Counter((event.order_id, event.event_type) for event in outbox)
    if expected_events != actual_events:
        problems.append(
            "outbox does not match order history: "
            f"missing {dict(expected_events - actual_events)}, "
            f"extra {dict(actual_events - expected_events)}"
        )

    # 4. Shipments: they agree with their order, and updates only ever moved forward
    shipments = {shipment.order_id: shipment for shipment in db.scalars(select(Shipment))}
    updates_by_shipment = defaultdict(list)
    for shipment_update in db.scalars(select(ShipmentUpdate).order_by(ShipmentUpdate.received_at)):
        updates_by_shipment[shipment_update.shipment_id].append(shipment_update)
    for order in orders.values():
        shipment = shipments.get(order.id)
        if shipment is None:
            if quiescent and order.status in PAID_STATUSES:
                problems.append(f"order {order.id} is {order.status} but has no shipment")
            continue
        if order.status == "cancelled":
            problems.append(f"order {order.id} is cancelled but has a shipment")
        if quiescent and shipment.tracking_number is None:
            problems.append(f"shipment {shipment.id} never got a tracking number")
        if order.status != ORDER_STATUS_FOR_SHIPMENT[shipment.status]:
            problems.append(
                f"order {order.id} is {order.status} but its shipment is {shipment.status}"
            )
        applied = [u for u in updates_by_shipment[shipment.id] if u.applied]
        ranks = [RANK[u.status] for u in applied]
        if ranks != sorted(set(ranks)):
            problems.append(
                f"shipment {shipment.id} applied updates out of order: {[u.status for u in applied]}"
            )
        last_applied = applied[-1].status if applied else "created"
        if shipment.status != last_applied:
            problems.append(
                f"shipment {shipment.id} is {shipment.status} but its last applied update was {last_applied}"
            )

    # 5. Things that are only true once everything has settled
    if quiescent:
        done = {(m.event_id, m.consumer) for m in db.scalars(select(ProcessedEvent))}
        for event in outbox:
            if event.published_at is None:
                problems.append(f"outbox event {event.id} ({event.event_type}) was never published")
            for consumer in CONSUMERS:
                if (event.id, consumer) not in done:
                    problems.append(
                        f"outbox event {event.id} ({event.event_type}) was not fully processed by {consumer}"
                    )
        notified = Counter((n.order_id, n.kind) for n in db.scalars(select(Notification)))
        if notified != actual_events:
            problems.append(
                "notifications do not match events: "
                f"missing {dict(actual_events - notified)}, extra {dict(notified - actual_events)}"
            )
        for key in db.scalars(select(IdempotencyKey)):
            if key.state != "completed":
                problems.append(f"idempotency key {key.key} was left {key.state}")

    return problems