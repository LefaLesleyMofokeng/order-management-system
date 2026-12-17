import hashlib
import hmac
import logging
import os
import re
import time
import uuid
from datetime import datetime
from typing import Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from database import engine, get_db
from logging_setup import configure_logging, request_id_var
from models import (
    Notification,
    Order,
    OrderEvent,
    OrderItem,
    OutboxEvent,
    Payment,
    Product,
    Shipment,
    ShipmentUpdate,
)
from order_logic import (
    InvalidTransition,
    OrderNotFound,
    PaymentInProgress,
    ShipmentInProgress,
    cancel_order,
    change_status,
    lock_order,
)
from outbox import add_outbox_event
from payments import pay_order, process_refunds_for_order
from shipping import apply_courier_update

app = FastAPI(title="Order Management System")

configure_logging("api")
http_logger = logging.getLogger("http")

# Only ids made of safe characters are accepted, so nobody can inject odd text into our logs
REQUEST_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


@app.middleware("http")
async def add_request_id(request: Request, call_next):
    """Give every request an id, keep it in the logs, and hand it back to the caller."""
    request_id = request.headers.get("X-Request-ID", "")
    if not REQUEST_ID_PATTERN.match(request_id):
        request_id = uuid.uuid4().hex[:12]  # missing or unsafe: make our own
    token = request_id_var.set(request_id)
    started = time.perf_counter()
    try:
        response = await call_next(request)
    finally:
        request_id_var.reset(token)
    response.headers["X-Request-ID"] = request_id
    http_logger.info(
        "request",
        extra={
            "request_id": request_id,
            "method": request.method,
            "path": request.url.path,
            "status": response.status_code,
            "duration_ms": round((time.perf_counter() - started) * 1000),
        },
    )
    return response

EMAIL_PATTERN = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"

# Demo only: a pause that widens the gap in which races can happen
DEMO_DELAY_SECONDS = float(os.getenv("DEMO_DELAY_SECONDS", "0"))

# Temporary helper endpoint until payments exist (switched on in .env)
DEV_ENDPOINTS = os.getenv("ENABLE_DEV_ENDPOINTS", "false").lower() == "true"

COURIER_WEBHOOK_SECRET = os.getenv("COURIER_WEBHOOK_SECRET", "dev-courier-secret")

if not COURIER_WEBHOOK_SECRET:
    raise RuntimeError("COURIER_WEBHOOK_SECRET must not be empty")

class OrderItemIn(BaseModel):
    sku: str = Field(min_length=1, max_length=40)
    quantity: int = Field(ge=1, le=100)


class OrderIn(BaseModel):
    customer_email: str = Field(pattern=EMAIL_PATTERN, max_length=200)
    items: list[OrderItemIn] = Field(min_length=1, max_length=20)


class DevStatusIn(BaseModel):
    status: Literal["shipped", "delivered"]  # 'paid' is only reachable by really paying


class PayIn(BaseModel):
    payment_token: str = Field(pattern=r"^tok_[a-z_]+$", max_length=40)


class CourierUpdateIn(BaseModel):
    event_id: str = Field(min_length=1, max_length=60)
    tracking_number: str = Field(min_length=1, max_length=40)
    status: Literal["picked_up", "in_transit", "out_for_delivery", "delivered"]
    occurred_at: datetime


def order_to_dict(order: Order) -> dict:
    return {
        "id": order.id,
        "customer_email": order.customer_email,
        "status": order.status,
        "total_cents": order.total_cents,
        "created_at": order.created_at,
        "items": [
            {
                "sku": item.product.sku,
                "name": item.product.name,
                "quantity": item.quantity,
                "unit_price_cents": item.unit_price_cents,
            }
            for item in order.items
        ],
    }


@app.get("/health")
def health_check():
    """Liveness: the process is alive. It deliberately does not look at the database."""
    return {"status": "ok"}


def check_database() -> None:
    with engine.connect() as connection:
        connection.execute(text("SELECT 1"))


@app.get("/ready")
def readiness_check():
    """Readiness: the API can do its job right now, which needs the database."""
    try:
        check_database()
    except Exception:
        raise HTTPException(status_code=503, detail="database unavailable")
    return {"status": "ready"}


@app.get("/products")
def list_products(db: Session = Depends(get_db)):
    products = db.scalars(select(Product).order_by(Product.id)).all()
    return [
        {
            "id": p.id,
            "sku": p.sku,
            "name": p.name,
            "price_cents": p.price_cents,
            "stock": p.stock,
        }
        for p in products
    ]


@app.post("/orders", status_code=201)
def create_order(order_in: OrderIn, db: Session = Depends(get_db)):
    # Merge repeated products, so each one is handled once
    wanted = {}
    for item in order_in.items:
        wanted[item.sku] = wanted.get(item.sku, 0) + item.quantity

    # Lock every product row this order needs, in a fixed order (by id).
    # The locks are held until we commit or roll back.
    products = db.scalars(
        select(Product)
        .where(Product.sku.in_(list(wanted)))
        .order_by(Product.id)
        .with_for_update()
    ).all()
    by_sku = {product.sku: product for product in products}

    order = Order(customer_email=order_in.customer_email, status="pending")
    order.events.append(
        OrderEvent(from_status=None, to_status="pending", note="order created")
    )
    total = 0

    for sku, quantity in wanted.items():
        product = by_sku.get(sku)
        if product is None:
            raise HTTPException(status_code=404, detail=f"Unknown product: {sku}")
        if product.stock < quantity:
            raise HTTPException(
                status_code=409,
                detail=f"Not enough stock for {sku} (only {product.stock} left)",
            )
        time.sleep(DEMO_DELAY_SECONDS)  # demo only: the row is locked, so nobody can sneak in
        product.stock -= quantity
        order.items.append(
            OrderItem(
                product_id=product.id,
                quantity=quantity,
                unit_price_cents=product.price_cents,
            )
        )
        total += product.price_cents * quantity

    order.total_cents = total
    db.add(order)
    db.flush()  # gives the order its id
    add_outbox_event(db, "order.created", order)  # saved together with the order
    db.commit()  # the commit releases the locks
    db.refresh(order)
    return order_to_dict(order)


@app.get("/orders/{order_id}")
def get_order(order_id: int, db: Session = Depends(get_db)):
    order = db.get(Order, order_id)
    if order is None:
        raise HTTPException(status_code=404, detail="Order not found")
    return order_to_dict(order)


@app.get("/orders")
def list_orders(limit: int = Query(10, ge=1, le=50), db: Session = Depends(get_db)):
    orders = db.scalars(select(Order).order_by(Order.id.desc()).limit(limit)).all()
    return [order_to_dict(order) for order in orders]


@app.get("/orders/{order_id}/events")
def get_order_events(order_id: int, db: Session = Depends(get_db)):
    if db.get(Order, order_id) is None:
        raise HTTPException(status_code=404, detail="Order not found")
    events = db.scalars(
        select(OrderEvent).where(OrderEvent.order_id == order_id).order_by(OrderEvent.id)
    ).all()
    return [
        {
            "from": event.from_status,
            "to": event.to_status,
            "note": event.note,
            "at": event.created_at,
        }
        for event in events
    ]


@app.post("/orders/{order_id}/cancel")
def cancel(order_id: int, db: Session = Depends(get_db)):
    try:
        order = cancel_order(db, order_id)
    except OrderNotFound:
        raise HTTPException(status_code=404, detail="Order not found")
    except PaymentInProgress:
        raise HTTPException(
            status_code=409,
            detail="A payment for this order is still being settled. Try again shortly.",
        )
    except ShipmentInProgress:
        raise HTTPException(
            status_code=409,
            detail="This order has already been handed to shipping and can no longer be cancelled.",
        )
    except InvalidTransition as error:
        raise HTTPException(status_code=409, detail=str(error))
    # Best effort: if the provider is down, the reconciler finishes the refund later
    process_refunds_for_order(db, order_id)
    return order_to_dict(order)


@app.post("/dev/orders/{order_id}/status")
def dev_set_status(order_id: int, body: DevStatusIn, db: Session = Depends(get_db)):
    """Temporary helper: moves an order along the state machine by hand."""
    if not DEV_ENDPOINTS:
        raise HTTPException(status_code=404, detail="Not found")
    try:
        order = lock_order(db, order_id)
        change_status(db, order, body.status, note="set by hand (dev endpoint)")
    except OrderNotFound:
        raise HTTPException(status_code=404, detail="Order not found")
    except InvalidTransition as error:
        raise HTTPException(status_code=409, detail=str(error))
    db.commit()
    db.refresh(order)
    return order_to_dict(order)

@app.post("/orders/{order_id}/pay")
def pay(
    order_id: int,
    body: PayIn,
    idempotency_key: str = Header(..., min_length=8, max_length=100),
    db: Session = Depends(get_db),
):
    http_status, content, replayed = pay_order(db, order_id, idempotency_key, body.payment_token)
    headers = {"Idempotent-Replay": "true"} if replayed else None
    return JSONResponse(status_code=http_status, content=content, headers=headers)

@app.get("/orders/{order_id}/payments")
def get_order_payments(order_id: int, db: Session = Depends(get_db)):
    if db.get(Order, order_id) is None:
        raise HTTPException(status_code=404, detail="Order not found")
    rows = db.scalars(
        select(Payment).where(Payment.order_id == order_id).order_by(Payment.id)
    ).all()
    return [
        {
            "id": p.id,
            "status": p.status,
            "amount_cents": p.amount_cents,
            "provider_reference": p.provider_reference,
            "failure_reason": p.failure_reason,
        }
        for p in rows
    ]


@app.get("/orders/{order_id}/notifications")
def get_order_notifications(order_id: int, db: Session = Depends(get_db)):
    if db.get(Order, order_id) is None:
        raise HTTPException(status_code=404, detail="Order not found")
    rows = db.scalars(
        select(Notification).where(Notification.order_id == order_id).order_by(Notification.id)
    ).all()
    return [
        {"kind": n.kind, "subject": n.subject, "to": n.customer_email} for n in rows
    ]


@app.get("/outbox/stats")
def outbox_stats(db: Session = Depends(get_db)):
    pending = db.scalar(
        select(func.count()).select_from(OutboxEvent).where(OutboxEvent.published_at.is_(None))
    )
    published = db.scalar(
        select(func.count()).select_from(OutboxEvent).where(OutboxEvent.published_at.is_not(None))
    )
    last_error = db.scalar(
        select(OutboxEvent.last_error)
        .where(OutboxEvent.published_at.is_(None), OutboxEvent.last_error.is_not(None))
        .order_by(OutboxEvent.id)
        .limit(1)
    )
    return {"pending": pending, "published": published, "last_error": last_error}


async def raw_body(request: Request) -> bytes:
    return await request.body()


@app.post("/webhooks/courier")
def courier_webhook(
    body: bytes = Depends(raw_body),
    x_signature: str | None = Header(None),
    db: Session = Depends(get_db),
):
    # 1. Is this really the courier? Check the signature of the exact bytes we received.
    expected = "sha256=" + hmac.new(COURIER_WEBHOOK_SECRET.encode(), body, hashlib.sha256).hexdigest()
    if not x_signature or not hmac.compare_digest(expected, x_signature):
        raise HTTPException(status_code=401, detail="Invalid signature")

    # 2. Only now do we trust and read the content
    try:
        update = CourierUpdateIn.model_validate_json(body)
    except ValidationError:
        raise HTTPException(status_code=422, detail="Invalid update")

    result = apply_courier_update(
        db, update.event_id, update.tracking_number, update.status, update.occurred_at
    )
    if result == "unknown_shipment":
        raise HTTPException(status_code=404, detail="Unknown tracking number")
    # Duplicates and stale updates are still answered with 200: the courier did nothing wrong
    return {"result": result}


@app.get("/orders/{order_id}/shipment")
def get_order_shipment(order_id: int, db: Session = Depends(get_db)):
    if db.get(Order, order_id) is None:
        raise HTTPException(status_code=404, detail="Order not found")
    shipment = db.scalar(select(Shipment).where(Shipment.order_id == order_id))
    if shipment is None:
        raise HTTPException(status_code=404, detail="No shipment yet")
    updates = db.scalars(
        select(ShipmentUpdate)
        .where(ShipmentUpdate.shipment_id == shipment.id)
        .order_by(ShipmentUpdate.received_at)
    ).all()
    return {
        "tracking_number": shipment.tracking_number,
        "status": shipment.status,
        "updates": [
            {"event_id": u.event_id, "status": u.status, "applied": u.applied} for u in updates
        ],
    }