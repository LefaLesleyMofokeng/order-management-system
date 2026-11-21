import os
import time

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from database import get_db
from models import Order, OrderItem, Product

app = FastAPI(title="Order Management System")

EMAIL_PATTERN = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"

# Demo only: a pause that widens the gap in which the race can happen
DEMO_DELAY_SECONDS = float(os.getenv("DEMO_DELAY_SECONDS", "0"))


class OrderItemIn(BaseModel):
    sku: str = Field(min_length=1, max_length=40)
    quantity: int = Field(ge=1, le=100)


class OrderIn(BaseModel):
    customer_email: str = Field(pattern=EMAIL_PATTERN, max_length=200)
    items: list[OrderItemIn] = Field(min_length=1, max_length=20)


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
    return {"status": "ok"}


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