import os
from datetime import datetime, timedelta, timezone

import requests
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from models import ProcessedEvent, Shipment, ShipmentUpdate
from order_logic import change_status, lock_order

COURIER_URL = os.getenv("COURIER_URL", "http://127.0.0.1:9100")
COURIER_TIMEOUT_SECONDS = 3
CONSUMER = "shipping"

# The function that makes the HTTP call. Tests replace it with a fake.
_post = requests.post

# How far along each shipment status is. An update that does not move forward is stale.
RANK = {"created": 0, "picked_up": 1, "in_transit": 2, "out_for_delivery": 3, "delivered": 4}


class CourierUnavailable(Exception):
    """The courier could not take the request. Safe to try again."""


def ensure_pickup(db: Session, shipment_id: int) -> None:
    """Ask the courier to collect the parcel. Safe to repeat: the courier key is stable."""
    shipment = db.scalar(
        select(Shipment).where(Shipment.id == shipment_id).execution_options(populate_existing=True)
    )
    if shipment is None or shipment.tracking_number is not None:
        db.rollback()
        return
    order_id = shipment.order_id
    db.rollback()  # no transaction is open while we talk to the courier

    response = _post(
        f"{COURIER_URL}/pickups",
        json={"order_id": order_id},
        headers={"Idempotency-Key": f"shipment-{shipment_id}"},
        timeout=COURIER_TIMEOUT_SECONDS,
    )
    if response.status_code >= 500:
        raise CourierUnavailable(f"courier error {response.status_code}")
    tracking_number = response.json()["tracking_number"]

    shipment = db.scalar(
        select(Shipment)
        .where(Shipment.id == shipment_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if shipment.tracking_number is None:
        shipment.tracking_number = tracking_number
    db.commit()


def _process(db: Session, event: dict) -> str:
    """The shipping consumer: when an order is paid, create its shipment and ask for a pickup."""
    if event["type"] != "order.paid":
        return "ignored"
    order_id = event["order_id"]

    # Lock the order and look at its CURRENT status, not the one in the (possibly old) event
    order = lock_order(db, order_id)
    if order.status != "paid":
        db.rollback()
        return "skipped"  # for example, the order was cancelled in the meantime

    table = Shipment.__table__
    inserted = db.execute(
        pg_insert(table)
        .values(order_id=order_id, status="created")
        .on_conflict_do_nothing(index_elements=["order_id"])
        .returning(table.c.id)
    ).scalar_one_or_none()
    db.commit()

    shipment_id = inserted or db.scalar(select(Shipment.id).where(Shipment.order_id == order_id))
    ensure_pickup(db, shipment_id)
    return "created" if inserted else "exists"


def process_event(db: Session, event: dict) -> str:
    """The shipping consumer. Records that it has finished with the event (for the re-drive check)."""
    result = _process(db, event)  # raises if anything goes wrong, so no marker is written
    marker = ProcessedEvent.__table__
    db.execute(
        pg_insert(marker)
        .values(event_id=event["id"], consumer=CONSUMER)
        .on_conflict_do_nothing(index_elements=["event_id", "consumer"])
    )
    db.commit()
    return result


def retry_pickups(db: Session, min_age_seconds: float = 10) -> int:
    """The safety net behind Celery's retries: finish pickup requests that never completed."""
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=min_age_seconds)
    ids = db.scalars(
        select(Shipment.id).where(Shipment.tracking_number.is_(None), Shipment.created_at <= cutoff)
    ).all()
    db.rollback()
    done = 0
    for shipment_id in ids:
        try:
            ensure_pickup(db, shipment_id)
            done += 1
        except (requests.RequestException, CourierUnavailable):
            db.rollback()  # still down: the next pass will try again
    return done


def apply_courier_update(
    db: Session, event_id: str, tracking_number: str, status: str, occurred_at: datetime
) -> str:
    """Apply one courier update. Returns applied, stale, duplicate or unknown_shipment."""
    found = db.execute(
        select(Shipment.id, Shipment.order_id).where(Shipment.tracking_number == tracking_number)
    ).one_or_none()
    if found is None:
        db.rollback()
        return "unknown_shipment"
    shipment_id, order_id = found

    # Lock the order first and then the shipment, as everywhere else
    order = lock_order(db, order_id)
    shipment = db.scalar(
        select(Shipment)
        .where(Shipment.id == shipment_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )

    moves_forward = RANK[status] > RANK[shipment.status]

    # Claim the courier's event id. A second delivery of the same event inserts nothing.
    table = ShipmentUpdate.__table__
    claimed = db.execute(
        pg_insert(table)
        .values(
            event_id=event_id,
            shipment_id=shipment_id,
            status=status,
            occurred_at=occurred_at,
            applied=moves_forward,
        )
        .on_conflict_do_nothing(index_elements=["event_id"])
        .returning(table.c.event_id)
    ).scalar_one_or_none()
    if claimed is None:
        db.rollback()
        return "duplicate"

    if not moves_forward:
        db.commit()  # we keep the record, but it changes nothing
        return "stale"

    shipment.status = status
    note = f"courier update: {status}"
    # Move the order forward step by step, even if the courier skipped a stage
    if order.status == "paid":
        change_status(db, order, "shipped", note=note)
    if status == "delivered" and order.status == "shipped":
        change_status(db, order, "delivered", note=note)
    db.commit()
    return "applied"