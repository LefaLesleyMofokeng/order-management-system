import hashlib
import hmac
import json
import os
import random
import threading
import uuid
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

load_dotenv()

app = FastAPI(title="Mock Courier")

WEBHOOK_URL = os.getenv("COURIER_WEBHOOK_URL", "http://127.0.0.1:8000/webhooks/courier")
WEBHOOK_SECRET = os.getenv("COURIER_WEBHOOK_SECRET", "dev-courier-secret")
STATUSES = ["picked_up", "in_transit", "out_for_delivery", "delivered"]

pickups = {}      # idempotency key -> pickup info (the courier's memory)
by_tracking = {}  # tracking number -> pickup info
lock = threading.Lock()


class PickupIn(BaseModel):
    order_id: int


@app.post("/pickups")
def request_pickup(body: PickupIn, idempotency_key: str = Header(..., min_length=1, max_length=100)):
    with lock:
        info = pickups.get(idempotency_key)
        if info is None:  # first time we see this key: book the pickup
            info = {
                "tracking_number": f"TRK{uuid.uuid4().hex[:10].upper()}",
                "order_id": body.order_id,
            }
            pickups[idempotency_key] = info
            by_tracking[info["tracking_number"]] = info
    return info


def send_update(tracking_number: str, status: str, event_id: str | None = None) -> dict:
    """Send one signed update to the shop's webhook."""
    payload = {
        "event_id": event_id or f"evt_{uuid.uuid4().hex[:12]}",
        "tracking_number": tracking_number,
        "status": status,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }
    body = json.dumps(payload).encode()
    signature = "sha256=" + hmac.new(WEBHOOK_SECRET.encode(), body, hashlib.sha256).hexdigest()
    response = requests.post(
        WEBHOOK_URL,
        data=body,
        headers={"Content-Type": "application/json", "X-Signature": signature},
        timeout=10,
    )
    try:
        result = response.json()
    except ValueError:
        result = response.text
    return {"status": status, "event_id": payload["event_id"], "http": response.status_code, "result": result}


@app.post("/admin/send/{tracking_number}")
def send_one(tracking_number: str, status: str, event_id: str | None = None):
    """Send ONE update. Give the same event_id twice to simulate a duplicate."""
    if status not in STATUSES:
        raise HTTPException(status_code=422, detail=f"status must be one of {STATUSES}")
    return send_update(tracking_number, status, event_id)


@app.post("/admin/simulate/{tracking_number}")
def simulate(tracking_number: str, mode: str = "normal"):
    """Send all four updates. mode: normal, reversed, shuffled or duplicates."""
    if tracking_number not in by_tracking:
        raise HTTPException(status_code=404, detail="Unknown tracking number")
    events = [(f"evt_{uuid.uuid4().hex[:12]}", status) for status in STATUSES]
    if mode == "reversed":
        sequence = list(reversed(events))
    elif mode == "shuffled":
        sequence = random.sample(events, len(events))
    elif mode == "duplicates":
        sequence = events + events  # every update is sent twice, with the same ids
    elif mode == "normal":
        sequence = events
    else:
        raise HTTPException(status_code=422, detail="mode must be normal, reversed, shuffled or duplicates")
    return [send_update(tracking_number, status, event_id) for event_id, status in sequence]