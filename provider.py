import threading
import time
import uuid

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Mock Payment Provider")

SLOW_SECONDS = 5  # how long a "tok_slow" payment takes to reply

charges = {}  # idempotency key -> the charge made for it (the provider's memory)
refunds = {}  # idempotency key -> the refund made for it
fail_refunds_remaining = 0  # the next N refund requests fail with a 503
lock = threading.Lock()


class ChargeIn(BaseModel):
    amount_cents: int = Field(gt=0)
    token: str = Field(min_length=1, max_length=40)


class RefundIn(BaseModel):
    charge_id: str = Field(min_length=1, max_length=100)
    amount_cents: int = Field(gt=0)


@app.post("/charges")
def create_charge(
    body: ChargeIn,
    idempotency_key: str = Header(..., min_length=1, max_length=100),
):
    with lock:
        charge = charges.get(idempotency_key)
        if charge is None:  # first time we see this key: make the charge
            declined = body.token == "tok_declined"
            charge = {
                "id": f"ch_{uuid.uuid4().hex[:12]}",
                "status": "declined" if declined else "succeeded",
                "reason": "card_declined" if declined else None,
                "amount_cents": body.amount_cents,
            }
            charges[idempotency_key] = charge
        # a repeated key returns the SAME charge, never a new one

    if body.token == "tok_slow":
        time.sleep(SLOW_SECONDS)  # the card WAS charged, but the reply is slow
    return charge


@app.get("/charges/by-key/{idempotency_key}")
def get_charge_by_key(idempotency_key: str):
    charge = charges.get(idempotency_key)
    if charge is None:
        raise HTTPException(status_code=404, detail="No charge for that key")
    return charge


@app.post("/refunds")
def create_refund(
    body: RefundIn,
    idempotency_key: str = Header(..., min_length=1, max_length=100),
):
    global fail_refunds_remaining
    with lock:
        if fail_refunds_remaining > 0:
            fail_refunds_remaining -= 1
            raise HTTPException(status_code=503, detail="Refunds are temporarily unavailable")
        refund = refunds.get(idempotency_key)
        if refund is None:  # first time we see this key: make the refund
            known = any(c["id"] == body.charge_id for c in charges.values())
            if not known:
                raise HTTPException(status_code=404, detail="Unknown charge")
            refund = {
                "id": f"re_{uuid.uuid4().hex[:12]}",
                "status": "refunded",
                "charge_id": body.charge_id,
                "amount_cents": body.amount_cents,
            }
            refunds[idempotency_key] = refund
    return refund


@app.post("/admin/fail-next-refunds")
def fail_next_refunds(count: int = 1):
    """Test helper: make the next N refund requests fail."""
    global fail_refunds_remaining
    with lock:
        fail_refunds_remaining = count
    return {"next_refunds_will_fail": count}


@app.get("/stats")
def stats():
    succeeded = [c for c in charges.values() if c["status"] == "succeeded"]
    return {
        "charges": len(charges),
        "succeeded": len(succeeded),
        "total_succeeded_cents": sum(c["amount_cents"] for c in succeeded),
        "refunds": len(refunds),
        "total_refunded_cents": sum(r["amount_cents"] for r in refunds.values()),
    }