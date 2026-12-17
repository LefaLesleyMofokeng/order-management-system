import logging
import os

from celery import Celery
from celery.signals import setup_logging

import shipping
from consumers import process_event
from database import SessionLocal
from logging_setup import configure_logging

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")

app = Celery("events", broker=REDIS_URL)
app.conf.task_acks_late = True  # acknowledge only after the work is done
app.conf.worker_prefetch_multiplier = 1

logger = logging.getLogger("events")


@setup_logging.connect
def use_our_logging(*args, **kwargs):
    """Tell Celery to use our log format instead of its own."""
    configure_logging("worker")


@app.task(
    name="events.handle",
    autoretry_for=(Exception,),  # any hiccup (the database, the courier) is retried
    retry_backoff=2,
    retry_backoff_max=30,
    retry_jitter=True,
    max_retries=5,
)
def handle_event(event: dict) -> str:
    request_id = event.get("payload", {}).get("request_id", "-")
    details = {
        "request_id": request_id,
        "event_id": event["id"],
        "event_type": event["type"],
        "order_id": event["order_id"],
    }
    logger.info("handling event", extra=details)

    # Each consumer is idempotent, so a retry that repeats the first one is harmless
    with SessionLocal() as db:
        notified = process_event(db, event)
    with SessionLocal() as db:
        shipped = shipping.process_event(db, event)

    result = f"notifications={notified}, shipping={shipped}"
    logger.info("handled event", extra={**details, "result": result})
    return result