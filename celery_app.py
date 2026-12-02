import os

from celery import Celery

from consumers import process_event
from database import SessionLocal

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")

app = Celery("events", broker=REDIS_URL)
app.conf.task_acks_late = True  # acknowledge only after the work is done
app.conf.worker_prefetch_multiplier = 1


@app.task(
    name="events.handle",
    autoretry_for=(Exception,),  # any hiccup (for example the database) is retried
    retry_backoff=2,
    retry_backoff_max=30,
    retry_jitter=True,
    max_retries=5,
)
def handle_event(event: dict) -> str:
    with SessionLocal() as db:
        return process_event(db, event)