import time
from datetime import datetime, timedelta, timezone

from sqlalchemy import exists, or_, select, update

from database import SessionLocal
from models import OutboxEvent, ProcessedEvent

# Every consumer that must finish with an event before we call it delivered
EXPECTED_CONSUMERS = ("notifications", "shipping")
REDRIVE_AFTER_SECONDS = 60


def event_message(event: OutboxEvent) -> dict:
    """The plain message that travels through the broker."""
    return {
        "id": event.id,
        "type": event.event_type,
        "order_id": event.order_id,
        "payload": event.payload,
    }


def send_to_broker(event: OutboxEvent) -> None:
    """Hand one event to the message broker (Celery and Redis)."""
    from celery_app import handle_event  # imported here, so tests need no Redis

    handle_event.apply_async(args=[event_message(event)], retry=False)


def publish_pending(limit: int = 100):
    """Publish unpublished events, oldest first. Returns (how many, error or None)."""
    published = 0
    for _ in range(limit):
        with SessionLocal() as db:
            # SKIP LOCKED: if another relay is working on a row, skip it instead of waiting
            event = db.scalar(
                select(OutboxEvent)
                .where(OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.id)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            if event is None:
                break  # nothing left to publish

            try:
                send_to_broker(event)
            except Exception as error:
                event.attempts += 1
                event.last_error = f"{type(error).__name__}: {error}"[:200]
                db.commit()
                # Stop here, so events stay in order. We try again on the next pass.
                return published, event.last_error

            event.published_at = datetime.now(timezone.utc)
            event.attempts += 1
            db.commit()
            published += 1
    return published, None


def redrive_unprocessed(older_than_seconds: float = REDRIVE_AFTER_SECONDS) -> int:
    """Re-publish events that the broker accepted but some consumer never finished.

    'Published' only means the broker accepted the message. If the broker then lost it
    (or a worker died holding it), no consumer recorded it as done. This sweep puts such
    events back in the outbox queue. Consumers are idempotent, so repeats are harmless.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=older_than_seconds)
    not_done = [
        ~exists().where(
            ProcessedEvent.event_id == OutboxEvent.id,
            ProcessedEvent.consumer == consumer,
        )
        for consumer in EXPECTED_CONSUMERS
    ]
    with SessionLocal() as db:
        ids = db.scalars(
            select(OutboxEvent.id).where(
                OutboxEvent.published_at.is_not(None),
                OutboxEvent.published_at <= cutoff,
                or_(*not_done),
            )
        ).all()
        if ids:
            db.execute(
               update(OutboxEvent).where(OutboxEvent.id.in_(ids)).values(published_at=None)
            )
            db.commit()
        return len(ids)


def run_forever(poll_seconds: float = 1.0) -> None:
    print("Relay running. Press Ctrl+C to stop.", flush=True)
    while True:
        published, error = publish_pending()
        redriven = redrive_unprocessed()
        if published:
            print(time.strftime("%H:%M:%S"), f"published {published} event(s)", flush=True)
        if redriven:
            print(time.strftime("%H:%M:%S"), f"re-driving {redriven} unfinished event(s)", flush=True)
        if error:
            print(time.strftime("%H:%M:%S"), "could not publish:", error, flush=True)
        if not published:
            time.sleep(poll_seconds)


if __name__ == "__main__":
    run_forever()