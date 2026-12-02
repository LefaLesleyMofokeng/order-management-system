import time
from datetime import datetime, timezone

from sqlalchemy import select

from database import SessionLocal
from models import OutboxEvent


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


def run_forever(poll_seconds: float = 1.0) -> None:
    print("Relay running. Press Ctrl+C to stop.", flush=True)
    while True:
        published, error = publish_pending()
        if published:
            print(time.strftime("%H:%M:%S"), f"published {published} event(s)", flush=True)
        if error:
            print(time.strftime("%H:%M:%S"), "could not publish:", error, flush=True)
        if not published:
            time.sleep(poll_seconds)


if __name__ == "__main__":
    run_forever()