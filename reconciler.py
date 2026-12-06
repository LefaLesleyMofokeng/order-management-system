import sys
import time

from database import SessionLocal
from payments import reconcile
from shipping import retry_pickups

MIN_AGE_SECONDS = 10   # only touch payments at least this old
INTERVAL_SECONDS = 5   # how often to check


def run_once():
    with SessionLocal() as db:
        summary = reconcile(db, MIN_AGE_SECONDS)
    with SessionLocal() as db:
        summary["pickups_completed"] = retry_pickups(db, MIN_AGE_SECONDS)
    return summary


if __name__ == "__main__":
    if "--once" in sys.argv:
        print(run_once())
    else:
        print(f"Reconciler running (payments older than {MIN_AGE_SECONDS}s). Ctrl+C to stop.")
        while True:
            summary = run_once()
            if any(summary.values()):
                print(time.strftime("%H:%M:%S"), summary, flush=True)
            time.sleep(INTERVAL_SECONDS)