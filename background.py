import threading
import time

import reconciler
import relay


def relay_step():
    published, error = relay.publish_pending()
    redriven = relay.redrive_unprocessed()
    if published:
        print(time.strftime("%H:%M:%S"), f"published {published} event(s)", flush=True)
    if redriven:
        print(time.strftime("%H:%M:%S"), f"re-driving {redriven} unfinished event(s)", flush=True)
    if error:
        print(time.strftime("%H:%M:%S"), "could not publish:", error, flush=True)
    if not published:
        time.sleep(1)


def reconcile_step():
    summary = reconciler.run_once()
    if any(summary.values()):
        print(time.strftime("%H:%M:%S"), summary, flush=True)
    time.sleep(reconciler.INTERVAL_SECONDS)


def forever(name, step):
    while True:
        try:
            step()
        except Exception as error:  # keep going whatever happens
            print(time.strftime("%H:%M:%S"), name, "error:", type(error).__name__, error, flush=True)
            time.sleep(2)


if __name__ == "__main__":
    print("Relay and reconciler running. Press Ctrl+C to stop.", flush=True)
    threading.Thread(target=forever, args=("relay", relay_step), daemon=True).start()
    threading.Thread(target=forever, args=("reconciler", reconcile_step), daemon=True).start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopped.")