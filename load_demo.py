import random
import sys
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

API = "http://127.0.0.1:8000"
ORDERS = int(sys.argv[1]) if len(sys.argv) > 1 else 40
SKUS = ["MOUSE-001", "KEYB-001", "HDMI-001", "HDMI-001", "LAMP-001", "MUG-001"]
TOKENS = ["tok_ok"] * 8 + ["tok_slow", "tok_declined"]


def place_and_pay(n):
    body = {
        "customer_email": f"shopper{n}@example.com",
        "items": [{"sku": random.choice(SKUS), "quantity": 1}],
    }
    try:
        created = requests.post(f"{API}/orders", json=body, timeout=30)
    except requests.RequestException:
        return "order request failed (API unreachable)"
    if created.status_code != 201:
        return f"order rejected ({created.status_code})"

    order_id = created.json()["id"]
    key = uuid.uuid4().hex  # the SAME key is reused for every retry of this payment
    token = random.choice(TOKENS)
    for _ in range(10):
        try:
            response = requests.post(
                f"{API}/orders/{order_id}/pay",
                json={"payment_token": token},
                headers={"Idempotency-Key": key},
                timeout=15,
            )
        except requests.RequestException:
            time.sleep(2)  # the API may be restarting: retry with the same key
            continue
        if response.status_code == 200:
            return "paid"
        if response.status_code == 202:
            return "payment unknown (settled later)"
        if response.status_code == 402:
            return "card declined"
        if response.status_code == 409:
            time.sleep(1)  # still being processed: ask again
            continue
        return f"payment error ({response.status_code})"
    return "gave up paying"


if __name__ == "__main__":
    print(f"Placing {ORDERS} orders with 8 shoppers at a time...")
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(place_and_pay, range(ORDERS)))
    for outcome, count in sorted(Counter(results).items()):
        print(f"  {count:3d}  {outcome}")
    print("Done. Give the background work about a minute to settle, then run:")
    print("  python check_invariants.py")