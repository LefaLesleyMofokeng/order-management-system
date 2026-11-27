import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import requests

API = "http://127.0.0.1:8000"
PROVIDER = "http://127.0.0.1:9000"
CLICKS = 5

order = requests.post(
    f"{API}/orders",
    json={"customer_email": "lesley@example.com", "items": [{"sku": "HDMI-001", "quantity": 1}]},
    timeout=30,
).json()

before = requests.get(f"{PROVIDER}/stats", timeout=30).json()["succeeded"]
key = uuid.uuid4().hex
barrier = threading.Barrier(CLICKS)


def click(_):
    barrier.wait()  # all clicks leave at the same moment
    response = requests.post(
        f"{API}/orders/{order['id']}/pay",
        json={"payment_token": "tok_ok"},
        headers={"Idempotency-Key": key},
        timeout=30,
    )
    return response.status_code, response.headers.get("Idempotent-Replay")


with ThreadPoolExecutor(max_workers=CLICKS) as pool:
    results = list(pool.map(click, range(CLICKS)))

after = requests.get(f"{PROVIDER}/stats", timeout=30).json()["succeeded"]
print("Responses (status, replay flag):", results)
print("Cards charged:", after - before)
print("RESULT:", "OK, charged exactly once" if after - before == 1 else "PROBLEM")