import sys
import time
import uuid

import requests

API = "http://127.0.0.1:8000"
COURIER = "http://127.0.0.1:9100"


def wait_for(description, check, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = check()
        if value:
            print("OK   ", description)
            return value
        time.sleep(1)
    sys.exit(f"FAILED: {description} (waited {timeout} seconds)")


def main():
    created = requests.post(
        f"{API}/orders",
        json={"customer_email": "smoke@example.com", "items": [{"sku": "HDMI-001", "quantity": 1}]},
        timeout=30,
    )
    if created.status_code != 201:
        sys.exit(f"FAILED: could not create an order: {created.status_code} {created.text}")
    order_id = created.json()["id"]
    print("OK    order", order_id, "created")

    paid = requests.post(
        f"{API}/orders/{order_id}/pay",
        json={"payment_token": "tok_ok"},
        headers={"Idempotency-Key": uuid.uuid4().hex},
        timeout=30,
    )
    if paid.status_code != 200:
        sys.exit(f"FAILED: payment did not succeed: {paid.status_code} {paid.text}")
    print("OK    order paid")

    def tracking():
        response = requests.get(f"{API}/orders/{order_id}/shipment", timeout=10)
        return response.json()["tracking_number"] if response.status_code == 200 else None

    tracking_number = wait_for("a shipment with a tracking number appears", tracking)

    updates = requests.post(
        f"{COURIER}/admin/simulate/{tracking_number}", params={"mode": "shuffled"}, timeout=30
    ).json()
    print("OK    courier sent", len(updates), "updates in a shuffled order")

    wait_for(
        "the order becomes delivered",
        lambda: requests.get(f"{API}/orders/{order_id}", timeout=10).json()["status"] == "delivered",
    )

    expected = ["order.created", "order.delivered", "order.paid", "order.shipped"]

    def all_emails():
        notes = requests.get(f"{API}/orders/{order_id}/notifications", timeout=10).json()
        return sorted(n["kind"] for n in notes) == expected

    wait_for("all four emails exist, exactly once each", all_emails)
    print("SMOKE TEST PASSED")


if __name__ == "__main__":
    main()

    