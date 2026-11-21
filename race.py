import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests
from sqlalchemy import text

from database import engine

BASE = "http://127.0.0.1:8000"
SKU = "MUG-001"
BUYERS = int(sys.argv[1]) if len(sys.argv) > 1 else 20

barrier = threading.Barrier(BUYERS)
stop_monitor = threading.Event()


def monitor():
    """Every 2 seconds, print what the database connections are doing."""
    while not stop_monitor.is_set():
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT state, wait_event_type, count(*) FROM pg_stat_activity "
                        "WHERE datname = 'shop' GROUP BY 1, 2 ORDER BY 3 DESC"
                    )
                ).all()
            print("  [db]", [(r[0], r[1], r[2]) for r in rows], flush=True)
        except Exception as error:
            print("  [db] monitor error:", type(error).__name__, flush=True)
        stop_monitor.wait(2)


def buy(n):
    barrier.wait()  # every buyer waits here, then they all go at the same moment
    started = time.time()
    try:
        response = requests.post(
            f"{BASE}/orders",
            json={
                "customer_email": f"buyer{n}@example.com",
                "items": [{"sku": SKU, "quantity": 1}],
            },
            timeout=20,
        )
        result = response.status_code
    except requests.RequestException as error:
        result = type(error).__name__
    return result, time.time() - started


def get_stock():
    products = requests.get(f"{BASE}/products", timeout=30).json()
    for product in products:
        if product["sku"] == SKU:
            return product["stock"]
    raise SystemExit(f"Product {SKU} not found. Run: python seed.py")


before = get_stock()
print(f"{BUYERS} buyers race for {before} x {SKU}...")

threading.Thread(target=monitor, daemon=True).start()
with ThreadPoolExecutor(max_workers=BUYERS) as pool:
    results = list(pool.map(buy, range(BUYERS)))
stop_monitor.set()

codes = [code for code, _ in results]
times = [seconds for _, seconds in results]
accepted = codes.count(201)
rejected = codes.count(409)
other = len(codes) - accepted - rejected
after = get_stock()

print(f"Orders accepted (201):             {accepted}")
print(f"Orders rejected, no stock (409):   {rejected}")
print(f"Other responses (errors):          {other}")
if other:
    print(f"  Breakdown: {dict(Counter(c for c in codes if c not in (201, 409)))}")
print(f"Request times: fastest {min(times):.2f} s, slowest {max(times):.2f} s")
print(f"Stock before: {before}   Stock after: {after}")

if accepted > before:
    print(f"RESULT: OVERSOLD! We sold {accepted - before} more than we had.")
elif after != before - accepted:
    print("RESULT: INCONSISTENT. The stock figure does not match the orders.")
elif other:
    print("RESULT: Some requests failed. See the breakdown and the API terminal.")
else:
    print("RESULT: OK. Everything adds up.")