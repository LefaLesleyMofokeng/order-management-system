import sys

from database import SessionLocal
from invariants import check_invariants
from seed import PRODUCTS

if __name__ == "__main__":
    quiescent = "--busy" not in sys.argv  # use --busy while work is still in progress
    initial = {sku: stock for sku, _, _, stock in PRODUCTS}
    with SessionLocal() as db:
        problems = check_invariants(db, initial, quiescent=quiescent)
    if problems:
        print(f"{len(problems)} problem(s) found:")
        for problem in problems:
            print(" -", problem)
        sys.exit(1)
    print("All invariants hold.")