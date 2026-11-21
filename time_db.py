import time

from sqlalchemy import text

from database import engine

start = time.time()
with engine.connect() as conn:
    conn.execute(text("SELECT 1"))
print(f"Connected and ran a query in {time.time() - start:.2f} seconds")