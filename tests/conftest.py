import os

import pytest
from dotenv import load_dotenv

load_dotenv()

TEST_URL = os.getenv("TEST_DATABASE_URL")
if not TEST_URL:
    raise RuntimeError("TEST_DATABASE_URL is not set. Add it to your .env file.")
if not TEST_URL.rsplit("/", 1)[-1].endswith("_test"):
    raise RuntimeError("Refusing to run: the test database name must end with _test")

# Point the application at the TEST database BEFORE it is imported
os.environ["DATABASE_URL"] = TEST_URL

from fastapi.testclient import TestClient
from sqlalchemy import text

import main
from database import SessionLocal, engine
from models import Base, Product

STARTING_PRODUCTS = [
    ("MOUSE-001", "Wireless Mouse", 24999, 10),
    ("LAMP-001", "Desk Lamp", 19999, 5),
    ("MUG-001", "Limited Edition Mug", 14999, 3),
]


@pytest.fixture(scope="session", autouse=True)
def create_schema():
    """Once per test run: build the tables from scratch in the test database."""
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield
    engine.dispose()


@pytest.fixture(autouse=True)
def fresh_data(create_schema):
    """Before every test: empty the tables and insert the same three products."""
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE order_items, orders, products RESTART IDENTITY CASCADE"))
    with SessionLocal() as db:
        for sku, name, price_cents, stock in STARTING_PRODUCTS:
            db.add(Product(sku=sku, name=name, price_cents=price_cents, stock=stock))
        db.commit()


@pytest.fixture
def client():
    return TestClient(main.app)