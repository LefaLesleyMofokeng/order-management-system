import pytest
from fastapi.testclient import TestClient

import provider


@pytest.fixture(autouse=True)
def clean_provider():
    provider.charges.clear()
    provider.refunds.clear()
    provider.fail_refunds_remaining = 0


def test_a_refund_is_idempotent_and_never_refunds_twice(provider_client):
    charge_id = charge(provider_client, "key-1").json()["id"]
    body = {"charge_id": charge_id, "amount_cents": 5000}
    first = provider_client.post("/refunds", json=body, headers={"Idempotency-Key": "refund-1"}).json()
    second = provider_client.post("/refunds", json=body, headers={"Idempotency-Key": "refund-1"}).json()
    assert first["id"] == second["id"]
    assert provider_client.get("/stats").json()["refunds"] == 1


def test_refunding_an_unknown_charge_is_refused(provider_client):
    body = {"charge_id": "ch_nope", "amount_cents": 5000}
    response = provider_client.post("/refunds", json=body, headers={"Idempotency-Key": "refund-1"})
    assert response.status_code == 404


def test_refunds_can_be_made_to_fail_and_then_recover(provider_client):
    charge_id = charge(provider_client, "key-1").json()["id"]
    body = {"charge_id": charge_id, "amount_cents": 5000}
    provider_client.post("/admin/fail-next-refunds", params={"count": 1})
    failed = provider_client.post("/refunds", json=body, headers={"Idempotency-Key": "refund-1"})
    assert failed.status_code == 503
    worked = provider_client.post("/refunds", json=body, headers={"Idempotency-Key": "refund-1"})
    assert worked.status_code == 200


@pytest.fixture
def provider_client():
    return TestClient(provider.app)


def charge(client, key, token="tok_ok", amount=5000):
    return client.post(
        "/charges",
        json={"amount_cents": amount, "token": token},
        headers={"Idempotency-Key": key},
    )


def test_a_charge_succeeds(provider_client):
    body = charge(provider_client, "key-1").json()
    assert body["status"] == "succeeded"
    assert body["amount_cents"] == 5000


def test_the_same_key_returns_the_same_charge_and_never_charges_twice(provider_client):
    first = charge(provider_client, "key-1").json()
    second = charge(provider_client, "key-1").json()
    assert first["id"] == second["id"]
    assert provider_client.get("/stats").json()["charges"] == 1


def test_different_keys_make_different_charges(provider_client):
    first = charge(provider_client, "key-1").json()
    second = charge(provider_client, "key-2").json()
    assert first["id"] != second["id"]
    assert provider_client.get("/stats").json()["succeeded"] == 2


def test_a_declined_token_is_declined(provider_client):
    body = charge(provider_client, "key-1", token="tok_declined").json()
    assert body["status"] == "declined"
    assert body["reason"] == "card_declined"
    assert provider_client.get("/stats").json()["succeeded"] == 0


def test_a_charge_can_be_looked_up_by_its_key(provider_client):
    assert provider_client.get("/charges/by-key/key-1").status_code == 404
    charge(provider_client, "key-1")
    assert provider_client.get("/charges/by-key/key-1").status_code == 200