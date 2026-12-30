from fastapi.testclient import TestClient

from services.consumer.main import app as consumer_app
from services.producer.main import app as producer_app


def test_producer_flow_publishes_event_and_keeps_state(dapr):
    client = TestClient(producer_app)
    assert client.put("/buildings/maison-a", json={"name": "Maison A", "installed_kw": 12}).status_code == 200
    assert client.get("/buildings/maison-a/production").json()["production_kwh"] is None

    response = client.post("/buildings/maison-a/measurements", json={"production_kwh": 10})
    assert response.status_code == 201
    assert client.get("/buildings/maison-a/production").json()["production_kwh"] == 10
    assert [b["id"] for b in client.get("/buildings").json()] == ["maison-a"]

    topic, event = dapr.published[0]
    assert topic == "production-measured"
    assert event["building_id"] == "maison-a" and event["production_kwh"] == 10 and event["event_id"]


def test_reregistering_a_building_keeps_its_last_measurement(dapr):
    client = TestClient(producer_app)
    client.put("/buildings/x", json={"name": "X", "installed_kw": 1})
    client.post("/buildings/x/measurements", json={"production_kwh": 3})
    client.put("/buildings/x", json={"name": "X renommé", "installed_kw": 2})
    view = client.get("/buildings/x/production").json()
    assert view["name"] == "X renommé" and view["production_kwh"] == 3


def test_consumer_event_carries_priority(dapr):
    client = TestClient(consumer_app)
    client.put("/buildings/ecole-b", json={"name": "École B", "priority": 1})
    assert client.post("/buildings/ecole-b/measurements", json={"consumption_kwh": 7}).status_code == 201
    topic, event = dapr.published[0]
    assert topic == "consumption-measured" and event["priority"] == 1 and event["consumption_kwh"] == 7


def test_invalid_input_is_rejected(dapr):
    client = TestClient(consumer_app)
    assert client.get("/buildings/inconnu/consumption").status_code == 404
    assert client.put("/buildings/t", json={"name": "T", "priority": 9}).status_code == 422
    assert client.put("/buildings/Bad_Id", json={"name": "T", "priority": 1}).status_code == 422
    client.put("/buildings/ok", json={"name": "Ok", "priority": 1})
    assert client.post("/buildings/ok/measurements", json={"consumption_kwh": -1}).status_code == 422
    assert dapr.published == []


def test_when_the_broker_is_down_the_client_gets_a_clear_error(dapr):
    from nexwatt_common import DaprError

    client = TestClient(producer_app)
    client.put("/buildings/x", json={"name": "X", "installed_kw": 1})
    dapr.publish_error = DaprError(502, "publication impossible")
    response = client.post("/buildings/x/measurements", json={"production_kwh": 1})
    assert response.status_code == 503 and "publication" in response.json()["detail"]
