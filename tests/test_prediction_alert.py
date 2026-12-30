from fastapi.testclient import TestClient

from services.alert.main import app as alert_app
from services.prediction.main import app as prediction_app
from tests.conftest import deliver

prediction = TestClient(prediction_app)
alert = TestClient(alert_app)


def test_forecast_is_a_moving_average_over_the_window(dapr):
    for i, kwh in enumerate([10, 12, 14, 100]):
        deliver(prediction, "production-measured", {"event_id": f"p{i}", "building_id": "a", "production_kwh": kwh}, f"p{i}")
    deliver(prediction, "consumption-measured", {"event_id": "c0", "building_id": "a", "consumption_kwh": 4}, "c0")
    body = prediction.get("/forecast/a?window=3").json()
    assert body["expected_production_kwh"] == 42.0          # (12 + 14 + 100) / 3
    assert body["expected_consumption_kwh"] == 4.0
    assert body["expected_balance_kwh"] == 38.0
    assert body["samples"] == {"production": 3, "consumption": 1}


def test_forecast_without_history_is_404_and_bad_window_is_422(dapr):
    assert prediction.get("/forecast/inconnu").status_code == 404
    assert prediction.get("/forecast/a?window=0").status_code == 422


def test_duplicate_events_are_counted_once_and_history_is_capped(dapr):
    for _ in range(3):
        deliver(prediction, "production-measured", {"event_id": "same", "building_id": "a", "production_kwh": 5}, "same")
    assert prediction.get("/forecast/a").json()["samples"]["production"] == 1
    for i in range(60):
        deliver(prediction, "production-measured", {"event_id": f"e{i}", "building_id": "b", "production_kwh": i}, f"e{i}")
    assert prediction.get("/forecast/b?window=48").json()["samples"]["production"] == 48


def test_burn_endpoint_validates_its_input(dapr):
    assert prediction.get("/debug/burn?ms=5").json() == {"burned_ms": 5}
    assert prediction.get("/debug/burn?ms=999999").status_code == 422


def test_alerts_summarise_allocation_events(dapr):
    deliver(alert, "allocation-proposed", {
        "event_id": "a1", "transfers": [{"from": "x", "to": "y", "kwh": 1}],
        "unmet_demand_kwh": {"batiment-c": 2}, "unused_surplus_kwh": {}})
    messages = [a["message"] for a in alert.get("/alerts").json()]
    assert any("Demande non satisfaite" in m and "batiment-c" in m for m in messages)
    assert any("Nouvelle répartition" in m for m in messages)
    assert not any("Surplus" in m for m in messages)


def test_alerts_are_deduplicated_and_service_events_are_readable(dapr):
    for _ in range(3):
        deliver(alert, "service-state-changed", {"event_id": "s1", "service": "consumer", "event": "failure"})
    deliver(alert, "service-state-changed", {"event_id": "s2", "service": "consumer", "event": "recovery", "downtime_s": 5.0})
    alerts = alert.get("/alerts").json()
    assert [a["level"] for a in alerts] == ["info", "critical"]
    assert "rétabli après 5.0 s" in alerts[0]["message"]
