"""Comportements communs à tous les services : santé, métriques, abonnements Dapr."""
import pytest
from fastapi.testclient import TestClient

from services.alert.main import app as alert_app
from services.consumer.main import app as consumer_app
from services.optimization.main import app as optimization_app
from services.prediction.main import app as prediction_app
from services.producer.main import app as producer_app
from services.supervisor.main import app as supervisor_app

APPS = {"producer": producer_app, "consumer": consumer_app, "prediction": prediction_app,
        "optimization": optimization_app, "alert": alert_app, "supervisor": supervisor_app}


@pytest.mark.parametrize("name", APPS)
def test_health_ready_metrics_and_headers(name, dapr):
    client = TestClient(APPS[name])
    health = client.get("/health")
    assert health.status_code == 200 and health.json()["service"] == name
    assert "x-served-by" in health.headers and "x-app-version" in health.headers
    assert client.get("/ready").status_code == 200
    assert "nexwatt_" in client.get("/metrics").text or client.get("/metrics").status_code == 200


def test_not_ready_when_the_sidecar_is_not_ready(dapr):
    dapr.sidecar_ready = False
    assert TestClient(producer_app).get("/ready").status_code == 503
    assert TestClient(producer_app).get("/health").status_code == 200   # vivant, mais pas prêt


def test_subscriptions_declared_to_dapr(dapr):
    def topics(app):
        return sorted(s["topic"] for s in TestClient(app).get("/dapr/subscribe").json())

    assert topics(producer_app) == [] and topics(consumer_app) == []
    assert topics(prediction_app) == ["consumption-measured", "production-measured"]
    assert topics(optimization_app) == ["consumption-measured", "production-measured"]
    assert topics(alert_app) == ["allocation-proposed", "service-state-changed"]
    route = TestClient(alert_app).get("/dapr/subscribe").json()[0]
    assert route["pubsubname"] == "pubsub" and route["route"].startswith("/events/")


def test_request_metrics_use_route_templates_not_raw_paths(dapr):
    client = TestClient(producer_app)
    client.get("/buildings/inconnu-1/production")
    client.get("/buildings/inconnu-2/production")
    metrics = client.get("/metrics").text
    assert 'route="/buildings/{building_id}/production"' in metrics
    assert "inconnu-1" not in metrics
