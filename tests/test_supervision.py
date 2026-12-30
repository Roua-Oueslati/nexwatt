import asyncio

import httpx
import pytest
from fastapi.testclient import TestClient

from services.supervisor import main as supervisor
from services.supervisor.reliability import ReliabilityTracker


def test_mttf_mttr_mtbf_and_availability_from_a_known_timeline():
    t = ReliabilityTracker()
    # en service 0->100, panne 100->110, en service 110->210, panne 210->230, rétabli à 230 ; point à 250
    timeline = [(0, True), (50, True), (100, False), (110, True), (210, False), (230, True), (250, True)]
    events = [t.observe("svc", up, now) for now, up in timeline]
    assert events == [None, None, "failure", "recovery", "failure", "recovery", None]
    report = t.report("svc", 250)
    assert report["failures"] == 2 and report["repairs"] == 2
    assert report["mttf_s"] == 100.0           # (100 + 100) / 2
    assert report["mttr_s"] == 15.0            # (10 + 20) / 2
    assert report["mtbf_s"] == 115.0           # MTTF + MTTR
    assert report["availability_pct"] == 88.0  # 220 s en service sur 250 s
    assert t.last_downtime("svc") == 20.0


def test_no_failure_means_no_mttf_and_full_availability():
    t = ReliabilityTracker()
    t.observe("svc", True, 0)
    t.observe("svc", True, 60)
    report = t.report("svc", 60)
    assert report["mttf_s"] is None and report["mttr_s"] is None and report["mtbf_s"] is None
    assert report["availability_pct"] == 100.0


def test_ongoing_outage_counts_in_availability_but_not_in_mttr():
    t = ReliabilityTracker()
    t.observe("svc", True, 0)
    t.observe("svc", False, 60)
    report = t.report("svc", 100)
    assert report["state"] == "down" and report["mttr_s"] is None
    assert report["availability_pct"] == 60.0


def test_history_survives_a_supervisor_restart():
    first = ReliabilityTracker()
    for now, up in [(0, True), (100, False), (110, True)]:
        first.observe("svc", up, now)
    second = ReliabilityTracker()
    second.load(first.to_dict(), now=1000)
    second.observe("svc", True, 1000)
    report = second.report("svc", 1000)
    assert report["mttf_s"] == 100.0 and report["mttr_s"] == 10.0 and report["failures"] == 1


def test_probe_uses_ready_endpoint():
    seen = []

    def handler(request):
        seen.append(request.url.path)
        return httpx.Response(200 if "up" in request.url.host else 503)

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return [await supervisor.probe(client, "http://up:8000"), await supervisor.probe(client, "http://down:8000")]

    assert asyncio.run(scenario()) == [True, False]
    assert set(seen) == {"/ready"}


def test_probe_treats_connection_errors_as_down():
    def handler(request):
        raise httpx.ConnectError("refusé")

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await supervisor.probe(client, "http://x:8000")

    assert asyncio.run(scenario()) is False


def test_targets_are_parsed_from_the_environment_format():
    assert supervisor.parse_targets("a=http://a:8000/, b=http://b:8000") == {"a": "http://a:8000", "b": "http://b:8000"}
    assert supervisor.parse_targets("") == {}


@pytest.fixture
def clean_tracker():
    supervisor.tracker.reset()
    yield supervisor.tracker
    supervisor.tracker.reset()


def test_failure_is_announced_and_exposed_as_metrics(dapr, clean_tracker):
    client = TestClient(supervisor.app)
    assert client.get("/reliability/consumer").status_code == 404
    clean_tracker.observe("consumer", True, 0)
    assert clean_tracker.observe("consumer", False, 10) == "failure"
    asyncio.run(supervisor.save_and_announce("consumer", "failure"))
    topic, event = dapr.published[0]
    assert topic == "service-state-changed" and event["service"] == "consumer" and event["event"] == "failure"
    supervisor.refresh_metrics("consumer", 20)
    metrics = client.get("/metrics").text
    assert 'nexwatt_service_up{service="consumer"} 0.0' in metrics
    assert 'nexwatt_service_failures{service="consumer"} 1.0' in metrics
    assert client.get("/reliability").json()[0]["service"] == "consumer"
    assert client.delete("/reliability").status_code == 200 and client.get("/reliability").json() == []
