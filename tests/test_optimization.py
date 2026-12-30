import asyncio

import pytest
from fastapi.testclient import TestClient

from nexwatt_common import DaprError
from services.optimization import main as optimization
from tests.conftest import deliver

client = TestClient(optimization.app)


def production(building, kwh, at):
    return {"building_id": building, "production_kwh": kwh, "at": at}


def consumption(building, kwh, priority, at):
    return {"building_id": building, "consumption_kwh": kwh, "priority": priority, "at": at}


def feed_noon_scenario():
    deliver(client, "production-measured", production("maison-a", 10, "2026-01-01T12:00:00.000001"))
    deliver(client, "consumption-measured", consumption("maison-a", 4, 3, "2026-01-01T12:00:00.000002"))
    deliver(client, "production-measured", production("ecole-b", 2, "2026-01-01T12:00:00.000003"))
    deliver(client, "consumption-measured", consumption("ecole-b", 7, 1, "2026-01-01T12:00:00.000004"))
    deliver(client, "consumption-measured", consumption("batiment-c", 3, 2, "2026-01-01T12:00:00.000005"))


def test_events_build_the_proposal_asynchronously(dapr):
    feed_noon_scenario()
    proposal = client.get("/proposal").json()
    assert [(t["from"], t["to"], t["kwh"]) for t in proposal["transfers"]] == [
        ("maison-a", "ecole-b", 5), ("maison-a", "batiment-c", 1)]
    assert proposal["unmet_demand_kwh"] == {"batiment-c": 2}
    assert proposal["source"] == "événement"
    assert "allocation-proposed" in dapr.topics()


def test_no_proposal_before_any_event(dapr):
    assert client.get("/proposal").status_code == 404


def test_unchanged_proposal_is_not_published_again(dapr):
    feed_noon_scenario()
    published = len(dapr.published)
    # même valeur, événement plus récent : la répartition ne change pas
    deliver(client, "production-measured", production("maison-a", 10, "2026-01-01T12:05:00.000000"))
    assert len(dapr.published) == published


def test_older_event_does_not_overwrite_newer_value(dapr):
    deliver(client, "production-measured", production("maison-a", 10, "2026-01-01T12:10:00.000000"))
    deliver(client, "production-measured", production("maison-a", 99, "2026-01-01T12:00:00.000000"))  # arrive en retard
    view, _ = dapr.data["view:maison-a"]
    assert view["production_kwh"] == 10


def test_duplicate_delivery_is_harmless(dapr):
    for _ in range(3):
        deliver(client, "consumption-measured", consumption("ecole-b", 7, 1, "2026-01-01T12:00:00.000000"))
    assert dapr.data["buildings"][0] == ["ecole-b"]
    assert client.get("/proposal").json()["unmet_demand_kwh"] == {"ecole-b": 7}


def test_poison_event_is_dropped_and_infrastructure_error_is_retried(dapr):
    bad = deliver(client, "production-measured", {"building_id": "x", "production_kwh": "beaucoup", "at": "t"})
    assert bad.status_code == 200 and bad.json() == {"status": "DROP"}

    async def broken(*args, **kwargs):
        raise DaprError(503, "redis indisponible")

    dapr.update = broken
    retry = deliver(client, "production-measured", production("x", 1, "t"))
    assert retry.status_code == 500  # Dapr rejouera l'événement


def rows_from_services(dapr):
    dapr.invokes[("producer", "/buildings")] = [
        {"id": "maison-a", "production_kwh": 10, "measured_at": "2026-01-01T12:00:00.000001"},
        {"id": "ecole-b", "production_kwh": 2, "measured_at": "2026-01-01T12:00:00.000003"}]
    dapr.invokes[("consumer", "/buildings")] = [
        {"id": "maison-a", "consumption_kwh": 4, "priority": 3, "measured_at": "2026-01-01T12:00:00.000002"},
        {"id": "ecole-b", "consumption_kwh": 7, "priority": 1, "measured_at": "2026-01-01T12:00:00.000004"},
        {"id": "batiment-c", "consumption_kwh": 3, "priority": 2, "measured_at": "2026-01-01T12:00:00.000005"}]


def test_synchronous_optimize_reads_fresh_data_and_respects_line_capacity(dapr):
    rows_from_services(dapr)
    full = client.post("/optimize", json={}).json()
    assert [t["kwh"] for t in full["transfers"]] == [5, 1] and full["source"] == "synchrone"
    limited = client.post("/optimize", json={"line_capacity_kwh": 4}).json()
    assert sum(t["kwh"] for t in limited["transfers"]) == 4
    assert dapr.published == []  # un calcul à la demande ne publie rien


def test_synchronous_optimize_fails_with_503_when_a_dependency_is_down(dapr):
    dapr.invokes[("producer", "/buildings")] = []  # consumer n'est pas déclaré : indisponible
    response = client.post("/optimize", json={})
    assert response.status_code == 503 and "consumer" in response.json()["detail"]


def test_scheduled_reconciliation_catches_up_missed_events(dapr):
    rows_from_services(dapr)  # aucun événement reçu : la vue locale est vide
    result = client.post("/schedule").json()
    assert result["status"] == "ok"
    assert client.get("/proposal").json()["source"] == "réconciliation"
    assert client.get("/proposal").json()["unmet_demand_kwh"] == {"batiment-c": 2}


def test_scheduled_reconciliation_is_postponed_not_failed_when_a_service_is_down(dapr):
    response = client.post("/schedule")
    assert response.status_code == 200 and response.json()["status"] == "reportée"


def test_buildings_without_any_measure_are_ignored():
    inputs, ignored = optimization.to_inputs([{"id": "vide"}, {"id": "p", "production_kwh": 3}])
    assert ignored == ["vide"] and inputs[0]["consumption_kwh"] == 0 and inputs[0]["priority"] == 5


@pytest.mark.parametrize("seed", range(40))
def test_concurrent_events_never_leave_a_stale_proposal(dapr, seed):
    """Événements traités en même temps, avec des latences Redis variables : le résultat final doit être exact."""
    import random

    dapr.jitter, dapr.rng = 0.003, random.Random(seed)

    async def scenario():
        await asyncio.gather(
            optimization.on_production(production("maison-a", 10, "2026-01-01T12:00:00.000001"), "e1"),
            optimization.on_consumption(consumption("maison-a", 4, 3, "2026-01-01T12:00:00.000002"), "e2"),
            optimization.on_production(production("ecole-b", 2, "2026-01-01T12:00:00.000003"), "e3"),
            optimization.on_consumption(consumption("ecole-b", 7, 1, "2026-01-01T12:00:00.000004"), "e4"),
            optimization.on_consumption(consumption("batiment-c", 3, 2, "2026-01-01T12:00:00.000005"), "e5"),
        )

    asyncio.run(scenario())
    proposal = dapr.data["proposal"][0]
    assert proposal["balances_kwh"] == {"batiment-c": -3, "ecole-b": -5, "maison-a": 6}
    assert proposal["unmet_demand_kwh"] == {"batiment-c": 2}
    assert set(dapr.data["buildings"][0]) == {"maison-a", "ecole-b", "batiment-c"}
    last = [data for topic, data in dapr.published if topic == "allocation-proposed"][-1]
    assert last["unmet_demand_kwh"] == {"batiment-c": 2}


def test_a_slow_recomputation_cannot_overwrite_a_fresher_proposal(dapr):
    """Entrelacement précis : X calcule sur des données anciennes et sauvegarde APRÈS Y qui a des données récentes."""
    async def scenario():
        await optimization.apply_measure("maison-a", "production_kwh", 10, "2026-01-01T12:00:00.000001")
        await optimization.apply_measure("ecole-b", "consumption_kwh", 5, "2026-01-01T12:00:00.000002", 1)

        gate = dapr.save_gates["proposal"] = asyncio.Event()
        slow = asyncio.create_task(optimization.recompute_from_events("lent"))   # a lu 2 bâtiments, bloqué avant la sauvegarde
        await asyncio.sleep(0.01)

        await optimization.apply_measure("batiment-c", "consumption_kwh", 3, "2026-01-01T12:00:01.000000", 2)
        await optimization.recompute_from_events("rapide")                       # voit les 3 bâtiments, sauvegarde en premier
        gate.set()
        await slow

    asyncio.run(scenario())
    proposal = dapr.data["proposal"][0]
    assert set(proposal["balances_kwh"]) == {"maison-a", "ecole-b", "batiment-c"}, "proposition périmée écrasée par un calcul lent"
