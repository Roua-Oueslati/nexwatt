"""Prediction : prévision par moyenne mobile, construite à partir des événements.

  - asynchrone : s'abonne à « production-measured » et « consumption-measured »
                 pour tenir son propre historique (il n'appelle jamais Producer/Consumer)
  - synchrone  : GET /forecast/{id} répond immédiatement à une demande de prévision
"""
import time
from typing import Annotated

from fastapi import HTTPException, Path, Query
from pydantic import BaseModel, Field

from nexwatt_common import create_app, get_dapr, subscribe

app = create_app("prediction")
INDEX = "buildings"
HISTORY_LEN = 48
BuildingId = Annotated[str, Path(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")]


class ProductionEvent(BaseModel):
    event_id: str
    building_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    production_kwh: float = Field(ge=0, allow_inf_nan=False)


class ConsumptionEvent(BaseModel):
    event_id: str
    building_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    consumption_kwh: float = Field(ge=0, allow_inf_nan=False)


def history_key(kind: str, building_id: str) -> str:
    return f"history:{kind}:{building_id}"


async def record(kind: str, building_id: str, value: float, event_id: str) -> None:
    def apply(samples: list) -> list:
        if any(sample["id"] == event_id for sample in samples):
            return samples  # livraison en double (au moins une fois) : on ignore
        return (samples + [{"id": event_id, "v": value}])[-HISTORY_LEN:]

    dapr = get_dapr()
    await dapr.update(history_key(kind, building_id), apply, default=[])
    await dapr.add_to_index(INDEX, building_id)


@subscribe(app, "production-measured")
async def on_production(data, event_id):
    event = ProductionEvent(**data)
    await record("production", event.building_id, event.production_kwh, event.event_id)


@subscribe(app, "consumption-measured")
async def on_consumption(data, event_id):
    event = ConsumptionEvent(**data)
    await record("consumption", event.building_id, event.consumption_kwh, event.event_id)


def moving_average(samples: list, window: int) -> tuple[float | None, int]:
    values = [sample["v"] for sample in samples[-window:]]
    if not values:
        return None, 0
    return round(sum(values) / len(values), 3), len(values)


@app.get("/forecast/{building_id}")
async def forecast(building_id: BuildingId, window: Annotated[int, Query(ge=1, le=HISTORY_LEN)] = 5):
    dapr = get_dapr()
    production, _ = await dapr.get(history_key("production", building_id))
    consumption, _ = await dapr.get(history_key("consumption", building_id))
    expected_production, n_prod = moving_average(production or [], window)
    expected_consumption, n_cons = moving_average(consumption or [], window)
    if n_prod == 0 and n_cons == 0:
        raise HTTPException(404, "Aucun historique pour ce bâtiment")
    balance = None
    if expected_production is not None and expected_consumption is not None:
        balance = round(expected_production - expected_consumption, 3)
    return {
        "building_id": building_id,
        "method": f"moyenne mobile (fenêtre {window})",
        "expected_production_kwh": expected_production,
        "expected_consumption_kwh": expected_consumption,
        "expected_balance_kwh": balance,
        "samples": {"production": n_prod, "consumption": n_cons},
    }


@app.get("/debug/burn")
def burn(ms: Annotated[int, Query(ge=1, le=2000)] = 200):
    """Outil de test : occupe un cœur pendant `ms` millisecondes (déclenche l'HPA)."""
    end = time.perf_counter() + ms / 1000
    count = 0
    while time.perf_counter() < end:
        count += 1
    return {"burned_ms": ms}
