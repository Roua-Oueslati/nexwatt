"""Producer : bâtiments producteurs (panneaux solaires) et mesures de production.

  - synchrone  : API REST (enregistrer un bâtiment, consulter sa production)
  - asynchrone : publie « production-measured » à chaque nouvelle mesure
  - état       : Redis via Dapr (le service est sans état local, donc réplicable)
"""
import uuid
from datetime import datetime, timezone
from typing import Annotated

from fastapi import HTTPException, Path
from pydantic import BaseModel, Field

from nexwatt_common import create_app, get_dapr

app = create_app("producer")
INDEX = "buildings"
BuildingId = Annotated[str, Path(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")]


class Building(BaseModel):
    name: str = Field(min_length=1)
    installed_kw: float = Field(ge=0, allow_inf_nan=False)


class Measurement(BaseModel):
    production_kwh: float = Field(ge=0, allow_inf_nan=False)


def key(building_id: str) -> str:
    return f"building:{building_id}"


async def load(building_id: str) -> dict:
    value, _ = await get_dapr().get(key(building_id))
    if value is None:
        raise HTTPException(404, "Bâtiment inconnu")
    return value


@app.put("/buildings/{building_id}")
async def save_building(building_id: BuildingId, building: Building):
    def apply(current: dict) -> dict:
        current.update(id=building_id, name=building.name, installed_kw=building.installed_kw)
        return current

    dapr = get_dapr()
    value = await dapr.update(key(building_id), apply, default={"production_kwh": None, "measured_at": None})
    await dapr.add_to_index(INDEX, building_id)
    return value


@app.get("/buildings")
async def list_buildings():
    return await get_dapr().list_items(INDEX, "building:")


@app.get("/buildings/{building_id}/production")
async def get_production(building_id: BuildingId):
    return await load(building_id)


@app.post("/buildings/{building_id}/measurements", status_code=201)
async def add_measurement(building_id: BuildingId, measurement: Measurement):
    await load(building_id)
    now = datetime.now(timezone.utc).isoformat(timespec="microseconds")

    def apply(current: dict) -> dict:
        current.update(production_kwh=measurement.production_kwh, measured_at=now)
        return current

    dapr = get_dapr()
    await dapr.update(key(building_id), apply)
    event = {
        "event_id": str(uuid.uuid4()),
        "building_id": building_id,
        "production_kwh": measurement.production_kwh,
        "at": now,
    }
    # Limite connue : écrire l'état puis publier n'est pas atomique (voir README).
    await dapr.publish("production-measured", event)
    return event
