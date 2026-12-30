"""Optimization : calcule la répartition des surplus d'énergie entre bâtiments.

Deux façons d'obtenir les données, pour comparer les deux styles de communication :

  - ASYNCHRONE (événements) : à chaque « production-measured » / « consumption-measured »,
    le service met à jour SA vue locale, recalcule et publie « allocation-proposed »
    si la proposition a changé. Il marche même si Producer ou Consumer sont arrêtés,
    mais ses données peuvent être légèrement en retard.
  - SYNCHRONE (HTTP via Dapr) : POST /optimize interroge Producer et Consumer et renvoie
    une réponse à jour, mais échoue (503) dès qu'un des deux est indisponible.

Une tâche planifiée (binding cron de Dapr, POST /schedule) rapproche périodiquement la
vue locale de la réalité par appels synchrones : elle rattrape les événements perdus.
"""
import hashlib
import logging
import os
from datetime import datetime, timezone

from fastapi import HTTPException
from pydantic import BaseModel, Field

from nexwatt_common import DaprError, create_app, get_dapr, subscribe

from .allocation import allocate

app = create_app("optimization")
log = logging.getLogger("nexwatt")
INDEX = "buildings"
PROPOSAL = "proposal"
DEFAULT_PRIORITY = 5


def default_capacity() -> float | None:
    raw = os.getenv("LINE_CAPACITY_KWH", "").strip()
    return float(raw) if raw else None


class OptimizeRequest(BaseModel):
    line_capacity_kwh: float | None = Field(default=None, ge=0, allow_inf_nan=False)


class ProductionEvent(BaseModel):
    building_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    production_kwh: float = Field(ge=0, allow_inf_nan=False)
    at: str


class ConsumptionEvent(BaseModel):
    building_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    consumption_kwh: float = Field(ge=0, allow_inf_nan=False)
    priority: int = Field(ge=1, le=5)
    at: str


def view_key(building_id: str) -> str:
    return f"view:{building_id}"


def to_inputs(rows: list[dict]) -> tuple[list[dict], list[str]]:
    """Un côté sans mesure vaut 0 ; un bâtiment sans aucune mesure est ignoré."""
    inputs, ignored = [], []
    for row in sorted(rows, key=lambda r: r["id"]):
        if row.get("production_kwh") is None and row.get("consumption_kwh") is None:
            ignored.append(row["id"])
            continue
        inputs.append({
            "id": row["id"],
            "production_kwh": row.get("production_kwh") or 0,
            "consumption_kwh": row.get("consumption_kwh") or 0,
            "priority": row.get("priority") or DEFAULT_PRIORITY,
        })
    return inputs, ignored


def compute(rows: list[dict], capacity: float | None, source: str) -> dict:
    inputs, ignored = to_inputs(rows)
    return {
        **allocate(inputs, capacity),
        "ignored_buildings": ignored,
        "line_capacity_kwh": capacity,
        "source": source,
        "computed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def signature(proposal: dict | None) -> tuple:
    if not proposal:
        return ()
    return tuple(
        repr(proposal.get(name))
        for name in ("transfers", "unmet_demand_kwh", "unused_surplus_kwh", "ignored_buildings")
    )


async def apply_measure(building_id: str, field: str, value: float, at: str, priority: int | None = None) -> None:
    """Met à jour la vue locale ; un événement plus ancien que la valeur connue est ignoré."""
    at_field = f"{field}_at"

    def apply(view: dict) -> dict:
        if view.get(at_field) and view[at_field] > at:
            return view
        view[field] = value
        view[at_field] = at
        if priority is not None:
            view["priority"] = priority
        return view

    dapr = get_dapr()
    await dapr.update(view_key(building_id), apply, default={"id": building_id})
    await dapr.add_to_index(INDEX, building_id)


def watermark(rows: list[dict]) -> str:
    """Horodatage de la mesure la plus récente prise en compte."""
    return max([row.get(field) or "" for row in rows for field in ("production_kwh_at", "consumption_kwh_at")] + [""])


async def recompute_from_events(source: str) -> dict:
    """Recalcule la proposition à partir de la vue locale et publie si elle a changé.

    Plusieurs événements (ou plusieurs réplicas) peuvent recalculer en même temps : un calcul
    lent, fait sur des données anciennes, pourrait écraser une proposition plus récente. Après
    chaque sauvegarde on relit donc la vue ; si elle a changé entre-temps, on recalcule.
    La réconciliation planifiée (/schedule) reste le filet de sécurité si cela ne suffit pas.
    """
    dapr = get_dapr()
    previous, _ = await dapr.get(PROPOSAL)
    for _attempt in range(5):
        rows = await dapr.list_items(INDEX, "view:")
        proposal = compute(rows, default_capacity(), source)
        proposal["data_as_of"] = watermark(rows)
        await dapr.save(PROPOSAL, proposal)
        verification = compute(await dapr.list_items(INDEX, "view:"), default_capacity(), source)
        if signature(verification) == signature(proposal):
            break
    if signature(previous) != signature(proposal):
        # identifiant déterministe : deux réplicas qui publient la même proposition produisent le même
        # identifiant, et Alert ne crée qu'une alerte
        digest = hashlib.sha1(repr((signature(proposal), proposal["data_as_of"])).encode()).hexdigest()[:16]
        await dapr.publish("allocation-proposed", {**proposal, "event_id": digest})
    return proposal


@subscribe(app, "production-measured")
async def on_production(data, event_id):
    event = ProductionEvent(**data)
    await apply_measure(event.building_id, "production_kwh", event.production_kwh, event.at)
    await recompute_from_events("événement")


@subscribe(app, "consumption-measured")
async def on_consumption(data, event_id):
    event = ConsumptionEvent(**data)
    await apply_measure(event.building_id, "consumption_kwh", event.consumption_kwh, event.at, event.priority)
    await recompute_from_events("événement")


async def fetch_rows() -> list[dict]:
    """Appels SYNCHRONES : interroge Producer et Consumer à travers Dapr."""
    dapr = get_dapr()
    producers = {b["id"]: b for b in await dapr.invoke("producer", "/buildings")}
    consumers = {b["id"]: b for b in await dapr.invoke("consumer", "/buildings")}
    rows = []
    for building_id in sorted(producers.keys() | consumers.keys()):
        producer, consumer = producers.get(building_id, {}), consumers.get(building_id, {})
        rows.append({
            "id": building_id,
            "production_kwh": producer.get("production_kwh"),
            "production_kwh_at": producer.get("measured_at"),
            "consumption_kwh": consumer.get("consumption_kwh"),
            "consumption_kwh_at": consumer.get("measured_at"),
            "priority": consumer.get("priority"),
        })
    return rows


@app.post("/optimize")
async def optimize(request: OptimizeRequest):
    """Calcul à la demande, à partir de données fraîches (synchrone)."""
    capacity = request.line_capacity_kwh if request.line_capacity_kwh is not None else default_capacity()
    return compute(await fetch_rows(), capacity, "synchrone")


@app.get("/proposal")
async def last_proposal():
    """Dernière proposition calculée à partir des événements (asynchrone)."""
    proposal, _ = await get_dapr().get(PROPOSAL)
    if proposal is None:
        raise HTTPException(404, "Aucune proposition pour l'instant")
    return proposal


@app.post("/schedule")
async def scheduled_reconciliation():
    """Appelée par le binding cron de Dapr : rapproche la vue locale de la réalité."""
    try:
        rows = await fetch_rows()
    except DaprError as error:
        log.warning("réconciliation reportée : %s", error.message)
        return {"status": "reportée", "raison": error.message}
    for row in rows:
        for field in ("production_kwh", "consumption_kwh"):
            at = row.get(f"{field}_at")
            if row.get(field) is not None and at:
                await apply_measure(row["id"], field, row[field], at, row.get("priority"))
    proposal = await recompute_from_events("réconciliation")
    return {"status": "ok", "bâtiments": len(rows), "computed_at": proposal["computed_at"]}
