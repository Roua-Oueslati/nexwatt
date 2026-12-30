"""Alert : transforme les événements importants en notifications consultables.

Il ne calcule rien : il s'abonne aux événements et les range. C'est le cas typique de
communication asynchrone : Optimization et Supervisor ignorent même que Alert existe.
"""
from datetime import datetime, timezone

from fastapi import Query
from typing import Annotated

from nexwatt_common import create_app, get_dapr, subscribe

app = create_app("alert")
ALERTS = "alerts"
MAX_ALERTS = 200


async def add_alert(event_id: str, level: str, message: str) -> None:
    alert = {
        "event_id": event_id,
        "level": level,
        "message": message,
        "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }

    def apply(alerts: list) -> list:
        if any(a["event_id"] == event_id for a in alerts):
            return alerts  # livraison en double : une seule alerte
        return ([alert] + alerts)[:MAX_ALERTS]

    await get_dapr().update(ALERTS, apply, default=[])


@subscribe(app, "allocation-proposed")
async def on_allocation(data, event_id):
    event_id = data.get("event_id") or event_id
    unmet = data.get("unmet_demand_kwh") or {}
    unused = data.get("unused_surplus_kwh") or {}
    transfers = data.get("transfers") or []
    if unmet:
        detail = ", ".join(f"{b} : {kwh} kWh" for b, kwh in unmet.items())
        await add_alert(f"{event_id}-unmet", "warning", f"Demande non satisfaite — {detail}")
    if unused:
        detail = ", ".join(f"{b} : {kwh} kWh" for b, kwh in unused.items())
        await add_alert(f"{event_id}-unused", "info", f"Surplus non utilisé — {detail}")
    if transfers:
        await add_alert(f"{event_id}-plan", "info", f"Nouvelle répartition proposée ({len(transfers)} transfert(s))")


@subscribe(app, "service-state-changed")
async def on_service_state(data, event_id):
    event_id = data.get("event_id") or event_id
    service = data["service"]
    if data["event"] == "failure":
        await add_alert(event_id, "critical", f"Service « {service} » indisponible")
    else:
        await add_alert(event_id, "info", f"Service « {service} » rétabli après {data.get('downtime_s', '?')} s")


@app.get("/alerts")
async def list_alerts(limit: Annotated[int, Query(ge=1, le=MAX_ALERTS)] = 20):
    alerts, _ = await get_dapr().get(ALERTS)
    return (alerts or [])[:limit]
