"""Supervisor : surveille la disponibilité des microservices et mesure MTTF / MTBF / MTTR.

Il sonde GET /ready de chaque service toutes les quelques secondes (sans passer par Dapr :
un superviseur ne doit pas dépendre de ce qu'il surveille), mémorise les pannes, publie
« service-state-changed » (consommé par Alert) et expose les indicateurs en JSON et en
format Prometheus.
"""
import asyncio
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone

import httpx
from fastapi import HTTPException
from prometheus_client import Gauge

from nexwatt_common import DaprError, create_app, get_dapr

from .reliability import ReliabilityTracker

log = logging.getLogger("nexwatt")
PROBE_INTERVAL_S = float(os.getenv("PROBE_INTERVAL_S", "2"))
PROBE_TIMEOUT_S = float(os.getenv("PROBE_TIMEOUT_S", "1.5"))
STATE_KEY = "tracker"

SERVICE_UP = Gauge("nexwatt_service_up", "1 si le service répond", ["service"])
SERVICE_FAILURES = Gauge("nexwatt_service_failures", "Pannes observées", ["service"])
SERVICE_MTTR = Gauge("nexwatt_service_mttr_seconds", "MTTR observé", ["service"])
SERVICE_MTTF = Gauge("nexwatt_service_mttf_seconds", "MTTF observé", ["service"])
SERVICE_MTBF = Gauge("nexwatt_service_mtbf_seconds", "MTBF observé", ["service"])
SERVICE_AVAILABILITY = Gauge("nexwatt_service_availability_percent", "Disponibilité observée", ["service"])


def parse_targets(raw: str) -> dict[str, str]:
    """« producer=http://producer:8000,consumer=http://consumer:8000 » -> dict"""
    targets = {}
    for item in filter(None, (part.strip() for part in raw.split(","))):
        name, _, url = item.partition("=")
        targets[name.strip()] = url.strip().rstrip("/")
    return targets


TARGETS = parse_targets(os.getenv("TARGETS", ""))
tracker = ReliabilityTracker()


async def probe(client: httpx.AsyncClient, url: str) -> bool:
    try:
        return (await client.get(f"{url}/ready", timeout=PROBE_TIMEOUT_S)).status_code == 200
    except httpx.HTTPError:
        return False


def refresh_metrics(name: str, now: float) -> None:
    report = tracker.report(name, now)
    SERVICE_UP.labels(name).set(1 if report["state"] == "up" else 0)
    SERVICE_FAILURES.labels(name).set(report["failures"])
    for gauge, field in ((SERVICE_MTTR, "mttr_s"), (SERVICE_MTTF, "mttf_s"),
                         (SERVICE_MTBF, "mtbf_s"), (SERVICE_AVAILABILITY, "availability_pct")):
        if report[field] is not None:
            gauge.labels(name).set(report[field])


async def save_and_announce(name: str, event: str) -> None:
    """Meilleur effort : une panne de Dapr ne doit pas arrêter la supervision."""
    dapr = get_dapr()
    message = {
        "event_id": str(uuid.uuid4()),
        "service": name,
        "event": event,
        "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    if event == "recovery":
        message["downtime_s"] = tracker.last_downtime(name)
    try:
        await dapr.save(STATE_KEY, tracker.to_dict())
        await dapr.publish("service-state-changed", message)
    except DaprError as error:
        log.warning("annonce de %s/%s impossible : %s", name, event, error.message)


async def probe_loop() -> None:
    async with httpx.AsyncClient(trust_env=False) as client:
        while True:
            started = time.monotonic()
            names = list(TARGETS)
            results = await asyncio.gather(*(probe(client, TARGETS[name]) for name in names))
            now = time.time()
            for name, is_up in zip(names, results):
                event = tracker.observe(name, is_up, now)
                refresh_metrics(name, now)
                if event:
                    log.warning("service %s : %s", name, event)
                    await save_and_announce(name, event)
            await asyncio.sleep(max(0.0, PROBE_INTERVAL_S - (time.monotonic() - started)))


@asynccontextmanager
async def lifespan(app):
    try:
        saved, _ = await get_dapr().get(STATE_KEY)
        if saved:
            tracker.load(saved, time.time())
    except DaprError as error:
        log.warning("historique non rechargé : %s", error.message)
    task = asyncio.create_task(probe_loop())
    yield
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


app = create_app("supervisor", lifespan=lifespan)


@app.get("/reliability")
async def reliability():
    now = time.time()
    return [tracker.report(name, now) for name in sorted(tracker.records)]


@app.get("/reliability/{service}")
async def reliability_of(service: str):
    if service not in tracker.records:
        raise HTTPException(404, "Service inconnu ou pas encore sondé")
    return tracker.report(service, time.time())


@app.delete("/reliability")
async def reset():
    """Remet les statistiques à zéro (début d'une série de mesures)."""
    tracker.reset()
    for gauge in (SERVICE_UP, SERVICE_FAILURES, SERVICE_MTTR, SERVICE_MTTF, SERVICE_MTBF, SERVICE_AVAILABILITY):
        gauge.clear()
    with suppress(DaprError):
        await get_dapr().save(STATE_KEY, {})
    return {"status": "remis à zéro"}
