"""Fabrique d'application FastAPI commune : santé, version, métriques, abonnements Dapr."""
import logging
import os
import time

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from .dapr import PUBSUB, DaprError, get_dapr

APP_VERSION = os.getenv("APP_VERSION", "dev")
POD = os.getenv("HOSTNAME", "local")

HTTP_REQUESTS = Counter(
    "nexwatt_http_requests_total", "Requêtes HTTP traitées", ["service", "method", "route", "status"]
)
HTTP_SECONDS = Histogram("nexwatt_http_request_seconds", "Durée des requêtes HTTP", ["service", "route"])
EVENTS = Counter("nexwatt_events_total", "Événements Pub/Sub reçus", ["service", "topic", "result"])

QUIET_ROUTES = {"/health", "/ready", "/metrics", "/dapr/subscribe"}
log = logging.getLogger("nexwatt")


def create_app(service: str, lifespan=None) -> FastAPI:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    app = FastAPI(title=f"NexWatt - {service}", version=APP_VERSION, lifespan=lifespan)
    app.state.service = service
    app.state.subscriptions = []

    @app.middleware("http")
    async def observe(request: Request, call_next):
        start = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
        finally:
            route = request.scope.get("route")
            path = route.path if route else "inconnue"
            if path not in QUIET_ROUTES:
                HTTP_REQUESTS.labels(service, request.method, path, status).inc()
                HTTP_SECONDS.labels(service, path).observe(time.perf_counter() - start)
        # Permet de voir quel réplica et quelle version ont répondu
        response.headers["X-Served-By"] = POD
        response.headers["X-App-Version"] = APP_VERSION
        return response

    @app.exception_handler(DaprError)
    async def dapr_error(request: Request, error: DaprError):
        status = error.status if 400 <= error.status < 500 else 503
        return JSONResponse({"detail": error.message}, status_code=status)

    @app.get("/health", include_in_schema=False)
    async def health():
        """Liveness : le processus répond."""
        return {"status": "ok", "service": service, "version": APP_VERSION, "pod": POD}

    @app.get("/ready", include_in_schema=False)
    async def ready():
        """Readiness : le sidecar Dapr est prêt, donc le service peut travailler."""
        if await get_dapr().healthy():
            return {"status": "ready", "service": service, "version": APP_VERSION, "pod": POD}
        return JSONResponse({"status": "sidecar Dapr indisponible"}, status_code=503)

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/dapr/subscribe", include_in_schema=False)
    async def dapr_subscribe():
        return app.state.subscriptions

    return app


def subscribe(app: FastAPI, topic: str):
    """Déclare un abonnement Pub/Sub : Dapr appellera POST /events/<topic>.

    Le handler reçoit (données, identifiant de l'événement).
      - succès               -> SUCCESS, l'événement est acquitté ;
      - message invalide     -> DROP, on ne le rejoue jamais (« poison message ») ;
      - autre erreur         -> HTTP 500, Dapr rejouera l'événement plus tard.
    """
    route = f"/events/{topic}"
    service = app.state.service

    def decorator(handler):
        app.state.subscriptions.append({"pubsubname": PUBSUB, "topic": topic, "route": route})

        async def endpoint(request: Request):
            envelope = await request.json()
            try:
                await handler(envelope.get("data"), envelope.get("id"))
            except ValueError as error:  # inclut les erreurs de validation pydantic
                EVENTS.labels(service, topic, "dropped").inc()
                log.warning("événement invalide abandonné sur %s : %s", topic, error)
                return {"status": "DROP"}
            except Exception:
                EVENTS.labels(service, topic, "error").inc()
                log.exception("échec de traitement sur %s, l'événement sera rejoué", topic)
                return JSONResponse({"status": "RETRY"}, status_code=500)
            EVENTS.labels(service, topic, "ok").inc()
            return {"status": "SUCCESS"}

        app.add_api_route(route, endpoint, methods=["POST"], include_in_schema=False)
        return handler

    return decorator
