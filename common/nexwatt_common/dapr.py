"""Client minimal de l'API HTTP du sidecar Dapr : invocation, Pub/Sub, état.

Chaque microservice ne parle qu'à SON sidecar (localhost:3500). C'est Dapr qui
s'occupe de trouver les autres services (mTLS, retries, circuit breaker) et de
parler à Redis. Le code Python ne connaît ni Redis ni l'adresse des autres pods.
"""
import asyncio
import copy
import os
import random
from typing import Any, Callable
from urllib.parse import quote

import httpx

PUBSUB = "pubsub"
STATESTORE = "statestore"

# « La clé ne doit pas exister encore ». Le store Redis de Dapr accepte n'importe quel ETag sur une clé
# absente et le refuse (409) sur une clé existante : un ETag impossible suffit donc à exprimer
# « créer seulement si absente ». Sans cela, deux créations simultanées s'écraseraient sans erreur.
ABSENT = "absent"
IMPOSSIBLE_ETAG = "999999999"


class DaprError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


class Conflict(DaprError):
    """Écriture refusée : quelqu'un d'autre a modifié la clé entre-temps (ETag)."""

    def __init__(self, message: str = "conflit d'écriture (ETag)"):
        super().__init__(409, message)


class StateOps:
    """Opérations d'état de haut niveau, bâties sur get/save/bulk_get."""

    async def get(self, key: str) -> tuple[Any, str | None]:
        raise NotImplementedError

    async def save(self, key: str, value: Any, etag: str | None = None) -> None:
        raise NotImplementedError

    async def bulk_get(self, keys: list[str]) -> dict[str, Any]:
        raise NotImplementedError

    async def update(self, key: str, fn: Callable[[Any], Any], default: Any = None, retries: int = 8) -> Any:
        """Lecture-modification-écriture atomique (concurrence optimiste par ETag).

        Plusieurs réplicas peuvent modifier la même clé : si l'ETag a changé
        entre la lecture et l'écriture, on relit et on recommence.
        """
        for attempt in range(retries):
            value, etag = await self.get(key)
            current = copy.deepcopy(default) if value is None else value
            new_value = fn(current)
            try:
                await self.save(key, new_value, etag=ABSENT if value is None else etag)
                return new_value
            except Conflict:
                await asyncio.sleep(random.uniform(0.005, 0.03) * (attempt + 1))
        raise DaprError(409, f"conflit d'écriture persistant sur « {key} »")

    async def add_to_index(self, index_key: str, member: str) -> None:
        def add(current: list) -> list:
            if member not in current:
                current.append(member)
            return current

        # Une clé encore absente est écrite sans ETag : deux créations simultanées
        # peuvent s'écraser. On vérifie donc que le membre est bien présent.
        for _ in range(3):
            ids, _etag = await self.get(index_key)
            if ids and member in ids:
                return
            await self.update(index_key, add, default=[])

    async def list_items(self, index_key: str, prefix: str) -> list[Any]:
        ids, _ = await self.get(index_key)
        if not ids:
            return []
        found = await self.bulk_get([f"{prefix}{i}" for i in ids])
        return [found[f"{prefix}{i}"] for i in ids if found.get(f"{prefix}{i}") is not None]


class Dapr(StateOps):
    def __init__(self, host: str | None = None, port: str | None = None, timeout: float = 10.0):
        host = host or os.getenv("DAPR_HOST", "127.0.0.1")
        port = port or os.getenv("DAPR_HTTP_PORT", "3500")
        self.base = f"http://{host}:{port}/v1.0"
        self.timeout = timeout
        self._client: httpx.AsyncClient | None = None

    async def _request(self, method: str, path: str, **kwargs) -> httpx.Response:
        if self._client is None:
            # trust_env=False : jamais de proxy pour parler au sidecar local
            self._client = httpx.AsyncClient(timeout=self.timeout, trust_env=False)
        try:
            return await self._client.request(method, f"{self.base}{path}", **kwargs)
        except httpx.HTTPError as error:
            raise DaprError(503, f"sidecar Dapr injoignable ({type(error).__name__})") from error

    @staticmethod
    def _message(response: httpx.Response) -> str:
        try:
            return str(response.json().get("message", response.text))[:300]
        except ValueError:
            return response.text[:300]

    async def healthy(self) -> bool:
        try:
            return (await self._request("GET", "/healthz/outbound")).status_code == 204
        except DaprError:
            return False

    # -- communication synchrone ------------------------------------------------
    async def invoke(self, app_id: str, path: str, *, method: str = "GET", json: Any = None) -> Any:
        response = await self._request(method, f"/invoke/{app_id}/method/{path.lstrip('/')}", json=json)
        if response.status_code >= 500:
            raise DaprError(503, f"service « {app_id} » indisponible : {self._message(response)}")
        if response.status_code >= 400:
            raise DaprError(response.status_code, self._message(response))
        return response.json() if response.content else None

    # -- communication asynchrone -----------------------------------------------
    async def publish(self, topic: str, data: Any) -> None:
        response = await self._request("POST", f"/publish/{PUBSUB}/{topic}", json=data)
        if response.status_code != 204:
            raise DaprError(502, f"publication impossible sur « {topic} » : {self._message(response)}")

    # -- état (Redis derrière le sidecar) ---------------------------------------
    async def get(self, key: str) -> tuple[Any, str | None]:
        response = await self._request("GET", f"/state/{STATESTORE}/{quote(key, safe='')}")
        if response.status_code == 204:
            return None, None
        if response.status_code != 200:
            raise DaprError(503, f"lecture de l'état impossible : {self._message(response)}")
        return response.json(), response.headers.get("ETag")

    async def save(self, key: str, value: Any, etag: str | None = None) -> None:
        item: dict[str, Any] = {"key": key, "value": value}
        if etag is not None:
            item["etag"] = IMPOSSIBLE_ETAG if etag == ABSENT else etag
            item["options"] = {"concurrency": "first-write"}
        response = await self._request("POST", f"/state/{STATESTORE}", json=[item])
        if response.status_code == 204:
            return
        if response.status_code == 409 or "etag" in response.text.lower():
            raise Conflict()
        raise DaprError(503, f"écriture de l'état impossible : {self._message(response)}")

    async def bulk_get(self, keys: list[str]) -> dict[str, Any]:
        found: dict[str, Any] = {}
        for start in range(0, len(keys), 200):
            chunk = keys[start:start + 200]
            response = await self._request(
                "POST", f"/state/{STATESTORE}/bulk", json={"keys": chunk, "parallelism": 20}
            )
            if response.status_code != 200:
                raise DaprError(503, f"lecture groupée impossible : {self._message(response)}")
            for item in response.json():
                if item.get("data") is not None:
                    found[item["key"]] = item["data"]
        return found


_dapr: StateOps | None = None


def get_dapr():
    global _dapr
    if _dapr is None:
        _dapr = Dapr()
    return _dapr


def set_dapr(client) -> None:
    """Remplace le client (tests : faux Dapr en mémoire)."""
    global _dapr
    _dapr = client
