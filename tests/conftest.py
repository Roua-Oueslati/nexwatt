import asyncio
import copy
import random

import pytest

from nexwatt_common import Conflict, DaprError, set_dapr
from nexwatt_common.dapr import ABSENT, StateOps


class FakeDapr(StateOps):
    """Sidecar Dapr simulé en mémoire : état avec ETag, publications enregistrées, invocations scriptées."""

    def __init__(self):
        self.data: dict[str, tuple] = {}
        self.published: list[tuple[str, dict]] = []
        self.invokes: dict[tuple[str, str], object] = {}
        self.conflicts_to_inject = 0
        self.publish_error: DaprError | None = None
        self.sidecar_ready = True
        self.jitter = 0.0     # latence aléatoire maximale (s) pour entrelacer les traitements concurrents
        self.rng = random.Random(0)
        self.save_gates: dict[str, asyncio.Event] = {}   # clé -> barrière : la PREMIÈRE écriture de cette clé attend

    async def _latency(self):
        await asyncio.sleep(self.rng.random() * self.jitter if self.jitter else 0)

    async def get(self, key):
        await self._latency()
        item = self.data.get(key)
        return (copy.deepcopy(item[0]), str(item[1])) if item else (None, None)

    async def save(self, key, value, etag=None):
        gate = self.save_gates.pop(key, None)
        if gate is not None:
            await gate.wait()
        if self.conflicts_to_inject:
            self.conflicts_to_inject -= 1
            raise Conflict()
        current = self.data.get(key)
        if etag == ABSENT and current is not None:
            raise Conflict()
        if etag not in (None, ABSENT) and (current is None or str(current[1]) != etag):
            raise Conflict()
        self.data[key] = (copy.deepcopy(value), (current[1] if current else 0) + 1)

    async def bulk_get(self, keys):
        await self._latency()
        return {k: copy.deepcopy(self.data[k][0]) for k in keys if k in self.data}

    async def publish(self, topic, data):
        if self.publish_error:
            raise self.publish_error
        self.published.append((topic, copy.deepcopy(data)))

    async def invoke(self, app_id, path, *, method="GET", json=None):
        result = self.invokes.get((app_id, path))
        if isinstance(result, Exception):
            raise result
        if result is None:
            raise DaprError(503, f"service « {app_id} » indisponible")
        return copy.deepcopy(result)

    async def healthy(self):
        return self.sidecar_ready

    def topics(self):
        return [topic for topic, _ in self.published]


@pytest.fixture(autouse=True)
def dapr():
    fake = FakeDapr()
    set_dapr(fake)
    yield fake
    set_dapr(None)


def deliver(client, topic, data, event_id="evt-1"):
    """Simule la livraison d'un événement par Dapr (enveloppe CloudEvent)."""
    return client.post(f"/events/{topic}", json={"id": event_id, "data": data})
