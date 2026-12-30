"""Le client HTTP face aux réponses réelles observées du sidecar Dapr."""
import asyncio

import httpx
import pytest

from nexwatt_common import Conflict, DaprError
from nexwatt_common.dapr import Dapr


def client_with(handler) -> Dapr:
    dapr = Dapr(host="sidecar", port="3500")
    dapr._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return dapr


def test_get_missing_key_and_existing_key():
    def handler(request):
        if request.url.path.endswith("/absent"):
            return httpx.Response(204)
        return httpx.Response(200, json={"x": 1}, headers={"ETag": "7"})

    dapr = client_with(handler)
    assert asyncio.run(dapr.get("absent")) == (None, None)
    assert asyncio.run(dapr.get("present")) == ({"x": 1}, "7")


def test_save_sends_etag_with_first_write_and_maps_409_to_conflict():
    seen = {}

    def handler(request):
        seen["body"] = request.content.decode()
        return httpx.Response(409, json={"errorCode": "ERR_STATE_SAVE", "message": "possible etag mismatch"})

    dapr = client_with(handler)
    with pytest.raises(Conflict):
        asyncio.run(dapr.save("k", {"a": 1}, etag="3"))
    assert '"etag":"3"' in seen["body"].replace(" ", "") and "first-write" in seen["body"]


def test_invoke_maps_sidecar_failure_to_503_and_keeps_client_errors():
    def handler(request):
        if "ghost" in request.url.path:
            return httpx.Response(500, json={"errorCode": "ERR_DIRECT_INVOKE", "message": "circuit breaker is open"})
        return httpx.Response(404, json={"detail": "Bâtiment inconnu"})

    dapr = client_with(handler)
    with pytest.raises(DaprError) as down:
        asyncio.run(dapr.invoke("ghost", "/buildings"))
    assert down.value.status == 503 and "circuit breaker" in down.value.message
    with pytest.raises(DaprError) as missing:
        asyncio.run(dapr.invoke("producer", "/buildings/x"))
    assert missing.value.status == 404


def test_publish_requires_204_and_bulk_get_skips_missing_keys():
    def handler(request):
        if "/publish/" in request.url.path:
            return httpx.Response(500, json={"message": "redis indisponible"})
        return httpx.Response(200, json=[{"key": "a", "data": {"v": 1}, "etag": "1"}, {"key": "b"}])

    dapr = client_with(handler)
    with pytest.raises(DaprError) as error:
        asyncio.run(dapr.publish("topic", {}))
    assert error.value.status == 502
    assert asyncio.run(dapr.bulk_get(["a", "b"])) == {"a": {"v": 1}}


def test_unreachable_sidecar_is_a_503_and_not_healthy():
    def handler(request):
        raise httpx.ConnectError("refusé")

    dapr = client_with(handler)
    with pytest.raises(DaprError) as error:
        asyncio.run(dapr.get("k"))
    assert error.value.status == 503
    assert asyncio.run(dapr.healthy()) is False


def test_creating_only_if_absent_sends_an_etag_that_an_existing_key_cannot_match():
    from nexwatt_common.dapr import ABSENT, IMPOSSIBLE_ETAG

    seen = {}

    def handler(request):
        seen["body"] = request.content.decode()
        return httpx.Response(204)

    asyncio.run(client_with(handler).save("k", {"a": 1}, etag=ABSENT))
    assert IMPOSSIBLE_ETAG in seen["body"] and "first-write" in seen["body"]
