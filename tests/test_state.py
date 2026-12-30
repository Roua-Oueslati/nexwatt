import asyncio

import pytest

from nexwatt_common import DaprError


def test_update_creates_then_modifies(dapr):
    asyncio.run(dapr.update("k", lambda v: {**v, "n": 1}, default={}))
    asyncio.run(dapr.update("k", lambda v: {**v, "n": v["n"] + 1}))
    assert dapr.data["k"][0] == {"n": 2}


def test_update_retries_after_etag_conflicts(dapr):
    asyncio.run(dapr.update("k", lambda v: v + [1], default=[]))
    dapr.conflicts_to_inject = 3  # trois écritures concurrentes nous ont devancés
    asyncio.run(dapr.update("k", lambda v: v + [2]))
    assert dapr.data["k"][0] == [1, 2]


def test_update_gives_up_after_too_many_conflicts(dapr):
    dapr.conflicts_to_inject = 99
    with pytest.raises(DaprError) as error:
        asyncio.run(dapr.update("k", lambda v: v, default={}, retries=3))
    assert error.value.status == 409


def test_index_has_no_duplicates_and_list_items_follows_it(dapr):
    async def scenario():
        for building in ("a", "b", "a"):
            await dapr.add_to_index("idx", building)
            await dapr.save(f"item:{building}", {"id": building})
        return await dapr.list_items("idx", "item:")

    assert asyncio.run(scenario()) == [{"id": "a"}, {"id": "b"}]
    assert dapr.data["idx"][0] == ["a", "b"]


def test_concurrent_updates_do_not_lose_writes(dapr):
    async def scenario():
        await asyncio.gather(*(dapr.update("k", lambda v, i=i: v + [i], default=[]) for i in range(20)))

    asyncio.run(scenario())
    assert sorted(dapr.data["k"][0]) == list(range(20))


def test_creating_the_same_key_concurrently_does_not_lose_a_write(dapr):
    """Deux créations simultanées d'une clé absente : la seconde doit être refusée puis rejouée."""
    import random

    dapr.jitter = 0.003

    async def scenario(seed):
        dapr.rng = random.Random(seed)
        dapr.data.clear()
        await asyncio.gather(
            dapr.update("view", lambda v: {**v, "production": 2}, default={}),
            dapr.update("view", lambda v: {**v, "consumption": 7}, default={}),
        )
        return dapr.data["view"][0]

    for seed in range(30):
        assert asyncio.run(scenario(seed)) == {"production": 2, "consumption": 7}, f"écriture perdue (graine {seed})"
