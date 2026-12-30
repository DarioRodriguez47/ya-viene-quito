"""Every pipeline-operations scenario against real Redis, checked with the OpenAPI file."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml
from httpx import ASGITransport, AsyncClient, Response
from jsonschema import Draft202012Validator
from live.main import build_app
from live.settings import Settings
from redis.asyncio import Redis
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012
from yaviene_platform.contracts import Channel
from yaviene_platform.leases import PartitionLeases
from yaviene_platform.network_client import NetworkClient
from yaviene_platform.publisher import EventPublisher

pytestmark = pytest.mark.integration

CONTRACTS = Path(__file__).parents[4] / "contracts" / "openapi"
BASE = "https://contracts.invalid/"
PIPELINE = "/v1/operations/pipeline"
FAULTS = "/v1/operations/faults"


def _contract(name: str) -> tuple[str, Resource[Any]]:
    content = yaml.safe_load((CONTRACTS / name).read_text(encoding="utf-8"))
    return BASE + name, Resource.from_contents(content, default_specification=DRAFT202012)


REGISTRY: Registry[Any] = Registry().with_resources(map(_contract, ["live.yaml", "problem.yaml"]))


def assert_follows_contract(response: Response) -> None:
    method = response.request.method.lower()
    path = response.request.url.path.replace("/", "~1")
    media_type = response.headers["content-type"].replace("/", "~1")
    pointer = f"paths/{path}/{method}/responses/{response.status_code}/content/{media_type}/schema"
    Draft202012Validator(
        {"$ref": f"{BASE}live.yaml#/{pointer}"},
        registry=REGISTRY,
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    ).validate(response.json())


Serving = Callable[..., AbstractAsyncContextManager[AsyncClient]]


@pytest.fixture
def serving(redis_url: str, redis_client: Redis, network_stub: NetworkClient) -> Serving:
    @asynccontextmanager
    async def serve(*, faults_enabled: bool = True) -> AsyncIterator[AsyncClient]:
        settings = Settings(
            redis_url=redis_url, network_url="http://network", faults_enabled=faults_enabled
        )
        app = build_app(settings, network_stub)
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://live") as client,
        ):
            yield client

    return serve


async def pipeline(client: AsyncClient) -> dict[str, Any]:
    response = await client.get(PIPELINE)
    assert response.status_code == 200
    assert_follows_contract(response)
    body: dict[str, Any] = response.json()
    return body


async def first_movement_report(client: AsyncClient) -> dict[str, Any]:
    async with asyncio.timeout(10):
        while True:
            report = await pipeline(client)
            if report["activeVehicles"]:
                return report
            await asyncio.sleep(0.05)


def owners(report: dict[str, Any]) -> list[str | None]:
    return [item["owner"] for item in report["partitions"]]


async def test_a_system_that_never_ran_is_stopped(serving: Serving) -> None:
    async with serving() as client:
        report = await pipeline(client)

    assert report["status"] == "stopped"
    assert report["activeVehicles"] == 0
    assert report["lastMovementAt"] is None
    assert [(item["lag"], item["pending"]) for item in report["consumers"]] == [(0, 0), (0, 0)]
    assert owners(report) == [None] * 8


async def test_moving_vehicles_make_the_pipeline_flow(
    serving: Serving, redis_client: Redis, moved: Any
) -> None:
    for partition in range(8):
        stream = f"vehicles.moved.{partition}"
        await redis_client.xgroup_create(stream, "arrivals", id="0", mkstream=True)

    async with serving() as client:
        event = moved(datetime.now(UTC))
        await EventPublisher(redis_client).publish(Channel.VEHICLES_MOVED, [event])
        report = await first_movement_report(client)

    assert report["status"] == "flowing"
    assert report["activeVehicles"] == 1


async def test_lag_and_pending_add_up_every_partition(
    serving: Serving, redis_client: Redis
) -> None:
    for partition in (0, 1):
        stream = f"positions.reported.{partition}"
        for _ in range(5):
            await redis_client.xadd(stream, {"event": "x"})
        await redis_client.xgroup_create(stream, "tracking", id="0")
        await redis_client.xreadgroup("tracking", "0", {stream: ">"}, count=2)
    # Nobody has created the group of arrivals yet.
    await redis_client.xadd("vehicles.moved.3", {"event": "x"})

    async with serving() as client:
        report = await pipeline(client)

    assert report["consumers"] == [
        {"group": "tracking", "lag": 6, "pending": 4},
        {"group": "arrivals", "lag": 1, "pending": 0},
    ]


async def test_an_unknown_lag_is_counted(serving: Serving, redis_client: Redis) -> None:
    stream = "positions.reported.0"
    ids = [await redis_client.xadd(stream, {"event": "x"}) for _ in range(5)]
    await redis_client.xgroup_create(stream, "tracking", id="0")
    await redis_client.xdel(stream, ids[2])
    assert (await redis_client.xinfo_groups(stream))[0]["lag"] is None

    async with serving() as client:
        report = await pipeline(client)

    assert report["consumers"][0]["lag"] == 4


async def test_a_dead_workers_partitions_have_no_owner_until_taken_over(
    serving: Serving, redis_client: Redis
) -> None:
    async with serving() as client:
        await PartitionLeases(redis_client, "tracking", "worker-a", ttl=0.5).acquire(0)
        before = owners(await pipeline(client))
        # It died: it never renews the lease again.
        await asyncio.sleep(0.8)
        orphaned = owners(await pipeline(client))
        await PartitionLeases(redis_client, "tracking", "worker-b").acquire(0)
        taken = owners(await pipeline(client))

    assert (before[0], orphaned[0], taken[0]) == ("worker-a", None, "worker-b")


async def test_an_accepted_fault_reaches_the_tracking_workers(
    serving: Serving, redis_client: Redis
) -> None:
    async with serving() as client:
        response = await client.post(FAULTS)

    assert response.status_code == 202
    assert await redis_client.blpop(["faults:tracking"], timeout=1) is not None


async def test_faults_disabled(serving: Serving, redis_client: Redis) -> None:
    async with serving(faults_enabled=False) as client:
        response = await client.post(FAULTS)

    assert response.status_code == 403
    assert_follows_contract(response)
    assert await redis_client.exists("faults:tracking") == 0


async def test_a_second_fault_too_soon_on_another_replica(
    serving: Serving, redis_client: Redis
) -> None:
    async with serving() as first, serving() as second:
        await first.post(FAULTS)
        # As if 5 s had passed.
        await redis_client.expire("faults:tracking:cooldown", 25)
        response = await second.post(FAULTS)

    assert response.status_code == 429
    assert_follows_contract(response)
    assert 20 <= int(response.headers["retry-after"]) <= 25
    assert await redis_client.llen("faults:tracking") == 1
