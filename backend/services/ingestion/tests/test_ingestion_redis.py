"""Every position-ingestion scenario against real Redis, checked with the OpenAPI file."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
import yaml
from httpx import ASGITransport, AsyncClient, Response
from ingestion.infrastructure.redis_queue import RedisBacklogProbe
from ingestion.main import build_app
from ingestion.settings import Settings
from jsonschema import Draft202012Validator
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from pydantic import SecretStr
from redis.asyncio import Redis
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012
from yaviene_platform.contracts import Channel, event_from_json
from yaviene_platform.partitions import PARTITION_COUNT, partition_of, stream_name

pytestmark = pytest.mark.integration

CONTRACTS = Path(__file__).parents[4] / "contracts"
BASE = "https://contracts.invalid/"
KEY = "secret-key"
LIMIT = 3
POSITION: dict[str, Any] = {
    "vehicleId": "BUS-001",
    "tripId": "6f1c0b9e-1111-4222-8333-444455556666",
    "lineId": "trole-c1",
    "direction": "northbound",
    "recordedAt": "2026-01-01T00:00:00Z",
    "latitude": -0.21,
    "longitude": -78.5,
    "speedKmh": 20,
}
STREAM = stream_name(Channel.POSITIONS_REPORTED, partition_of(POSITION["vehicleId"]))


def _contract(path: str) -> tuple[str, Resource[Any]]:
    content = yaml.safe_load((CONTRACTS / path).read_text(encoding="utf-8"))
    return BASE + path, Resource.from_contents(content, default_specification=DRAFT202012)


REGISTRY: Registry[Any] = Registry().with_resources(
    map(
        _contract,
        [
            "openapi/ingestion.yaml",
            "openapi/problem.yaml",
            "events/position-reported.schema.json",
        ],
    )
)


def assert_follows_contract(response: Response) -> None:
    media_type = response.headers["content-type"].split(";")[0].replace("/", "~1")
    pointer = (
        f"paths/~1v1~1positions/post/responses/{response.status_code}/content/{media_type}/schema"
    )
    schema = {"$ref": f"{BASE}openapi/ingestion.yaml#/{pointer}"}
    Draft202012Validator(schema, registry=REGISTRY).validate(response.json())


@asynccontextmanager
async def running_service(redis_url: str) -> AsyncIterator[AsyncClient]:
    """Starting measures the backlog once; the next measure comes a second later."""
    app = build_app(Settings(redis_url=redis_url, device_key=SecretStr(KEY), max_backlog=LIMIT))
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://ingestion") as client,
    ):
        yield client


@pytest.fixture
async def client(redis_client: Redis, redis_url: str) -> AsyncIterator[AsyncClient]:
    async with running_service(redis_url) as client:
        yield client


async def post(client: AsyncClient, *positions: Any, key: str = KEY) -> Response:
    response = await client.post(
        "/v1/positions", json={"positions": positions}, headers={"X-Device-Key": key}
    )
    assert_follows_contract(response)
    return response


async def queued(redis: Redis) -> int:
    streams = (stream_name(Channel.POSITIONS_REPORTED, n) for n in range(PARTITION_COUNT))
    return sum([await redis.xlen(stream) for stream in streams])


async def read_as_tracking(redis: Redis, count: int) -> list[str]:
    reply = await redis.xreadgroup("tracking", "0", {STREAM: ">"}, count=count)
    return [entry_id for entry_id, _ in reply[0][1]]


async def test_a_wrong_key_queues_nothing(client: AsyncClient, redis_client: Redis) -> None:
    response = await post(client, POSITION, key="wrong")

    assert response.status_code == 401
    assert await queued(redis_client) == 0


async def test_a_mixed_batch_queues_the_valid_positions_with_their_trace(
    client: AsyncClient, redis_client: Redis
) -> None:
    trace.set_tracer_provider(TracerProvider())
    later = POSITION | {"recordedAt": "2026-01-01T00:00:02Z"}

    response = await post(client, POSITION, POSITION | {"latitude": 200}, later)

    assert response.status_code == 202
    assert response.json()["accepted"] == 2
    assert [item["index"] for item in response.json()["rejected"]] == [1]
    entries = await redis_client.xrange(STREAM)
    events = [event_from_json(Channel.POSITIONS_REPORTED, fields["event"]) for _, fields in entries]
    assert [event.id for event in events] == ["BUS-001:1767225600000", "BUS-001:1767225602000"]
    assert all(event.traceparent for event in events)


async def test_a_malformed_batch_follows_the_contract(client: AsyncClient) -> None:
    assert (await post(client)).status_code == 422


@pytest.mark.parametrize("group_exists", [True, False])
async def test_a_saturated_backlog_refuses_and_a_drained_one_accepts_again(
    redis_client: Redis, redis_url: str, group_exists: bool
) -> None:
    if group_exists:
        await redis_client.xgroup_create(STREAM, "tracking", id="0", mkstream=True)
    for _ in range(LIMIT + 1):
        await redis_client.xadd(STREAM, {"event": "{}"})

    async with running_service(redis_url) as client:
        refused = await post(client, POSITION)

    assert refused.status_code == 503
    assert refused.headers["retry-after"] == "2"
    assert await queued(redis_client) == LIMIT + 1

    if not group_exists:
        await redis_client.xgroup_create(STREAM, "tracking", id="0")
    await redis_client.xack(STREAM, "tracking", *await read_as_tracking(redis_client, LIMIT + 1))
    async with running_service(redis_url) as client:
        assert (await post(client, POSITION)).status_code == 202


async def test_the_backlog_is_unread_plus_unacknowledged(redis_client: Redis) -> None:
    probe = RedisBacklogProbe(redis_client)
    assert await probe.backlog() == 0

    await redis_client.xgroup_create(STREAM, "tracking", id="0", mkstream=True)
    await redis_client.xgroup_create(STREAM, "other", id="0")
    for _ in range(5):
        await redis_client.xadd(STREAM, {"event": "{}"})
    assert await probe.backlog() == 5

    first, *_ = await read_as_tracking(redis_client, 3)
    assert await probe.backlog() == 5

    await redis_client.xack(STREAM, "tracking", first)
    assert await probe.backlog() == 4


async def test_an_unknown_lag_counts_the_whole_stream(redis_client: Redis) -> None:
    await redis_client.xgroup_create(STREAM, "tracking", id="0", mkstream=True)
    ids = [await redis_client.xadd(STREAM, {"event": "{}"}) for _ in range(4)]
    # A deleted entry ahead of the group leaves Redis unable to count what is left.
    await redis_client.xdel(STREAM, ids[2])
    await read_as_tracking(redis_client, 1)
    [group] = await redis_client.xinfo_groups(STREAM)
    assert group["lag"] is None

    assert await RedisBacklogProbe(redis_client).backlog() == 3 + 1


async def test_a_burst_of_requests_waits_for_connections_instead_of_being_refused(
    client: AsyncClient,
) -> None:
    responses = await asyncio.gather(*(post(client, POSITION) for _ in range(150)))

    assert {response.status_code for response in responses} == {202}


async def test_an_unreachable_redis_is_a_503_not_a_500() -> None:
    async with running_service("redis://127.0.0.1:1") as client:
        response = await post(client, POSITION)

    assert response.status_code == 503
    assert response.headers["retry-after"] == "2"
