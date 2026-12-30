"""Every live-updates scenario against real Redis and a real server.

Messages are checked with the schema of contracts/websocket.
"""

import asyncio
import json
import socket
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from itertools import batched
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest
import uvicorn
from jsonschema import Draft202012Validator
from live.main import build_app
from live.settings import Settings
from redis.asyncio import Redis
from referencing import Registry, Resource
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed
from yaviene_platform.contracts import Channel
from yaviene_platform.network_client import NetworkClient
from yaviene_platform.publisher import EventPublisher

pytestmark = pytest.mark.integration

CONTRACTS = Path(__file__).parents[4] / "contracts"
BASE = "https://contracts.invalid/"
SCHEMAS = [
    "websocket/live-message.schema.json",
    "events/vehicle-moved.schema.json",
    "events/arrivals-predicted.schema.json",
]
LINE = "trole-c1"
# Small buffers on both ends, so that a client that stops reading is felt after a few messages
# instead of after whatever the operating system would hold for it.
SOCKET_BUFFER = 8 * 1024


def _schema(name: str) -> tuple[str, Resource[Any]]:
    content = json.loads((CONTRACTS / name).read_text(encoding="utf-8"))
    return BASE + name, Resource.from_contents(content)


VALIDATOR = Draft202012Validator(
    {"$ref": BASE + SCHEMAS[0]},
    registry=Registry().with_resources(map(_schema, SCHEMAS)),
    format_checker=Draft202012Validator.FORMAT_CHECKER,
)


class _Server(uvicorn.Server):
    def __init__(self, config: uvicorn.Config) -> None:
        super().__init__(config)
        self.ready = asyncio.Event()

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        await super().startup(sockets)
        self.ready.set()


@asynccontextmanager
async def _serving(
    redis_url: str, network: NetworkClient, send_buffer: int | None = None
) -> AsyncIterator[str]:
    app = build_app(Settings(redis_url=redis_url, network_url="http://network"), network)
    server = _Server(uvicorn.Config(app, log_level="warning"))
    listener = socket.socket()
    if send_buffer is not None:
        # Accepted connections inherit it.
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, send_buffer)
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    task = asyncio.create_task(server.serve([listener]))
    async with asyncio.timeout(20):
        await server.ready.wait()
    try:
        yield f"ws://127.0.0.1:{port}/v1/lines"
    finally:
        server.should_exit = True
        await task


Serving = Callable[..., AbstractAsyncContextManager[str]]


@pytest.fixture
def serving(redis_url: str, redis_client: Redis, network_stub: NetworkClient) -> Serving:
    return partial(_serving, redis_url, network_stub)


@pytest.fixture
def publisher(redis_client: Redis) -> EventPublisher:
    return EventPublisher(redis_client)


def now(ago: float = 0) -> datetime:
    return datetime.now(UTC) - timedelta(seconds=ago)


async def receive(socket: ClientConnection) -> dict[str, Any]:
    async with asyncio.timeout(10):
        message: dict[str, Any] = json.loads(await socket.recv())
    VALIDATOR.validate(message)
    return message


async def read_until_closed(client: ClientConnection, received: list[str | bytes]) -> None:
    async with asyncio.timeout(20):
        while True:
            received.append(await client.recv())


async def test_a_client_gets_a_snapshot_then_only_changes_of_its_line(
    serving: Serving, publisher: EventPublisher, moved: Any, predicted: Any
) -> None:
    async with serving() as url, connect(f"{url}/{LINE}/stream") as socket:
        first = await receive(socket)
        await publisher.publish(
            Channel.VEHICLES_MOVED, [moved(now(), vehicle="BUS-9", line="ecovia-e1")]
        )
        await publisher.publish(Channel.VEHICLES_MOVED, [moved(now())])
        change = await receive(socket)
        await publisher.publish(Channel.ARRIVALS_PREDICTED, [predicted(now())])
        arrivals = await receive(socket)

    assert first["type"] == "snapshot"
    assert first["vehicles"] == []
    assert change["vehicle"]["vehicleId"] == "BUS-1"
    assert arrivals["arrivals"]["vehicleId"] == "BUS-1"


async def test_after_a_restart_the_snapshot_holds_the_vehicles_of_the_last_minute(
    serving: Serving, publisher: EventPublisher, moved: Any, predicted: Any
) -> None:
    async with serving():
        pass
    await publisher.publish(
        Channel.VEHICLES_MOVED,
        [moved(now(30), vehicle=f"BUS-{n}") for n in range(1, 21)]
        + [moved(now(75), vehicle="OLD-1")],
    )
    await publisher.publish(Channel.ARRIVALS_PREDICTED, [predicted(now(30))])

    async with serving() as url, connect(f"{url}/{LINE}/stream") as socket:
        snapshot = await receive(socket)

    present = sorted(item["vehicleId"] for item in snapshot["vehicles"])
    assert present == sorted(f"BUS-{n}" for n in range(1, 21))
    assert [item["vehicleId"] for item in snapshot["arrivals"]] == ["BUS-1"]


async def test_a_vehicle_that_stops_reporting_is_gone(
    serving: Serving, publisher: EventPublisher, moved: Any
) -> None:
    async with serving() as url, connect(f"{url}/{LINE}/stream") as socket:
        await receive(socket)
        await publisher.publish(Channel.VEHICLES_MOVED, [moved(now(58))])
        assert (await receive(socket))["type"] == "vehicle"
        gone = await receive(socket)
        async with connect(f"{url}/{LINE}/stream") as late:
            snapshot = await receive(late)

    assert gone == {"type": "vehicle-gone", "vehicleId": "BUS-1"}
    assert snapshot["vehicles"] == []


async def test_an_unknown_line_is_closed_with_4404(serving: Serving) -> None:
    async with serving() as url, connect(f"{url}/nope/stream") as socket:
        with pytest.raises(ConnectionClosed) as closed:
            await receive(socket)

    assert closed.value.rcvd is not None
    assert closed.value.rcvd.code == 4404


async def test_broken_events_are_skipped(
    serving: Serving, publisher: EventPublisher, redis_client: Redis, moved: Any
) -> None:
    async with serving() as url, connect(f"{url}/{LINE}/stream") as socket:
        await receive(socket)
        for partition in range(8):
            stream = f"vehicles.moved.{partition}"
            await redis_client.xadd(stream, {"event": b"\xff\xfe"})
            await redis_client.xadd(stream, {"other": "field"})
        await publisher.publish(Channel.VEHICLES_MOVED, [moved(now())])

        assert (await receive(socket))["type"] == "vehicle"


async def test_a_burst_does_not_disconnect_a_client_that_reads(
    serving: Serving, publisher: EventPublisher, moved: Any
) -> None:
    async with serving() as url, connect(f"{url}/{LINE}/stream") as socket:
        await receive(socket)
        burst = [moved(now(), vehicle=f"BUS-{n}") for n in range(600)]
        await publisher.publish(Channel.VEHICLES_MOVED, burst)

        received = [await receive(socket) for _ in burst]

    assert len({message["vehicle"]["vehicleId"] for message in received}) == 600


async def test_a_client_that_stops_reading_is_closed_with_1013_and_delays_nobody(
    serving: Serving, publisher: EventPublisher, moved: Any, predicted: Any
) -> None:
    # Twice the queue of a client, in batches that a client that reads never comes near to filling.
    batches, batch_size = 10, 20
    # About 8 kB each: enough to fill the small buffers long before the queue is full.
    template = predicted(now(30), stops=50)
    updates = [
        template.model_copy(
            update={
                "data": template.data.model_copy(
                    update={"based_on": template.data.based_on + timedelta(milliseconds=number)}
                )
            }
        )
        for number in range(1, batches * batch_size + 1)
    ]
    deaf = socket.socket()
    deaf.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, SOCKET_BUFFER)
    async with serving(send_buffer=SOCKET_BUFFER) as url:
        address = urlsplit(url)
        deaf.connect((address.hostname, address.port))
        deaf.setblocking(False)
        async with (
            connect(f"{url}/{LINE}/stream", sock=deaf, compression=None, max_queue=1) as slow,
            connect(f"{url}/{LINE}/stream", compression=None) as quick,
        ):
            await receive(quick)
            await publisher.publish(Channel.VEHICLES_MOVED, [moved(now())])
            await receive(quick)
            for batch in batched(updates, batch_size, strict=True):
                await publisher.publish(Channel.ARRIVALS_PREDICTED, batch)
                # Not validated against the schema: that would be most of the time of this test.
                for _ in batch:
                    async with asyncio.timeout(10):
                        assert json.loads(await quick.recv())["type"] == "arrivals"

            received: list[str | bytes] = []
            with pytest.raises(ConnectionClosed) as closed:
                await read_until_closed(slow, received)
            await publisher.publish(Channel.VEHICLES_MOVED, [moved(now())])
            assert (await receive(quick))["type"] == "vehicle"

    # It missed messages, so it was cut off rather than caught up.
    assert len(received) < len(updates)
    assert closed.value.rcvd is not None
    assert closed.value.rcvd.code == 1013
