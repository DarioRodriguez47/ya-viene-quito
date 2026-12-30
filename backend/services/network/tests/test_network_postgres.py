"""Every transit-network scenario against real PostGIS, checked with the OpenAPI file."""

from collections.abc import AsyncIterator
from itertools import pairwise
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import yaml
from httpx import ASGITransport, AsyncClient, Response
from jsonschema import Draft202012Validator
from network.infrastructure.data_file import read_lines
from network.main import build_app
from network.settings import Settings
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012
from yaviene_platform.geo import GeoPoint, Polyline

pytestmark = pytest.mark.integration

ROOT = Path(__file__).parents[4]
DATA_FILE = ROOT / "data" / "network.json"
LINE_IDS = ["trole-c1", "trole-c4", "ecovia-e1"]
BASE = "https://contracts.invalid/"
LA_ALAMEDA = {"latitude": -0.2142, "longitude": -78.5030}


def _contract(name: str) -> tuple[str, Resource[Any]]:
    content = yaml.safe_load((ROOT / "contracts" / "openapi" / name).read_text(encoding="utf-8"))
    return BASE + name, Resource.from_contents(content, default_specification=DRAFT202012)


REGISTRY: Registry[Any] = Registry().with_resources(
    map(_contract, ["network.yaml", "problem.yaml"])
)


def assert_follows_contract(response: Response, path: str) -> None:
    media_type = response.headers["content-type"].split(";")[0]
    pointer = "/".join(
        part.replace("~", "~0").replace("/", "~1")
        for part in (
            "paths",
            path,
            "get",
            "responses",
            str(response.status_code),
            "content",
            media_type,
            "schema",
        )
    )
    schema = {"$ref": f"{BASE}network.yaml#/{pointer}"}
    Draft202012Validator(schema, registry=REGISTRY).validate(response.json())


@pytest.fixture
async def client(postgres_dsn: str) -> AsyncIterator[AsyncClient]:
    app = build_app(Settings(database_url=postgres_dsn, network_data_file=DATA_FILE))
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://network") as client,
    ):
        yield client


async def test_loaded_network_lists_the_three_lines(client: AsyncClient) -> None:
    response = await client.get("/v1/lines")

    assert_follows_contract(response, "/v1/lines")
    assert [line["id"] for line in response.json()] == LINE_IDS


@pytest.mark.parametrize("line_id", LINE_IDS)
async def test_a_line_is_served_exactly_as_built(client: AsyncClient, line_id: str) -> None:
    response = await client.get(f"/v1/lines/{line_id}")

    assert_follows_contract(response, "/v1/lines/{lineId}")
    built = {line.id: line for line in read_lines(DATA_FILE)}[line_id]
    served = response.json()
    assert [d["direction"] for d in served["directions"]] == ["northbound", "southbound"]
    for direction, expected in zip(served["directions"], built.directions, strict=True):
        assert [s["id"] for s in direction["stops"]] == [s.id for s in expected.stops]
        assert direction["path"] == [list(pair) for pair in expected.path]


async def test_each_direction_starts_at_zero_and_keeps_stops_on_its_path(
    client: AsyncClient,
) -> None:
    line = (await client.get("/v1/lines/trole-c1")).json()

    for direction in line["directions"]:
        path = Polyline([GeoPoint(lat, lon) for lon, lat in direction["path"]])
        progress = [stop["progressMeters"] for stop in direction["stops"]]
        assert progress[0] == 0
        assert progress[-1] == pytest.approx(direction["lengthMeters"], abs=0.2)
        assert all(behind < ahead for behind, ahead in pairwise(progress))
        for stop in direction["stops"]:
            found = path.nearest(GeoPoint(stop["latitude"], stop["longitude"]))
            assert found.offset_meters <= 60, stop["name"]


async def test_an_unknown_line_is_not_found(client: AsyncClient) -> None:
    response = await client.get("/v1/lines/trole-c9")

    assert response.status_code == 404
    assert_follows_contract(response, "/v1/lines/{lineId}")


async def test_stops_in_range_come_closest_first(client: AsyncClient) -> None:
    response = await client.get("/v1/stops/nearby", params=LA_ALAMEDA)

    assert_follows_contract(response, "/v1/stops/nearby")
    found = response.json()
    distances = [item["distanceMeters"] for item in found]
    assert found[0]["stop"]["name"] == "La Alameda"
    assert distances == sorted(distances)
    assert 0 < distances[0] < 50
    assert 1 < len(found) <= 20
    assert distances[-1] <= 1000


async def test_nothing_in_range_outside_quito(client: AsyncClient) -> None:
    response = await client.get("/v1/stops/nearby", params={"latitude": -2.17, "longitude": -79.92})

    assert_follows_contract(response, "/v1/stops/nearby")
    assert response.json() == []


async def test_invalid_coordinates_follow_the_contract(client: AsyncClient) -> None:
    response = await client.get("/v1/stops/nearby", params={"latitude": 100, "longitude": 0})

    assert response.status_code == 422
    assert_follows_contract(response, "/v1/stops/nearby")


async def test_starting_again_does_not_duplicate_the_network(
    client: AsyncClient, postgres_dsn: str
) -> None:
    app = build_app(Settings(database_url=postgres_dsn, network_data_file=DATA_FILE))
    async with app.router.lifespan_context(app):
        pass

    connection = await asyncpg.connect(postgres_dsn)
    stored = await connection.fetchrow(
        "SELECT (SELECT count(*) FROM network.lines) AS lines, "
        "(SELECT count(*) FROM network.stops) AS stops"
    )
    await connection.close()
    built = sum(len(d.stops) for line in read_lines(DATA_FILE) for d in line.directions)
    assert stored is not None
    assert (stored["lines"], stored["stops"]) == (3, built)
