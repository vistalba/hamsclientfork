"""Tests of the local forecasts (Open Government Data of MeteoSwiss).

The fixtures were recorded on 2026-12-05 at 05:18 UTC: the STAC item of
that day and the files of run 05:00 UTC, reduced to all stations and the
postal codes of the test locations.  The files of the low cloud cover and
the weather symbol of the same run were recorded on 2026-12-08 at 04:10
UTC (their checksums equal those of the item) and reduced to the same
points.
"""

from __future__ import annotations

import datetime
import json
import lzma
import re
from dataclasses import dataclass, field
from typing import Any

import aiohttp
import pytest

from hamsclientfork import (
    AsyncMeteoSwissClient,
    LocalForecast,
    MeteoSwissFormatError,
    PointType,
    aio,
)
from hamsclientfork.local_forecast import (
    DIFFUSE_RADIATION,
    GLOBAL_RADIATION,
    ID_SORTED_PARAMETERS,
    LOCAL_FORECAST_POINTS_URL,
    LOW_CLOUD_COVER,
    POINT_SORTED_PARAMETERS,
    RADIATION_PARAMETERS,
    SUNSHINE_DURATION,
    WEATHER_SYMBOL,
    check_url,
    distance_km,
    estimate_position,
    item_url,
    latest_complete_run,
    parse_forecast_points,
    parse_forecast_runs,
    parse_point_values,
    point_for_postcode,
    point_key,
    points_by_distance,
    row_key,
)

from .conftest import FIXTURES, fixture_bytes

UTC = datetime.timezone.utc
RECORDED_AT = datetime.datetime(2026, 12, 5, 5, 18, tzinfo=UTC)
RUN = datetime.datetime(2026, 12, 5, 5, 0, tzinfo=UTC)
ITEM_URL = item_url(RECORDED_AT.date())
FILE_RE = re.compile(
    r"https://data\.geo\.admin\.ch/ch\.meteoschweiz\.ogd-local-forecasting/"
    r"\d{8}-ch/vnut12\.lssw\.\d{12}\.([a-z0-9]{8})\.csv"
)

# Test locations: postal code, point ID, name, latitude, longitude.
LOCATIONS = {
    "solothurn": (4500, 450000, "Solothurn", 47.208794, 7.532022),
    "grenchen": (2540, 254000, "Grenchen", 47.1931, 7.394708),
    "zuerich": (8005, 800500, "Zürich", 47.387475, 8.520992),
    "bellinzona": (6500, 650000, "Bellinzona", 46.194139, 9.022436),
    "sion": (1950, 195000, "Sion", 46.230603, 7.358856),
}


def forecast_file(parameter: str) -> bytes:
    return lzma.decompress(
        (FIXTURES / f"local_forecast_{parameter}.csv.xz").read_bytes()
    )


class FakeContent:
    def __init__(self, body: bytes) -> None:
        self._body = body
        self._position = 0
        self.bytes_read = 0

    async def readline(self) -> bytes:
        end = self._body.find(b"\n", self._position)
        end = len(self._body) if end < 0 else end + 1
        line = self._body[self._position : end]
        self._position = end
        self.bytes_read += len(line)
        return line

    async def iter_chunked(self, size: int) -> Any:
        while self._position < len(self._body):
            chunk = self._body[self._position : self._position + size]
            self._position += len(chunk)
            self.bytes_read += len(chunk)
            yield chunk


@dataclass
class FakeResponse:
    body: bytes
    status: int = 200
    extra_headers: dict[str, str] = field(default_factory=dict)
    content_length: int | None = None

    def __post_init__(self) -> None:
        self.content = FakeContent(self.body)

    @property
    def headers(self) -> dict[str, str]:
        return self.extra_headers

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise aiohttp.ClientResponseError(
                None,  # type: ignore[arg-type]
                (),
                status=self.status,
            )

    async def text(self, encoding: str | None = None) -> str:
        return self.body.decode(encoding or "utf-8")

    async def __aenter__(self) -> FakeResponse:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        return None


@dataclass
class FileServer:
    """Serves the recorded files, with HTTP ranges like data.geo.admin.ch."""

    ranges: bool = True
    files: dict[str, bytes] = field(default_factory=dict)
    items: dict[str, bytes | int] = field(default_factory=dict)
    calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    responses: list[FakeResponse] = field(default_factory=list)

    def __post_init__(self) -> None:
        for parameter in POINT_SORTED_PARAMETERS:
            self.files[parameter] = forecast_file(parameter)
        self.items[ITEM_URL] = fixture_bytes("local_forecast_item_20261205.json")

    def get(self, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append((url, kwargs))
        response = self._answer(url, kwargs.get("headers") or {})
        self.responses.append(response)
        return response

    def _answer(self, url: str, headers: dict[str, str]) -> FakeResponse:
        if url == LOCAL_FORECAST_POINTS_URL:
            return FakeResponse(fixture_bytes("local_forecast_points.csv"))
        if url.startswith("https://data.geo.admin.ch/api/stac/"):
            item = self.items.get(url, 404)
            if isinstance(item, int):
                return FakeResponse(b"{}", status=item)
            return FakeResponse(item, content_length=len(item))
        match = FILE_RE.match(url)
        assert match is not None, url
        body = self.files[match.group(1)]
        range_header = headers.get("Range")
        if not self.ranges or range_header is None:
            return FakeResponse(body, content_length=len(body))
        start, end = (int(x) for x in range_header[6:].split("-"))
        if start >= len(body):
            return FakeResponse(b"", status=416)
        end = min(end, len(body) - 1)
        return FakeResponse(
            body[start : end + 1],
            status=206,
            extra_headers={"Content-Range": f"bytes {start}-{end}/{len(body)}"},
        )

    @property
    def file_requests(self) -> list[tuple[str, dict[str, Any]]]:
        return [call for call in self.calls if FILE_RE.match(call[0])]


@pytest.fixture
def server() -> FileServer:
    return FileServer()


def client_for(server: FileServer) -> AsyncMeteoSwissClient:
    return AsyncMeteoSwissClient(server)  # type: ignore[arg-type]


@pytest.fixture
def points() -> list[Any]:
    return parse_forecast_points(
        fixture_bytes("local_forecast_points.csv").decode("iso-8859-1")
    )


def _expected_rows(parameter: str, point_id: int, point_type: int = 2) -> str:
    prefix = f"{point_id};{point_type};".encode()
    lines = forecast_file(parameter).splitlines(keepends=True)
    return (lines[0] + b"".join(x for x in lines[1:] if x.startswith(prefix))).decode()


# Points


def test_points(points: list[Any]) -> None:
    assert len(points) == 1120
    solothurn = point_for_postcode(points, 4500)
    assert solothurn == {
        "point_id": 450000,
        "point_type": PointType.POSTAL_CODE,
        "station": None,
        "postcode": 4500,
        "name": "Solothurn",
        "elevation": 435.0,
        "latitude": 47.208794,
        "longitude": 7.532022,
    }
    grenchen = next(p for p in points if p["station"] == "GRE")
    assert grenchen["point_type"] == PointType.STATION
    assert grenchen["postcode"] is None
    assert point_for_postcode(points, "8005")["name"] == "Zürich"  # type: ignore[index]


@pytest.mark.parametrize("location", sorted(LOCATIONS))
def test_point_for_postcode(points: list[Any], location: str) -> None:
    postcode, point_id, name, lat, lon = LOCATIONS[location]
    point = point_for_postcode(points, postcode)
    assert point is not None
    assert (point["point_id"], point["name"]) == (point_id, name)
    assert (point["latitude"], point["longitude"]) == (lat, lon)


def test_postcode_without_point(points: list[Any]) -> None:
    assert point_for_postcode(points, 1000) is None
    assert point_for_postcode([], 4500) is None


def test_lowest_point_of_a_postcode(points: list[Any]) -> None:
    solothurn = point_for_postcode(points, 4500)
    assert solothurn is not None
    second = dict(solothurn, point_id=450001, name="Solothurn 1")
    first = dict(solothurn, point_id=449999, name="Solothurn 0")
    found = point_for_postcode([second, solothurn, first], 4500)  # type: ignore[list-item]
    assert found is not None and found["name"] == "Solothurn 0"


def test_points_by_distance(points: list[Any]) -> None:
    _, _, _, lat, lon = LOCATIONS["sion"]
    closest = points_by_distance(points, lat, lon)
    assert closest[0][1]["point_id"] == 195000
    assert closest[0][0] == pytest.approx(0)
    stations = points_by_distance(points, lat, lon, PointType.STATION)
    assert stations[0][1]["station"] == "SIO"
    assert stations[0][0] == pytest.approx(2.58, abs=0.01)
    assert all(a[0] <= b[0] for a, b in zip(stations, stations[1:]))


def test_distance() -> None:
    # Solothurn to Zürich, about 76 km.
    assert distance_km(47.208794, 7.532022, 47.387475, 8.520992) == pytest.approx(
        77.6, abs=0.5
    )
    assert distance_km(46.0, 7.0, 46.0, 7.0) == 0


@pytest.mark.parametrize(
    "text",
    [
        "",
        "point_id;point_type_id;point_name\n1;1;Arosa\n",
        "point_id;point_type_id;station_abbr;postal_code;point_name;point_height_masl;"
        "point_coordinates_wgs84_lat;point_coordinates_wgs84_lon\n"
        "x;1;ARO;;Arosa;1878.0;46.79;9.68\n",
        "point_id;point_type_id;station_abbr;postal_code;point_name;point_height_masl;"
        "point_coordinates_wgs84_lat;point_coordinates_wgs84_lon\n"
        "1;1;ARO;;Arosa;1878.0;;9.68\n",
    ],
)
def test_changed_points_format(text: str) -> None:
    with pytest.raises(MeteoSwissFormatError):
        parse_forecast_points(text)


def test_missing_elevation_is_none() -> None:
    text = (
        "point_id;point_type_id;station_abbr;postal_code;point_name;point_height_masl;"
        "point_coordinates_wgs84_lat;point_coordinates_wgs84_lon\n"
        "1;3;;;Peak;-;46.5;8.1\n"
    )
    assert parse_forecast_points(text)[0]["elevation"] is None


# Runs


def _item() -> dict[str, Any]:
    return json.loads(fixture_bytes("local_forecast_item_20261205.json"))  # type: ignore[no-any-return]


def test_runs() -> None:
    runs = parse_forecast_runs(_item())
    assert [run["time"].hour for run in runs] == [0, 1, 2, 3, 4, 5]
    assert all(run["time"].tzinfo is UTC for run in runs)
    latest = latest_complete_run(runs, RADIATION_PARAMETERS)
    assert latest is not None and latest["time"] == RUN
    asset = latest["assets"][GLOBAL_RADIATION]
    assert asset["url"].endswith("/20261205-ch/vnut12.lssw.202612050500.gre000h0.csv")
    assert asset["checksum"] and asset["checksum"].startswith("1220")
    # Run 04:00 has the same global radiation: MeteoSwiss repeats files.
    assert runs[4]["assets"][GLOBAL_RADIATION]["checksum"] == asset["checksum"]
    assert len(latest["assets"]) == 32


def test_latest_run_needs_every_parameter() -> None:
    runs = parse_forecast_runs(_item())
    del runs[-1]["assets"][DIFFUSE_RADIATION]
    latest = latest_complete_run(runs, RADIATION_PARAMETERS)
    assert latest is not None and latest["time"].hour == 4
    assert latest_complete_run(runs, ["unknown0"]) is None
    assert latest_complete_run([], RADIATION_PARAMETERS) is None


def test_runs_ignore_other_assets() -> None:
    item = {"assets": {"readme.txt": {"href": "https://data.geo.admin.ch/x"}}}
    assert parse_forecast_runs(item) == []


@pytest.mark.parametrize(
    "href",
    [
        "http://data.geo.admin.ch/x.csv",
        "https://evil.example/x.csv",
        "https://data.geo.admin.ch.evil.example/x.csv",
    ],
)
def test_runs_only_from_meteoswiss(href: str) -> None:
    item = {"assets": {"vnut12.lssw.202612050500.gre000h0.csv": {"href": href}}}
    with pytest.raises(MeteoSwissFormatError):
        parse_forecast_runs(item)
    with pytest.raises(MeteoSwissFormatError):
        check_url(href)


@pytest.mark.parametrize(
    "item",
    [{}, {"assets": []}, {"assets": {"vnut12.lssw.202612050500.gre000h0.csv": {}}}],
)
def test_changed_runs_format(item: dict[str, Any]) -> None:
    with pytest.raises(MeteoSwissFormatError):
        parse_forecast_runs(item)


def test_item_url() -> None:
    assert item_url(datetime.date(2026, 12, 5)) == (
        "https://data.geo.admin.ch/api/stac/v1/collections/"
        "ch.meteoschweiz.ogd-local-forecasting/items/20261205-ch"
    )


# Values


def test_point_values() -> None:
    text = _expected_rows(GLOBAL_RADIATION, 450000)
    values = parse_point_values(text, GLOBAL_RADIATION, 450000, 2)
    assert len(values) == 220
    first = datetime.datetime(2026, 12, 4, 21, tzinfo=UTC)
    assert min(values) == first
    assert max(values) == datetime.datetime(2026, 12, 14, 0, tzinfo=UTC)
    # Hour 11:00 to 12:00 UTC.
    assert values[datetime.datetime(2026, 12, 5, 12, tzinfo=UTC)] == 156
    assert values[first] == 0


def test_point_values_ignore_other_points() -> None:
    text = _expected_rows(SUNSHINE_DURATION, 650000) + "195000;2;202612051200;60\n"
    values = parse_point_values(text, SUNSHINE_DURATION, 650000, 2)
    assert len(values) == 219
    assert values[datetime.datetime(2026, 12, 5, 12, tzinfo=UTC)] == 25


@pytest.mark.parametrize("missing", ["", "-", " "])
def test_missing_values_are_none(missing: str) -> None:
    text = f"point_id;point_type_id;Date;ods000h0\n1;1;202612051200;{missing}\n"
    values = parse_point_values(text, DIFFUSE_RADIATION, 1, 1)
    assert values == {datetime.datetime(2026, 12, 5, 12, tzinfo=UTC): None}


@pytest.mark.parametrize(
    "text",
    [
        "",
        "point_id;point_type_id;Date;gre000h0\n",  # Wrong parameter.
        "point_id;Date;ods000h0\n",
        "point_id;point_type_id;Date;ods000h0\n1;1;2026-12-05;5\n",
        "point_id;point_type_id;Date;ods000h0\n1;1;202612051200;five\n",
        "point_id;point_type_id;Date;ods000h0\n1;1;202612051200;5;6\n",
        "point_id;point_type_id;Date;ods000h0\nA;1;202612051200;5\n",
    ],
)
def test_changed_values_format(text: str) -> None:
    with pytest.raises(MeteoSwissFormatError):
        parse_point_values(text, DIFFUSE_RADIATION, 1, 1)


def test_header_only_has_no_values() -> None:
    assert (
        parse_point_values(
            "point_id;point_type_id;Date;ods000h0\n", DIFFUSE_RADIATION, 1, 1
        )
        == {}
    )


# Reading parts of the files


@pytest.mark.parametrize("parameter", RADIATION_PARAMETERS)
@pytest.mark.parametrize("location", sorted(LOCATIONS))
async def test_point_rows_with_estimate(
    server: FileServer, points: list[Any], location: str, parameter: str
) -> None:
    _, point_id, *_ = LOCATIONS[location]
    url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-local-forecasting/20261205-ch/vnut12.lssw.202612050500.{parameter}.csv"
    text = await client_for(server).get_point_rows(url, parameter, point_id, 2, points)
    assert text == _expected_rows(parameter, point_id)
    # The header, then the window around the estimated position.
    assert len(server.file_requests) == 2
    read = sum(len(r.body) for r in server.responses)
    assert read < 60 * 1024


@pytest.mark.parametrize("location", sorted(LOCATIONS))
async def test_point_rows_without_estimate(server: FileServer, location: str) -> None:
    _, point_id, *_ = LOCATIONS[location]
    url = _url(GLOBAL_RADIATION)
    text = await client_for(server).get_point_rows(url, GLOBAL_RADIATION, point_id, 2)
    assert text == _expected_rows(GLOBAL_RADIATION, point_id)
    assert len(server.file_requests) < 25
    assert all("Range" in call[1]["headers"] for call in server.file_requests)


@pytest.mark.parametrize("point_id", [1, 49, 71, 774])
async def test_stations_anywhere_in_the_file(
    server: FileServer, points: list[Any], point_id: int
) -> None:
    url = _url(DIFFUSE_RADIATION)
    text = await client_for(server).get_point_rows(
        url, DIFFUSE_RADIATION, point_id, 1, points
    )
    assert text == _expected_rows(DIFFUSE_RADIATION, point_id, 1)


async def test_first_and_last_point(server: FileServer, points: list[Any]) -> None:
    body = server.files[SUNSHINE_DURATION].splitlines()
    first_id, first_type, _ = body[1].decode().split(";", 2)
    last_id, last_type, _ = body[-1].decode().split(";", 2)
    client = client_for(server)
    for point_id, point_type in ((first_id, first_type), (last_id, last_type)):
        for hint in (points, None):
            text = await client.get_point_rows(
                _url(SUNSHINE_DURATION),
                SUNSHINE_DURATION,
                int(point_id),
                int(point_type),
                hint,
            )
            assert text == _expected_rows(
                SUNSHINE_DURATION, int(point_id), int(point_type)
            )


@pytest.mark.parametrize("hint", [True, False])
@pytest.mark.parametrize("point", [(1000, 2), (999999, 2), (5, 3), (0, 1)])
async def test_unknown_point_gives_header_only(
    server: FileServer, points: list[Any], point: tuple[int, int], hint: bool
) -> None:
    text = await client_for(server).get_point_rows(
        _url(GLOBAL_RADIATION), GLOBAL_RADIATION, *point, points if hint else None
    )
    assert text == "point_id;point_type_id;Date;gre000h0\n"


async def test_wrong_estimate_falls_back_to_search(
    server: FileServer, points: list[Any]
) -> None:
    """A point list that does not match the file still finds the rows."""
    stations_only = [p for p in points if p["point_type"] == PointType.STATION][:50]
    text = await client_for(server).get_point_rows(
        _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 650000, 2, stations_only
    )
    assert text == _expected_rows(GLOBAL_RADIATION, 650000)


async def test_server_without_ranges_is_streamed(
    points: list[Any], caplog: pytest.LogCaptureFixture
) -> None:
    server = FileServer(ranges=False)
    client = client_for(server)
    # Zürich is the last point of the file, Solothurn is not.
    for location in ("zuerich", "solothurn"):
        _, point_id, *_ = LOCATIONS[location]
        text = await client.get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, point_id, 2, points
        )
        assert text == _expected_rows(GLOBAL_RADIATION, point_id)
    # The stream stops after the rows of the point.
    streamed = server.responses[-1]
    assert streamed.content.bytes_read < len(server.files[GLOBAL_RADIATION])
    assert caplog.text.count("ignores range requests") == 1
    timeout = server.calls[-1][1]["timeout"]
    assert timeout.total == aio.STREAM_TIMEOUT


async def test_unsorted_parameter_is_refused(server: FileServer) -> None:
    with pytest.raises(ValueError, match="not sorted"):
        await client_for(server).get_point_rows(_url("tre200h0"), "tre200h0", 450000, 2)
    assert server.calls == []


async def test_point_rows_only_from_meteoswiss(server: FileServer) -> None:
    with pytest.raises(MeteoSwissFormatError):
        await client_for(server).get_point_rows(
            "https://evil.example/gre000h0.csv", GLOBAL_RADIATION, 450000, 2
        )
    assert server.calls == []


async def test_changed_file_header(server: FileServer) -> None:
    server.files[GLOBAL_RADIATION] = server.files[GLOBAL_RADIATION].replace(
        b"point_id;point_type_id;Date;gre000h0", b"point;type;Date;gre000h0", 1
    )
    with pytest.raises(MeteoSwissFormatError, match="header"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 450000, 2
        )
    server.ranges = False
    with pytest.raises(MeteoSwissFormatError, match="header"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 450000, 2
        )


async def test_file_without_newline(server: FileServer) -> None:
    server.files[GLOBAL_RADIATION] = b"x" * 10000
    with pytest.raises(MeteoSwissFormatError, match="header"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 450000, 2
        )


async def test_overlong_rows(server: FileServer) -> None:
    server.files[GLOBAL_RADIATION] = (
        b"point_id;point_type_id;Date;gre000h0\n"
        + b"1;1;202612051200;"
        + b"9" * 5000
        + b"\n"
    )
    with pytest.raises(MeteoSwissFormatError):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 1, 1
        )
    server.ranges = False
    with pytest.raises(MeteoSwissFormatError, match="Overlong"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 1, 1
        )


async def test_garbage_rows(server: FileServer, points: list[Any]) -> None:
    body = server.files[GLOBAL_RADIATION]
    middle = len(body) // 2
    server.files[GLOBAL_RADIATION] = (
        body[:middle] + b"\n" + b"garbage;row\n" * 2000 + body[middle:]
    )
    with pytest.raises(MeteoSwissFormatError):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 650000, 2
        )


async def test_wrong_content_range(server: FileServer) -> None:
    original = server._answer

    def answer(url: str, headers: dict[str, str]) -> FakeResponse:
        response = original(url, headers)
        if response.status == 206:
            response.extra_headers["Content-Range"] = "bytes 1-2/3"
        return response

    server._answer = answer  # type: ignore[method-assign]
    with pytest.raises(MeteoSwissFormatError, match="Content-Range"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 450000, 2
        )


async def test_file_changing_while_read(server: FileServer, points: list[Any]) -> None:
    original = server._answer
    count = 0

    def answer(url: str, headers: dict[str, str]) -> FakeResponse:
        nonlocal count
        count += 1
        if count == 2:
            server.files[GLOBAL_RADIATION] += b"1;1;202612140100;0\n"
        return original(url, headers)

    server._answer = answer  # type: ignore[method-assign]
    with pytest.raises(MeteoSwissFormatError, match="changed"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 450000, 2, points
        )


async def test_server_stops_serving_ranges(
    server: FileServer, points: list[Any]
) -> None:
    original = server._answer
    count = 0

    def answer(url: str, headers: dict[str, str]) -> FakeResponse:
        nonlocal count
        count += 1
        if count == 2:
            server.ranges = False
        return original(url, headers)

    server._answer = answer  # type: ignore[method-assign]
    with pytest.raises(MeteoSwissFormatError, match="stopped serving ranges"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 450000, 2, points
        )


async def test_range_beyond_the_file(server: FileServer) -> None:
    original = server._answer

    def answer(url: str, headers: dict[str, str]) -> FakeResponse:
        return FakeResponse(b"", status=416)

    server._answer = answer  # type: ignore[method-assign]
    with pytest.raises(MeteoSwissFormatError, match="beyond"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 450000, 2
        )
    server._answer = original  # type: ignore[method-assign]


async def test_http_error(server: FileServer) -> None:
    server._answer = lambda url, headers: FakeResponse(b"", status=503)  # type: ignore[method-assign]
    with pytest.raises(aiohttp.ClientResponseError):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 450000, 2
        )


def test_estimate_is_close(points: list[Any]) -> None:
    body = forecast_file(GLOBAL_RADIATION)
    header = body.index(b"\n") + 1
    for _, point_id, *_ in LOCATIONS.values():
        actual = body.index(f"\n{point_id};2;".encode()) + 1
        fraction = estimate_position(points, point_id, 2)
        estimate = header + fraction * (len(body) - header)
        assert abs(estimate - actual) < aio.WINDOW_BEFORE / 2


def test_estimate_of_unknown_point(points: list[Any]) -> None:
    assert estimate_position(points, 0, 1) == 0
    assert estimate_position(points, 9, 9) == pytest.approx(1, abs=0.01)
    assert estimate_position([], 450000, 2) == 0


# Whole forecasts


async def test_forecast_points(server: FileServer) -> None:
    points = await client_for(server).get_forecast_points()
    assert len(points) == 1120


async def test_forecast_runs(server: FileServer) -> None:
    client = client_for(server)
    runs = await client.get_forecast_runs(RECORDED_AT.date())
    assert len(runs) == 6
    assert await client.get_forecast_runs(datetime.date(2026, 12, 4)) == []


async def test_forecast_runs_too_large(server: FileServer) -> None:
    server.items[ITEM_URL] = b"{" + b" " * (aio.MAX_ITEM_SIZE + 1) + b"}"
    with pytest.raises(MeteoSwissFormatError, match="too large"):
        await client_for(server).get_forecast_runs(RECORDED_AT.date())
    original = server._answer

    def answer(url: str, headers: dict[str, str]) -> FakeResponse:
        response = original(url, headers)
        response.content_length = None
        return response

    server._answer = answer  # type: ignore[method-assign]
    with pytest.raises(MeteoSwissFormatError, match="larger"):
        await client_for(server).get_forecast_runs(RECORDED_AT.date())


@pytest.mark.parametrize("body", [b"not json", b"[]", b'{"assets": 5}'])
async def test_forecast_runs_changed_format(server: FileServer, body: bytes) -> None:
    server.items[ITEM_URL] = body
    with pytest.raises(MeteoSwissFormatError):
        await client_for(server).get_forecast_runs(RECORDED_AT.date())


async def test_forecast_runs_http_error(server: FileServer) -> None:
    server.items[ITEM_URL] = 500
    with pytest.raises(aiohttp.ClientResponseError):
        await client_for(server).get_forecast_runs(RECORDED_AT.date())


@pytest.mark.parametrize("location", sorted(LOCATIONS))
async def test_local_forecast(
    server: FileServer, points: list[Any], location: str
) -> None:
    _, point_id, *_ = LOCATIONS[location]
    point = next(p for p in points if p["point_id"] == point_id)
    forecast = await client_for(server).get_local_forecast(
        point, points=points, now=RECORDED_AT
    )
    assert forecast is not None
    assert forecast["run"] == RUN
    assert forecast["point"] == point
    assert set(forecast["values"]) == set(RADIATION_PARAMETERS)
    for parameter in RADIATION_PARAMETERS:
        assert forecast["values"][parameter] == parse_point_values(
            _expected_rows(parameter, point_id), parameter, point_id, 2
        )
    # Item, then header and window of each parameter.
    assert len(server.calls) == 1 + 2 * len(RADIATION_PARAMETERS)


async def test_local_forecast_after_utc_midnight(
    server: FileServer, points: list[Any]
) -> None:
    """Before the first run of a day, the last run of the day before is used."""
    server.items[item_url(datetime.date(2026, 12, 6))] = b'{"assets": {}}'
    point = next(p for p in points if p["point_id"] == 450000)
    now = datetime.datetime(2026, 12, 6, 0, 1, tzinfo=UTC)
    forecast = await client_for(server).get_local_forecast(
        point, points=points, now=now
    )
    assert forecast is not None and forecast["run"] == RUN


async def test_local_forecast_local_time(server: FileServer, points: list[Any]) -> None:
    """The day of the item is the UTC day, also when now has a time zone."""
    point = next(p for p in points if p["point_id"] == 450000)
    zurich = datetime.timezone(datetime.timedelta(hours=1))
    now = datetime.datetime(2026, 12, 5, 0, 30, tzinfo=zurich)  # 23:30 UTC
    forecast = await client_for(server).get_local_forecast(
        point, points=points, now=now
    )
    assert forecast is None  # No item for 2026-12-04 in the fixtures.
    assert server.calls[0][0].endswith("/20261204-ch")


async def test_no_local_forecast(server: FileServer, points: list[Any]) -> None:
    server.items.clear()
    point = next(p for p in points if p["point_id"] == 450000)
    assert await client_for(server).get_local_forecast(point, now=RECORDED_AT) is None
    assert len(server.calls) == 2  # Today and yesterday.


async def test_local_forecast_requests_have_timeouts(
    server: FileServer, points: list[Any]
) -> None:
    point = next(p for p in points if p["point_id"] == 800500)
    await client_for(server).get_local_forecast(point, points=points, now=RECORDED_AT)
    assert all(call[1].get("timeout") is not None for call in server.calls)


def test_local_forecast_type() -> None:
    assert set(LocalForecast.__annotations__) == {"run", "point", "values"}


def _url(parameter: str) -> str:
    return (
        "https://data.geo.admin.ch/ch.meteoschweiz.ogd-local-forecasting/20261205-ch/"
        f"vnut12.lssw.202612050500.{parameter}.csv"
    )


@pytest.mark.live
@pytest.mark.parametrize("location", sorted(LOCATIONS))
async def test_live_local_forecast(location: str) -> None:
    postcode, point_id, name, *_ = LOCATIONS[location]
    async with AsyncMeteoSwissClient() as client:
        points = await client.get_forecast_points()
        point = point_for_postcode(points, postcode)
        assert point is not None and point["point_id"] == point_id
        forecast = await client.get_local_forecast(
            point,
            (*RADIATION_PARAMETERS, LOW_CLOUD_COVER, WEATHER_SYMBOL),
            points=points,
        )
    assert forecast is not None
    now = datetime.datetime.now(UTC)
    assert now - forecast["run"] < datetime.timedelta(hours=6)
    values = forecast["values"][GLOBAL_RADIATION]
    assert len(values) > 200
    assert max(v or 0 for v in values.values()) > 0
    assert all(0 <= (v or 0) < 1400 for v in values.values())
    clouds = forecast["values"][LOW_CLOUD_COVER]
    assert len(clouds) > 200
    assert all(0 <= (v or 0) <= 1 for v in clouds.values())
    symbols = forecast["values"][WEATHER_SYMBOL]
    assert len(symbols) > 200
    assert all(1 <= (v or 0) < 200 for v in symbols.values())


async def test_window_cutting_the_rows_of_a_point(
    server: FileServer, points: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A window that holds only some rows of the point still finds all."""
    monkeypatch.setattr(aio, "WINDOW_BEFORE", 0)
    monkeypatch.setattr(aio, "WINDOW_AFTER", 200)
    for point_id in (450000, 650000):
        text = await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, point_id, 2, points
        )
        assert text == _expected_rows(GLOBAL_RADIATION, point_id)


async def test_too_many_rows_of_a_point(server: FileServer) -> None:
    rows = b"".join(b"1;1;2026%08d;0\n" % i for i in range(6000))
    server.files[GLOBAL_RADIATION] = b"point_id;point_type_id;Date;gre000h0\n" + rows
    with pytest.raises(MeteoSwissFormatError, match="Too many rows"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 1, 1
        )


async def test_overlong_row_in_a_range(server: FileServer) -> None:
    server.files[GLOBAL_RADIATION] = (
        b"point_id;point_type_id;Date;gre000h0\n1;1;202612051200;" + b"9" * 2000 + b"\n"
    )
    with pytest.raises(MeteoSwissFormatError, match="Overlong"):
        await client_for(server).get_point_rows(
            _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 1, 1
        )


async def test_empty_lines_are_skipped() -> None:
    server = FileServer(ranges=False)
    server.files[GLOBAL_RADIATION] = (
        b"point_id;point_type_id;Date;gre000h0\n\n1;1;202612051200;5\n\n"
        b"1;1;202612051300;6"
    )
    text = await client_for(server).get_point_rows(
        _url(GLOBAL_RADIATION), GLOBAL_RADIATION, 1, 1
    )
    assert parse_point_values(text + "\n\n", GLOBAL_RADIATION, 1, 1) == {
        datetime.datetime(2026, 12, 5, 12, tzinfo=UTC): 5,
        datetime.datetime(2026, 12, 5, 13, tzinfo=UTC): 6,
    }


# Low cloud cover and weather symbol: sorted by point ID as a number


def test_sort_orders() -> None:
    """Radiation files sort by type and ID as text, the others by ID."""
    assert point_key(10, 1) < point_key(9, 1)
    assert point_key(450000, 2) > point_key(774, 1)
    for parameter in ID_SORTED_PARAMETERS:
        assert point_key(9, 1, parameter) < point_key(10, 1, parameter)
        assert point_key(436, 1, parameter) > point_key(435, 3, parameter)
        assert row_key("10;1;202612050600;0.5", parameter) == (10, 1)
    assert row_key("10;1;202612050600;0.5") == (1, "10")


@pytest.mark.parametrize("parameter", sorted(ID_SORTED_PARAMETERS))
def test_recorded_files_are_sorted(parameter: str) -> None:
    lines = forecast_file(parameter).decode().splitlines()[1:]
    keys = [row_key(line, parameter) for line in lines]
    assert keys == sorted(keys)
    # Not in the order of the radiation files.
    assert [row_key(line) for line in lines] != sorted(row_key(line) for line in lines)


def test_low_cloud_cover_values() -> None:
    text = _expected_rows(LOW_CLOUD_COVER, 450000)
    values = parse_point_values(text, LOW_CLOUD_COVER, 450000, 2)
    assert len(values) == 219
    assert all(0 <= (value or 0) <= 1 for value in values.values())
    assert values[datetime.datetime(2026, 12, 5, 12, tzinfo=UTC)] is not None


def test_weather_symbol_values() -> None:
    text = _expected_rows(WEATHER_SYMBOL, 774, 1)
    values = parse_point_values(text, WEATHER_SYMBOL, 774, 1)
    assert len(values) == 217
    assert all(value is not None and value == int(value) for value in values.values())
    assert all(1 <= (value or 0) < 200 for value in values.values())


@pytest.mark.parametrize("parameter", sorted(ID_SORTED_PARAMETERS))
@pytest.mark.parametrize("location", sorted(LOCATIONS))
async def test_id_sorted_point_rows_with_estimate(
    server: FileServer, points: list[Any], location: str, parameter: str
) -> None:
    _, point_id, *_ = LOCATIONS[location]
    text = await client_for(server).get_point_rows(
        _url(parameter), parameter, point_id, 2, points
    )
    assert text == _expected_rows(parameter, point_id)
    assert len(server.file_requests) == 2
    assert sum(len(r.body) for r in server.responses) < 60 * 1024


@pytest.mark.parametrize("parameter", sorted(ID_SORTED_PARAMETERS))
@pytest.mark.parametrize("point", [(1, 1), (49, 1), (774, 1), (254000, 2)])
async def test_id_sorted_point_rows_without_estimate(
    server: FileServer, parameter: str, point: tuple[int, int]
) -> None:
    text = await client_for(server).get_point_rows(_url(parameter), parameter, *point)
    assert text == _expected_rows(parameter, *point)
    assert len(server.file_requests) < 25


@pytest.mark.parametrize("parameter", sorted(ID_SORTED_PARAMETERS))
async def test_id_sorted_first_last_and_unknown_points(
    server: FileServer, points: list[Any], parameter: str
) -> None:
    body = server.files[parameter].splitlines()
    first = [int(x) for x in body[1].decode().split(";", 2)[:2]]
    last = [int(x) for x in body[-1].decode().split(";", 2)[:2]]
    client = client_for(server)
    for point_id, point_type in (first, last):
        for hint in (points, None):
            text = await client.get_point_rows(
                _url(parameter), parameter, point_id, point_type, hint
            )
            assert text == _expected_rows(parameter, point_id, point_type)
    for unknown in ((1000, 2), (999999, 2), (0, 1), (774, 3)):
        text = await client.get_point_rows(_url(parameter), parameter, *unknown, points)
        assert text == f"point_id;point_type_id;Date;{parameter}\n"


@pytest.mark.parametrize("parameter", sorted(ID_SORTED_PARAMETERS))
async def test_id_sorted_file_without_ranges(points: list[Any], parameter: str) -> None:
    server = FileServer(ranges=False)
    text = await client_for(server).get_point_rows(
        _url(parameter), parameter, 450000, 2, points
    )
    assert text == _expected_rows(parameter, 450000)
    assert server.responses[-1].content.bytes_read < len(server.files[parameter])


@pytest.mark.parametrize("parameter", sorted(ID_SORTED_PARAMETERS))
def test_id_sorted_estimate_is_close(points: list[Any], parameter: str) -> None:
    body = forecast_file(parameter)
    header = body.index(b"\n") + 1
    for _, point_id, *_ in LOCATIONS.values():
        actual = body.index(f"\n{point_id};2;".encode()) + 1
        fraction = estimate_position(points, point_id, 2, parameter)
        estimate = header + fraction * (len(body) - header)
        assert abs(estimate - actual) < aio.WINDOW_BEFORE / 2


async def test_local_forecast_with_clouds_and_symbols(
    server: FileServer, points: list[Any]
) -> None:
    parameters = (*RADIATION_PARAMETERS, LOW_CLOUD_COVER, WEATHER_SYMBOL)
    point = next(p for p in points if p["point_id"] == 650000)
    forecast = await client_for(server).get_local_forecast(
        point, parameters, points=points, now=RECORDED_AT
    )
    assert forecast is not None
    assert set(forecast["values"]) == set(parameters)
    for parameter in parameters:
        assert forecast["values"][parameter] == parse_point_values(
            _expected_rows(parameter, 650000), parameter, 650000, 2
        )
