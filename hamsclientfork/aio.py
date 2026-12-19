"""Asyncio client for the MeteoSwiss services.

Unlike :class:`hamsclientfork.meteoSwissClient`, this client does not block:
it uses :mod:`aiohttp` and accepts the caller's ``aiohttp.ClientSession``, as
Home Assistant requires of the libraries of its integrations.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import re
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import Any, TypedDict, cast
from xml.etree import ElementTree

import aiohttp

from .client import (
    CURRENT_CONDITION_URL,
    CURRENT_PRECIPITATION_URL,
    NOMINATIM_USER_AGENT,
    REQUEST_TIMEOUT,
    STATION_URL,
    ClientResult,
    ClientResult_from_meteoswiss_data,
    CurrentCondition,
    CurrentCondition_from_meteoswiss_data,
    Forecast,
    Forecast_from_meteoswiss_data,
    HourlyCondition,
    HourlyConditions_from_plz_detail,
    MeteoSwissFormatError,
    Station,
    StationType,
    WarningDetail,
    WarningDetails_from_plz_detail,
    closest_station,
    filter_stations,
    forecast_from_xml,
    forecast_url,
    merge_current_conditions,
    nominatim_url,
    parse_csv,
    parse_stations,
    plz_detail_url,
)
from .local_forecast import (
    LOCAL_FORECAST_POINTS_URL,
    POINT_SORTED_PARAMETERS,
    RADIATION_PARAMETERS,
    ForecastPoint,
    ForecastRun,
    check_url,
    estimate_position,
    expected_header,
    item_url,
    latest_complete_run,
    parse_forecast_points,
    parse_forecast_runs,
    parse_point_values,
    point_key,
    row_key,
)
from .pollen import (
    POLLEN_ENCODING,
    POLLEN_STATIONS_URL,
    PollenMeasurement,
    PollenStation,
    parse_pollen,
    parse_pollen_stations,
    pollen_url,
)

_LOGGER = logging.getLogger(__name__)

CSV_ENCODING = "iso-8859-1"

# Reading local forecast files in parts (see get_point_rows).  The window
# around the estimated start of a point holds its rows (about 6 KB) with a
# margin for the error of the estimate (below 10 KB in recorded files).
RANGE_CHUNK = 4 * 1024
WINDOW_BEFORE = 20 * 1024
WINDOW_AFTER = 28 * 1024
BLOCK_READ = 16 * 1024
MAX_BLOCK = 64 * 1024
MAX_BISECTIONS = 40
MAX_LINE = 1024
# A STAC item lists up to 24 runs of 32 parameters, about 300 KB.
MAX_ITEM_SIZE = 5 * 1024 * 1024
# Reading a whole forecast file (up to 33 MB) when ranges are not served.
STREAM_TIMEOUT = 300
_CONTENT_RANGE_RE = re.compile(r"bytes (\d+)-(\d+)/(\d+)$")


class LocalForecast(TypedDict):
    """The values of a point in a local forecast run, by parameter."""

    run: datetime.datetime
    point: ForecastPoint
    # Values by the UTC time at the end of their hour; missing ones None.
    values: dict[str, dict[datetime.datetime, float | None]]


async def _read_limited(
    response: aiohttp.ClientResponse, limit: int, what: str
) -> bytes:
    """Return the body of a response, refusing more than limit bytes."""
    length = response.content_length
    if length is not None and length > limit:
        raise MeteoSwissFormatError(f"The {what} is too large: {length} bytes")
    data = bytearray()
    async for chunk in response.content.iter_chunked(64 * 1024):
        data += chunk
        if len(data) > limit:
            raise MeteoSwissFormatError(f"The {what} is larger than {limit} bytes")
    return bytes(data)


class _Search:
    """Find the rows of a point in a forecast file sorted by point."""

    def __init__(
        self,
        client: AsyncMeteoSwissClient,
        url: str,
        parameter: str,
        key: tuple[int, int | str],
        body: int,
        size: int,
    ) -> None:
        self._client = client
        self._url = url
        self._parameter = parameter
        self._key = key
        self.body = body  # Offset of the first row.
        self.size = size

    async def _lines(self, start: int, end: int) -> tuple[list[tuple[int, str]], int]:
        """Return the complete rows between two offsets, with their offsets.

        Also return the offset after the last complete row.
        """
        end = min(end, self.size - 1)
        # One byte more before start tells whether a row starts at start.
        fetch_start = start - 1 if start > self.body else start
        got = await self._client._get_range(self._url, fetch_start, end)
        if got is None:
            raise MeteoSwissFormatError("The server stopped serving ranges")
        data, size = got
        if size != self.size:
            raise MeteoSwissFormatError("The forecast file changed while reading")
        position = fetch_start
        if fetch_start != start:
            cut = data.find(b"\n")
            if cut < 0:
                return [], start
            position += cut + 1
            data = data[cut + 1 :]
        lines: list[tuple[int, str]] = []
        for raw in data.splitlines(keepends=True):
            complete = raw.endswith(b"\n") or position + len(raw) == self.size
            if not complete:
                break
            if len(raw) > MAX_LINE:
                raise MeteoSwissFormatError(f"Overlong row in {self._url}")
            if raw.strip():
                lines.append((position, raw.decode(CSV_ENCODING)))
            position += len(raw)
        return lines, position

    async def find(self, guess: int | None) -> list[str]:
        """Return the rows of the point, none if the file has no such point."""
        low, high = self.body, self.size
        if guess is not None:
            start = max(self.body, guess - WINDOW_BEFORE)
            lines, _ = await self._lines(start, guess + WINDOW_AFTER)
            keys = [row_key(line, self._parameter) for _, line in lines]
            if self._key in keys:
                first = keys.index(self._key)
                last = len(keys) - 1 - keys[::-1].index(self._key)
                starts_before = first > 0 or lines[0][0] == self.body
                ends_after = last < len(keys) - 1 or (
                    lines[-1][0] + len(lines[-1][1].encode(CSV_ENCODING)) == self.size
                )
                if starts_before and ends_after:
                    return [line for _, line in lines[first : last + 1]]
                if first > 0:
                    low = lines[first - 1][0]
                high = lines[first][0]
            elif keys and keys[0] < self._key < keys[-1]:
                return []  # The point would be in the window.
            elif keys and keys[-1] < self._key:
                low = lines[-1][0]
            elif keys:
                high = lines[0][0]
        for _ in range(MAX_BISECTIONS):
            if high - low <= RANGE_CHUNK:
                break
            middle = (low + high) // 2
            lines, _ = await self._lines(middle, middle + RANGE_CHUNK - 1)
            if not lines:
                raise MeteoSwissFormatError(f"No complete row in {self._url}")
            offset, line = lines[0]
            if row_key(line, self._parameter) < self._key:
                low = offset
            else:
                high = offset
        return await self._collect(low)

    async def _collect(self, start: int) -> list[str]:
        """Return the rows of the point from a row start on."""
        rows: list[str] = []
        position = start
        while position < self.size:
            if position - start > MAX_BLOCK:
                raise MeteoSwissFormatError(f"Too many rows of a point in {self._url}")
            lines, position = await self._lines(position, position + BLOCK_READ - 1)
            if not lines:
                raise MeteoSwissFormatError(f"No complete row in {self._url}")
            for _, line in lines:
                key = row_key(line, self._parameter)
                if key == self._key:
                    rows.append(line)
                elif key > self._key:
                    return rows
        return rows


@contextmanager
def _expect_format(what: str) -> Iterator[None]:
    """Turn the errors of unexpected data into MeteoSwissFormatError."""
    try:
        yield
    except MeteoSwissFormatError:
        raise
    except (
        KeyError,
        IndexError,
        TypeError,
        ValueError,
        AttributeError,
        ElementTree.ParseError,
    ) as exc:
        raise MeteoSwissFormatError(
            f"Unexpected format of the {what}: {exc!r}"
        ) from exc


def parse_forecast(data: dict[str, Any]) -> Forecast | None:
    """Return the forecast of get_forecast(), or None for unknown postal codes."""
    with _expect_format("forecast"):
        if not data.get("plz"):
            return None
        return Forecast_from_meteoswiss_data(data)


def parse_hourly_conditions(data: dict[str, Any]) -> list[HourlyCondition]:
    """Return the three-hour weather symbols of get_plz_detail()."""
    with _expect_format("detailed forecast"):
        return HourlyConditions_from_plz_detail(data)


def parse_warnings(data: dict[str, Any]) -> list[WarningDetail]:
    """Return the warnings, with time and text, of get_plz_detail()."""
    with _expect_format("warnings"):
        return WarningDetails_from_plz_detail(data)


def parse_conditions(
    weather_rows: list[dict[str, str]],
    rain_rows: list[dict[str, str]],
    stations: Iterable[str],
) -> tuple[list[CurrentCondition], dict[str, CurrentCondition]]:
    """Return the measurements of the stations from get_measurement_rows().

    The list holds every row of the stations, the dict the first row of each
    station that reported data, as in ClientResult.
    """
    with _expect_format("measurements"):
        rows, by_station = merge_current_conditions(weather_rows, rain_rows, stations)
        return (
            [CurrentCondition_from_meteoswiss_data(row) for row in rows],
            {
                station: CurrentCondition_from_meteoswiss_data(row)
                for station, row in by_station.items()
            },
        )


class AsyncMeteoSwissClient:
    """Fetch forecasts, measurements and station data without blocking.

    Pass the ``session`` of the application.  Without one, the client
    creates its own session; call :meth:`close` (or use the client as an
    async context manager) to release it.
    """

    def __init__(
        self,
        session: aiohttp.ClientSession | None = None,
        *,
        request_timeout: float = REQUEST_TIMEOUT,
    ) -> None:
        self._session = session
        self._owns_session = session is None
        self._timeout = aiohttp.ClientTimeout(total=request_timeout)
        self._stations: dict[str, Station] | None = None
        self._warned_no_ranges = False

    async def __aenter__(self) -> AsyncMeteoSwissClient:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the session if this client created it."""
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    @property
    def session(self) -> aiohttp.ClientSession:
        if self._session is None:
            self._session = aiohttp.ClientSession()
        return self._session

    async def _get_text(self, url: str, encoding: str | None = None) -> str:
        async with self.session.get(url, timeout=self._timeout) as response:
            response.raise_for_status()
            return await response.text(encoding=encoding)

    async def _get_json_or_xml(
        self, url: str, what: str, language: str | None = None
    ) -> dict[str, Any]:
        headers = {"Accept": "application/json"}
        if language:
            headers["Accept-Language"] = language
        _LOGGER.debug("Fetching %s from %s", what, url)
        async with self.session.get(
            url, headers=headers, timeout=self._timeout
        ) as response:
            response.raise_for_status()
            content_type = response.headers.get("Content-Type", "")
            with _expect_format(what):
                if "json" in content_type:
                    return cast(dict[str, Any], await response.json(content_type=None))
                # Some requests get XML whatever they ask for.
                _LOGGER.debug("API answered with %s, reading XML", content_type)
                return forecast_from_xml(await response.text())

    async def get_forecast(self, postcode: int | str) -> dict[str, Any]:
        """Return the raw forecast for a postal code."""
        return await self._get_json_or_xml(forecast_url(postcode), "forecast")

    async def get_plz_detail(
        self, postcode: int | str, language: str | None = None
    ) -> dict[str, Any]:
        """Return the raw detailed forecast for a postal code.

        Turn it into three-hour weather symbols with parse_hourly_conditions()
        and into warnings with parse_warnings().  language (de, fr, it or
        en, the default) is the language of the texts of the warnings.
        """
        return await self._get_json_or_xml(
            plz_detail_url(postcode), "detailed forecast", language
        )

    async def get_current_conditions(
        self, stations: Iterable[str]
    ) -> tuple[list[dict[str, str]], dict[str, dict[str, str]]]:
        """Return the latest measurements of the given stations.

        See :func:`hamsclientfork.client.merge_current_conditions`.
        """
        weather, rain = await self.get_measurement_rows()
        with _expect_format("measurements"):
            return merge_current_conditions(weather, rain, stations)

    async def get_measurement_rows(
        self,
    ) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
        """Return the rows of all stations: weather and precipitation network.

        The same for every station, so callers can share them; turn them
        into measurements with :func:`parse_conditions`.
        """
        weather, rain = await asyncio.gather(
            self._get_text(CURRENT_CONDITION_URL, CSV_ENCODING),
            self._get_text(CURRENT_PRECIPITATION_URL, CSV_ENCODING),
        )
        return parse_csv(weather), parse_csv(rain)

    async def get_data(
        self, postcode: int | str, *stations: str, name: str = ""
    ) -> ClientResult:
        """Return forecast and measurements, like meteoSwissClient.get_typed_data."""
        forecast, (condition, by_station) = await asyncio.gather(
            self.get_forecast(postcode),
            self.get_current_conditions(stations),
        )
        with _expect_format("forecast or measurements"):
            return ClientResult_from_meteoswiss_data(
                {
                    "name": name,
                    "forecast": forecast,
                    "condition": condition,
                    "condition_by_station": by_station,
                }
            )

    async def get_all_stations(
        self, station_type: StationType | None = None
    ) -> dict[str, Station]:
        """Return the automatic stations, optionally only those of one type."""
        if self._stations is None:
            text = await self._get_text(STATION_URL, CSV_ENCODING)
            with _expect_format("station list"):
                self._stations = parse_stations(parse_csv(text))
        return filter_stations(self._stations, station_type)

    async def get_closest_station(
        self, lat: float, lon: float, station_type: StationType | None = None
    ) -> str | None:
        """Return the code of the station closest to a position."""
        return closest_station(await self.get_all_stations(station_type), lat, lon)

    async def get_station_name(self, code: str) -> str | None:
        """Return the name of a station, or None if it does not exist."""
        station = (await self.get_all_stations()).get(code)
        return station["name"] if station else None

    async def get_pollen_stations(self) -> list[PollenStation]:
        """Return the stations of the pollen network; they change rarely."""
        text = await self._get_text(POLLEN_STATIONS_URL, POLLEN_ENCODING)
        return parse_pollen_stations(text)

    async def get_pollen_rows(self, station: str) -> str:
        """Return the file of the hours of today of a pollen station.

        Read it with parse_pollen(); some hundred bytes.
        """
        return await self._get_text(pollen_url(station), POLLEN_ENCODING)

    async def get_pollen(self, station: str) -> PollenMeasurement | None:
        """Return the latest pollen of a station, None before the first hour."""
        return parse_pollen(await self.get_pollen_rows(station), station)

    async def get_forecast_points(self) -> list[ForecastPoint]:
        """Return the points of the local forecasts.

        The list changes rarely; callers should keep it for a day.
        """
        text = await self._get_text(LOCAL_FORECAST_POINTS_URL, CSV_ENCODING)
        return parse_forecast_points(text)

    async def get_forecast_runs(self, day: datetime.date) -> list[ForecastRun]:
        """Return the local forecast runs of a UTC day, the oldest first.

        A day without runs yet gives an empty list.
        """
        url = item_url(day)
        _LOGGER.debug("Fetching forecast runs from %s", url)
        async with self.session.get(url, timeout=self._timeout) as response:
            if response.status == 404:
                return []
            response.raise_for_status()
            body = await _read_limited(response, MAX_ITEM_SIZE, "forecast runs")
        with _expect_format("forecast runs"):
            item = json.loads(body)
        return parse_forecast_runs(item)

    async def get_latest_run(
        self,
        parameters: Iterable[str] = RADIATION_PARAMETERS,
        now: datetime.datetime | None = None,
    ) -> ForecastRun | None:
        """Return the latest run with all parameters, of today or yesterday."""
        today = (now or datetime.datetime.now(datetime.timezone.utc)).astimezone(
            datetime.timezone.utc
        )
        parameters = tuple(parameters)
        for day in (today.date(), today.date() - datetime.timedelta(days=1)):
            run = latest_complete_run(await self.get_forecast_runs(day), parameters)
            if run is not None:
                return run
        return None

    async def get_point_rows(
        self,
        url: str,
        parameter: str,
        point_id: int,
        point_type: int,
        points: Iterable[ForecastPoint] | None = None,
    ) -> str:
        """Return the header and the rows of one point of a forecast file.

        Reads parts of the file (HTTP range requests): a window around where
        the point is expected, estimated from ``points``, the list of all
        points; else a binary search.  A server that ignores ranges is read
        line by line, keeping only the point's rows.  An unknown point gives
        the header only.  Parse the result with
        :func:`hamsclientfork.local_forecast.parse_point_values`.
        """
        if parameter not in POINT_SORTED_PARAMETERS:
            raise ValueError(f"{parameter} files are not sorted by point")
        check_url(url)
        key = point_key(point_id, point_type, parameter)
        first = await self._get_range(url, 0, RANGE_CHUNK - 1)
        if first is None:
            return await self._stream_point_rows(url, parameter, key)
        data, size = first
        newline = data.find(b"\n")
        if newline < 0:
            raise MeteoSwissFormatError(f"No header in the {parameter} forecast")
        header = data[:newline].decode(CSV_ENCODING).rstrip("\r")
        if header != expected_header(parameter):
            raise MeteoSwissFormatError(
                f"Unexpected header of the {parameter} forecast: {header!r}"
            )
        search = _Search(self, url, parameter, key, newline + 1, size)
        start = None
        if points is not None:
            fraction = estimate_position(points, point_id, point_type, parameter)
            start = search.body + int(fraction * (size - search.body))
        rows = await search.find(start)
        return header + "\n" + "".join(rows)

    async def get_local_forecast(
        self,
        point: ForecastPoint,
        parameters: Iterable[str] = RADIATION_PARAMETERS,
        points: Iterable[ForecastPoint] | None = None,
        now: datetime.datetime | None = None,
    ) -> LocalForecast | None:
        """Return the latest local forecast of a point, None if there is none.

        Values are by the UTC time at the end of their hour.
        """
        parameters = tuple(parameters)
        run = await self.get_latest_run(parameters, now)
        if run is None:
            return None
        point_list = list(points) if points is not None else None
        values: dict[str, dict[datetime.datetime, float | None]] = {}
        for parameter in parameters:
            text = await self.get_point_rows(
                run["assets"][parameter]["url"],
                parameter,
                point["point_id"],
                point["point_type"],
                point_list,
            )
            values[parameter] = parse_point_values(
                text, parameter, point["point_id"], point["point_type"]
            )
        return LocalForecast(run=run["time"], point=point, values=values)

    async def _get_range(
        self, url: str, start: int, end: int
    ) -> tuple[bytes, int] | None:
        """Return bytes start to end (inclusive) and the size of the file.

        None if the server ignores the range and would send the whole file.
        """
        headers = {"Range": f"bytes={start}-{end}"}
        async with self.session.get(
            url, headers=headers, timeout=self._timeout
        ) as response:
            if response.status == 416:
                raise MeteoSwissFormatError(f"Range {start}-{end} beyond {url}")
            response.raise_for_status()
            if response.status != 206:
                if not self._warned_no_ranges:
                    _LOGGER.warning(
                        "The server ignores range requests; reading whole "
                        "forecast files instead"
                    )
                    self._warned_no_ranges = True
                return None
            match = _CONTENT_RANGE_RE.match(response.headers.get("Content-Range", ""))
            if match is None or int(match.group(1)) != start:
                raise MeteoSwissFormatError(
                    "Unexpected Content-Range of a forecast file: "
                    f"{response.headers.get('Content-Range')!r}"
                )
            data = await _read_limited(
                response, end - start + 1, "part of a forecast file"
            )
            return data, int(match.group(3))

    async def _stream_point_rows(
        self, url: str, parameter: str, key: tuple[int, int | str]
    ) -> str:
        """Read a whole file line by line and return its header and point rows."""
        timeout = aiohttp.ClientTimeout(
            total=STREAM_TIMEOUT, sock_read=self._timeout.total
        )
        rows: list[str] = []
        async with self.session.get(url, timeout=timeout) as response:
            response.raise_for_status()
            header = (await response.content.readline()).decode(CSV_ENCODING)
            if header.rstrip("\r\n") != expected_header(parameter):
                raise MeteoSwissFormatError(
                    f"Unexpected header of the {parameter} forecast: {header!r}"
                )
            while line_bytes := await response.content.readline():
                if len(line_bytes) > MAX_LINE:
                    raise MeteoSwissFormatError(f"Overlong row in {url}")
                line = line_bytes.decode(CSV_ENCODING)
                if not line.strip():
                    continue
                if row_key(line, parameter) == key:
                    rows.append(line if line.endswith("\n") else line + "\n")
                elif rows:
                    break  # The file is sorted: the point's rows are over.
        return header.rstrip("\r\n") + "\n" + "".join(rows)

    async def get_geo_data(
        self, lat: float, lon: float, user_agent: str | None = None
    ) -> dict[str, Any]:
        """Reverse geocode a position with OpenStreetMap Nominatim."""
        headers = {"User-Agent": user_agent or NOMINATIM_USER_AGENT}
        async with self.session.get(
            nominatim_url(lat, lon), headers=headers, timeout=self._timeout
        ) as response:
            response.raise_for_status()
            with _expect_format("address"):
                return cast(dict[str, Any], await response.json(content_type=None))
