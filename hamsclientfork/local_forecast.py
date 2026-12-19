"""Local forecasts of MeteoSwiss (Open Government Data).

MeteoSwiss publishes a forecast for about 6000 points every hour: weather
stations, postal codes and mountain points.  The files are listed in a
STAC catalogue, one item per UTC day, one asset per run and parameter.
Each file holds one parameter for all points, up to 33 MB, so callers
read only the rows of their point (see
:meth:`hamsclientfork.AsyncMeteoSwissClient.get_point_rows`).

https://opendatadocs.meteoswiss.ch/e-forecast-data/e4-local-forecast-data

The functions of this module do no I/O.
"""

from __future__ import annotations

import bisect
import csv
import datetime
import io
import math
import re
from collections.abc import Iterable, Mapping
from enum import IntEnum
from typing import Any, TypedDict
from urllib.parse import urlsplit

from .client import MeteoSwissFormatError

LOCAL_FORECAST_HOST = "data.geo.admin.ch"
LOCAL_FORECAST_ITEM_URL = (
    "https://data.geo.admin.ch/api/stac/v1/collections/"
    "ch.meteoschweiz.ogd-local-forecasting/items/{day}-ch"
)
LOCAL_FORECAST_POINTS_URL = (
    "https://data.geo.admin.ch/ch.meteoschweiz.ogd-local-forecasting/"
    "ogd-local-forecasting_meta_point.csv"
)

# Hourly means in W/m² of the hour that ends at the time of the row.
GLOBAL_RADIATION = "gre000h0"
DIFFUSE_RADIATION = "ods000h0"
# Minutes of sunshine in the hour that ends at the time of the row.
SUNSHINE_DURATION = "sre000h0"
RADIATION_PARAMETERS = (GLOBAL_RADIATION, DIFFUSE_RADIATION, SUNSHINE_DURATION)
# Share of the sky (0 to 1) covered by low clouds, such as fog and low
# stratus, at the time of the row.
LOW_CLOUD_COVER = "nprolohs"
# MeteoSwiss weather symbol of the three hours before the time of the row
# (the codes of the app; 1xx at night).
WEATHER_SYMBOL = "jww003i0"
# Files of these parameters are sorted by point type, then point ID as
# text, then time.
TYPE_SORTED_PARAMETERS = frozenset(RADIATION_PARAMETERS)
# Files of these parameters are sorted by point ID as a number, then point
# type, then time.
ID_SORTED_PARAMETERS = frozenset({LOW_CLOUD_COVER, WEATHER_SYMBOL})
# The rows of one point of these parameters can be read without
# downloading the whole file.  Others, such as the temperature (tre200h0),
# are sorted by time first.
POINT_SORTED_PARAMETERS = TYPE_SORTED_PARAMETERS | ID_SORTED_PARAMETERS

_ASSET_RE = re.compile(r"\.(\d{12})\.([a-z0-9]{8})\.csv$")
_POINT_COLUMNS = (
    "point_id",
    "point_type_id",
    "station_abbr",
    "postal_code",
    "point_name",
    "point_height_masl",
    "point_coordinates_wgs84_lat",
    "point_coordinates_wgs84_lon",
)
# Bytes of a row besides the point ID and type and the value: date, three
# semicolons and newline.  With the average length of a value, used to
# estimate where a point starts.
_ROW_OVERHEAD = 12 + 3 + 1
_VALUE_LENGTH = {LOW_CLOUD_COVER: 4.0, WEATHER_SYMBOL: 2.4}
_DEFAULT_VALUE_LENGTH = 1.5


class PointType(IntEnum):
    """Kind of a forecast point."""

    STATION = 1
    POSTAL_CODE = 2
    MOUNTAIN = 3


class ForecastPoint(TypedDict):
    """A point of the local forecasts."""

    point_id: int
    point_type: int
    station: str | None  # Abbreviation of a station, e.g. "GRE".
    postcode: int | None
    name: str
    elevation: float | None  # Metres above sea level.
    latitude: float
    longitude: float


class ForecastAsset(TypedDict):
    """The file of one parameter of a forecast run."""

    parameter: str
    url: str
    # Multihash of the content; equal for files with the same data.
    checksum: str | None


class ForecastRun(TypedDict):
    """The files of a forecast run, by parameter."""

    time: datetime.datetime
    assets: dict[str, ForecastAsset]


def _float_or_none(value: str) -> float | None:
    value = value.strip()
    return float(value) if value and value != "-" else None


def parse_forecast_points(text: str) -> list[ForecastPoint]:
    """Return the points of ogd-local-forecasting_meta_point.csv."""
    reader = csv.DictReader(io.StringIO(text), delimiter=";")
    missing = [c for c in _POINT_COLUMNS if c not in (reader.fieldnames or ())]
    if missing:
        raise MeteoSwissFormatError(
            f"Unexpected format of the forecast points: no column {missing}"
        )
    points: list[ForecastPoint] = []
    for row in reader:
        try:
            postcode = row["postal_code"].strip()
            latitude = _float_or_none(row["point_coordinates_wgs84_lat"])
            longitude = _float_or_none(row["point_coordinates_wgs84_lon"])
            if latitude is None or longitude is None:
                raise ValueError("no coordinates")
            points.append(
                ForecastPoint(
                    point_id=int(row["point_id"]),
                    point_type=int(row["point_type_id"]),
                    station=row["station_abbr"].strip() or None,
                    postcode=int(postcode) if postcode else None,
                    name=row["point_name"].strip(),
                    elevation=_float_or_none(row["point_height_masl"]),
                    latitude=latitude,
                    longitude=longitude,
                )
            )
        except (AttributeError, TypeError, ValueError) as exc:
            raise MeteoSwissFormatError(
                f"Unexpected format of the forecast points: {exc!r} in {row!r}"
            ) from exc
    return points


def point_for_postcode(
    points: Iterable[ForecastPoint], postcode: int | str
) -> ForecastPoint | None:
    """Return the point of a postal code: the one with the lowest ID."""
    matching = [
        point
        for point in points
        if point["point_type"] == PointType.POSTAL_CODE
        and point["postcode"] == int(postcode)
    ]
    return min(matching, key=lambda p: p["point_id"]) if matching else None


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Return the great-circle distance between two positions."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    a = (
        math.sin((phi2 - phi1) / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371.0088 * math.asin(min(1.0, math.sqrt(a)))


def points_by_distance(
    points: Iterable[ForecastPoint],
    latitude: float,
    longitude: float,
    point_type: PointType | None = None,
) -> list[tuple[float, ForecastPoint]]:
    """Return (distance in km, point) pairs, the closest first."""
    return sorted(
        (
            (
                distance_km(latitude, longitude, p["latitude"], p["longitude"]),
                p,
            )
            for p in points
            if point_type is None or p["point_type"] == point_type
        ),
        key=lambda pair: (pair[0], pair[1]["point_type"], pair[1]["point_id"]),
    )


def item_url(day: datetime.date) -> str:
    """Return the URL of the STAC item with the runs of a UTC day."""
    return LOCAL_FORECAST_ITEM_URL.format(day=day.strftime("%Y%m%d"))


def check_url(url: str) -> str:
    """Return url if it is an HTTPS URL of the MeteoSwiss data service."""
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.hostname != LOCAL_FORECAST_HOST:
        raise MeteoSwissFormatError(f"Unexpected URL of a forecast file: {url!r}")
    return url


def parse_forecast_runs(item: Mapping[str, Any]) -> list[ForecastRun]:
    """Return the runs of a STAC item, the oldest first."""
    try:
        assets = item["assets"]
        runs: dict[datetime.datetime, ForecastRun] = {}
        for name, asset in assets.items():
            match = _ASSET_RE.search(name)
            if match is None:
                continue
            time = datetime.datetime.strptime(match.group(1), "%Y%m%d%H%M").replace(
                tzinfo=datetime.timezone.utc
            )
            parameter = match.group(2)
            checksum = asset.get("file:checksum")
            run = runs.setdefault(time, ForecastRun(time=time, assets={}))
            run["assets"][parameter] = ForecastAsset(
                parameter=parameter,
                url=check_url(str(asset["href"])),
                checksum=str(checksum) if checksum else None,
            )
    except MeteoSwissFormatError:
        raise
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise MeteoSwissFormatError(
            f"Unexpected format of the forecast runs: {exc!r}"
        ) from exc
    return [runs[time] for time in sorted(runs)]


def latest_complete_run(
    runs: Iterable[ForecastRun], parameters: Iterable[str]
) -> ForecastRun | None:
    """Return the latest run that has a file for each of the parameters."""
    wanted = set(parameters)
    complete = [run for run in runs if wanted <= set(run["assets"])]
    return max(complete, key=lambda run: run["time"]) if complete else None


def point_key(
    point_id: int | str, point_type: int | str, parameter: str = GLOBAL_RADIATION
) -> tuple[int, int | str]:
    """Return the key by which the file of a parameter is sorted."""
    if parameter in ID_SORTED_PARAMETERS:
        return int(point_id), int(point_type)
    return int(point_type), str(point_id)


def estimate_position(
    points: Iterable[ForecastPoint],
    point_id: int,
    point_type: int,
    parameter: str = GLOBAL_RADIATION,
) -> float:
    """Return where the rows of a point start, as a fraction of the file.

    Every point has the same number of rows, whose length depends on the
    length of the point's ID and type.
    """
    pairs = {(p["point_id"], p["point_type"]) for p in points}
    pairs.add((point_id, point_type))
    keyed = sorted((point_key(i, t, parameter), i, t) for i, t in pairs)
    keys = [key for key, _, _ in keyed]
    overhead = _ROW_OVERHEAD + _VALUE_LENGTH.get(parameter, _DEFAULT_VALUE_LENGTH)
    weights = [len(str(i)) + len(str(t)) + overhead for _, i, t in keyed]
    index = bisect.bisect_left(keys, point_key(point_id, point_type, parameter))
    return sum(weights[:index]) / sum(weights)


def row_key(line: str, parameter: str = GLOBAL_RADIATION) -> tuple[int, int | str]:
    """Return the point key of a row of the file of a parameter."""
    parts = line.split(";", 2)
    if len(parts) < 3 or not parts[0].isdigit() or not parts[1].isdigit():
        raise MeteoSwissFormatError(f"Unexpected row in a forecast file: {line!r}")
    return point_key(parts[0], parts[1], parameter)


def expected_header(parameter: str) -> str:
    """Return the first line of the file of a parameter."""
    return f"point_id;point_type_id;Date;{parameter}"


def parse_point_values(
    text: str, parameter: str, point_id: int, point_type: int
) -> dict[datetime.datetime, float | None]:
    """Return the values of a point in a forecast file, by time (UTC).

    A value at a time is the mean or sum of the hour that ends then.
    Missing values are None.  Rows of other points are ignored.
    """
    lines = text.splitlines()
    if not lines or lines[0].strip() != expected_header(parameter):
        raise MeteoSwissFormatError(
            f"Unexpected header of the {parameter} forecast: "
            f"{lines[0] if lines else ''!r}"
        )
    key = point_key(point_id, point_type, parameter)
    values: dict[datetime.datetime, float | None] = {}
    for line in lines[1:]:
        if not line.strip():
            continue
        if row_key(line, parameter) != key:
            continue
        try:
            _, _, date, value = line.split(";")
            time = datetime.datetime.strptime(date, "%Y%m%d%H%M").replace(
                tzinfo=datetime.timezone.utc
            )
            values[time] = _float_or_none(value)
        except ValueError as exc:
            raise MeteoSwissFormatError(
                f"Unexpected row in the {parameter} forecast: {line!r}"
            ) from exc
    return values
