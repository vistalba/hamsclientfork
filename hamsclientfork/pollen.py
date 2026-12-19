"""Pollen measurements of MeteoSwiss (Open Government Data).

MeteoSwiss measures the pollen of seven plants at 16 stations, hour by
hour.  For each station the file ``ogd-pollen_<station>_h_now.csv`` holds
the hours of the current UTC day, some hundred bytes; older hours are in
larger files.  Times are UTC at the end of the hour: the value of 10:00 is
the mean of 09:00 to 10:00.  There is no pollen forecast in the open data.

https://opendatadocs.meteoswiss.ch/c-climate-data/c3-pollen-data

The functions of this module do no I/O.
"""

from __future__ import annotations

import csv
import datetime
import io
from typing import TypedDict

from .client import MeteoSwissFormatError

POLLEN_BASE_URL = "https://data.geo.admin.ch/ch.meteoschweiz.ogd-pollen"
POLLEN_STATIONS_URL = f"{POLLEN_BASE_URL}/ogd-pollen_meta_stations.csv"
# The station list is ISO-8859-1; the measurement files are ASCII.
POLLEN_ENCODING = "iso-8859-1"

# Hourly mean of the pollen concentration in pollen/m³, by plant.
POLLEN_PARAMETERS = {
    "hazel": "kacoryh0",
    "alder": "kaalnuh0",
    "birch": "kabetuh0",
    "ash": "kafraxh0",
    "beech": "kafaguh0",
    "oak": "kaquerh0",
    "grasses": "khpoach0",
}

_STATION_COLUMNS = (
    "station_abbr",
    "station_name",
    "station_canton",
    "station_height_masl",
    "station_coordinates_wgs84_lat",
    "station_coordinates_wgs84_lon",
)


class PollenStation(TypedDict):
    """A station of the pollen network."""

    code: str
    name: str
    canton: str
    altitude: float | None
    latitude: float
    longitude: float


class PollenMeasurement(TypedDict):
    """The latest pollen of a station."""

    station: str
    # UTC, the end of the hour measured.
    time: datetime.datetime
    # Pollen per m³ by plant (see POLLEN_PARAMETERS); None when missing.
    values: dict[str, float | None]


def pollen_url(station: str) -> str:
    """Return the URL of the hours of today of a pollen station."""
    code = station.lower()
    return f"{POLLEN_BASE_URL}/{code}/ogd-pollen_{code}_h_now.csv"


def _rows(text: str, columns: tuple[str, ...], what: str) -> list[dict[str, str]]:
    reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff")), delimiter=";")
    missing = [c for c in columns if c not in (reader.fieldnames or [])]
    if missing:
        raise MeteoSwissFormatError(f"{what} without the columns {missing}")
    return list(reader)


def _number(value: str | None) -> float | None:
    value = (value or "").strip()
    if value in ("", "-"):
        return None
    try:
        return float(value)
    except ValueError:
        raise MeteoSwissFormatError(f"pollen value is not a number: {value!r}")


def parse_pollen_stations(text: str) -> list[PollenStation]:
    """Return the pollen stations of the station list, by code."""
    stations = []
    for row in _rows(text, _STATION_COLUMNS, "pollen station list"):
        try:
            latitude = float(row["station_coordinates_wgs84_lat"])
            longitude = float(row["station_coordinates_wgs84_lon"])
        except ValueError as exc:
            raise MeteoSwissFormatError(
                f"pollen station {row['station_abbr']} without position"
            ) from exc
        stations.append(
            PollenStation(
                code=row["station_abbr"].strip(),
                name=row["station_name"].strip(),
                canton=row["station_canton"].strip(),
                altitude=_number(row["station_height_masl"]),
                latitude=latitude,
                longitude=longitude,
            )
        )
    return sorted(stations, key=lambda s: s["code"])


def parse_pollen(text: str, station: str) -> PollenMeasurement | None:
    """Return the latest hour of a station with a value, None without.

    Early in the UTC day the file may have no hours yet.
    """
    columns = ("station_abbr", "reference_timestamp", *POLLEN_PARAMETERS.values())
    latest: PollenMeasurement | None = None
    for row in _rows(text, columns, "pollen measurements"):
        if row["station_abbr"].strip().upper() != station.upper():
            continue
        try:
            time = datetime.datetime.strptime(
                row["reference_timestamp"].strip(), "%d.%m.%Y %H:%M"
            ).replace(tzinfo=datetime.timezone.utc)
        except ValueError as exc:
            raise MeteoSwissFormatError(
                f"pollen time not understood: {row['reference_timestamp']!r}"
            ) from exc
        values = {
            plant: _number(row[column]) for plant, column in POLLEN_PARAMETERS.items()
        }
        if all(value is None for value in values.values()):
            continue
        if latest is None or time > latest["time"]:
            latest = PollenMeasurement(
                station=station.upper(), time=time, values=values
            )
    return latest
