"""Tests of the pollen measurements (Open Government Data)."""

from __future__ import annotations

import datetime

import pytest

from hamsclientfork import AsyncMeteoSwissClient, MeteoSwissFormatError
from hamsclientfork.pollen import (
    POLLEN_ENCODING,
    POLLEN_PARAMETERS,
    POLLEN_STATIONS_URL,
    parse_pollen,
    parse_pollen_stations,
    pollen_url,
)

from .conftest import fixture_bytes
from .test_aio import FakeResponse, FakeSession, client_for

# Recorded on 2026-12-19 at 11:14 UTC: the station list (15 stations) and the hours of
# the day of Bern (PBE, up to 10:00) and Zürich (PZH, up to 09:00), all 0
# in winter.  The hours 00:00 to 08:00 of 2 October 2026 of Bern, with
# grass pollen, from the file of the recent days.
UTC = datetime.timezone.utc
HEADER = "station_abbr;reference_timestamp;" + ";".join(POLLEN_PARAMETERS.values())


def test_pollen_url() -> None:
    assert pollen_url("PBE") == (
        "https://data.geo.admin.ch/ch.meteoschweiz.ogd-pollen/pbe/"
        "ogd-pollen_pbe_h_now.csv"
    )


def test_pollen_stations() -> None:
    stations = parse_pollen_stations(
        fixture_bytes("pollen_stations.csv").decode(POLLEN_ENCODING)
    )
    assert len(stations) == 15
    by_code = {s["code"]: s for s in stations}
    assert by_code["PBE"] == {
        "code": "PBE",
        "name": "Bern",
        "canton": "BE",
        "altitude": 546.0,
        "latitude": 46.950342,
        "longitude": 7.424661,
    }
    # Names with accents need the encoding of the file.
    assert by_code["PGE"]["name"] == "Genève"
    assert by_code["PMU"]["name"] == "Münsterlingen"
    assert [s["code"] for s in stations] == sorted(by_code)


def test_pollen_stations_in_unknown_format() -> None:
    with pytest.raises(MeteoSwissFormatError, match="station_coordinates_wgs84"):
        parse_pollen_stations("station_abbr;station_name\nPBE;Bern\n")
    with pytest.raises(MeteoSwissFormatError, match="PBE without position"):
        parse_pollen_stations(
            "station_abbr;station_name;station_canton;station_height_masl;"
            "station_coordinates_wgs84_lat;station_coordinates_wgs84_lon\n"
            "PBE;Bern;BE;546.0;;\n"
        )


def test_latest_hour_of_today() -> None:
    measurement = parse_pollen(fixture_bytes("pollen_pbe_h_now.csv").decode(), "PBE")
    assert measurement is not None
    assert measurement["station"] == "PBE"
    assert measurement["time"] == datetime.datetime(2026, 12, 19, 10, tzinfo=UTC)
    assert measurement["values"] == dict.fromkeys(POLLEN_PARAMETERS, 0.0)
    zurich = parse_pollen(fixture_bytes("pollen_pzh_h_now.csv").decode(), "pzh")
    assert zurich is not None
    assert zurich["time"] == datetime.datetime(2026, 12, 19, 9, tzinfo=UTC)


def test_grass_pollen_in_autumn() -> None:
    text = fixture_bytes("pollen_pbe_h_recent_20261002.csv").decode()
    measurement = parse_pollen(text, "PBE")
    assert measurement is not None
    assert measurement["time"] == datetime.datetime(2026, 10, 2, 8, tzinfo=UTC)
    assert measurement["values"]["grasses"] == 3.0
    assert measurement["values"]["birch"] == 0.0


def test_no_hours_yet() -> None:
    """Early in the UTC day the file has only its header."""
    assert parse_pollen(HEADER + "\r\n", "PBE") is None


def test_missing_values_and_other_stations() -> None:
    text = "\r\n".join(
        [
            HEADER,
            "PBE;19.12.2026 08:00;1;2;3;4;5;6;7",
            "PBE;19.12.2026 09:00;;-;;;;;",  # No value at all: skipped.
            "PBE;19.12.2026 07:00;0;0;0;0;0;0;0",  # Out of order.
            "PZH;19.12.2026 10:00;9;9;9;9;9;9;9",
            "PBE;19.12.2026 10:00;;;;;;;12",  # Grasses only.
            "",
        ]
    )
    measurement = parse_pollen(text, "PBE")
    assert measurement is not None
    assert measurement["time"] == datetime.datetime(2026, 12, 19, 10, tzinfo=UTC)
    assert measurement["values"]["grasses"] == 12.0
    assert measurement["values"]["hazel"] is None


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("station_abbr;reference_timestamp\nPBE;19.12.2026 08:00\n", "columns"),
        (HEADER + "\nPBE;2026-12-19T08:00;0;0;0;0;0;0;0\n", "time"),
        (HEADER + "\nPBE;19.12.2026 08:00;x;0;0;0;0;0;0\n", "not a number"),
    ],
)
def test_pollen_in_unknown_format(text: str, message: str) -> None:
    with pytest.raises(MeteoSwissFormatError, match=message):
        parse_pollen(text, "PBE")


async def test_get_pollen() -> None:
    session = FakeSession()
    session.add(
        POLLEN_STATIONS_URL,
        FakeResponse(
            POLLEN_STATIONS_URL, fixture_bytes("pollen_stations.csv"), "text/csv"
        ),
    )
    session.add(
        pollen_url("PBE"),
        FakeResponse(
            pollen_url("PBE"), fixture_bytes("pollen_pbe_h_now.csv"), "text/csv"
        ),
    )
    client = client_for(session)
    stations = await client.get_pollen_stations()
    assert len(stations) == 15
    measurement = await client.get_pollen("PBE")
    assert measurement is not None
    assert measurement["time"].hour == 10
    assert all("timeout" in kwargs for _, kwargs in session.calls)


@pytest.mark.live
async def test_live_pollen() -> None:
    async with AsyncMeteoSwissClient() as client:
        stations = await client.get_pollen_stations()
        assert len(stations) >= 10
        for station in ("PBE", "PZH"):
            measurement = await client.get_pollen(station)
            if measurement is None:
                continue  # Shortly after midnight UTC.
            age = datetime.datetime.now(UTC) - measurement["time"]
            assert datetime.timedelta(0) <= age < datetime.timedelta(hours=6)
