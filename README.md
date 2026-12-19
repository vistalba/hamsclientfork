# hamsclientfork

Python client for the public data of MeteoSwiss, the Swiss federal office
of meteorology: forecasts and warnings by postal code, the latest
measurements of the automatic weather and precipitation stations, the
station list, the local forecasts (radiation, low clouds, weather
symbols) and the pollen measurements.  It powers the
[MeteoSwiss integration for Home Assistant](https://github.com/vistalba/homeassistant-meteoswiss).

This is a fork of https://github.com/Rudd-O/hamsclientfork, itself a
fork of https://github.com/websylv/hamsclient, whose author stopped
maintaining it.  Rudd-O releases it on PyPI as `hamsclientfork` up to
0.2.20.  Releases of other repositories, such as this fork, are not
uploaded to PyPI; install them from the archive of their tag:

```bash
pip install https://github.com/vistalba/hamsclientfork/archive/refs/tags/v0.4.0.zip
```

## Installation

```bash
pip install hamsclientfork
```

Python 3.10 or newer.

## Usage

`AsyncMeteoSwissClient` uses asyncio and aiohttp.  Pass your own
`aiohttp.ClientSession`, or let the client create one and close it:

```python
import asyncio

from hamsclientfork import AsyncMeteoSwissClient, StationType


async def main() -> None:
    async with AsyncMeteoSwissClient() as client:
        # Forecast for a postal code and measurements of stations.
        data = await client.get_data(4500, "GRE", "WHF", name="Solothurn")
        print(data["forecast"]["regionForecast"][0])
        print(data["condition_by_station"]["GRE"]["tre200s0"])  # °C

        # Stations, and the one closest to a position.
        code = await client.get_closest_station(47.21, 7.53, StationType.WEATHER)
        print(code, await client.get_station_name(code))


asyncio.run(main())
```

To share downloads between callers, fetch the parts separately:
`get_forecast()` with `parse_forecast()`, and `get_measurement_rows()`,
the same for all stations, with `parse_conditions()`.

The detailed forecast, `get_plz_detail(postcode, language=None)`, gives
the weather symbol of every three hours (`parse_hourly_conditions()`)
and the warnings with their time, text and links (`parse_warnings()`);
`language` (`de`, `fr`, `it`, or `en` by default) is the language of
the texts.  The forecast itself lists only type and level of each
warning (`warningsOverview`).

The measurement columns (`tre200s0`, `rre150z0`, …) are described by
MeteoSwiss at
https://data.geo.admin.ch/ch.meteoschweiz.messwerte-aktuell/info/VQHA80_en.txt.

### Local forecasts (radiation)

MeteoSwiss publishes a forecast for about 6000 points every hour, nine
days ahead, as Open Government Data: weather stations, postal codes and
mountain points.  The client reads the global and diffuse radiation
(W/m², mean of the hour) and the sunshine duration (minutes in the hour):

```python
from hamsclientfork import AsyncMeteoSwissClient
from hamsclientfork.local_forecast import GLOBAL_RADIATION, point_for_postcode


async def radiation() -> None:
    async with AsyncMeteoSwissClient() as client:
        points = await client.get_forecast_points()  # keep it for a day
        point = point_for_postcode(points, 4500)
        forecast = await client.get_local_forecast(point, points=points)
        for end_of_hour, watts in forecast["values"][GLOBAL_RADIATION].items():
            print(end_of_hour, watts)
```

- Times are UTC.  A value belongs to the hour that **ends** at its time:
  the value at 12:00 UTC is the mean from 11:00 to 12:00 UTC.
- A forecast file holds one parameter for all points and is up to 33 MB.
  `get_point_rows()` reads only the rows of one point with HTTP range
  requests: with the list of points, a window around the estimated
  position (two requests of about 50 KB); without it, a binary search
  (about 15 small requests).  If the server ignores ranges, the file is
  read line by line and only the point's rows are kept.
- Only files sorted by point can be read this way
  (`POINT_SORTED_PARAMETERS`): the radiation parameters of
  `RADIATION_PARAMETERS`, the low cloud cover (`LOW_CLOUD_COVER`, 0 to 1,
  where fog and low stratus show) and the weather symbol of the three
  hours before (`WEATHER_SYMBOL`, the codes of the app).  Pass them in
  `parameters` of `get_local_forecast()`.  The temperature file, for
  example, is sorted by time.
- MeteoSwiss often publishes the same data in consecutive runs; the
  `checksum` of a `ForecastAsset` tells whether a file changed.
- `get_local_forecast()` returns `None` when neither today nor yesterday
  (UTC) has a run with all parameters; an unknown point has no values.

### Pollen

MeteoSwiss measures the pollen of seven plants at 15 stations, hour by
hour (Open Government Data, `hamsclientfork.pollen`).  There is no pollen
forecast in the open data.

```python
from hamsclientfork import AsyncMeteoSwissClient


async def pollen() -> None:
    async with AsyncMeteoSwissClient() as client:
        stations = await client.get_pollen_stations()  # keep it for a day
        measurement = await client.get_pollen("PBE")
        if measurement is not None:
            print(measurement["time"], measurement["values"]["grasses"])
```

- `values` holds pollen/m³ by plant (`POLLEN_PARAMETERS`: hazel, alder,
  birch, ash, beech, oak, grasses); a missing value is `None`.
- `time` is UTC at the **end** of the hour measured.  The file holds
  the hours of the current UTC day (a few hundred bytes); early in the
  day it may have none, and `get_pollen()` returns `None`.
- `parse_pollen_stations()` and `parse_pollen()` parse text fetched
  elsewhere; the station list is ISO-8859-1 (`POLLEN_ENCODING`).

### Errors

- Network and HTTP errors are raised as `aiohttp.ClientError`, timeouts as
  `TimeoutError`.  Every request has a timeout (`request_timeout`, ten
  seconds by default).
- `MeteoSwissFormatError`, a `ValueError`, means MeteoSwiss answered with
  data in an unexpected format, usually because it changed a file or API.
- A postal code without forecast gives `forecast` `None`.
- Local forecast files are only read from `https://data.geo.admin.ch`;
  other URLs in the catalogue raise `MeteoSwissFormatError`.
- The forecast API answers some requests with XML instead of JSON; both
  clients read either and return the same data.

The synchronous `meteoSwissClient` of earlier versions, based on
`requests`, is still available and unchanged.

## Development

[CONTRIBUTING.md](CONTRIBUTING.md) explains how to set up, test and
release; [AGENTS.md](AGENTS.md) holds the rules of the project and what
to know about the MeteoSwiss services, for people and coding agents.

```bash
pytest                 # tests with recorded MeteoSwiss answers
pytest -m live --live  # tests against the real services
ruff check . && mypy
```

## Releasing

1. Set `__version__` in `hamsclientfork/__init__.py` and add the changes
   to `CHANGELOG.md`.
2. Publish a GitHub release with a tag such as `v0.3.0`.  The *Publish to
   PyPI* workflow tests, builds and uploads the package; it uploads only
   from `Rudd-O/hamsclientfork`, the owner of the PyPI project.

The workflow uses PyPI trusted publishing, so no token is stored in the
repository.  Once, the maintainer registers it on pypi.org: project
`hamsclientfork` → *Publishing* → add a GitHub publisher with this
repository, workflow `publish.yaml` and environment `pypi`.  Then create
the environment `pypi` in the repository settings.
