# Changelog

## 0.4.0 (2026-12-19)

### Changed
- The *Publish to PyPI* workflow uploads only from `Rudd-O/hamsclientfork`,
  which owns the PyPI project; a release of a fork no longer fails there.

### Added
- Pollen measurements of MeteoSwiss (Open Government Data,
  `hamsclientfork.pollen`): `get_pollen_stations()` and `get_pollen()`
  give the stations and the latest hour of a station, pollen/m³ of seven
  plants (`PollenStation`, `PollenMeasurement`).
- The typed forecast holds the weather warnings of the postal code
  (`warningsOverview`, a list of `WeatherWarning` with `warnType` and
  `warnLevel`) and the range of each day's precipitation
  (`precipitationMin`, `precipitationMax`).  Based on #8 by psewar.
- `AsyncMeteoSwissClient.get_plz_detail()` and `parse_hourly_conditions()`:
  the weather symbol and the probability of precipitation of every three
  hours, from the detailed forecast of the MeteoSwiss app (`v2/plzDetail`).
  The symbols start at midnight, local time, like the hourly values.
  Based on #6 by swissmanu.
- `parse_warnings()`: the warnings of the detailed forecast, each with
  `validFrom`, `validTo`, `outlook`, the plain `text` and the web
  `links` (`WarningDetail`).  `get_plz_detail()` takes a `language`
  (`de`, `fr`, `it` or `en`) for the texts, sent as `Accept-Language`.
- Local forecasts of the MeteoSwiss Open Government Data: global and
  diffuse radiation and sunshine duration per hour, nine days ahead, for
  weather stations and postal codes (`hamsclientfork.local_forecast`).
  `AsyncMeteoSwissClient` gets `get_forecast_points()`,
  `get_forecast_runs()`, `get_latest_run()`, `get_point_rows()` and
  `get_local_forecast()`.  Each forecast file holds all points (up to
  33 MB); the client reads only the rows of one point with HTTP range
  requests, usually two small requests per parameter.
- The low cloud cover (`LOW_CLOUD_COVER`, `nprolohs`) and the weather
  symbol of three hours (`WEATHER_SYMBOL`, `jww003i0`) of the local
  forecasts, read in parts like the radiation; their files are sorted by
  point ID as a number, which `point_key()`, `row_key()` and
  `estimate_position()` now take into account with their new
  `parameter` argument.

## 0.3.0

### Fixed
- The forecast failed with `JSONDecodeError`: the API answers some
  requests with XML (`application/xhtml+xml`) instead of JSON, and caches
  that answer for its URL.  The client now asks for JSON and, when it gets
  XML all the same, reads the XML, which holds the same data (idea from
  jgate, #9).
- `get_all_stations()` and `get_closest_station()` returned nothing when
  called without a station type; they now return all stations.
- An HTTP error while downloading the station list is raised instead of
  caching an empty list.
- Every HTTP request has a timeout (ten seconds).
- The library identifies itself to Nominatim instead of sending a fake
  browser user agent, which Nominatim blocks.

### Added
- `AsyncMeteoSwissClient`, an asyncio client built on aiohttp that
  accepts the caller's `aiohttp.ClientSession`.  `aiohttp` is now a
  dependency.  The synchronous `meteoSwissClient` is unchanged.
- `MeteoSwissFormatError`, a `ValueError` the asyncio client raises when
  MeteoSwiss answers with data in an unexpected format.
- `get_measurement_rows()`, `parse_conditions()` and `parse_forecast()` to
  fetch and parse forecast and measurements separately, and to share the
  measurement rows between callers.
- The `Station` TypedDict and reusable parsing functions.
- The package is typed (`py.typed`) and checked with `mypy --strict`.
- A test suite with recorded MeteoSwiss data, CI, and a workflow that
  publishes releases to PyPI.

### Changed
- Requires Python 3.10 or newer, which the code already needed.
