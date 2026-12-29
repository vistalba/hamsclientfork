# Guide for contributors and coding agents

This file is for anyone changing this library, people and AI agents
alike.  It states the rules of the project and what is not obvious from
the code.  [CONTRIBUTING.md](CONTRIBUTING.md) explains the setup and the
commands.

## What this is

A Python client for the public data of MeteoSwiss, used by the
[MeteoSwiss integration for Home Assistant](https://github.com/vistalba/homeassistant-meteoswiss).
The upstream repository releases it on PyPI as `hamsclientfork`; this
fork releases on GitHub, and the integration pins the archive of a
release commit.

| File | Role |
|---|---|
| `hamsclientfork/client.py` | the synchronous `meteoSwissClient` (requests), the TypedDicts of the data, and the parsing functions shared by both clients |
| `hamsclientfork/aio.py` | `AsyncMeteoSwissClient` (aiohttp, injectable session) and the `parse_*` functions |
| `hamsclientfork/local_forecast.py` | the TypedDicts and parsing functions of the local forecasts (Open Government Data) |
| `hamsclientfork/pollen.py` | the TypedDicts and parsing functions of the pollen measurements (Open Government Data) |
| `tests/` | offline tests with recorded answers (`tests/fixtures`), live tests with `--live` |

## Rules

1. **No breaking changes.**  Programs use the synchronous
   `meteoSwissClient` and the shape of its data; keep its methods, their
   signatures and the data unchanged.  Add instead of change; new
   behaviour of an existing call needs a strong reason and an entry in
   CHANGELOG.md.
2. **Python 3.10 or newer**, as `setup.py` declares, and CI tests 3.10 to
   3.14.  Do not use what newer versions added, such as `datetime.UTC`
   (use `datetime.timezone.utc`) or the `type` statement.
3. **Typed**: `mypy --strict` must pass; the package ships `py.typed`.
4. **Fetch separately from parsing.**  Parsing functions do no I/O, so
   callers can share and cache downloads.  Every request has a timeout.
5. **Unexpected data raises `MeteoSwissFormatError`** (a `ValueError`)
   naming what changed, not a bare `KeyError`; network and HTTP errors
   stay `aiohttp.ClientError` or `requests` exceptions.
6. **One change per commit**, with a message that says what was wrong
   and why the change is right, and a test that fails without it.  No
   attribution to AI tools in commits and pull requests: no
   `Co-Authored-By` or session trailers, no "Generated with" lines.
7. **Tests are quality assurance.**  When a test fails, find out whether
   the code or the test is wrong.  Change an expectation only for an
   intended change of behaviour and say so in the commit message.  Never
   delete, skip or weaken a test to get a green run.
8. **Cover the edge cases**: missing, empty, `None` or `-` values, unknown
   postal codes and stations, HTTP errors and timeouts, XML instead of
   JSON, changed columns or fields, data starting before or after now,
   and Python 3.10.
9. **English only** in code, comments, docstrings, commit messages and
   documents.
10. **Spare MeteoSwiss**: one request where one is enough; no retries in
    loops.  The services are free.
11. **Documentation follows the code**: README (usage, errors) and
    CHANGELOG.md (under "Unreleased" until a release) in the same change.

## Knowledge about the MeteoSwiss services

- **Forecast** (`app-prod-ws.meteoswiss-app.ch/v2/forecast`): answers some
  requests with XML (`application/xhtml+xml`) instead of JSON and caches
  answers per URL; a browser `Accept` header gets XML.  Ask for JSON and
  read XML with `forecast_from_xml()`, which gives the same data: lists
  repeat the tag of their element, times are ISO 8601 instead of
  milliseconds.  A postal code without forecast answers with `plz` 0.
- **Detailed forecast** (`v2/plzDetail`): three-hour weather symbols
  (`weatherIcon3h`) and probabilities of precipitation.  They start at
  `graph.start`, local midnight, not at `startLowResolution`; night
  symbols (1xx) fall on night hours.  `warnings` holds each warning of
  `warningsOverview` with `validFrom`/`validTo`, `outlook`, the text
  (`text`, and `htmlText`) and links; avalanche warnings (type 8) have no
  text and link into the app of the SLF (`url`) with a web address in
  `altUrl`.  The header `Accept-Language` (de, fr, it, en) chooses the
  language of the texts; the URL stays the same.  In XML, `outlook` is
  the word `true` or `false`.  A warning may start hours later; it is in
  `warningsOverview` already.
- **Measurements** (`data.geo.admin.ch`, `VQHA80.csv` weather network,
  `VQHA98.csv` precipitation network): semicolon separated, ISO-8859-1,
  one row per station, missing values as `-`, times in UTC.  Stations of
  the precipitation network only measure rain.
- **Station list** (`ch.meteoschweiz.messnetz-automatisch_fr.csv`):
  French column names; `Type de station` decides weather or
  precipitation station.
- **Local forecasts** (`ch.meteoschweiz.ogd-local-forecasting`, STAC
  catalogue on `data.geo.admin.ch`): one item per UTC day
  (`items/YYYYMMDD-ch`), one asset per hourly run and parameter, each with
  `file:checksum`.  Runs appear some minutes after the hour; consecutive
  runs often have identical files (same checksum).  The files hold one
  parameter for all points (up to 33 MB), times in UTC at the end of the
  hour, LF line ends; the point list (`..._meta_point.csv`) is ISO-8859-1
  with CRLF.  Radiation files (`gre000h0`, `ods000h0`, `sre000h0`) are
  sorted by point type, then point ID **as text**, then time; the files
  of the low cloud cover (`nprolohs`) and the weather symbol
  (`jww003i0`) by point ID **as a number**, then point type, then time.
  Both allow range requests (`point_key()` knows the order of each
  parameter); the temperature file (`tre200h0`) and the zero degree level
  (`zprfr0hs`) are sorted by time first.  All points have the same
  number of rows in a file.  Postal code points have the ID postal
  code × 100 plus a counter.  The server answers range requests with 206.
- **Pollen** (`ch.meteoschweiz.ogd-pollen`): 15 stations in
  `ogd-pollen_meta_stations.csv` (ISO-8859-1, CRLF); per station
  `<code>/ogd-pollen_<code>_h_now.csv` (code in lower case) with the hours
  of the current UTC day, some hundred bytes, `dd.mm.yyyy HH:MM` in UTC at
  the end of the hour; `h_recent` (300 kB) has the days before.  Unit
  pollen/m³.  No forecast.
- **Nominatim** (OpenStreetMap) blocks fake browser user agents; identify
  the library and keep to one request per second.
- Record test data from the real services into `tests/fixtures`; do not
  invent answers.  To compare two formats, record them at the same time,
  each with a URL of its own, so no cache mixes them up.

## Releasing

A published GitHub release runs the PyPI workflow, which uploads to PyPI
only from `Rudd-O/hamsclientfork`, the owner of the PyPI project; forks
release on GitHub and their integration pins the archive of a commit.
Release only versions meant for users.  To test unreleased library code
in Home Assistant, point the integration's requirement to the archive of
a commit instead (see the integration's CONTRIBUTING.md); do not publish
a release for it.
