# Apartment Prices

Analysis scripts built on top of the `price_data` package.

## Setup

Dependencies are managed with [uv](https://docs.astral.sh/uv/). From the repository root:

```bash
uv sync
```

This installs both `price_data` and `apartment_prices` in editable mode, so scripts here can import the data pipeline directly:

```python
from price_data.rcn_pipeline import RCNTransactionPipeline, LAYER_LOKALE
from price_data.inflation_downloader import InflationDataDownloader
```

## Running scripts

Run from the repository root so relative data paths resolve consistently:

```bash
uv run python -m apartment_prices.<script_name>
```

### Flat-price features

Build the flat-level physical attributes, garage flags, accessibility and street
features, then write `output_data`. This
downloads RCN garage transactions, EGiB/BDOT10k building floors, OSM
`building:levels`, OSM points of interest, the OSM foot network and OSM road
classes, so it needs network access:

```bash
uv run python -m apartment_prices
```

Accessibility features include straight-line distances to metro, tram/bus stops,
parks, forests, the Vistula, schools, universities, healthcare, shops, services,
sport/culture, arterial roads, cycleways, open land, industrial sites, brownfields,
water bodies, power lines and cemeteries. Network walking distance and time to the
nearest metro station come from the OSM foot network, and a walkability score counts
amenities within the configured walking time. Street features cover road access and
traffic-noise exposure: distance to the nearest road, nearest road class, distance
to the nearest major road and the number of major road segments within 200 m.

### Public-transport features

The first run downloads the mkuran GTFS re-feed (ZTM Warsaw data) into `input_data`
(kept up to 7 days by default) and parses one representative service day. It then
derives per flat: distinct PT lines and peak departures at stops within the access
walk radius, and fastest scheduled travel times by public transport to Centrum and to
the configured job hubs (Służewiec, Centrum Śródmieście). Travel-time runs use a
forward connection scan in `transit_router.TransitRouter`; the feed is read through
`zipfile` and `pandas`.

