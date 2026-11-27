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

### Construction year and surrounding-building age

Estimate building construction dates from dated GUGiK aerial imagery. The runner
queries the orthophoto sheet index for every available year (no Ursynów coverage
before 2005), clips each dated sheet to the district boundary and discards the
original download. Legacy PUWG sheets are reprojected into EPSG:2180, including
files that store northing in file X and easting in file Y. Only cadastral buildings
whose centroid lies inside the district polygon are labelled. Acquisition dates in
the same year are combined into one annual epoch: all tiles covering a building are
mosaicked and resampled to a common 0.5 m crop grid, so partial-date coverage and
different pixel sizes do not create false unknowns. Each dated crop is segmented
with SAM, then compared with the newest photo: stable colour or stable roof shape
keeps the building marked present, which covers snow, repainting and small
extensions. SAM reuses one image embedding per orthophoto tile, so every dated crop
still gets its own mask without recomputing the tile embedding for each building. A
monotone decoder removes state flicker. Downloads retry transient WFS/HTTP failures
and checkpoint a tile manifest, so an interrupted run resumes from the clipped tiles
already on disk. One building-level parquet is written with
`construction_year_min` / `max` / `mid` and a `bound_source` flag (`interval`,
`open_lower`, `open_upper`, `unknown`):

```bash
uv run python -m apartment_prices.construction_year
```

The flat-feature pipeline joins that table by cadastral building key and adds the
building-age interval at each transaction date plus leave-one-out surrounding-age
statistics: neighbour count, known-year share, mean/median/std/IQR age and cohort
shares (≤2005, 2006–2010, 2011–2015, 2016–2020, 2021+) within the configured buffer.
Both feature groups are null when the building-level table is absent or has no usable
observation. Paths, WFS endpoints, thresholds, SAM settings, radius and output
column names are configured in `config` under
`CONSTRUCTION_YEAR`. Status of each planned feature is recorded in
`plans/flat_price_model_variables.md`.

