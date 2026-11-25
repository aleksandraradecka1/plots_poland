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

Build the flat-level physical attributes, garage flags and accessibility features,
then write `apartment_prices/lokale_ursynow_features.parquet`. This downloads RCN
garage transactions, EGiB/BDOT10k building floors, OSM `building:levels`, OSM points
of interest and the OSM foot network, so it needs network access:

```bash
uv run python -m apartment_prices
```

Accessibility features include straight-line distances to metro, tram/bus stops,
parks, forests, the Vistula, schools, universities, healthcare, shops, services,
sport/culture, arterial roads, cycleways, open land, industrial sites, brownfields,
water bodies, power lines and cemeteries. Network walking distance and time to the
nearest metro station come from the OSM foot network, and a walkability score counts
amenities within the configured walking time.

Paths, WFS/Overpass endpoints, thresholds and output column names are configured in
`config/flat_features_config.yaml`. Status of each planned feature is recorded in
`apartment_prices/flat_price_model_variables.md`.

