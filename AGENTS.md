# AGENTS.md

## Layout and entrypoints

- Real code lives in `price_data` (`rcn_pipeline.py`, `inflation_downloader.py`, `utils.py`). `apartment_prices` currently has no modules beyond `__init__.py`; root `.ipynb` files are exploratory, not importable packages.
- Run from the repo root so relative data paths resolve: `uv sync` once, then `uv run python -m price_data.rcn_pipeline` or `uv run python -m price_data.inflation_downloader`. `.python-version` pins 3.14 and `uv.lock` is authoritative — avoid bare `python`/`pip`.

## Gotchas

- `RCNTransactionPipeline(...)` is not side-effect free: `__post_init__` adds a timestamped file logger and immediately runs `InflationDataDownloader` (Eurostat network call), falling back to the existing CSV on failure. `run()` also calls the Geoportal WFS and writes DuckDB/Parquet/plot files. Patch these before offline tests.
- `bbox` order is `(lat_min, lon_min, lat_max, lon_max)` in EPSG:4326 — not the usual x/y order. `area_file` overrides `bbox` (convex hull for download, exact geometry for clipping) and must declare a CRS.
- Data outputs are local, not fixtures: root `.gitignore` ignores `*.csv`, `*.parquet`, `logs/`, `apartment_prices/input_data`; `price_data/.gitignore` adds `*.duckdb`. `inflation.csv` is not tracked. `price_data/logs/` is created on first logger use.

## Verification

- No `apartment_prices/tests`, pytest, ruff, mypy, pre-commit, or CI config exists. `CLAUDE.md` asks for `uv run pytest`, but pytest is absent from `pyproject.toml`/`uv.lock` — add it (`uv add --dev pytest`) with the first tests or that command fails.
- `yaml` currently arrives only transitively via `owslib`, not as a declared dependency. Make it explicit before new config code imports it directly.
- No lint/typecheck step to run; don't add tooling config unless asked.

## Existing instructions

- `CLAUDE.md` is authoritative for issue tracker (`.scratch/<feature>/`), triage labels, Python conventions, and domain docs; details are in `docs/agents/`. Existing Python files are grandfathered under the new conventions — no opportunistic refactors.
