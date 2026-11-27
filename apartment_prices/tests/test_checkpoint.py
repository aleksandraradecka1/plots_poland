"""Test periodic checkpointing of partially assembled flat features."""

from pathlib import Path

import geopandas as gpd
import pandas as pd
from shapely.geometry import Point

from apartment_prices.checkpoint import PipelineCheckpointer


def _flats() -> gpd.GeoDataFrame:
    """Return a minimal flat frame."""
    return gpd.GeoDataFrame({"id": [1, 2]}, geometry=[Point(0, 0), Point(1, 1)], crs="EPSG:2180")


def test_checkpoint_writes_latest_stage(tmp_path: Path) -> None:
    """Write the base frame and every published feature group to parquet."""
    path = tmp_path / "checkpoint.parquet"
    checkpointer = PipelineCheckpointer(path, 3600.0)
    checkpointer.start(_flats())
    checkpointer.update("features", pd.DataFrame({"floor": [1, 2]}))
    checkpointer.stop()

    saved = gpd.read_parquet(path)
    assert saved["id"].tolist() == [1, 2]
    assert saved["floor"].tolist() == [1, 2]
    assert saved.geometry.tolist()[0] == Point(0, 0)


def test_checkpoint_without_published_stages(tmp_path: Path) -> None:
    """Write a checkpoint containing only the base frame when no stage ran."""
    path = tmp_path / "early.parquet"
    checkpointer = PipelineCheckpointer(path, 0.0)
    checkpointer.start(_flats())
    checkpointer.stop()

    assert gpd.read_parquet(path)["id"].tolist() == [1, 2]
