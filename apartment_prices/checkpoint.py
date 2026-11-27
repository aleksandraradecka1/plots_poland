"""Periodically save a partial pipeline result to a temporary parquet file."""

from dataclasses import dataclass, field
import logging
from pathlib import Path
import threading

import geopandas as gpd
import pandas as pd


LOGGER = logging.getLogger(__name__)


@dataclass
class PipelineCheckpointer:
    """Write time-based snapshots of the assembled flat features."""

    path: Path
    interval_s: float
    flats: gpd.GeoDataFrame | None = field(default=None, repr=False)
    frames: dict[str, gpd.GeoDataFrame | pd.DataFrame] = field(default_factory=dict, repr=False)
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    stop_event: threading.Event = field(default_factory=threading.Event, repr=False)
    thread: threading.Thread | None = field(default=None, repr=False)

    def start(self, flats: gpd.GeoDataFrame) -> None:
        """Publish the base frame and begin periodic snapshots."""
        with self.lock:
            self.flats = flats
        if self.interval_s <= 0 or self.thread is not None:
            return
        self.thread = threading.Thread(
            target=self._run, name="pipeline-checkpointer", daemon=True
        )
        self.thread.start()
        LOGGER.info(
            "Pipeline checkpoints every %ss to %s", self.interval_s, self.path
        )

    def update(self, name: str, frame: gpd.GeoDataFrame | pd.DataFrame) -> None:
        """Publish the latest frame for one feature group."""
        with self.lock:
            self.frames[name] = frame
        LOGGER.info("Checkpoint stage ready: %s (%s rows)", name, len(frame))

    def _run(self) -> None:
        """Write a snapshot at each interval until stopped."""
        while not self.stop_event.wait(self.interval_s):
            self.write()

    def write(self) -> None:
        """Write the current partial result to the checkpoint file."""
        with self.lock:
            flats = self.flats
            frames = tuple(self.frames.values())
        if flats is None:
            return
        try:
            combined = pd.concat([flats, *frames], axis=1)
            combined = combined.loc[:, ~combined.columns.duplicated()]
            enriched = gpd.GeoDataFrame(
                combined, geometry=flats.geometry, crs=flats.crs
            )
            self.path.parent.mkdir(parents=True, exist_ok=True)
            enriched.to_parquet(self.path)
            LOGGER.info(
                "Saved pipeline checkpoint with %s columns to %s",
                len(enriched.columns),
                self.path,
            )
        except Exception as error:
            LOGGER.warning("Could not save pipeline checkpoint: %s", error)

    def stop(self) -> None:
        """Stop periodic snapshots and write one final checkpoint."""
        self.stop_event.set()
        if self.thread is not None:
            self.thread.join()
            self.thread = None
        self.write()
