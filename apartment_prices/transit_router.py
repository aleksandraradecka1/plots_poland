"""Route scheduled public-transport journeys with a connection scan."""

from dataclasses import dataclass, field
import math

import numpy as np
import pandas as pd


@dataclass
class TransitRouter:
    """Scan GTFS connections forward from one stop to compute earliest arrivals."""

    connections: pd.DataFrame
    footpaths: pd.DataFrame
    _from_stops: np.ndarray = field(init=False, repr=False)
    _to_stops: np.ndarray = field(init=False, repr=False)
    _departures: np.ndarray = field(init=False, repr=False)
    _arrivals: np.ndarray = field(init=False, repr=False)
    _adjacency: dict[str, list[tuple[str, int]]] = field(
        init=False, repr=False, default_factory=dict
    )

    def __post_init__(self) -> None:
        """Sort the connections and build the walking-transfer adjacency."""
        ordered = self.connections.sort_values("departure_s", kind="stable")
        self._from_stops = ordered["from_stop"].astype(str).to_numpy()
        self._to_stops = ordered["to_stop"].astype(str).to_numpy()
        self._departures = ordered["departure_s"].astype(int).to_numpy()
        self._arrivals = ordered["arrival_s"].astype(int).to_numpy()
        for row in self.footpaths.itertuples(index=False):
            self._adjacency.setdefault(str(row.from_stop), []).append(
                (str(row.to_stop), int(row.walk_s))
            )

    def _propagate(
        self, queue: list[str], labels: dict[str, int], limit: int
    ) -> None:
        """Relax walking transfers after a stop's earliest arrival improves."""
        while queue:
            stop = queue.pop()
            current = labels[stop]
            for neighbour, walk_s in self._adjacency.get(stop, ()):
                candidate = current + walk_s
                if candidate <= limit and candidate < labels.get(neighbour, math.inf):
                    labels[neighbour] = candidate
                    queue.append(neighbour)

    def earliest_arrivals(
        self, origin_stop: str, departure_s: int, max_journey_s: int
    ) -> dict[str, int]:
        """Return the earliest arrival time at every reachable stop."""
        limit = departure_s + max_journey_s
        labels = {origin_stop: departure_s}
        queue = [origin_stop]
        self._propagate(queue, labels, limit)
        end = int(np.searchsorted(self._departures, limit, side="right"))
        for from_stop, to_stop, dep, arr in zip(
            self._from_stops[:end],
            self._to_stops[:end],
            self._departures[:end],
            self._arrivals[:end],
        ):
            if dep < labels.get(from_stop, math.inf):
                continue
            if arr > limit or arr >= labels.get(to_stop, math.inf):
                continue
            labels[to_stop] = int(arr)
            queue.append(str(to_stop))
            self._propagate(queue, labels, limit)
        return labels
