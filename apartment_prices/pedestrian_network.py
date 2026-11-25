"""Compute walking times to metro stations over the OpenStreetMap foot network."""

from dataclasses import dataclass
import heapq
import math

import geopandas as gpd
import pandas as pd
from shapely.geometry import Point

from apartment_prices.config import AccessibilityConfig


@dataclass
class PedestrianRouter:
    """Route walking distance and time from every flat to the nearest metro station."""

    config: AccessibilityConfig

    def _graph(
        self, network: gpd.GeoDataFrame
    ) -> tuple[dict[int, list[tuple[int, float]]], dict[int, tuple[float, float]]]:
        """Build an undirected node graph and project node coordinates to metres."""
        if network.empty or "nodes" not in network.columns:
            return {}, {}
        raw: dict[int, tuple[float, float]] = {}
        segments: list[tuple[int, int]] = []
        for row in network.itertuples():
            node_ids = list(row.nodes)
            if row.geometry is None:
                continue
            coordinates = list(row.geometry.coords)
            if len(node_ids) != len(coordinates):
                continue
            for node_id, (x, y) in zip(node_ids, coordinates):
                raw[int(node_id)] = (float(x), float(y))
            segments.extend(
                (int(left), int(right))
                for left, right in zip(node_ids, node_ids[1:])
                if left != right
            )
        if not raw:
            return {}, {}

        node_frame = gpd.GeoDataFrame(
            {"node": list(raw)},
            geometry=[Point(x, y) for x, y in raw.values()],
            crs=network.crs or self.config.source_crs,
        ).to_crs(self.config.target_crs)
        projected = {
            int(row.node): (float(row.geometry.x), float(row.geometry.y))
            for row in node_frame.itertuples()
        }

        graph: dict[int, list[tuple[int, float]]] = {}
        for left, right in segments:
            if left not in projected or right not in projected:
                continue
            left_x, left_y = projected[left]
            right_x, right_y = projected[right]
            length = math.hypot(left_x - right_x, left_y - right_y)
            graph.setdefault(left, []).append((right, length))
            graph.setdefault(right, []).append((left, length))
        return graph, projected

    def _node_frame(self, projected: dict[int, tuple[float, float]]) -> gpd.GeoDataFrame:
        """Return graph nodes as a projected point frame."""
        return gpd.GeoDataFrame(
            {"node": list(projected)},
            geometry=[Point(x, y) for x, y in projected.values()],
            crs=self.config.target_crs,
        )

    def _snap(self, points: gpd.GeoDataFrame, nodes: gpd.GeoDataFrame) -> pd.DataFrame:
        """Return the nearest graph node and its access gap for every input geometry."""
        missing = pd.DataFrame(
            {
                "node": pd.Series(float("nan"), index=points.index, dtype="float64"),
                "snap_distance": pd.Series(
                    float("nan"), index=points.index, dtype="float64"
                ),
            }
        )
        if points.empty or nodes.empty:
            return missing
        target = gpd.GeoDataFrame(
            {"position": range(len(points))},
            geometry=points.geometry.values,
            crs=points.crs,
        )
        joined = gpd.sjoin_nearest(
            target, nodes[["node", "geometry"]], how="left", distance_col="snap_distance"
        )
        joined = joined.drop_duplicates(subset="position").set_index("position")
        return (
            joined[["node", "snap_distance"]]
            .reindex(range(len(points)))
            .set_axis(points.index)
        )

    def _multi_source(
        self, graph: dict[int, list[tuple[int, float]]], sources: dict[int, float]
    ) -> dict[int, float]:
        """Run Dijkstra from every metro node, seeding each with its access gap."""
        distances = dict(sources)
        queue = [(distance, node) for node, distance in sources.items()]
        heapq.heapify(queue)
        while queue:
            distance, node = heapq.heappop(queue)
            if distance > distances.get(node, math.inf):
                continue
            for neighbour, length in graph.get(node, []):
                candidate = distance + length
                if candidate < distances.get(neighbour, math.inf):
                    distances[neighbour] = candidate
                    heapq.heappush(queue, (candidate, neighbour))
        return distances

    def metro_walk(
        self,
        flats: gpd.GeoDataFrame,
        network: gpd.GeoDataFrame,
        metro: gpd.GeoDataFrame,
    ) -> tuple[pd.Series, pd.Series]:
        """Return walking distance and time from each flat to the nearest metro."""
        missing = pd.Series(float("nan"), index=flats.index, dtype="float64")
        graph, projected = self._graph(network)
        if not graph or metro.empty:
            return missing.copy(), missing.copy()

        nodes = self._node_frame(projected)
        metro_points = gpd.GeoDataFrame(
            geometry=metro.to_crs(self.config.target_crs).geometry.representative_point(),
            crs=self.config.target_crs,
        )
        metro_snaps = self._snap(metro_points, nodes).dropna()
        metro_snaps = metro_snaps[
            metro_snaps["snap_distance"] <= self.config.max_snap_distance_m
        ]
        if metro_snaps.empty:
            return missing.copy(), missing.copy()

        sources = {
            int(node): float(distance)
            for node, distance in metro_snaps.groupby("node")["snap_distance"]
            .min()
            .items()
        }
        reachable = self._multi_source(graph, sources)

        flat_snaps = self._snap(flats.to_crs(self.config.target_crs), nodes)
        network_distance = flat_snaps["node"].map(reachable).astype(float)
        walk_distance = (network_distance + flat_snaps["snap_distance"]).where(
            flat_snaps["snap_distance"] <= self.config.max_snap_distance_m
        )
        walk_time = walk_distance / self.config.metres_per_minute
        return walk_distance, walk_time
