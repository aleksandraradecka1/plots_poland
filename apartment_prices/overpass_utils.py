"""Shared pacing and retry handling for Overpass downloads."""

from dataclasses import dataclass
import time


@dataclass(frozen=True)
class OverpassPacer:
    """Apply configured pacing and backoff between Overpass requests."""

    pause_s: float
    backoff_s: float
    retry_statuses: tuple[int, ...]

    def pause(self) -> None:
        """Wait between consecutive Overpass requests to respect public rate limits."""
        if self.pause_s > 0:
            time.sleep(self.pause_s)

    def backoff(self, error: Exception) -> None:
        """Wait before the next endpoint after a retryable Overpass failure."""
        response = getattr(error, "response", None)
        if getattr(response, "status_code", None) not in self.retry_statuses:
            return
        headers = getattr(response, "headers", None)
        retry_after = headers.get("Retry-After") if headers is not None else None
        delay = self.backoff_s
        if retry_after is not None:
            try:
                delay = max(float(retry_after), self.backoff_s)
            except (TypeError, ValueError):
                pass
        if delay > 0:
            time.sleep(delay)
