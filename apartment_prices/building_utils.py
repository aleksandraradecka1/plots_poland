"""Helpers shared by building-level joins in the flat-feature pipeline."""

import re


def extract_building_key(local_id: object, pattern: str) -> str | None:
    """Extract the EGiB building identifier from an RCN local-unit identifier."""
    if not isinstance(local_id, str):
        return None
    match = re.match(pattern, local_id)
    return match.group(1) if match else None
