"""Run the flat-level feature extraction pipeline as a module."""

from pathlib import Path

from apartment_prices.config import load_config
from apartment_prices.pipeline import FlatFeaturePipeline


def main() -> None:
    """Build and save the enriched flat transaction dataset."""
    config = load_config(Path("config/flat_features_config.yaml"))
    FlatFeaturePipeline(config).run()


if __name__ == "__main__":
    main()
