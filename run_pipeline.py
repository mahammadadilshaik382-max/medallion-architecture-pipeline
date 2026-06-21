"""
Orchestrates the full Bronze → Silver → Gold pipeline.

In production this would be triggered by Airflow (one task per stage, with
retries and alerting). This script is the local, single-command equivalent —
useful for development and for anyone cloning this repo to run it end to end.
"""

import json
import sys
from pathlib import Path

from src import bronze_ingestion, silver_transformation, gold_aggregation

CONFIG_PATH = Path(__file__).parent / "config" / "pipeline_config.json"


def load_config() -> dict:
    with open(CONFIG_PATH) as f:
        return json.load(f)


def main() -> None:
    config = load_config()
    spark = bronze_ingestion.get_spark()

    print("\n=== STAGE 1: BRONZE ===")
    bronze_ingestion.run(config, spark)

    print("\n=== STAGE 2: SILVER ===")
    silver_transformation.run(config, spark)

    print("\n=== STAGE 3: GOLD ===")
    gold_aggregation.run(config, spark)

    print("\nPipeline complete.")
    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"\nPipeline failed: {e}", file=sys.stderr)
        sys.exit(1)
