"""
Bronze layer ingestion.

Reads raw source files exactly as they arrive and lands them into Delta tables
with no transformation — only ingestion metadata is added. This preserves a
full, replayable audit trail of everything that ever entered the platform,
which is the same pattern used to support audit-readiness in regulated
reporting environments (telecom, banking).

Design note: this module is metadata-driven. It does not hardcode "customers" —
it loops over whatever sources are declared in config/pipeline_config.json, so
onboarding a new source is a config change, not a code change.
"""

import uuid
from datetime import datetime, timezone

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("BronzeIngestion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()

def add_audit_columns(df: DataFrame, source_path: str, batch_id: str) -> DataFrame:
    """Stamp every row with lineage metadata so any downstream issue can be
    traced back to the exact load that produced it."""
    return (
        df.withColumn("_ingested_at", F.lit(datetime.now(timezone.utc).isoformat()))
        .withColumn("_source_file", F.lit(source_path))
        .withColumn("_batch_id", F.lit(batch_id))
    )


def ingest_source(spark: SparkSession, source_cfg: dict) -> DataFrame:
    """Ingest a single source as declared in pipeline_config.json."""
    batch_id = str(uuid.uuid4())

    raw_df = (
        spark.read.format(source_cfg["format"])
        .option("header", True)
        .option("inferSchema", True)
        .load(source_cfg["source_path"])
    )

    bronze_df = add_audit_columns(raw_df, source_cfg["source_path"], batch_id)

    (
        bronze_df.write.format("delta")
        .mode("overwrite" if source_cfg["load_type"] == "full" else "append")
        .save(source_cfg["bronze_table"])
    )

    print(
        f"[BRONZE] {source_cfg['table_name']}: "
        f"{bronze_df.count()} rows written to {source_cfg['bronze_table']} "
        f"(batch {batch_id})"
    )
    return bronze_df


def run(config: dict, spark: SparkSession | None = None) -> None:
    spark = spark or get_spark()
    for source_cfg in config["sources"]:
        ingest_source(spark, source_cfg)
