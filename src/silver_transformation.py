"""
Silver layer transformation.

Reads from Bronze, applies schema enforcement and deduplication, runs the
data quality framework, and writes a trusted, query-ready Delta table.
This is the layer downstream consumers (Gold, BI) should rely on — never
Bronze directly.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.data_quality import run_checks


def clean_customers(df: DataFrame) -> DataFrame:
    """Business rules + standardisation for the customers source.

    Swap this function out per source — this is the one place that should
    contain source-specific logic; everything else in the pipeline stays
    generic.
    """
    df = df.withColumn(
        "TotalCharges",
        F.when(F.trim(F.col("TotalCharges")) == "", None).otherwise(
            F.col("TotalCharges").cast("double")
        ),
    )

    df = df.withColumn(
        "tenure_band",
        F.when(F.col("tenure") <= 12, "0-12 months")
        .when(F.col("tenure") <= 36, "13-36 months")
        .when(F.col("tenure") <= 60, "37-60 months")
        .otherwise("60+ months"),
    )

    df = df.withColumn("Churn", F.col("Churn") == "Yes")

    return df


def deduplicate(df: DataFrame, primary_key: list[str]) -> DataFrame:
    """Keeps the most recently ingested row per primary key."""
    window = Window.partitionBy(*primary_key).orderBy(F.col("_ingested_at").desc())
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def transform_source(spark: SparkSession, source_cfg: dict) -> None:
    bronze_df = spark.read.format("delta").load(source_cfg["bronze_table"])
    bronze_count = bronze_df.count()

    cleaned_df = clean_customers(bronze_df)
    deduped_df = deduplicate(cleaned_df, source_cfg["primary_key"])

    report = run_checks(
        df=deduped_df,
        table_name=source_cfg["table_name"],
        required_columns=source_cfg["required_columns"],
        primary_key=source_cfg["primary_key"],
        null_threshold_pct=source_cfg["null_threshold_pct"],
        bronze_count=bronze_count,
    )
    print(report.summary())

    if not report.passed:
        raise ValueError(
            f"Data quality checks failed for {source_cfg['table_name']} — "
            "halting before Silver write. See report above."
        )

    (
        deduped_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(source_cfg["silver_table"])
    )
    print(
        f"[SILVER] {source_cfg['table_name']}: "
        f"{deduped_df.count()} rows written to {source_cfg['silver_table']}"
    )


def run(config: dict, spark: SparkSession) -> None:
    for source_cfg in config["sources"]:
        transform_source(spark, source_cfg)
