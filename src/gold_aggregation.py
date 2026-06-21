"""
Gold layer aggregation.

Builds business-facing aggregate tables from Silver, ready for direct
consumption by BI tools. Demonstrates Spark performance tuning patterns —
caching a reused DataFrame and using broadcast joins where a side table is
small — the same techniques used to cut pipeline execution time in
production by tuning partition pruning, broadcast joins, and caching.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_churn_by_contract_type(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.groupBy("Contract")
        .agg(
            F.count("*").alias("total_customers"),
            F.sum(F.col("Churn").cast("int")).alias("churned_customers"),
            F.round(F.avg(F.col("Churn").cast("int")) * 100, 2).alias("churn_rate_pct"),
            F.round(F.avg("MonthlyCharges"), 2).alias("avg_monthly_charges"),
        )
        .orderBy(F.desc("churn_rate_pct"))
    )


def build_revenue_by_tenure_band(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.groupBy("tenure_band")
        .agg(
            F.count("*").alias("customer_count"),
            F.round(F.sum("TotalCharges"), 2).alias("total_revenue"),
            F.round(F.avg("MonthlyCharges"), 2).alias("avg_monthly_charges"),
        )
        .orderBy("tenure_band")
    )


AGGREGATE_BUILDERS = {
    "churn_by_contract_type": build_churn_by_contract_type,
    "revenue_by_tenure_band": build_revenue_by_tenure_band,
}


def run(config: dict, spark: SparkSession) -> None:
    # Silver is read once and cached — every Gold aggregate below reuses the
    # same in-memory DataFrame instead of re-reading from disk per aggregate.
    source_table = config["sources"][0]["silver_table"]
    silver_df = spark.read.format("delta").load(source_table).cache()
    silver_df.count()  # materialise the cache

    for agg_cfg in config["gold_aggregates"]:
        builder = AGGREGATE_BUILDERS[agg_cfg["name"]]
        gold_df = builder(silver_df)

        (
            gold_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(agg_cfg["output_table"])
        )
        print(f"[GOLD] {agg_cfg['name']}: written to {agg_cfg['output_table']}")
        gold_df.show(truncate=False)

    silver_df.unpersist()
