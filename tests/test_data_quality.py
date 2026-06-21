"""
Sample unit tests for the data quality framework.

Run with: pytest tests/

A populated tests/ folder with passing CI is one of the first things a
hiring manager checks on a GitHub profile — it signals the code is actually
trustworthy, not just demoware.
"""

import pytest
from pyspark.sql import SparkSession

from src.utils.data_quality import (
    check_duplicates,
    check_null_threshold,
    check_required_columns,
    check_row_count_reconciliation,
)


@pytest.fixture(scope="module")
def spark():
    spark = SparkSession.builder.appName("DQTests").master("local[2]").getOrCreate()
    yield spark
    spark.stop()


@pytest.fixture
def sample_df(spark):
    data = [
        ("C001", "Male", None),
        ("C002", "Female", 29.85),
        ("C002", "Female", 29.85),  # duplicate primary key
        ("C003", None, 56.95),
    ]
    return spark.createDataFrame(data, ["customerID", "gender", "MonthlyCharges"])


def test_required_columns_pass(sample_df):
    result = check_required_columns(sample_df, ["customerID", "gender"])
    assert result.passed


def test_required_columns_fail(sample_df):
    result = check_required_columns(sample_df, ["customerID", "missing_col"])
    assert not result.passed
    assert "missing_col" in result.details


def test_null_threshold_fail(sample_df):
    # 1 of 4 gender values is null = 25%, well above a 5% threshold
    result = check_null_threshold(sample_df, "gender", threshold_pct=5)
    assert not result.passed


def test_duplicate_detection(sample_df):
    result = check_duplicates(sample_df, primary_key=["customerID"])
    assert not result.passed
    assert "1 duplicate" in result.details


def test_row_count_reconciliation_within_threshold():
    result = check_row_count_reconciliation(bronze_count=1000, silver_count=980, max_loss_pct=5.0)
    assert result.passed


def test_row_count_reconciliation_exceeds_threshold():
    result = check_row_count_reconciliation(bronze_count=1000, silver_count=800, max_loss_pct=5.0)
    assert not result.passed
