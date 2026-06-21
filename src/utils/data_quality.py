"""
Reusable data quality validation framework.

Rather than writing one-off checks inline in each pipeline (which is how data
quality logic usually rots), every check here is a small, independent
function that takes a DataFrame and config, and returns a structured result.
This is the same shape as the validation framework used to run 15+ automated
checks across production reporting datasets — the checks below are a
generalised, smaller starting set, easy to extend.
"""

from dataclasses import dataclass, field

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class DQResult:
    check_name: str
    passed: bool
    details: str


@dataclass
class DQReport:
    table_name: str
    results: list[DQResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(r.passed for r in self.results)

    def summary(self) -> str:
        lines = [f"Data Quality Report — {self.table_name}"]
        for r in self.results:
            status = "PASS" if r.passed else "FAIL"
            lines.append(f"  [{status}] {r.check_name}: {r.details}")
        lines.append(f"  Overall: {'PASS' if self.passed else 'FAIL'}")
        return "\n".join(lines)


def check_required_columns(df: DataFrame, required_columns: list[str]) -> DQResult:
    """Schema drift detection — fails if an expected column has disappeared."""
    missing = [c for c in required_columns if c not in df.columns]
    return DQResult(
        check_name="required_columns_present",
        passed=len(missing) == 0,
        details="all present" if not missing else f"missing: {missing}",
    )


def check_null_threshold(df: DataFrame, column: str, threshold_pct: float) -> DQResult:
    """Fails if a column's null rate exceeds the allowed threshold."""
    total = df.count()
    if total == 0:
        return DQResult(f"null_threshold[{column}]", False, "table is empty")
    nulls = df.filter(F.col(column).isNull()).count()
    pct = (nulls / total) * 100
    return DQResult(
        check_name=f"null_threshold[{column}]",
        passed=pct <= threshold_pct,
        details=f"{pct:.2f}% null (threshold {threshold_pct}%)",
    )


def check_duplicates(df: DataFrame, primary_key: list[str]) -> DQResult:
    """Row-level duplicate detection on the declared primary key."""
    total = df.count()
    distinct = df.select(*primary_key).distinct().count()
    dupes = total - distinct
    return DQResult(
        check_name="duplicate_primary_key",
        passed=dupes == 0,
        details=f"{dupes} duplicate key(s) found" if dupes else "no duplicates",
    )


def check_row_count_reconciliation(
    bronze_count: int, silver_count: int, max_loss_pct: float = 5.0
) -> DQResult:
    """Flags unexpected row loss between Bronze and Silver — catches silent
    drops from bad filters or failed joins before they reach reporting."""
    if bronze_count == 0:
        return DQResult("row_count_reconciliation", False, "bronze table is empty")
    loss_pct = ((bronze_count - silver_count) / bronze_count) * 100
    return DQResult(
        check_name="row_count_reconciliation",
        passed=loss_pct <= max_loss_pct,
        details=f"{loss_pct:.2f}% row loss Bronze→Silver (max allowed {max_loss_pct}%)",
    )


def run_checks(
    df: DataFrame,
    table_name: str,
    required_columns: list[str],
    primary_key: list[str],
    null_threshold_pct: float,
    bronze_count: int | None = None,
) -> DQReport:
    """Runs the full standard check suite and returns a structured report."""
    report = DQReport(table_name=table_name)
    report.results.append(check_required_columns(df, required_columns))

    for col in required_columns:
        if col in df.columns:
            report.results.append(check_null_threshold(df, col, null_threshold_pct))

    report.results.append(check_duplicates(df, primary_key))

    if bronze_count is not None:
        report.results.append(
            check_row_count_reconciliation(bronze_count, df.count())
        )

    return report
