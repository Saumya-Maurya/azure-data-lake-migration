"""
Data Quality Checks
===================
Validates extracted data before it touches the Delta Lake.

Fail fast — if data quality fails, the pipeline halts and logs the issue.
Nothing bad gets written to the lake.

Checks:
  1. Row count — table must have at least min_rows rows
  2. Null rate — each tracked column must be under null_threshold_pct
  3. Duplicate primary keys — zero tolerance
  4. Schema drift — columns present in config must exist in DataFrame
"""

import logging
from dataclasses import dataclass, field
from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config.config_loader import TableConfig

log = logging.getLogger(__name__)


@dataclass
class QualityResult:
    table: str
    passed: bool
    checks: list = field(default_factory=list)
    failures: list = field(default_factory=list)

    def add(self, check: str, passed: bool, detail: str = ""):
        entry = {"check": check, "passed": passed, "detail": detail}
        self.checks.append(entry)
        if not passed:
            self.failures.append(entry)
            self.passed = False

    def summary(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        lines = [f"[{status}] {self.table} — {len(self.checks)} checks, {len(self.failures)} failures"]
        for f_ in self.failures:
            lines.append(f"  FAIL  {f_['check']}: {f_['detail']}")
        return "\n".join(lines)


class DataQualityChecker:

    def __init__(self, dq_cfg: dict):
        self.null_threshold = dq_cfg.get("null_threshold_pct", 5.0)
        self.row_count_min  = dq_cfg.get("row_count_min", 1)
        self.allow_dupes    = dq_cfg.get("duplicate_key_allowed", False)

    def run(self, df: DataFrame, table: TableConfig) -> QualityResult:
        result = QualityResult(table=table.name, passed=True)

        # 1. Row count
        count = df.count()
        ok = count >= self.row_count_min
        result.add("row_count", ok, f"{count} rows (min={self.row_count_min})")
        if not ok:
            log.error("Quality FAIL %s: only %d rows", table.name, count)
            return result    # no point continuing on empty table

        # 2. Null rates on tracked columns
        for col in table.tracked_columns:
            if col not in df.columns:
                result.add(f"column_exists:{col}", False, f"Column '{col}' missing from source")
                continue
            null_count = df.filter(F.col(col).isNull()).count()
            null_pct = (null_count / count) * 100
            ok = null_pct <= self.null_threshold
            result.add(
                f"null_rate:{col}", ok,
                f"{null_pct:.2f}% nulls (threshold={self.null_threshold}%)"
            )

        # 3. Duplicate primary keys
        if not self.allow_dupes:
            pk = table.primary_key
            if pk in df.columns:
                total = df.count()
                distinct = df.select(pk).distinct().count()
                dupes = total - distinct
                ok = dupes == 0
                result.add("no_duplicate_pks", ok, f"{dupes} duplicate {pk} values")

        # 4. Schema drift — all tracked columns must exist
        missing = [c for c in table.tracked_columns if c not in df.columns]
        result.add("schema_drift", len(missing) == 0, f"Missing columns: {missing}" if missing else "")

        log.info(result.summary())
        return result

    def assert_pass(self, result: QualityResult):
        if not result.passed:
            raise ValueError(
                f"Data quality FAILED for table '{result.table}':\n{result.summary()}"
            )
