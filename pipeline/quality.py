"""Small data-quality framework.

Each rule is a SQL boolean expression that must be TRUE for a valid row.
Rows that break any rule are written to a quarantine table with the
names of the rules they failed, so nothing is silently dropped.
"""
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    expression: str


def apply_rules(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """Split a DataFrame into (valid, quarantined) rows."""
    failed = F.array_compact(
        F.array(*[F.when(~F.coalesce(F.expr(r.expression), F.lit(False)), F.lit(r.name)) for r in rules])
    )
    checked = df.withColumn("_failed_rules", failed)
    valid = checked.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    quarantined = checked.filter(F.size("_failed_rules") > 0)
    return valid, quarantined


def summary(quarantined: DataFrame) -> dict[str, int]:
    """Count failures per rule, e.g. {'quantity_positive': 1}."""
    rows = (
        quarantined.select(F.explode("_failed_rules").alias("rule"))
        .groupBy("rule")
        .count()
        .collect()
    )
    return {r["rule"]: r["count"] for r in rows}
