"""Config-driven data-quality rule engine.

Every rule is turned into a boolean Spark column. Rows that fail any
`error` rule go to quarantine together with the list of rules they broke;
`warn` failures are only counted. Nothing is silently dropped.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SUPPORTED_TYPES = {"not_null", "accepted_values", "range", "regex", "foreign_key", "expression"}


@dataclass
class DQResult:
    valid: DataFrame
    quarantine: DataFrame
    metrics: list[dict]


def load_rules(path: str | Path) -> dict:
    with open(path) as fh:
        config = yaml.safe_load(fh)
    for table, spec in config.items():
        for rule in spec.get("rules", []):
            if rule["type"] not in SUPPORTED_TYPES:
                raise ValueError(f"{table}.{rule['name']}: unknown rule type {rule['type']!r}")
            rule.setdefault("severity", "error")
    return config


def _rule_condition(df: DataFrame, rule: dict, refs: dict[str, DataFrame]) -> tuple[DataFrame, Column]:
    """Return (df, condition) where condition is True when the row PASSES."""
    rtype = rule["type"]
    col = F.col(rule["column"]) if "column" in rule else None

    if rtype == "not_null":
        cond = col.isNotNull()
    elif rtype == "accepted_values":
        cond = col.isin(rule["values"])
    elif rtype == "range":
        cond = F.lit(True)
        if "min" in rule:
            cond = cond & (col >= F.lit(rule["min"]))
        if "max" in rule:
            cond = cond & (col <= F.lit(rule["max"]))
    elif rtype == "regex":
        cond = col.rlike(rule["pattern"])
    elif rtype == "expression":
        cond = F.expr(rule["expr"])
    elif rtype == "foreign_key":
        flag = f"__fk_{rule['name']}"
        ref = refs[rule["ref_table"]].select(F.col(rule["ref_column"]).alias(flag)).distinct()
        df = df.join(ref, df[rule["column"]] == ref[flag], "left")
        cond = F.col(flag).isNotNull()
    else:  # pragma: no cover - guarded by load_rules
        raise ValueError(rtype)

    # A NULL result (e.g. range check on a NULL value) counts as a failure.
    return df, F.coalesce(cond, F.lit(False))


def apply_rules(
    df: DataFrame,
    table: str,
    rules: list[dict],
    refs: dict[str, DataFrame] | None = None,
    run_id: str = "manual",
) -> DQResult:
    refs = refs or {}
    original_cols = df.columns
    error_flags, warn_flags = [], []

    for rule in rules:
        df, cond = _rule_condition(df, rule, refs)
        failed_name = F.when(~cond, F.lit(rule["name"]))
        (error_flags if rule["severity"] == "error" else warn_flags).append(failed_name)

    empty = F.array().cast("array<string>")
    df = df.withColumn(
        "dq_failed_rules", F.array_compact(F.array(*error_flags)) if error_flags else empty
    ).withColumn("dq_warnings", F.array_compact(F.array(*warn_flags)) if warn_flags else empty)
    df = df.select(*original_cols, "dq_failed_rules", "dq_warnings").cache()

    is_valid = F.size("dq_failed_rules") == 0
    valid = df.filter(is_valid).drop("dq_failed_rules")
    quarantine = (
        df.filter(~is_valid)
        .drop("dq_warnings")
        .withColumn("dq_table", F.lit(table))
        .withColumn("dq_run_id", F.lit(run_id))
        .withColumn("quarantined_at", F.current_timestamp())
    )

    metrics = _collect_metrics(df, table, rules, run_id)
    return DQResult(valid=valid, quarantine=quarantine, metrics=metrics)


def _collect_metrics(df: DataFrame, table: str, rules: list[dict], run_id: str) -> list[dict]:
    total = df.count()
    errors = df.select(F.explode("dq_failed_rules").alias("rule")).groupBy("rule").count().collect()
    warns = df.select(F.explode("dq_warnings").alias("rule")).groupBy("rule").count().collect()
    failures = {r["rule"]: r["count"] for r in errors + warns}
    checked_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return [
        {
            "run_id": run_id,
            "checked_at": checked_at,
            "table": table,
            "rule": rule["name"],
            "severity": rule["severity"],
            "rows_checked": total,
            "rows_failed": failures.get(rule["name"], 0),
            "fail_rate": round(failures.get(rule["name"], 0) / total, 4) if total else 0.0,
        }
        for rule in rules
    ]
