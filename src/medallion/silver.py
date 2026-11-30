"""Silver: clean, type, de-duplicate, then validate with the DQ engine."""

import json

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .dq_engine import apply_rules
from .paths import Paths

# Order matters: foreign-key checks read the *valid* Silver version of the
# parent table, so parents are processed first.
SILVER_ORDER = ["customers", "products", "orders", "order_items"]

TS_FORMATS = ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss", "dd/MM/yyyy HH:mm", "yyyy-MM-dd"]


def _clean_str(c: str):
    col = F.trim(F.col(c))
    return F.when(col == "", None).otherwise(col)


def _parse_ts(c: str):
    return F.coalesce(*[F.try_to_timestamp(_clean_str(c), F.lit(fmt)) for fmt in TS_FORMATS])


def clean_customers(df: DataFrame) -> DataFrame:
    return df.select(
        _clean_str("customer_id").alias("customer_id"),
        F.initcap(_clean_str("full_name")).alias("full_name"),
        F.lower(_clean_str("email")).alias("email"),
        F.initcap(_clean_str("city")).alias("city"),
        F.upper(_clean_str("country")).alias("country"),
        _parse_ts("signup_date").cast("date").alias("signup_date"),
        "_ingested_at",
    )


def clean_products(df: DataFrame) -> DataFrame:
    return df.select(
        _clean_str("product_id").alias("product_id"),
        _clean_str("product_name").alias("product_name"),
        F.lower(_clean_str("category")).alias("category"),
        _clean_str("unit_price").cast("decimal(12,2)").alias("unit_price"),
        "_ingested_at",
    )


def clean_orders(df: DataFrame) -> DataFrame:
    return df.select(
        _clean_str("order_id").alias("order_id"),
        _clean_str("customer_id").alias("customer_id"),
        _parse_ts("order_ts").alias("order_ts"),
        F.lower(_clean_str("status")).alias("status"),
        F.lower(_clean_str("channel")).alias("channel"),
        "_ingested_at",
    )


def clean_order_items(df: DataFrame) -> DataFrame:
    return df.select(
        _clean_str("order_item_id").alias("order_item_id"),
        _clean_str("order_id").alias("order_id"),
        _clean_str("product_id").alias("product_id"),
        _clean_str("quantity").cast("int").alias("quantity"),
        F.coalesce(_clean_str("discount_pct").cast("decimal(4,3)"), F.lit(0).cast("decimal(4,3)")).alias(
            "discount_pct"
        ),
        "_ingested_at",
    )


CLEANERS = {
    "customers": clean_customers,
    "products": clean_products,
    "orders": clean_orders,
    "order_items": clean_order_items,
}


def deduplicate(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep the most recently ingested row per primary key.

    Rows with a NULL key are kept so the not_null rule can quarantine them.
    """
    w = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc())
    has_key = F.lit(True)
    for k in keys:
        has_key = has_key & F.col(k).isNotNull()
    ranked = df.withColumn("_rn", F.when(has_key, F.row_number().over(w)).otherwise(F.lit(1)))
    return ranked.filter("_rn = 1").drop("_rn")


def run_silver(spark: SparkSession, paths: Paths, rules: dict, run_id: str) -> list[dict]:
    valid_tables: dict[str, DataFrame] = {}
    all_metrics: list[dict] = []

    for table in SILVER_ORDER:
        spec = rules[table]
        bronze = spark.read.parquet(paths.layer_table("bronze", table))
        cleaned = deduplicate(CLEANERS[table](bronze), spec["primary_key"])

        result = apply_rules(cleaned, table, spec["rules"], refs=valid_tables, run_id=run_id)

        result.valid.write.mode("overwrite").parquet(paths.layer_table("silver", table))
        result.quarantine.write.mode("overwrite").parquet(paths.layer_table("quarantine", table))

        valid_tables[table] = spark.read.parquet(paths.layer_table("silver", table))
        all_metrics.extend(result.metrics)

    paths.dq_results.mkdir(parents=True, exist_ok=True)
    (paths.dq_results / f"dq_results_{run_id}.json").write_text(json.dumps(all_metrics, indent=2))
    (paths.dq_results / "latest.json").write_text(json.dumps(all_metrics, indent=2))
    return all_metrics
