"""Gold: star schema (one fact, three dimensions) plus a daily sales aggregate."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .paths import Paths


def _sk(*cols: str):
    """Deterministic surrogate key so reruns produce the same keys."""
    return F.xxhash64(*[F.col(c) for c in cols])


def build_dim_customer(customers: DataFrame) -> DataFrame:
    return customers.select(
        _sk("customer_id").alias("customer_sk"),
        "customer_id",
        "full_name",
        "email",
        "city",
        "country",
        "signup_date",
    )


def build_dim_product(products: DataFrame) -> DataFrame:
    return products.select(
        _sk("product_id").alias("product_sk"),
        "product_id",
        "product_name",
        "category",
        "unit_price",
    )


def build_dim_date(orders: DataFrame) -> DataFrame:
    bounds = orders.select(
        F.min(F.to_date("order_ts")).alias("start"), F.max(F.to_date("order_ts")).alias("end")
    )
    days = bounds.select(F.explode(F.sequence("start", "end")).alias("date"))
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_fact_sales(order_items: DataFrame, orders: DataFrame, products: DataFrame) -> DataFrame:
    """Grain: one row per order line."""
    o = orders.select("order_id", "customer_id", "order_ts", "status", "channel")
    p = products.select("product_id", "unit_price")
    lines = order_items.join(o, "order_id").join(p, "product_id")
    gross = F.col("quantity") * F.col("unit_price")
    return lines.select(
        _sk("order_item_id").alias("sales_sk"),
        "order_item_id",
        "order_id",
        F.date_format("order_ts", "yyyyMMdd").cast("int").alias("date_key"),
        _sk("customer_id").alias("customer_sk"),
        _sk("product_id").alias("product_sk"),
        "status",
        "channel",
        "quantity",
        "unit_price",
        "discount_pct",
        gross.cast("decimal(14,2)").alias("gross_amount"),
        (gross * (1 - F.col("discount_pct"))).cast("decimal(14,2)").alias("net_amount"),
        F.col("status").isin("cancelled", "returned").alias("is_refunded"),
    )


def build_agg_daily_sales(fact: DataFrame, dim_product: DataFrame) -> DataFrame:
    return (
        fact.filter(~F.col("is_refunded"))
        .join(dim_product.select("product_sk", "category"), "product_sk")
        .groupBy("date_key", "category")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units_sold"),
            F.sum("net_amount").alias("net_revenue"),
        )
    )


def run_gold(spark: SparkSession, paths: Paths) -> dict[str, int]:
    silver = {
        t: spark.read.parquet(paths.layer_table("silver", t))
        for t in ["customers", "products", "orders", "order_items"]
    }

    dim_customer = build_dim_customer(silver["customers"])
    dim_product = build_dim_product(silver["products"])
    dim_date = build_dim_date(silver["orders"])
    fact_sales = build_fact_sales(silver["order_items"], silver["orders"], silver["products"])
    agg_daily = build_agg_daily_sales(fact_sales, dim_product)

    outputs = {
        "dim_customer": dim_customer,
        "dim_product": dim_product,
        "dim_date": dim_date,
        "fact_sales": fact_sales,
        "agg_daily_sales": agg_daily,
    }
    counts = {}
    for name, df in outputs.items():
        df.write.mode("overwrite").parquet(paths.layer_table("gold", name))
        counts[name] = spark.read.parquet(paths.layer_table("gold", name)).count()
    return counts
