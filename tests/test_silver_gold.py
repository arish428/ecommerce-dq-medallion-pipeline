from datetime import datetime
from decimal import Decimal

from pyspark.sql import functions as F

from medallion.gold import build_dim_date, build_fact_sales
from medallion.silver import clean_orders, deduplicate


def test_clean_orders_parses_mixed_formats_and_normalises(spark):
    raw = spark.createDataFrame(
        [
            ("O1", "C1", "2026-03-01 10:00:00", "  DELIVERED ", "web"),
            ("O2", "C1", "2026-03-01T11:30:00", "shipped", "Web"),
            ("O3", "C1", "05/03/2026 09:15", "placed", "web"),
            ("O4", "C1", "not-a-date", "placed", "web"),
            (" ", "C1", "2026-03-01 10:00:00", "placed", "web"),
        ],
        "order_id string, customer_id string, order_ts string, status string, channel string",
    ).withColumn("_ingested_at", F.current_timestamp())
    rows = {r["order_id"]: r for r in clean_orders(raw).collect()}
    assert rows["O1"]["status"] == "delivered"
    assert rows["O2"]["channel"] == "web"
    assert rows["O3"]["order_ts"] == datetime(2026, 3, 5, 9, 15)
    assert rows["O4"]["order_ts"] is None
    assert None in rows  # blank key becomes NULL so not_null can quarantine it


def test_deduplicate_keeps_latest_and_null_keys(spark):
    df = spark.createDataFrame(
        [
            ("A", "old", datetime(2026, 1, 1)),
            ("A", "new", datetime(2026, 1, 2)),
            (None, "n1", datetime(2026, 1, 1)),
            (None, "n2", datetime(2026, 1, 1)),
        ],
        "id string, v string, _ingested_at timestamp",
    )
    out = {(r["id"], r["v"]) for r in deduplicate(df, ["id"]).collect()}
    assert out == {("A", "new"), (None, "n1"), (None, "n2")}


def test_fact_sales_amounts_and_refund_flag(spark):
    items = spark.createDataFrame(
        [("I1", "O1", "P1", 2, Decimal("0.100")), ("I2", "O2", "P1", 1, Decimal("0.000"))],
        "order_item_id string, order_id string, product_id string, quantity int, discount_pct decimal(4,3)",
    )
    orders = spark.createDataFrame(
        [
            ("O1", "C1", datetime(2026, 2, 3, 8), "delivered", "web"),
            ("O2", "C1", datetime(2026, 2, 4, 8), "returned", "web"),
        ],
        "order_id string, customer_id string, order_ts timestamp, status string, channel string",
    )
    products = spark.createDataFrame(
        [("P1", Decimal("50.00"))], "product_id string, unit_price decimal(12,2)"
    )

    fact = {r["order_item_id"]: r for r in build_fact_sales(items, orders, products).collect()}
    assert fact["I1"]["gross_amount"] == Decimal("100.00")
    assert fact["I1"]["net_amount"] == Decimal("90.00")
    assert fact["I1"]["date_key"] == 20260203
    assert fact["I2"]["is_refunded"] is True


def test_dim_date_covers_full_range(spark):
    orders = spark.createDataFrame([(datetime(2026, 1, 30),), (datetime(2026, 2, 2),)], "order_ts timestamp")
    dim = build_dim_date(orders).orderBy("date_key").collect()
    assert [d["date_key"] for d in dim] == [20260130, 20260131, 20260201, 20260202]
    assert dim[1]["is_weekend"] is True  # 31 Jan 2026 is a Saturday
