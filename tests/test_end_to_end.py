"""Runs the whole pipeline on generated sample data and checks the guarantees."""

import json
import subprocess
import sys

from pyspark.sql import functions as F

from medallion.bronze import run_bronze
from medallion.dq_engine import load_rules
from medallion.gold import run_gold
from medallion.paths import TABLES, Paths
from medallion.silver import run_silver


def test_pipeline_end_to_end(spark, tmp_path):
    subprocess.run(
        [
            sys.executable,
            "scripts/generate_sample_data.py",
            "--out",
            str(tmp_path / "raw"),
            "--orders",
            "400",
            "--seed",
            "7",
        ],
        check=True,
    )
    paths = Paths(tmp_path)

    bronze_counts = run_bronze(spark, paths, batch_id="test")
    metrics = run_silver(spark, paths, load_rules("config/dq_rules.yaml"), run_id="test")
    gold_counts = run_gold(spark, paths)

    for table in TABLES:
        silver = spark.read.parquet(paths.layer_table("silver", table))
        quarantine = spark.read.parquet(paths.layer_table("quarantine", table))
        # Nothing silently dropped: every Bronze row is either valid, quarantined or a duplicate.
        assert silver.count() + quarantine.count() <= bronze_counts[table]
        assert quarantine.count() > 0, f"expected injected bad rows in {table}"
        assert quarantine.filter(F.size("dq_failed_rules") == 0).count() == 0

    # Referential integrity holds in Gold.
    fact = spark.read.parquet(paths.layer_table("gold", "fact_sales"))
    dim_c = spark.read.parquet(paths.layer_table("gold", "dim_customer"))
    dim_p = spark.read.parquet(paths.layer_table("gold", "dim_product"))
    dim_d = spark.read.parquet(paths.layer_table("gold", "dim_date"))
    assert fact.join(dim_c, "customer_sk", "left_anti").count() == 0
    assert fact.join(dim_p, "product_sk", "left_anti").count() == 0
    assert fact.join(dim_d, "date_key", "left_anti").count() == 0
    assert gold_counts["fact_sales"] > 0

    saved = json.loads((paths.dq_results / "latest.json").read_text())
    assert saved == metrics
