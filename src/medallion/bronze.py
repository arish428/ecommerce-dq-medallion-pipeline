"""Bronze: land raw files as-is, add lineage columns, never drop a row."""

import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .paths import TABLES, Paths


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    # Every column is read as string: typing happens in Silver, so a bad value
    # never makes ingestion fail.
    return (
        spark.read.option("header", True).option("inferSchema", False).option("mode", "PERMISSIVE").csv(path)
    )


def add_lineage(df: DataFrame, batch_id: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
    )


def run_bronze(spark: SparkSession, paths: Paths, batch_id: str | None = None) -> dict[str, int]:
    batch_id = batch_id or uuid.uuid4().hex[:12]
    counts = {}
    for table in TABLES:
        df = add_lineage(read_raw(spark, str(paths.raw / f"{table}.csv")), batch_id)
        df.write.mode("overwrite").parquet(paths.layer_table("bronze", table))
        counts[table] = df.count()
    return counts
