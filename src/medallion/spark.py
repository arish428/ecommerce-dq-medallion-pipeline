from pyspark.sql import SparkSession


def get_spark(app_name: str = "ecommerce-medallion") -> SparkSession:
    """Local SparkSession tuned for small, laptop-sized runs and CI."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
