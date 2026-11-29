from pyspark.sql import SparkSession


def get_spark(app_name: str = "ecommerce-medallion") -> SparkSession:
    """Local Spark session. On Databricks the existing session is returned."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
