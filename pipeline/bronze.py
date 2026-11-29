"""Bronze layer: land raw files as-is, add ingestion metadata, store as Parquet."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _with_metadata(df: DataFrame, source: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.lit(source))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def ingest(spark: SparkSession, data_dir: str) -> dict[str, int]:
    raw, bronze = f"{data_dir}/raw", f"{data_dir}/bronze"

    # Everything is read as string in bronze. Types are enforced in silver.
    sources = {
        "orders": spark.read.option("header", True).csv(f"{raw}/orders.csv"),
        "customers": spark.read.option("header", True).csv(f"{raw}/customers.csv"),
        "products": spark.read.option("primitivesAsString", True).json(f"{raw}/products.json"),
    }

    counts = {}
    for name, df in sources.items():
        out = _with_metadata(df, name)
        out.write.mode("overwrite").parquet(f"{bronze}/{name}")
        counts[name] = out.count()
    return counts
