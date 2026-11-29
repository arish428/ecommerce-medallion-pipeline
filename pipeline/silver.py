"""Silver layer: enforce types, clean values, deduplicate and run quality rules."""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline.quality import Rule, apply_rules, summary

ORDER_RULES = [
    Rule("order_id_not_null", "order_id IS NOT NULL"),
    Rule("order_ts_valid", "order_ts IS NOT NULL"),
    Rule("quantity_positive", "quantity > 0"),
    Rule("unit_price_positive", "unit_price > 0"),
    Rule("status_known", "status IN ('completed', 'shipped', 'cancelled', 'returned')"),
    Rule("customer_exists", "customer_found"),
]


def clean_customers(df: DataFrame) -> DataFrame:
    latest = Window.partitionBy("customer_id").orderBy(F.col("_ingested_at").desc())
    return (
        df.select(
            F.trim("customer_id").alias("customer_id"),
            F.trim("name").alias("name"),
            F.lower(F.trim("email")).alias("email"),
            F.when(F.trim("city") == "", None).otherwise(F.initcap(F.trim("city"))).alias("city"),
            F.to_date("signup_date").alias("signup_date"),
            "_ingested_at",
        )
        .withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .drop("_rn", "_ingested_at")
        .fillna({"city": "Unknown"})
    )


def clean_products(df: DataFrame) -> DataFrame:
    return df.select(
        F.trim("product_id").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.col("unit_price").cast("decimal(10,2)").alias("unit_price"),
    ).dropDuplicates(["product_id"])


def clean_orders(orders: DataFrame, customers: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = orders.select(
        F.trim("order_id").alias("order_id"),
        F.trim("customer_id").alias("customer_id"),
        F.trim("product_id").alias("product_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("decimal(10,2)").alias("unit_price"),
        F.try_to_timestamp("order_ts", F.lit("yyyy-MM-dd HH:mm:ss")).alias("order_ts"),
        F.lower(F.trim("status")).alias("status"),
    ).dropDuplicates(["order_id"])

    known = customers.select("customer_id").withColumn("customer_found", F.lit(True))
    joined = typed.join(known, "customer_id", "left").fillna({"customer_found": False})

    valid, quarantined = apply_rules(joined, ORDER_RULES)
    return valid.drop("customer_found"), quarantined.drop("customer_found")


def transform(spark: SparkSession, data_dir: str) -> dict:
    bronze, silver = f"{data_dir}/bronze", f"{data_dir}/silver"

    customers = clean_customers(spark.read.parquet(f"{bronze}/customers"))
    products = clean_products(spark.read.parquet(f"{bronze}/products"))
    orders, quarantined = clean_orders(spark.read.parquet(f"{bronze}/orders"), customers)

    customers.write.mode("overwrite").parquet(f"{silver}/customers")
    products.write.mode("overwrite").parquet(f"{silver}/products")
    orders.write.mode("overwrite").partitionBy("status").parquet(f"{silver}/orders")
    quarantined.write.mode("overwrite").parquet(f"{silver}/orders_quarantine")

    return {
        "orders_valid": orders.count(),
        "orders_quarantined": quarantined.count(),
        "failures_by_rule": summary(quarantined),
    }
