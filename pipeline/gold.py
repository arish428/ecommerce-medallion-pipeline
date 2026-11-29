"""Gold layer: star schema for BI plus a daily sales mart."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

REVENUE_STATUSES = ["completed", "shipped"]


def dim_date(orders: DataFrame) -> DataFrame:
    bounds = orders.select(F.min(F.to_date("order_ts")).alias("lo"), F.max(F.to_date("order_ts")).alias("hi"))
    return (
        bounds.select(F.explode(F.sequence("lo", "hi")).alias("date"))
        .select(
            F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.dayofweek("date").alias("day_of_week"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        )
    )


def fact_orders(orders: DataFrame) -> DataFrame:
    return orders.select(
        "order_id",
        F.date_format("order_ts", "yyyyMMdd").cast("int").alias("date_key"),
        "customer_id",
        "product_id",
        "status",
        "quantity",
        "unit_price",
        (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)").alias("line_amount"),
        F.col("status").isin(REVENUE_STATUSES).alias("is_revenue"),
    )


def daily_sales(fact: DataFrame, products: DataFrame) -> DataFrame:
    return (
        fact.filter("is_revenue")
        .join(products.select("product_id", "category"), "product_id")
        .groupBy("date_key", "category")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("line_amount").alias("revenue"),
            F.countDistinct("customer_id").alias("customers"),
        )
        .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2))
    )


def build(spark: SparkSession, data_dir: str) -> dict[str, int]:
    silver, gold = f"{data_dir}/silver", f"{data_dir}/gold"

    orders = spark.read.parquet(f"{silver}/orders")
    customers = spark.read.parquet(f"{silver}/customers")
    products = spark.read.parquet(f"{silver}/products")

    fact = fact_orders(orders)
    tables = {
        "fact_orders": fact,
        "dim_customer": customers,
        "dim_product": products,
        "dim_date": dim_date(orders),
        "mart_daily_sales": daily_sales(fact, products),
    }
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(f"{gold}/{name}")
    return {name: spark.read.parquet(f"{gold}/{name}").count() for name in tables}
