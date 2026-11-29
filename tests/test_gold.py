from datetime import datetime
from decimal import Decimal

from pipeline.gold import daily_sales, dim_date, fact_orders


def _orders(spark):
    rows = [
        ("O1", "C1", "P1", 2, Decimal("10.00"), datetime(2026, 3, 1, 10), "completed"),
        ("O2", "C2", "P1", 1, Decimal("10.00"), datetime(2026, 3, 1, 11), "cancelled"),
        ("O3", "C2", "P2", 3, Decimal("5.00"), datetime(2026, 3, 3, 9), "shipped"),
    ]
    schema = "order_id string, customer_id string, product_id string, quantity int, " \
             "unit_price decimal(10,2), order_ts timestamp, status string"
    return spark.createDataFrame(rows, schema)


def test_fact_line_amount_and_revenue_flag(spark):
    fact = {r["order_id"]: r for r in fact_orders(_orders(spark)).collect()}
    assert fact["O1"]["line_amount"] == Decimal("20.00")
    assert fact["O1"]["date_key"] == 20260301
    assert fact["O2"]["is_revenue"] is False


def test_dim_date_covers_full_range(spark):
    dates = dim_date(_orders(spark)).orderBy("date_key").collect()
    assert [d["date_key"] for d in dates] == [20260301, 20260302, 20260303]
    assert dates[0]["is_weekend"] is True  # 1 March 2026 is a Sunday


def test_daily_sales_excludes_cancelled_orders(spark):
    products = spark.createDataFrame([("P1", "Books"), ("P2", "Home")], ["product_id", "category"])
    mart = daily_sales(fact_orders(_orders(spark)), products)
    rows = {(r["date_key"], r["category"]): r for r in mart.collect()}
    assert rows[(20260301, "Books")]["revenue"] == Decimal("20.00")
    assert rows[(20260301, "Books")]["orders"] == 1
    assert rows[(20260303, "Home")]["revenue"] == Decimal("15.00")
