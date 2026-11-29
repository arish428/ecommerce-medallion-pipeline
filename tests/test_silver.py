from datetime import datetime

from pipeline.silver import clean_customers, clean_orders

ORDER_COLS = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_ts", "status"]


def _customers(spark):
    ts = datetime(2026, 1, 1)
    rows = [
        ("C1", "Ann", "ANN@Example.com ", "karachi", "2025-01-01", ts),
        ("C2", "Bob", "bob@example.com", "", "2025-02-01", ts),
    ]
    df = spark.createDataFrame(rows, ["customer_id", "name", "email", "city", "signup_date", "_ingested_at"])
    return clean_customers(df)


def test_customers_are_cleaned(spark):
    rows = {r["customer_id"]: r for r in _customers(spark).collect()}
    assert rows["C1"]["email"] == "ann@example.com"
    assert rows["C1"]["city"] == "Karachi"
    assert rows["C2"]["city"] == "Unknown"


def test_bad_orders_go_to_quarantine(spark):
    orders = spark.createDataFrame(
        [
            ("O1", "C1", "P1", "2", "10.00", "2026-03-01 10:00:00", "completed"),
            ("O1", "C1", "P1", "2", "10.00", "2026-03-01 10:00:00", "completed"),   # duplicate
            ("O2", "C1", "P1", "-1", "10.00", "2026-03-01 11:00:00", "completed"),  # bad quantity
            ("O3", "C9", "P1", "1", "10.00", "2026-03-01 12:00:00", "shipped"),     # unknown customer
            ("O4", "C2", "P1", "1", "10.00", "not-a-date", "completed"),            # bad timestamp
            ("O5", "C2", "P1", "1", "10.00", "2026-03-02 09:00:00", " COMPLETED "),  # needs trimming
        ],
        ORDER_COLS,
    )

    valid, quarantined = clean_orders(orders, _customers(spark))

    assert sorted(r["order_id"] for r in valid.collect()) == ["O1", "O5"]
    failures = {r["order_id"]: r["_failed_rules"] for r in quarantined.collect()}
    assert failures == {
        "O2": ["quantity_positive"],
        "O3": ["customer_exists"],
        "O4": ["order_ts_valid"],
    }
