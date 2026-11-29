"""Generate raw source files that look like exports from an online store.

The data is synthetic and intentionally messy (duplicates, bad dates,
negative quantities, unknown customers) so the silver layer has real
cleaning work to do.
"""
import argparse
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

CITIES = ["Karachi", "Lahore", "Dubai", "London", "Berlin", "Singapore", "Sydney"]
CATEGORIES = {
    "Electronics": ["Headphones", "Keyboard", "Monitor", "Webcam", "USB Hub"],
    "Home": ["Desk Lamp", "Office Chair", "Coffee Mug", "Bookshelf"],
    "Books": ["Data Engineering Guide", "SQL Cookbook", "Python Basics"],
}
STATUSES = ["completed", "completed", "completed", "shipped", "cancelled", "returned"]


def _customers(n: int, rng: random.Random) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        rows.append(
            {
                "customer_id": f"C{i:05d}",
                "name": f"Customer {i}",
                "email": f"customer{i}@example.com",
                "city": rng.choice(CITIES),
                "signup_date": (datetime(2024, 1, 1) + timedelta(days=rng.randint(0, 600))).strftime("%Y-%m-%d"),
            }
        )
    # messy rows: duplicate customer and blank city
    rows.append(dict(rows[0]))
    rows.append({**rows[1], "city": ""})
    return rows


def _products(rng: random.Random) -> list[dict]:
    rows, pid = [], 1
    for category, names in CATEGORIES.items():
        for name in names:
            rows.append(
                {
                    "product_id": f"P{pid:04d}",
                    "product_name": name,
                    "category": category,
                    "unit_price": round(rng.uniform(5, 400), 2),
                }
            )
            pid += 1
    return rows


def _orders(n: int, customers: list[dict], products: list[dict], rng: random.Random) -> list[dict]:
    rows = []
    start = datetime(2026, 1, 1)
    for i in range(1, n + 1):
        product = rng.choice(products)
        ts = start + timedelta(minutes=rng.randint(0, 60 * 24 * 300))
        rows.append(
            {
                "order_id": f"O{i:07d}",
                "customer_id": rng.choice(customers)["customer_id"],
                "product_id": product["product_id"],
                "quantity": rng.randint(1, 5),
                "unit_price": product["unit_price"],
                "order_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "status": rng.choice(STATUSES),
            }
        )
    # messy rows the silver layer must handle
    rows.append(dict(rows[0]))                                   # exact duplicate
    rows.append({**rows[1], "order_id": "O9999990", "quantity": -2})  # negative quantity
    rows.append({**rows[2], "order_id": "O9999991", "order_ts": "not-a-date"})
    rows.append({**rows[3], "order_id": "O9999992", "customer_id": "C99999"})  # unknown customer
    rows.append({**rows[4], "order_id": "O9999993", "status": " COMPLETED "})   # needs trimming
    return rows


def generate(out_dir: str, n_customers: int = 500, n_orders: int = 20000, seed: int = 42) -> Path:
    rng = random.Random(seed)
    raw = Path(out_dir) / "raw"
    raw.mkdir(parents=True, exist_ok=True)

    customers = _customers(n_customers, rng)
    products = _products(rng)
    orders = _orders(n_orders, customers, products, rng)

    with open(raw / "customers.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=customers[0].keys())
        writer.writeheader()
        writer.writerows(customers)

    with open(raw / "products.json", "w") as f:
        for p in products:
            f.write(json.dumps(p) + "\n")

    with open(raw / "orders.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=orders[0].keys())
        writer.writeheader()
        writer.writerows(orders)

    return raw


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate raw e-commerce source files")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--orders", type=int, default=20000)
    parser.add_argument("--customers", type=int, default=500)
    args = parser.parse_args()
    path = generate(args.data_dir, args.customers, args.orders)
    print(f"Raw files written to {path}")
