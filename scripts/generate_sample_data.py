"""Generate realistic e-commerce CSVs with deliberately injected data-quality issues.

    python scripts/generate_sample_data.py --out data/raw --orders 3000

Issues injected (about 3-5% of rows): missing keys, bad emails, negative prices,
unknown statuses, orphan foreign keys, future dates, mixed date formats,
whitespace / casing noise and duplicate records.
"""

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

FIRST = [
    "Ali",
    "Sara",
    "Marco",
    "Giulia",
    "Omar",
    "Aisha",
    "John",
    "Emma",
    "Luca",
    "Fatima",
    "Noah",
    "Zara",
    "Hassan",
    "Sofia",
    "Daniel",
    "Maya",
    "Bilal",
    "Chiara",
    "Ahmed",
    "Lena",
]
LAST = [
    "Khan",
    "Rossi",
    "Smith",
    "Ahmed",
    "Bianchi",
    "Malik",
    "Brown",
    "Ferrari",
    "Ali",
    "Garcia",
    "Romano",
    "Hussain",
    "Taylor",
    "Colombo",
    "Shah",
]
CITIES = [
    ("Karachi", "PK"),
    ("Lahore", "PK"),
    ("Milan", "IT"),
    ("Rome", "IT"),
    ("London", "GB"),
    ("Manchester", "GB"),
    ("Berlin", "DE"),
    ("Dubai", "AE"),
    ("Toronto", "CA"),
    ("Austin", "US"),
]
CATEGORIES = {
    "electronics": ["Wireless Earbuds", "Smart Watch", "USB-C Hub", "Bluetooth Speaker", "Laptop Stand"],
    "home": ["Ceramic Mug Set", "Desk Lamp", "Throw Blanket", "Air Purifier", "Plant Pot"],
    "fashion": ["Denim Jacket", "Running Shoes", "Leather Belt", "Wool Scarf", "Sunglasses"],
    "beauty": ["Face Serum", "Hair Dryer", "Lip Balm Set", "Perfume", "Sunscreen"],
    "sports": ["Yoga Mat", "Dumbbell Pair", "Water Bottle", "Resistance Bands", "Cycling Gloves"],
    "books": ["Data Engineering Book", "Python Cookbook", "SQL Guide", "Novel", "Notebook"],
}
STATUSES = ["placed", "shipped", "delivered", "delivered", "delivered", "cancelled", "returned"]
CHANNELS = ["web", "mobile_app", "marketplace"]


def write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


def noisy(value: str, rng: random.Random, p: float = 0.05) -> str:
    """Add whitespace/casing noise that Silver should clean up, not reject."""
    if rng.random() < p:
        return f"  {value.upper()} "
    return value


def generate(out: Path, n_orders: int, seed: int) -> None:
    rng = random.Random(seed)
    n_customers, start = max(50, n_orders // 6), datetime(2026, 1, 1)

    # customers
    customers = []
    for i in range(1, n_customers + 1):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        city, country = rng.choice(CITIES)
        email = f"{first}.{last}{i}@example.com".lower()
        signup = (start - timedelta(days=rng.randint(0, 700))).strftime("%Y-%m-%d")
        customers.append([f"C{i:05d}", f"{first} {last}", noisy(email, rng), city, country, signup])
    for row in rng.sample(customers, k=max(2, n_customers // 50)):
        row[2] = row[2].replace("@", "_at_")  # invalid email -> quarantine
    for row in rng.sample(customers, k=max(1, n_customers // 80)):
        row[4] = ""  # missing country -> warning only
    customers.append(["", "Ghost User", "ghost@example.com", "Rome", "IT", "2025-05-01"])  # no key
    customers += [list(r) for r in rng.sample(customers[:-1], k=3)]  # duplicates
    write_csv(
        out / "customers.csv",
        ["customer_id", "full_name", "email", "city", "country", "signup_date"],
        customers,
    )

    # products
    products, pid = [], 1
    for cat, names in CATEGORIES.items():
        for name in names:
            for variant in ("", " Pro", " Lite"):
                price = round(rng.uniform(5, 300), 2)
                products.append([f"P{pid:04d}", name + variant, noisy(cat, rng), f"{price:.2f}"])
                pid += 1
    products[3][3] = "-12.50"  # negative price -> quarantine
    products[7][2] = "toys"  # unknown category -> warning
    write_csv(out / "products.csv", ["product_id", "product_name", "category", "unit_price"], products)

    # orders + items
    orders, items, item_id = [], [], 1
    valid_customer_ids = [c[0] for c in customers if c[0]]
    product_ids = [p[0] for p in products]
    for i in range(1, n_orders + 1):
        ts = start + timedelta(minutes=rng.randint(0, 60 * 24 * 300))
        fmt = rng.choice(["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%d/%m/%Y %H:%M"])
        orders.append(
            [
                f"O{i:06d}",
                rng.choice(valid_customer_ids),
                ts.strftime(fmt),
                noisy(rng.choice(STATUSES), rng),
                rng.choice(CHANNELS),
            ]
        )
        for _ in range(rng.randint(1, 4)):
            discount = rng.choice(["", "0", "0.05", "0.1", "0.15", "0.2"])
            items.append(
                [f"OI{item_id:07d}", f"O{i:06d}", rng.choice(product_ids), str(rng.randint(1, 5)), discount]
            )
            item_id += 1

    for row in rng.sample(orders, k=max(2, n_orders // 100)):
        row[1] = "C99999"  # orphan customer -> quarantine
    for row in rng.sample(orders, k=max(2, n_orders // 150)):
        row[3] = "lost_in_space"  # invalid status -> quarantine
    for row in rng.sample(orders, k=max(1, n_orders // 300)):
        row[2] = "not-a-date"  # unparsable timestamp -> quarantine
    for row in rng.sample(orders, k=max(1, n_orders // 300)):
        row[2] = "2031-01-01 10:00:00"  # future order -> quarantine
    orders += [list(r) for r in rng.sample(orders, k=5)]  # duplicates

    for row in rng.sample(items, k=max(2, len(items) // 100)):
        row[3] = rng.choice(["0", "-2", "abc"])  # bad quantity -> quarantine
    for row in rng.sample(items, k=max(2, len(items) // 200)):
        row[2] = "P9999"  # orphan product -> quarantine
    for row in rng.sample(items, k=max(1, len(items) // 300)):
        row[4] = "1.5"  # discount > 90% -> quarantine
    items.append(["OI9999999", "O999999", product_ids[0], "1", ""])  # orphan order

    write_csv(out / "orders.csv", ["order_id", "customer_id", "order_ts", "status", "channel"], orders)
    write_csv(
        out / "order_items.csv",
        ["order_item_id", "order_id", "product_id", "quantity", "discount_pct"],
        items,
    )
    print(
        f"Wrote {len(customers)} customers, {len(products)} products, "
        f"{len(orders)} orders, {len(items)} order items to {out}"
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--orders", type=int, default=3000)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    generate(Path(args.out), args.orders, args.seed)
