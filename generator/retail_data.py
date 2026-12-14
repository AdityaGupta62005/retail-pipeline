"""Shared data-generation logic.

Used by the batch generator now, and by the Kafka producer in a later phase,
so both produce identically-shaped records.
"""
import random
from datetime import datetime, timedelta

AREAS = [
    ("Orchard", "Central"), ("Marina Bay", "Central"), ("Bugis", "Central"),
    ("Jurong East", "West"), ("Clementi", "West"), ("Bukit Batok", "West"),
    ("Tampines", "East"), ("Bedok", "East"), ("Pasir Ris", "East"),
    ("Woodlands", "North"), ("Yishun", "North"), ("Sembawang", "North"),
]
BRANDS = ["Brand A", "Brand B", "Brand C", "Brand D", "Brand E", "Brand F"]
CATEGORIES = {"Eyeglasses": (60, 250), "Sunglasses": (80, 300), "Contact Lenses": (20, 90)}
ROLES = ["Sales Associate", "Optometrist", "Store Manager"]
FIRST = ["Aarav", "Mei", "Wei", "Priya", "Daniel", "Siti", "Ravi", "Hui", "Arjun", "Nur", "Kevin", "Lina"]
LAST = ["Tan", "Lim", "Singh", "Kumar", "Wong", "Chen", "Ng", "Rahman", "Lee", "Patel"]

# Share of rows deliberately made "dirty" so the pipeline has real problems to catch.
DIRTY = {
    "zero_revenue": 0.010,   # completed order with net_amount = 0
    "null_employee": 0.005,  # missing employee_id
    "return": 0.020,         # returned order -> negative net_amount
    "duplicate": 0.005,      # same row delivered twice
}


def build_reference_data(n_stores=20, emp_per_store=6, n_products=40, rng=None):
    rng = rng or random
    stores, employees, products = [], [], []
    for i in range(1, n_stores + 1):
        area, region = AREAS[(i - 1) % len(AREAS)]
        stores.append({
            "store_id": f"S{i:03d}",
            "store_name": f"Store {area} {i:02d}",
            "area": area,
            "region": region,
            "monthly_target": rng.choice([80000, 100000, 120000, 150000]),
        })
        for j in range(emp_per_store):
            employees.append({
                "employee_id": f"E{i:03d}{j + 1:02d}",
                "store_id": f"S{i:03d}",
                "full_name": f"{rng.choice(FIRST)} {rng.choice(LAST)}",
                "role": "Store Manager" if j == 0 else rng.choice(ROLES[:2]),
            })
    for p in range(1, n_products + 1):
        cat = rng.choice(list(CATEGORIES))
        lo, hi = CATEGORIES[cat]
        products.append({
            "product_id": f"P{p:04d}",
            "brand": rng.choice(BRANDS),
            "category": cat,
            "list_price": round(rng.uniform(lo, hi), 2),
        })
    return {"stores": stores, "employees": employees, "products": products}


def make_order(order_num, ts, ref, rng=None):
    """Build one order record. Returns (record, is_duplicate_flag)."""
    rng = rng or random
    store = rng.choice(ref["stores"])
    staff = [e for e in ref["employees"] if e["store_id"] == store["store_id"]]
    emp = rng.choice(staff)
    prod = rng.choice(ref["products"])

    qty = rng.choices([1, 2, 3], weights=[75, 20, 5])[0]
    gross = round(prod["list_price"] * qty, 2)
    disc = rng.choice([0, 0, 0, 5, 10, 15, 20])
    net = round(gross * (1 - disc / 100), 2)
    status = "COMPLETED"

    r = rng.random()
    if r < DIRTY["zero_revenue"]:
        net = 0.0
    elif r < DIRTY["zero_revenue"] + DIRTY["return"]:
        status, net = "RETURNED", -net

    employee_id = emp["employee_id"]
    if rng.random() < DIRTY["null_employee"]:
        employee_id = None

    record = {
        "order_id": f"ORD{order_num:08d}",
        "store_id": store["store_id"],
        "employee_id": employee_id,
        "product_id": prod["product_id"],
        "order_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "quantity": qty,
        "gross_amount": gross,
        "discount_pct": disc,
        "net_amount": net,
        "status": status,
        "currency": "SGD",
    }
    return record, rng.random() < DIRTY["duplicate"]


def random_timestamp(days_back, rng=None, now=None):
    rng = rng or random
    now = now or datetime.now()
    day = now - timedelta(days=rng.randint(0, days_back - 1))
    return day.replace(hour=rng.randint(10, 21), minute=rng.randint(0, 59), second=rng.randint(0, 59))
