"""Generate reference data + historical orders as CSV files in ./data"""
import argparse
import csv
import random
from pathlib import Path

from retail_data import build_reference_data, make_order, random_timestamp


def write_csv(path, rows, fieldnames):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--orders", type=int, default=50000)
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default="data")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    out = Path(args.out)
    out.mkdir(exist_ok=True)

    ref = build_reference_data(rng=rng)
    for name, rows in ref.items():
        write_csv(out / f"{name}.csv", rows, list(rows[0].keys()))

    orders, dupes = [], 0
    for n in range(1, args.orders + 1):
        rec, is_dup = make_order(n, random_timestamp(args.days, rng), ref, rng)
        orders.append(rec)
        if is_dup:
            orders.append(dict(rec))  # exact duplicate row
            dupes += 1
    rng.shuffle(orders)
    write_csv(out / "orders.csv", orders, list(orders[0].keys()))

    print(f"stores={len(ref['stores'])} employees={len(ref['employees'])} "
          f"products={len(ref['products'])} orders={len(orders)} (duplicates injected: {dupes})")


if __name__ == "__main__":
    main()
